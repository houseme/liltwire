use liltwire_adapters::{
    Identity,
    admission::{
        AdmissionAdmin, AdmissionConfig, AdmissionController, AdmissionDecision, AdmissionLimit,
        AdmissionReason, AdmissionStage, MemoryAdmissionController, RealmAdmission,
    },
};
use std::{io, net::IpAddr, sync::Arc, time::Duration};

const TTL: Duration = Duration::from_secs(30);
const USER: Identity = Identity {
    account_id: 42,
    user_id: u64::MAX,
    region_id: 1,
    realm_id: 2,
    generation: 3,
};
const AUTH: AdmissionStage = AdmissionStage::Authenticated(USER);

fn config() -> AdmissionConfig {
    let limit = AdmissionLimit {
        max_attempts: 2,
        window: TTL,
    };
    AdmissionConfig {
        ip: Some(limit),
        user: Some(limit),
    }
}

fn denied(value: AdmissionDecision, expected: AdmissionReason, message: Option<&str>) {
    let AdmissionDecision::Deny {
        reason,
        retry_after,
        message: actual,
    } = value
    else {
        panic!("expected denial for {expected:?}");
    };
    assert_eq!(reason, expected);
    assert_eq!(actual.as_deref(), message);
    assert!(retry_after.is_some_and(|duration| !duration.is_zero() && duration <= TTL));
}

#[tokio::test]
async fn realm_matches_both_ids_only_after_authentication() -> io::Result<()> {
    let policy: Box<dyn AdmissionController> = Box::new(RealmAdmission::new([(1, 2), (3, 4)])?);
    assert_eq!(
        policy
            .check(AdmissionStage::Connect(IpAddr::from([192, 0, 2, 1])))
            .await?,
        AdmissionDecision::Allow
    );
    assert_eq!(policy.check(AUTH).await?, AdmissionDecision::Allow);
    assert!(matches!(
        policy
            .check(AdmissionStage::Authenticated(Identity {
                region_id: 3,
                ..USER
            }))
            .await?,
        AdmissionDecision::Deny {
            reason: AdmissionReason::Realm,
            retry_after: None,
            ..
        }
    ));
    assert!(RealmAdmission::new([(0, 2)]).is_err());
    assert!(RealmAdmission::new([]).is_err());
    Ok(())
}

async fn exercise(check: &dyn AdmissionController, admin: &dyn AdmissionAdmin) -> io::Result<()> {
    let ip: IpAddr = "192.0.2.4".parse().unwrap();
    let connect = AdmissionStage::Connect(ip);
    let mapped = AdmissionStage::Connect("::ffff:192.0.2.4".parse().unwrap());
    admin.ban_ip(ip, TTL, "network block").await?;
    denied(
        check.check(mapped).await?,
        AdmissionReason::Banned,
        Some("network block"),
    );
    admin.set_maintenance(TTL, "upgrade").await?;
    for stage in [AUTH, connect] {
        denied(
            check.check(stage).await?,
            AdmissionReason::Maintenance,
            Some("upgrade"),
        );
    }
    admin.clear_maintenance().await?;
    denied(
        check.check(connect).await?,
        AdmissionReason::Banned,
        Some("network block"),
    );
    admin.unban_ip(ip).await?;
    admin.ban_user(USER, TTL, "policy").await?;
    let next = Identity {
        generation: 4,
        ..USER
    };
    denied(
        check.check(AdmissionStage::Authenticated(next)).await?,
        AdmissionReason::Banned,
        Some("policy"),
    );
    let other = AdmissionStage::Authenticated(Identity {
        realm_id: 3,
        ..USER
    });
    assert_eq!(check.check(other).await?, AdmissionDecision::Allow);
    admin.unban_user(next).await?;
    for stage in [connect, mapped, AUTH, AUTH] {
        assert_eq!(check.check(stage).await?, AdmissionDecision::Allow);
    }
    for stage in [connect, AUTH] {
        denied(
            check.check(stage).await?,
            AdmissionReason::RateLimited,
            None,
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn policies_expire_and_denied_attempts_do_not_slide_the_window() -> io::Result<()> {
    let policy = MemoryAdmissionController::new(config())?;
    exercise(&policy, &policy).await?;
    tokio::time::advance(TTL / 2).await;
    denied(
        policy.check(AUTH).await?,
        AdmissionReason::RateLimited,
        None,
    );
    tokio::time::advance(TTL / 2).await;
    assert_eq!(policy.check(AUTH).await?, AdmissionDecision::Allow);
    policy.ban_user(USER, TTL, "renewing").await?;
    policy.set_maintenance(TTL, "upgrading").await?;
    tokio::time::advance(TTL / 2).await;
    policy.ban_user(USER, TTL, "extended").await?;
    tokio::time::advance(TTL / 2).await;
    denied(
        policy.check(AUTH).await?,
        AdmissionReason::Banned,
        Some("extended"),
    );
    tokio::time::advance(TTL / 2).await;
    assert_eq!(policy.check(AUTH).await?, AdmissionDecision::Allow);
    Ok(())
}

#[tokio::test]
async fn invalid_data_cannot_clear_or_replace_an_existing_ban() -> io::Result<()> {
    let mut invalid = config();
    invalid.user.as_mut().unwrap().max_attempts = 0;
    assert!(MemoryAdmissionController::new(invalid).is_err());
    let policy = MemoryAdmissionController::new(AdmissionConfig::default())?;
    policy.ban_user(USER, TTL, "block").await?;
    for duration in [Duration::ZERO, Duration::from_nanos(1), Duration::MAX] {
        assert!(policy.ban_user(USER, duration, "replace").await.is_err());
    }
    for message in ["", "bad\nreason", &"x".repeat(257)] {
        assert!(policy.ban_user(USER, TTL, message).await.is_err());
    }
    assert!(
        policy
            .unban_user(Identity {
                account_id: 0,
                ..USER
            })
            .await
            .is_err()
    );
    assert!(
        policy
            .check(AdmissionStage::Authenticated(Identity {
                user_id: 0,
                ..USER
            }))
            .await
            .is_err()
    );
    denied(
        policy.check(AUTH).await?,
        AdmissionReason::Banned,
        Some("block"),
    );
    Ok(())
}

async fn race(controllers: [Arc<dyn AdmissionController>; 2]) -> io::Result<()> {
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..32 {
        let policy = controllers[index % 2].clone();
        tasks.spawn(async move { policy.check(AUTH).await });
    }
    let mut allowed = 0;
    while let Some(result) = tasks.join_next().await {
        match result?? {
            AdmissionDecision::Allow => allowed += 1,
            decision => denied(decision, AdmissionReason::RateLimited, None),
        }
    }
    assert_eq!(allowed, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_attempts_share_one_limit() -> io::Result<()> {
    let controller = Arc::new(MemoryAdmissionController::new(config())?);
    race([controller.clone(), controller]).await
}

#[cfg(feature = "redis")]
#[tokio::test]
#[ignore = "requires LILTWIRE_TEST_REDIS pointing to a disposable Redis"]
async fn redis_shared_admin_and_atomic_limits() -> io::Result<()> {
    use liltwire_adapters::{admission::RedisAdmissionController, redis::RedisBackend};
    let url = std::env::var("LILTWIRE_TEST_REDIS").expect("set LILTWIRE_TEST_REDIS");
    let connect = async |namespace: &str| {
        let backend = RedisBackend::connect(&url, namespace).await?;
        RedisAdmissionController::new(backend, config())
    };
    let prefix = format!("admission-{}", uuid::Uuid::new_v4());
    exercise(&connect(&prefix).await?, &connect(&prefix).await?).await?;
    let prefix = format!("race-{}", uuid::Uuid::new_v4());
    race([
        Arc::new(connect(&prefix).await?),
        Arc::new(connect(&prefix).await?),
    ])
    .await
}
