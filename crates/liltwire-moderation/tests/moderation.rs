use liltwire_adapters::{
    Identity,
    admission::{AdmissionController, AdmissionDecision, AdmissionStage},
    messaging::MemoryBus,
    state::{AccountVersionStore, MemoryAccountVersionStore},
};
use liltwire_moderation::*;
use liltwire_profile::Store;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
fn identity() -> Identity {
    Identity {
        region_id: 1,
        realm_id: 2,
        user_id: 3,
        account_id: 4,
        generation: 1,
    }
}
fn ban() -> Penalty {
    Penalty {
        id: 1,
        subject: Subject::Account(4),
        kind: PenaltyKind::Ban,
        issued_at: 10,
        expires_at: None,
        reason_code: 7,
        issued_by: 8,
        incident: 15,
    }
}
#[tokio::test]
async fn admission_tiers_and_rollback() -> std::io::Result<()> {
    let t = Arc::new(AtomicU64::new(10));
    let time = t.clone();
    let store = Store::memory();
    let svc = ModerationService::with_clock(store.clone(), move || time.load(Ordering::Relaxed));
    let p = ban();
    let stage = AdmissionStage::Authenticated(identity());
    let first = svc.escalate(p, &[1, 10]).await?;
    assert_eq!(svc.escalate(p, &[1, 10]).await?, first);
    assert!(matches!(
        svc.check(stage).await?,
        AdmissionDecision::Deny { .. }
    ));
    t.store(11, Ordering::Relaxed);
    assert_eq!(svc.check(stage).await?, AdmissionDecision::Allow);
    t.store(8, Ordering::Relaxed);
    assert_eq!(svc.expired(&p.subject).await?.len(), 1);
    let p = Penalty {
        id: 2,
        issued_at: 11,
        ..p
    };
    assert_eq!(
        svc.escalate(p, &[1, 10]).await?.penalty.expires_at,
        Some(21)
    );
    assert!(svc.check_identity(identity()).await.is_err());
    ModerationService::with_clock(store, || 12)
        .lift_penalty(&p.subject, 2, 17)
        .await?;
    assert_eq!(svc.check(stage).await?, AdmissionDecision::Allow);
    assert_eq!(
        svc.lift_penalty(&p.subject, 2, 18).await?.lifted,
        Some((17, 12))
    );
    assert_eq!(svc.list_penalties(&p.subject).await?.len(), 2);
    Ok(())
}
#[tokio::test]
async fn scope_and_revocation() -> std::io::Result<()> {
    let svc = ModerationService::with_clock(Store::memory(), || 12);
    let p = Penalty {
        subject: Subject::Player(1, 2, 3),
        ..ban()
    };
    svc.apply_penalty(p).await?;
    svc.apply_penalty(p).await?;
    assert!(
        svc.apply_penalty(Penalty { issued_by: 2, ..p })
            .await
            .is_err()
    );
    svc.check_identity(Identity {
        realm_id: 3,
        ..identity()
    })
    .await?;
    assert!(svc.check_identity(identity()).await.is_err());
    svc.apply_penalty(Penalty {
        subject: Subject::Device([1; 32]),
        kind: PenaltyKind::DeviceLimit,
        ..p
    })
    .await?;
    assert!(svc.check_device([1; 32]).await.is_err());
    svc.check_device([2; 32]).await?;
    let versions = MemoryAccountVersionStore::new();
    for _ in 0..2 {
        svc.revoke(
            4,
            2,
            &versions,
            |account, generation| {
                assert_eq!((account, generation), (4, 2));
                Ok(1)
            },
            &MemoryBus::new(2)?,
            &[],
        )
        .await?;
    }
    assert_eq!(versions.minimum_generation(4).await?, 2);
    Ok(())
}

#[tokio::test]
async fn external_lift_is_visible_to_another_cached_reader() -> std::io::Result<()> {
    let store = Store::memory();
    let a = ModerationService::with_clock(store.clone(), || 20);
    let b = ModerationService::with_clock(store, || 20);
    let p = ban();
    a.apply_penalty(p).await?;
    assert!(b.check_identity(identity()).await.is_err());
    a.lift_penalty(&p.subject, p.id, 10).await?;
    b.check_identity(identity()).await?;
    let first = b.lift_penalty(&p.subject, p.id, 11).await?;
    assert_eq!(first.lifted, Some((10, 20)));
    assert_eq!(b.list_penalties(&p.subject).await?.len(), 1);
    Ok(())
}
