#![cfg(feature = "otp")]

use liltwire_providers::{
    ProviderError, ProviderResult, StoreResult, async_trait,
    identity::{
        IdentityBindingStore, IdentityRegistry, IdentityService, PhoneCredential, PhoneProvider,
        Principal, VerifiedIdentity,
    },
    otp::{MemoryOtpStore, OtpConfig, OtpSender, OtpService, OtpVerifier},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::advance};

const PHONE: &str = "+12025550123";
const OTHER: &str = "+12025550124";

#[tokio::test(start_paused = true)]
#[ignore = "manual timing for a saturated in-memory store"]
async fn saturated_store_timing() -> ProviderResult<()> {
    let service = OtpService::with_memory(
        OtpConfig::default(),
        vec![7; 32],
        Arc::new(Sender::default()),
    )?;
    for n in 0..4096 {
        service.issue(&format!("+1202555{n:04}"), "login").await?;
    }
    for _ in 0..5 {
        let start = std::time::Instant::now();
        for _ in 0..10000 {
            assert!(matches!(
                service.issue("+12025559999", "login").await,
                Err(ProviderError::Unavailable)
            ));
        }
        eprintln!("10000 saturated issues: {:?}", start.elapsed());
    }
    Ok(())
}

#[derive(Default)]
struct Sender(Mutex<Vec<String>>);

impl Sender {
    fn code(&self) -> String {
        self.0.lock().unwrap().pop().unwrap()
    }
}

#[async_trait]
impl OtpSender for Sender {
    async fn send_code(&self, _: &str, code: &str, _: &str) -> ProviderResult<()> {
        assert!(code.bytes().all(|b| b.is_ascii_digit()));
        self.0.lock().unwrap().push(code.to_owned());
        Ok(())
    }
}

#[tokio::test]
async fn rejects_invalid_inputs_before_sending() -> ProviderResult<()> {
    let sender = Arc::new(Sender::default());
    let new = |config, n| OtpService::with_memory(config, vec![7; n], sender.clone());
    assert!(new(OtpConfig::default(), 31).is_err());
    for config in [
        OtpConfig {
            digits: 3,
            ..Default::default()
        },
        OtpConfig {
            digits: 11,
            ..Default::default()
        },
        OtpConfig {
            ttl: Duration::ZERO,
            ..Default::default()
        },
        OtpConfig {
            cooldown: Duration::ZERO,
            ..Default::default()
        },
        OtpConfig {
            max_attempts: 0,
            ..Default::default()
        },
    ] {
        assert!(new(config, 32).is_err());
    }
    let service = new(OtpConfig::default(), 32)?;
    for (phone, purpose) in [
        ("+01234567", "login"),
        ("12025550123", "login"),
        ("+1234567890123456", "login"),
        ("+1234abc", "login"),
        (PHONE, ""),
        (PHONE, "login\0"),
    ] {
        assert!(service.issue(phone, purpose).await.is_err());
    }
    assert!(sender.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_keeps_its_slot_until_consumed_after_cooldown() -> ProviderResult<()> {
    let config = OtpConfig {
        ttl: Duration::from_secs(10),
        cooldown: Duration::from_secs(3),
        ..Default::default()
    };
    let sender = Arc::new(Sender::default());
    let service = OtpService::new(
        config,
        vec![7; 32],
        sender.clone(),
        Arc::new(MemoryOtpStore::new(1)?),
    )?;
    service.issue(PHONE, "login").await?;
    advance(config.cooldown).await;
    let latest = service.issue(PHONE, "login").await?;
    advance(config.ttl - config.cooldown).await;
    // The old deadline has elapsed, but the replacement still has three seconds.
    assert!(matches!(
        service.issue(OTHER, "login").await,
        Err(ProviderError::Unavailable)
    ));
    service
        .verify(&latest.id, PHONE, &sender.code(), "login")
        .await?;
    service.issue(OTHER, "login").await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn bounded_store_retains_cooldown_after_expiry_and_consumption() -> ProviderResult<()> {
    let config = OtpConfig {
        digits: 10,
        ttl: Duration::from_secs(10),
        cooldown: Duration::from_secs(15),
        ..Default::default()
    };
    let sender = Arc::new(Sender::default());
    let service = OtpService::new(
        config,
        vec![7; 32],
        sender.clone(),
        Arc::new(MemoryOtpStore::new(1)?),
    )?;
    let first = service.issue(PHONE, "login").await?;
    let code = sender.code();
    assert_eq!(code.len(), 10);
    advance(config.ttl).await;
    assert!(
        service
            .verify(&first.id, PHONE, &code, "login")
            .await
            .is_err()
    );
    let limited = service.issue(PHONE, "login").await.unwrap_err();
    assert_eq!(limited.retry_after(), Some(Duration::from_secs(5)));
    assert!(matches!(
        service.issue(OTHER, "login").await,
        Err(ProviderError::Unavailable)
    ));
    advance(Duration::from_secs(5)).await;
    let second = service.issue(OTHER, "login").await?;
    service
        .verify(&second.id, OTHER, &sender.code(), "login")
        .await?;
    assert!(matches!(
        service.issue(OTHER, "login").await,
        Err(ProviderError::RateLimited { .. })
    ));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn replacement_rejects_stale_ids_and_limits_wrong_guesses() -> ProviderResult<()> {
    let sender = Arc::new(Sender::default());
    let config = OtpConfig {
        max_attempts: 2,
        ..Default::default()
    };
    let service = OtpService::with_memory(config, vec![7; 32], sender.clone())?;
    let old = service.issue(PHONE, "login").await?;
    advance(config.cooldown).await;
    let current = service.issue(PHONE, "login").await?;
    assert_ne!(old.id, current.id);
    let code = sender.code();
    assert_eq!(code.len(), config.digits);
    assert!(
        service
            .verify(&old.id, PHONE, &code, "login")
            .await
            .is_err()
    );
    assert!(
        service
            .verify(&current.id, OTHER, &code, "login")
            .await
            .is_err()
    );
    let wrong = if code == "000000" { "111111" } else { "000000" };
    for guess in [wrong, wrong, &code] {
        assert!(matches!(
            service.verify(&current.id, PHONE, guess, "login").await,
            Err(ProviderError::InvalidCredentials)
        ));
    }
    advance(config.cooldown).await;
    let next = service.issue(PHONE, "login").await?;
    let valid = sender.code();
    for id in ["", "not-hex", &old.id, &current.id] {
        assert!(service.verify(id, PHONE, &valid, "login").await.is_err());
    }
    service.verify(&next.id, PHONE, &valid, "login").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_store_consumes_only_once() -> ProviderResult<()> {
    let sender = Arc::new(Sender::default());
    let store = Arc::new(MemoryOtpStore::new(1)?);
    let new = || {
        OtpService::new(
            OtpConfig::default(),
            vec![7; 32],
            sender.clone(),
            store.clone(),
        )
    };
    let challenge = new()?.issue(PHONE, "login").await?;
    let code = sender.code();
    let rotated = OtpService::new(
        OtpConfig::default(),
        vec![8; 32],
        sender.clone(),
        store.clone(),
    )?;
    assert!(matches!(
        rotated.verify(&challenge.id, PHONE, &code, "login").await,
        Err(ProviderError::InvalidCredentials)
    ));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let verify = || {
        let service = new().unwrap();
        let (id, code, barrier) = (challenge.id.clone(), code.clone(), barrier.clone());
        tokio::spawn(async move {
            barrier.wait().await;
            service.verify(&id, PHONE, &code, "login").await
        })
    };
    let (a, b) = tokio::try_join!(verify(), verify()).unwrap();
    assert!(matches!(
        (a, b),
        (Ok(()), Err(ProviderError::InvalidCredentials))
            | (Err(ProviderError::InvalidCredentials), Ok(()))
    ));
    Ok(())
}

#[derive(Default)]
struct SlowSender {
    succeed: bool,
    started: Notify,
    release: Notify,
    sender: Sender,
}

#[async_trait]
impl OtpSender for SlowSender {
    async fn send_code(&self, phone: &str, code: &str, purpose: &str) -> ProviderResult<()> {
        self.sender.send_code(phone, code, purpose).await?;
        if self.sender.0.lock().unwrap().len() == 1 {
            self.started.notify_one();
            self.release.notified().await;
            if !self.succeed {
                return Err(ProviderError::Unavailable);
            }
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn delayed_delivery_cannot_return_or_cancel_a_replaced_challenge() -> ProviderResult<()> {
    for succeed in [false, true] {
        let sender = Arc::new(SlowSender {
            succeed,
            ..Default::default()
        });
        let config = OtpConfig::default();
        let service = OtpService::with_memory(config, vec![7; 32], sender.clone())?;
        let first = service.clone();
        let pending = tokio::spawn(async move { first.issue(PHONE, "login").await });
        sender.started.notified().await;
        advance(config.cooldown).await;
        let current = service.issue(PHONE, "login").await?;
        sender.release.notify_one();
        assert!(matches!(
            pending.await.unwrap(),
            Err(ProviderError::Unavailable)
        ));
        service
            .verify(&current.id, PHONE, &sender.sender.code(), "login")
            .await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn slow_confirmation_preserves_the_only_attempt() -> ProviderResult<()> {
    let sender = Arc::new(SlowSender {
        succeed: true,
        ..Default::default()
    });
    let config = OtpConfig {
        max_attempts: 1,
        ..Default::default()
    };
    let service = OtpService::with_memory(config, vec![7; 32], sender.clone())?;
    let first = service.clone();
    let pending = tokio::spawn(async move { first.issue(PHONE, "login").await });
    sender.started.notified().await;
    advance(config.cooldown).await;
    sender.release.notify_one();
    let current = pending.await.unwrap()?;
    assert_eq!(current.expires_in, config.ttl - config.cooldown);
    service
        .verify(&current.id, PHONE, &sender.sender.code(), "login")
        .await
}

#[tokio::test(start_paused = true)]
async fn stalled_delivery_stops_at_challenge_expiry() -> ProviderResult<()> {
    let sender = Arc::new(SlowSender::default());
    let config = OtpConfig::default();
    let service = OtpService::with_memory(config, vec![7; 32], sender)?;
    let result = tokio::time::timeout(
        config.ttl + Duration::from_secs(1),
        service.issue(PHONE, "login"),
    )
    .await;
    assert!(matches!(result, Ok(Err(ProviderError::Unavailable))));
    Ok(())
}

const ACCOUNT: Principal = Principal {
    account_id: 1,
    generation: 2,
};
struct Accounts;

#[async_trait]
impl IdentityBindingStore for Accounts {
    async fn find_account(&self, identity: &VerifiedIdentity) -> StoreResult<Option<Principal>> {
        assert_eq!(identity.subject, PHONE);
        Ok(Some(ACCOUNT))
    }

    async fn create_account(&self, _: VerifiedIdentity) -> StoreResult<Principal> {
        unreachable!()
    }

    async fn link(&self, account: Principal, identity: VerifiedIdentity) -> StoreResult<()> {
        assert_eq!(account, ACCOUNT);
        assert_eq!(identity.subject, PHONE);
        Ok(())
    }
}

#[tokio::test]
async fn phone_provider_distinguishes_login_from_link() -> ProviderResult<()> {
    let sender = Arc::new(Sender::default());
    let otp = OtpService::with_memory(OtpConfig::default(), vec![7; 32], sender.clone())?;
    let registry = Arc::new(IdentityRegistry::new());
    registry.register(PhoneProvider::new(otp.clone()))?;
    let accounts = IdentityService::new(registry, Arc::new(Accounts));
    let login = PhoneCredential::new(PHONE, otp.issue(PHONE, "login").await?.id, sender.code());
    let bind = PhoneCredential::new(
        PHONE,
        otp.issue(PHONE, "bind_phone").await?.id,
        sender.code(),
    );
    assert!(accounts.link(ACCOUNT, "phone", &login).await.is_err());
    assert!(accounts.login("phone", &bind).await.is_err());
    assert_eq!(accounts.login("phone", login).await?, ACCOUNT);
    accounts.link(ACCOUNT, "phone", bind).await
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn database_coordinates_issuance_guesses_and_redemption_across_reopens()
-> Result<(), Box<dyn std::error::Error>> {
    use liltwire_providers::{Database, otp::DatabaseOtpStore};

    let dir = tempfile::tempdir()?;
    let sender = Arc::new(Sender::default());
    let service = |db| {
        OtpService::new(
            OtpConfig {
                max_attempts: 2,
                ..Default::default()
            },
            vec![7; 32],
            sender.clone(),
            Arc::new(DatabaseOtpStore::new(db)),
        )
    };
    let open = async || Database::fjall(dir.path(), "auth", Default::default()).await;
    let (id, exhausted) = {
        let db = open().await?;
        let (a, b) = (service(db.clone())?, service(db)?);
        let (left, right) = tokio::join!(a.issue(PHONE, "login"), b.issue(PHONE, "login"));
        let ((Ok(issued), Err(ProviderError::RateLimited { .. }))
        | (Err(ProviderError::RateLimited { .. }), Ok(issued))) = (left, right)
        else {
            panic!("exactly one delivery should be accepted");
        };
        assert_eq!(sender.0.lock().unwrap().len(), 1);
        let exhausted = a.issue(OTHER, "login").await?;
        let code = sender.code();
        let wrong = if code == "000000" { "111111" } else { "000000" };
        let (one, two) = tokio::join!(
            a.verify(&exhausted.id, OTHER, wrong, "login"),
            b.verify(&exhausted.id, OTHER, wrong, "login")
        );
        for result in [one, two] {
            assert!(matches!(result, Err(ProviderError::InvalidCredentials)));
        }
        (issued.id, (exhausted.id, code))
    };
    let code = sender.code();
    {
        let db = open().await?;
        let (a, b) = (service(db.clone())?, service(db)?);
        assert!(matches!(
            a.verify(&exhausted.0, OTHER, &exhausted.1, "login").await,
            Err(ProviderError::InvalidCredentials)
        ));
        let (one, two) = tokio::join!(
            a.verify(&id, PHONE, &code, "login"),
            b.verify(&id, PHONE, &code, "login")
        );
        assert!(matches!(
            (one, two),
            (Ok(()), Err(ProviderError::InvalidCredentials))
                | (Err(ProviderError::InvalidCredentials), Ok(()))
        ));
    }
    let reopened = service(open().await?)?;
    assert!(matches!(
        reopened.verify(&id, PHONE, &code, "login").await,
        Err(ProviderError::InvalidCredentials)
    ));
    assert!(matches!(
        reopened.issue(PHONE, "login").await,
        Err(ProviderError::RateLimited { .. })
    ));
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn no_delivery_when_storage_rejects_the_record() -> Result<(), Box<dyn std::error::Error>> {
    use liltwire_providers::{Database, PoolConfig, otp::DatabaseOtpStore};
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(
        dir.path(),
        "auth",
        PoolConfig {
            max_payload: 1,
            ..Default::default()
        },
    )
    .await?;
    let sender = Arc::new(Sender::default());
    let otp = OtpService::new(
        OtpConfig::default(),
        vec![7; 32],
        sender.clone(),
        Arc::new(DatabaseOtpStore::new(db)),
    )?;
    assert!(matches!(
        otp.issue(PHONE, "login").await,
        Err(ProviderError::Unavailable)
    ));
    assert!(sender.0.lock().unwrap().is_empty());
    Ok(())
}

#[cfg(any(feature = "redis", feature = "postgres", feature = "mysql"))]
mod shared {
    use super::*;
    use liltwire_providers::{
        Database, PoolConfig,
        otp::DatabaseOtpStore,
        payment::{DatabaseReplayStore, ReplayProtectionStore},
    };
    use std::{
        io,
        time::{SystemTime, UNIX_EPOCH},
    };

    async fn check(
        connect: impl AsyncFn(&str, &str, PoolConfig) -> io::Result<Database>,
        env: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let url = std::env::var(env)?;
        let namespace = format!("provider_test_{}", jiff::Timestamp::now().as_nanosecond());
        let a = connect(&url, &namespace, PoolConfig::default()).await?;
        let b = connect(&url, &namespace, PoolConfig::default()).await?;
        let sender = Arc::new(Sender::default());
        let service = |db| {
            OtpService::new(
                OtpConfig::default(),
                vec![7; 32],
                sender.clone(),
                Arc::new(DatabaseOtpStore::new(db)),
            )
        };
        let (first, second) = (service(a.clone())?, service(b.clone())?);
        let id = first.issue(PHONE, "login").await?.id;
        let code = sender.code();
        assert!(matches!(
            second.issue(PHONE, "login").await,
            Err(ProviderError::RateLimited { .. })
        ));
        let (one, two) = tokio::join!(
            first.verify(&id, PHONE, &code, "login"),
            second.verify(&id, PHONE, &code, "login")
        );
        assert!(matches!(
            (one, two),
            (Ok(()), Err(ProviderError::InvalidCredentials))
                | (Err(ProviderError::InvalidCredentials), Ok(()))
        ));
        let (left, right) = (DatabaseReplayStore::new(a), DatabaseReplayStore::new(b));
        let expiry = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 60;
        let (one, two) = tokio::join!(
            left.reserve("payment:local:42", expiry),
            right.reserve("payment:local:42", expiry)
        );
        assert_ne!(one?, two?);
        Ok(())
    }

    macro_rules! live {
        ($backend:ident, $env:literal) => {
            #[tokio::test]
            #[ignore = "requires an explicitly configured disposable database"]
            async fn $backend() -> Result<(), Box<dyn std::error::Error>> {
                check(Database::$backend, $env).await
            }
        };
    }

    #[cfg(feature = "redis")]
    live!(redis, "LILTWIRE_TEST_REDIS");
    #[cfg(feature = "postgres")]
    live!(postgres, "LILTWIRE_TEST_POSTGRES");
    #[cfg(feature = "mysql")]
    live!(mysql, "LILTWIRE_TEST_MYSQL");
}
