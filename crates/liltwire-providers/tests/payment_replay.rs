//! Check order matching and replay behavior with a deterministic test channel.
#![cfg(feature = "providers")]

use http::{HeaderMap, Method, Uri};
#[cfg(feature = "fjall")]
use liltwire_providers::{
    Database, PoolConfig, StoreError,
    payment::{DatabaseReplayStore, ReplayProtectionStore},
};
use liltwire_providers::{
    ProviderError, ProviderName, ProviderResult, async_trait,
    payment::{
        ExpectedPayment, MemoryReplayProtectionStore, Money, NotificationRequest,
        PaymentCapabilities, PaymentEvent, PaymentProvider, PaymentRegistry, PaymentStatus,
        verify_order_notification,
    },
};
#[cfg(feature = "fjall")]
use std::time::{SystemTime, UNIX_EPOCH};
use std::{sync::Arc, time::Duration};

struct TestChannel(&'static str);

#[async_trait]
impl PaymentProvider for TestChannel {
    fn name(&self) -> &str {
        self.0
    }

    fn capabilities(&self) -> PaymentCapabilities {
        PaymentCapabilities {
            notification: true,
            ..Default::default()
        }
    }

    async fn verify_notification(
        &self,
        request: NotificationRequest,
    ) -> ProviderResult<PaymentEvent> {
        if request.body == "invalid" {
            return Err(ProviderError::InvalidSignature);
        }
        Ok(PaymentEvent {
            event_id: "x".repeat(if request.body == "malformed" {
                513
            } else {
                512
            }),
            merchant_order_id: "order".into(),
            provider_order_id: "upstream".into(),
            original_provider_order_id: None,
            payer_id: None,
            product_id: None,
            quantity: 1,
            status: PaymentStatus::Succeeded,
            amount: Money::new("CNY", 1_900)?,
            environment: None,
            occurred_at: None,
        })
    }
}

fn callback(body: &'static str) -> NotificationRequest {
    NotificationRequest::new(
        Method::POST,
        Uri::from_static("/notify"),
        HeaderMap::new(),
        body,
    )
}

#[tokio::test]
async fn only_verified_matching_orders_reserve_events() -> ProviderResult<()> {
    let registry = PaymentRegistry::new();
    registry.register(TestChannel("local"))?;
    assert!(registry.register(TestChannel("local")).is_err());
    assert!(registry.register(TestChannel("MixedCase")).is_err());
    let replay = Arc::new(MemoryReplayProtectionStore::default());
    let ttl = Duration::from_secs(90);
    let mut oversized = callback("fixture");
    oversized.body = vec![0; 1024 * 1024 + 1].into();
    for request in [oversized, callback("invalid"), callback("malformed")] {
        assert!(
            verify_order_notification(
                &registry,
                "local",
                request,
                replay.as_ref(),
                ttl,
                async |_| panic!("never look up unverified data")
            )
            .await
            .is_err()
        );
    }
    let order = ExpectedPayment {
        provider: ProviderName::parse("local")?,
        merchant_order_id: "order".into(),
        provider_order_id: Some("upstream".into()),
        amount: Money::new("CNY", 1900)?,
        quantity: 1,
        product_id: None,
    };
    let verify = |expected: ExpectedPayment| {
        verify_order_notification(
            &registry,
            " LOCAL ",
            callback("fixture"),
            replay.as_ref(),
            ttl,
            async move |_| Ok(expected),
        )
    };
    for mismatched in [
        ExpectedPayment {
            provider: ProviderName::parse("wrong")?,
            ..order.clone()
        },
        ExpectedPayment {
            amount: Money::new("USD", 1900)?,
            ..order.clone()
        },
        ExpectedPayment {
            amount: Money::new("CNY", 1901)?,
            ..order.clone()
        },
        ExpectedPayment {
            merchant_order_id: "wrong".into(),
            ..order.clone()
        },
        ExpectedPayment {
            provider_order_id: Some("wrong".into()),
            ..order.clone()
        },
        ExpectedPayment {
            quantity: 2,
            ..order.clone()
        },
        ExpectedPayment {
            product_id: Some("wrong".into()),
            ..order.clone()
        },
    ] {
        assert!(matches!(
            verify(mismatched).await,
            Err(ProviderError::Rejected(_))
        ));
    }
    let event = verify(order).await?;
    assert_eq!(event.status, PaymentStatus::Succeeded);
    let traditional = registry.notification_verifier("local", replay, ttl)?;
    assert!(matches!(
        traditional.verify(callback("fixture")).await,
        Err(ProviderError::AlreadyProcessed)
    ));
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn one_callback_per_provider_even_after_reopen() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let registry = PaymentRegistry::new();
    registry.register(TestChannel("first"))?;
    registry.register(TestChannel("second"))?;
    let ttl = Duration::from_secs(300);
    {
        let db = Database::fjall(dir.path(), "payments", PoolConfig::default()).await?;
        let replay = Arc::new(DatabaseReplayStore::new(db));
        let first = registry.notification_verifier("first", replay.clone(), ttl)?;
        assert!(matches!(
            first.verify(callback("invalid")).await,
            Err(ProviderError::InvalidSignature)
        ));
        let (a, b) = tokio::join!(
            first.verify(callback("fixture")),
            first.verify(callback("fixture")),
        );
        assert!(matches!(
            (a, b),
            (Ok(_), Err(ProviderError::AlreadyProcessed))
                | (Err(ProviderError::AlreadyProcessed), Ok(_))
        ));
        registry
            .notification_verifier("second", replay, ttl)?
            .verify(callback("fixture"))
            .await?;
    }
    let db = Database::fjall(dir.path(), "payments", PoolConfig::default()).await?;
    let first =
        registry.notification_verifier("first", Arc::new(DatabaseReplayStore::new(db)), ttl)?;
    assert!(matches!(
        first.verify(callback("fixture")).await,
        Err(ProviderError::AlreadyProcessed)
    ));
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn replace_expired_only_once_and_reject_corrupt_records()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let db = Database::fjall(dir.path(), "payments", PoolConfig::default()).await?;
    let store = DatabaseReplayStore::new(db.clone());
    let expiry = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 300;
    let key = "payment:first:id";
    let row = format!(
        "payment-replay:v1:{}",
        blake3::hash(key.as_bytes()).to_hex()
    );
    assert!(!store.reserve(key, 0).await?);
    assert!(
        db.compare_exchange(&row, None, &1_u64.to_be_bytes())
            .await?
    );
    let (a, b) = tokio::join!(store.reserve(key, expiry), store.reserve(key, expiry));
    assert_ne!(a?, b?);
    assert!(!store.reserve(key, expiry + 100).await?);
    assert!(
        db.compare_exchange(&row, Some(&expiry.to_be_bytes()), b"bad")
            .await?
    );
    assert!(matches!(
        store.reserve(key, expiry).await,
        Err(StoreError::Unavailable)
    ));
    assert_eq!(db.get(&row).await?.unwrap(), b"bad");
    Ok(())
}

#[cfg(feature = "fjall")]
#[tokio::test]
async fn failed_reservation_is_unavailable_not_duplicate() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let config = PoolConfig {
        max_payload: 1,
        ..Default::default()
    };
    let db = Database::fjall(dir.path(), "payments", config).await?;
    let registry = PaymentRegistry::new();
    registry.register(TestChannel("first"))?;
    let first = registry.notification_verifier(
        "first",
        Arc::new(DatabaseReplayStore::new(db)),
        Duration::from_secs(300),
    )?;
    assert!(matches!(
        first.verify(callback("fixture")).await,
        Err(ProviderError::Unavailable)
    ));
    Ok(())
}
