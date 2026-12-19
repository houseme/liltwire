//! Payment protocols, order reconciliation and callback replay protection.
//!
//! Enable only the channels you use. Validate original HTTP bytes and look up
//! orders in trusted storage. Replay reservation and order fulfillment are
//! separate operations. Check the order ledger on retries and commit changes
//! to the ledger, entitlements and outbox in a single application transaction.

use crate::{ProviderError, ProviderName, ProviderResult};
pub use elura_core::replay_protection::{MemoryReplayProtectionStore, ReplayProtectionStore};
#[cfg(feature = "payment-alipay")]
pub use elura_providers::payment::{
    AlipayCheckoutOptions, AlipayClientMode, AlipayConfig, AlipayPayment,
};
#[cfg(feature = "payment-apple")]
mod apple;
#[cfg(feature = "payment-apple")]
pub use apple::ApplePayment;
#[cfg(feature = "payment-quicksdk")]
pub use elura_providers::payment::QuickSdkPayment;
#[cfg(feature = "payment-apple")]
pub use elura_providers::payment::{AppleConfig, AppleEnvironment};
pub use elura_providers::payment::{
    CheckoutRequest, CheckoutResult, ClientPayload, Money, NotificationRequest, Payment,
    PaymentCapabilities, PaymentEvent, PaymentLookup, PaymentNotificationVerifier, PaymentProvider,
    PaymentProviderFactory, PaymentProviderInfo, PaymentRegistry, PaymentStatus, Purchase,
    PurchaseRequest, Refund, RefundRequest,
};
#[cfg(feature = "payment-douyin")]
pub use elura_providers::payment::{DouyinConfig, DouyinPayment};
#[cfg(feature = "payment-wechat-mini")]
pub use elura_providers::payment::{
    WechatMiniCheckoutOptions, WechatMiniConfig, WechatMiniPayment,
};
#[cfg(feature = "payment-wechat-pay")]
pub use elura_providers::payment::{WechatPayConfig, WechatPayPayment};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(any(
    feature = "redis",
    feature = "postgres",
    feature = "mysql",
    feature = "fjall"
))]
mod replay;
#[cfg(any(
    feature = "redis",
    feature = "postgres",
    feature = "mysql",
    feature = "fjall"
))]
pub use replay::DatabaseReplayStore;

/// An order read from the application's own ledger after signature verification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpectedPayment {
    /// Channel originally selected by the merchant.
    pub provider: ProviderName,
    /// Unique, durable application order number.
    pub merchant_order_id: String,
    /// Transaction ID if already bound. This is distinct from a checkout token.
    pub provider_order_id: Option<String>,
    /// Total amount in minor units and currency.
    pub amount: Money,
    /// Quantity reported by the protocol. Use one for order-level notifications.
    pub quantity: u32,
    /// Product identifier for protocols reporting individual products.
    pub product_id: Option<String>,
}

/// Verify original callback bytes, match the signed event to a trusted order,
/// then reserve the event in the same namespace as [PaymentNotificationVerifier].
///
/// Select the channel from trusted routing configuration. The read-only lookup
/// must check any application-specific payer and environment constraints.
/// For Apple, use the verified transaction ID to find a prior purchase binding.
/// Apple notifications have no merchant order number.
///
/// All statuses are returned. Only a [PaymentStatus::Succeeded] event can be
/// evidence for fulfillment. A duplicate or ambiguous write requires ledger
/// reconciliation. Never grant an entitlement solely on replay-store success.
pub async fn verify_order_notification(
    registry: &PaymentRegistry,
    channel: &str,
    request: NotificationRequest,
    replay: &dyn ReplayProtectionStore,
    replay_ttl: Duration,
    lookup: impl AsyncFnOnce(&PaymentEvent) -> ProviderResult<ExpectedPayment>,
) -> ProviderResult<PaymentEvent> {
    if replay_ttl < Duration::from_secs(1) {
        return Err(ProviderError::Config(
            "replay TTL must be at least a second".into(),
        ));
    }
    request.validate()?;
    let provider = registry.provider(channel)?;
    if !provider.capabilities().notification {
        return Err(ProviderError::Unsupported);
    }
    let mut event = provider.verify_notification(request).await?;
    let apple = provider.name() == "apple";
    let valid_id = |id: &str| !id.trim().is_empty() && id.len() <= 512;
    if !valid_id(&event.event_id)
        || !valid_id(&event.provider_order_id)
        || !(valid_id(&event.merchant_order_id) || apple && event.merchant_order_id.is_empty())
        || event.product_id.as_deref().is_some_and(|id| !valid_id(id))
        || event.quantity == 0
        || event.amount.validate().is_err()
    {
        return Err(ProviderError::InvalidResponse(
            "invalid payment event".into(),
        ));
    }

    let order = lookup(&event).await?;
    if order.provider.as_str() != provider.name()
        || !valid_id(&order.merchant_order_id)
        || (!event.merchant_order_id.is_empty()
            && event.merchant_order_id != order.merchant_order_id)
        || order
            .provider_order_id
            .as_ref()
            .is_some_and(|id| *id != event.provider_order_id)
        || (apple && (order.provider_order_id.is_none() || order.product_id.is_none()))
        || event.product_id != order.product_id
        || event.quantity != order.quantity
        || event.amount != order.amount
    {
        return Err(ProviderError::Rejected(
            "payment does not match order".into(),
        ));
    }
    event.merchant_order_id = order.merchant_order_id;
    // The store uses whole seconds. Round up so the reservation lasts at least the requested TTL.
    let expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ProviderError::Unavailable)?
        .checked_add(replay_ttl)
        .and_then(|d| d.as_secs().checked_add(u64::from(d.subsec_nanos() != 0)))
        .ok_or_else(|| ProviderError::Config("replay TTL overflows".into()))?;
    let key = format!("payment:{}:{}", provider.name(), event.event_id);
    if !replay
        .reserve(&key, expiry)
        .await
        .map_err(|_| ProviderError::Unavailable)?
    {
        return Err(ProviderError::AlreadyProcessed);
    }
    Ok(event)
}
