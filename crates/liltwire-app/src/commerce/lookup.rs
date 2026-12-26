//! Merchant-initiated reconciliation for channels that attest the order total.
use super::{
    NotificationScope, OrderStatus, PaymentEvent, PaymentRegistry, PaymentStatus, ProviderError,
    ProviderName, ProviderResult, Shop,
};
use crate::providers::payment::{Payment, PaymentLookup};
use std::io::{self, ErrorKind};

/// Outcome of a provider lookup. A confirmed charge can still be on hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum PaymentCheck {
    /// The transaction was durably bound. Resume the normal fulfillment sweep.
    Confirmed {
        /// True only for the first successful binding, including racing callbacks.
        first: bool,
    },
    /// The provider did not report success. No local transition was requested.
    Unconfirmed(PaymentStatus),
}

impl Shop {
    /// List reservations for a trusted channel. Resume after the final ID and
    /// restart each sweep at zero. Filter and rate-limit per merchant account.
    ///
    /// # Errors
    /// Rejects invalid channel names, page sizes outside 1..=64 and unreadable state.
    pub async fn reserved_orders(
        &self,
        channel: &str,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<u64>> {
        self.channel_orders(channel, after, limit, |status| {
            status == OrderStatus::Reserved
        })
        .await
    }

    pub(super) async fn channel_orders(
        &self,
        channel: &str,
        after: u64,
        limit: usize,
        include: impl Fn(OrderStatus) -> bool,
    ) -> io::Result<Vec<u64>> {
        if !(1..=64).contains(&limit) || ProviderName::parse(channel).is_err() {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(self
            .journal()
            .await?
            .orders
            .into_iter()
            .filter(|(id, o)| *id > after && o.purchase.provider == channel && include(o.state))
            .map(|(id, _)| id)
            .take(limit)
            .collect())
    }

    /// Query by the exact merchant ID using a trusted, server-configured
    /// order-total channel. Never select this route for SKU-bound channels.
    /// No stock is released automatically. A success enters the same payment
    /// CAS as a callback, then [Self::recover_pending] can resume delivery.
    ///
    /// # Errors
    /// The generic provider lookup cannot prove an environment or SKU.
    /// Environment-bound purchases require a separate verified proof. A timeout
    /// or store failure requires reconciliation of the same order.
    pub async fn reconcile_order_total(
        &self,
        registry: &PaymentRegistry,
        channel: &str,
        id: u64,
        now: u64,
    ) -> ProviderResult<PaymentCheck> {
        let order = self.order(id).await.map_err(Self::payment_error)?;
        if order.state == OrderStatus::Cancelled || now == 0 || i64::try_from(now).is_err() {
            return Err(ProviderError::Rejected("invalid order lookup".into()));
        }
        let payment = Self::lookup(registry, channel, id, &order).await?;
        self.bind_total(channel, payment, now).await
    }

    pub(super) async fn lookup(
        registry: &PaymentRegistry,
        channel: &str,
        id: u64,
        order: &super::Order,
    ) -> ProviderResult<Payment> {
        if order.purchase.provider != channel || order.purchase.order != id {
            return Err(ProviderError::Rejected("invalid order lookup".into()));
        }
        if order.purchase.environment.is_some() {
            return Err(ProviderError::Unsupported);
        }
        let merchant = id.to_string();
        let payment = tokio::time::timeout(
            crate::DEADLINE,
            registry.query(channel, PaymentLookup::merchant(&merchant)),
        )
        .await
        .map_err(|_| ProviderError::Unavailable)??;
        if payment.merchant_order_id != merchant {
            return Err(ProviderError::InvalidResponse(
                "merchant order mismatch".into(),
            ));
        }
        Ok(payment)
    }

    pub(super) async fn bind_total(
        &self,
        channel: &str,
        payment: Payment,
        now: u64,
    ) -> ProviderResult<PaymentCheck> {
        if payment.status != PaymentStatus::Succeeded {
            return Ok(PaymentCheck::Unconfirmed(payment.status));
        }
        let (Some(transaction), Some(amount)) = (payment.provider_order_id, payment.amount) else {
            return Err(ProviderError::InvalidResponse("incomplete charge".into()));
        };
        // The lookup has no callback ID. Keep a deterministic, local receipt
        // while preserving the provider transaction as the replay binding.
        let proof = PaymentEvent {
            event_id: format!("lookup:v1:{}", blake3::hash(transaction.as_bytes())),
            merchant_order_id: payment.merchant_order_id,
            provider_order_id: transaction,
            original_provider_order_id: None,
            amount,
            quantity: 1,
            product_id: None,
            environment: None,
            payer_id: payment.payer_id,
            status: payment.status,
            occurred_at: payment.paid_at,
        };
        let first = self
            .accept(channel, &proof, now, NotificationScope::OrderTotal)
            .await
            .map_err(Self::payment_error)?;
        Ok(PaymentCheck::Confirmed { first })
    }
}
