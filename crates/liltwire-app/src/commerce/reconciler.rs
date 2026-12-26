//! Independent provider, delivery and ledger reconciliation loops.
use super::{
    Economy, Mailbox, OrderStatus, OutboxStore, PaymentCheck, PaymentRegistry, PaymentStatus,
    ProviderError, Settlement, Shop,
};
use crate::maintenance::{CancellationToken, Outcome, SweepPolicy, SweepReport};
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Identifies the independently paced task that completed a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentTask<'a> {
    /// Merchant-order queries for one trusted provider.
    Lookup(&'a str),
    /// Already verified orders awaiting a credit, receipt or outbox write.
    Delivery,
    /// Read-only comparison of active terminal orders and ledger receipts.
    Audit,
}

/// Run one reconciler per merchant journal. Reuse the same ledger, mailbox
/// and outbox as live callbacks. All channels share one delivery sweep.
pub struct PaymentReconciler<'a> {
    /// Merchant-scoped order journal.
    pub shop: &'a Shop,
    /// Server-configured provider instances.
    pub registry: &'a PaymentRegistry,
    /// Explicit allowlist for merchant-order total queries. Exclude channels
    /// that require signed SKU or environment evidence. Empty disables queries.
    /// Every active order on these channels is queried, including terminal
    /// orders until archival. Size the page and interval for provider quotas.
    pub order_total_channels: &'a [&'a str],
    /// Authoritative ledger for the journal.
    pub bank: &'a dyn Economy,
    /// Durable receipt mailbox.
    pub mail: &'a Mailbox,
    /// Durable delivery notification outbox.
    pub outbox: &'a dyn OutboxStore,
}

impl<'a> PaymentReconciler<'a> {
    pub(crate) fn validate(&self) -> io::Result<()> {
        let mut seen = BTreeSet::new();
        if self.order_total_channels.len() > 16 {
            return Err(ErrorKind::InvalidInput.into());
        }
        for &name in self.order_total_channels {
            let provider = self
                .registry
                .provider(name)
                .map_err(|_| ErrorKind::InvalidInput)?;
            if provider.name() != name || !provider.capabilities().query || !seen.insert(name) {
                return Err(ErrorKind::InvalidInput.into());
            }
        }

        Ok(())
    }

    /// Query missed callbacks, resume verified orders and audit active terminal
    /// records. No automatic cancellation, inventory release or reversal.
    /// The observer is synchronous and must not block. Investigate conflicts
    /// with the original order and receipt before any manual action.
    ///
    /// # Errors
    /// Rejects invalid budgets, unknown or duplicate channels, more than
    /// sixteen channels and unsupported queries. Per-order failures stay
    /// isolated and are retried after the cursor wraps.
    pub async fn run(
        &self,
        policy: SweepPolicy,
        stop: CancellationToken,
        report: impl Fn(PaymentTask<'a>, SweepReport) + Sync,
    ) -> io::Result<()> {
        self.validate()?;
        let mut queries = Vec::with_capacity(self.order_total_channels.len());
        for &channel in self.order_total_channels {
            let observe = &report;
            queries.push(policy.run(
                &stop,
                move |after, limit| self.shop.channel_orders(channel, after, limit, |_| true),
                move |id| self.check_payment(channel, id),
                move |page| observe(PaymentTask::Lookup(channel), page),
            ));
        }
        let lookups = futures_util::future::try_join_all(queries);
        let delivery = policy.run(
            &stop,
            |after, limit| self.shop.pending(after, limit),
            |id| self.deliver(id),
            |page| report(PaymentTask::Delivery, page),
        );
        let audit = policy.run(
            &stop,
            |after, limit| self.shop.terminal_orders(after, limit),
            |id| async move {
                match self.shop.settlement(id, self.bank).await? {
                    Settlement::Unpaid | Settlement::Confirmed(_) | Settlement::Withheld => {
                        Ok(Outcome::Complete)
                    }
                    _ => Err(ErrorKind::InvalidData.into()),
                }
            },
            |page| report(PaymentTask::Audit, page),
        );
        tokio::try_join!(lookups, delivery, audit)?;
        Ok(())
    }

    async fn check_payment(&self, channel: &str, id: u64) -> io::Result<Outcome> {
        let order = self.shop.order(id).await?;
        let result = match Shop::lookup(self.registry, channel, id, &order).await {
            Err(error) => Err(error),
            Ok(payment) if order.state == OrderStatus::Reserved => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(io::Error::other)?
                    .as_secs();
                self.shop.bind_total(channel, payment, now).await
            }
            Ok(payment) => {
                // A later refund or a charge after cancellation is evidence
                // for review, never permission to grant or claw back assets.
                let matches = if order.state == OrderStatus::Cancelled {
                    matches!(
                        payment.status,
                        PaymentStatus::Closed | PaymentStatus::Failed
                    )
                } else {
                    payment.status == PaymentStatus::Succeeded
                        && order.transaction.is_some()
                        && payment.provider_order_id == order.transaction
                        && payment.amount.as_ref() == Some(&order.total)
                        && payment.payer_id == order.purchase.payer
                };
                return if matches {
                    Ok(Outcome::Complete)
                } else {
                    Err(ErrorKind::InvalidData.into())
                };
            }
        };
        match result {
            Ok(PaymentCheck::Confirmed { .. }) => Ok(Outcome::Complete),
            Ok(PaymentCheck::Unconfirmed(PaymentStatus::Pending)) => Ok(Outcome::Deferred),
            Ok(PaymentCheck::Unconfirmed(_)) => Err(ErrorKind::InvalidData.into()),
            Err(ProviderError::RateLimited { retry_after }) => {
                Ok(Outcome::Throttled(retry_after.unwrap_or(Duration::ZERO)))
            }
            Err(ProviderError::Unavailable) => Err(ErrorKind::NotConnected.into()),
            Err(ProviderError::Unsupported) => Err(ErrorKind::Unsupported.into()),
            Err(_) => Err(ErrorKind::InvalidData.into()),
        }
    }

    async fn deliver(&self, id: u64) -> io::Result<Outcome> {
        match self.shop.settlement(id, self.bank).await? {
            Settlement::AwaitingCredit | Settlement::Delivering(_) => {
                self.shop
                    .fulfill(id, self.bank, self.mail, self.outbox)
                    .await?;
            }
            Settlement::Confirmed(_) => {}
            Settlement::Disputed | Settlement::Withheld => return Ok(Outcome::Deferred),
            _ => return Err(ErrorKind::InvalidData.into()),
        }
        Ok(Outcome::Complete)
    }
}
