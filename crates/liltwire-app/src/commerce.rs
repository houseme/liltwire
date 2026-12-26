//! Bounded merchant journal for trusted hosts. Reserve inventory before checkout,
//! verify callbacks with the provider, then reconcile paid orders by stable ID.
//! Use one dedicated namespace per merchant and retain all idempotency records.
//!
//! The journal selects the winner between a dispute hold and the first credit
//! attempt. A delivery claim survives cancellation. The ledger, mailbox and
//! outbox each commit independently, so recovery reuses their stable keys.
//! Stop legacy workers before deploying writers that persist new order states.
mod archive;
mod dispute;
mod lookup;
mod reconciler;
#[cfg(feature = "statements")]
pub mod statement;
pub use archive::{ArchiveRecord, ShopStats};
pub use dispute::{DisputeDecision, DisputeHold, DisputeOutcome};
pub use lookup::PaymentCheck;
pub use reconciler::{PaymentReconciler, PaymentTask};
#[cfg(feature = "ops")]
mod reversal;
#[cfg(feature = "ops")]
pub use reversal::{ReversalCase, ReversalKind, ReversalNotice, ReversalReview, ReversalState};

use crate::{
    adapters::outbox::OutboxStore,
    economy::{Action, AssetKind, Economy, PurchaseCredit, Request, TransferState},
    eventbus::{Event, EventEnvelope, Uuid},
    mailbox::{Mail, Mailbox},
    profile::{Player, Store},
    providers::{
        ProviderError, ProviderName, ProviderResult,
        payment::{
            ExpectedPayment, Money, NotificationRequest, PaymentEvent, PaymentRegistry,
            PaymentStatus,
        },
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind::*},
};
const KEY: &str = "shop:v1";

/// Fields signed by the configured provider. Select this on the trusted
/// callback route, never from user input or by inspecting a missing field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotificationScope {
    /// The signed SKU and item count must both match the reservation.
    Product,
    /// The provider signs the entire merchant order, with no SKU and a
    /// quantity of one. Credit the frozen units only after matching the total.
    OrderTotal,
}

/// Trusted catalog revision. Editing a product does not reprice existing orders.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Product {
    /// Stable positive product ID.
    pub sku: u64,
    /// Monotonic catalog revision.
    pub revision: u64,
    /// Provider price per unit.
    pub price: Money,
    /// In-game currency to deliver.
    pub currency: u32,
    /// In-game units per item.
    pub units: u64,
}

/// Immutable checkout. Derive the player, provider and payer binding server-side.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Purchase {
    /// Unique positive merchant order, below 2^63.
    pub order: u64,
    /// Verified recipient.
    pub player: Player,
    /// Catalog selection.
    pub sku: u64,
    /// Expected price revision.
    pub revision: u64,
    /// Positive item count.
    pub quantity: u32,
    /// Verified channel name.
    pub provider: String,
    /// Exact expected payer identifier, if the channel reports one.
    pub payer: Option<String>,
    /// Exact expected payment environment.
    pub environment: Option<String>,
}

/// Durable progress of a single order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderStatus {
    /// Inventory held, no successful payment yet.
    Reserved,
    /// Cancelled after authoritative confirmation that the charge cannot settle.
    Cancelled,
    /// Payment bound to a unique channel transaction.
    Paid,
    /// Ledger operation recorded, receipt mail or publication still pending.
    Credited(u64),
    /// Ledger, mail and queue have all acknowledged the order.
    Fulfilled(u64),
    /// The right to attempt the ledger credit was durably claimed.
    Delivering,
    /// A verified staff hold won the race against delivery.
    Disputed(DisputeHold),
    /// A second operator authorized delivery. Preserve the audit before credit.
    Cleared(DisputeDecision),
    /// Delivery was definitively denied before credit. Stock stays reserved.
    Withheld(DisputeDecision),
}

impl OrderStatus {
    fn pending(self) -> bool {
        matches!(
            self,
            Self::Paid | Self::Delivering | Self::Cleared(_) | Self::Credited(_)
        )
    }
}

/// Comparison of a merchant order and the original in-game credit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    /// No payment or ledger posting.
    Unpaid,
    /// Verified payment without a corresponding ledger entry yet.
    AwaitingCredit,
    /// An exact credit exists, but the merchant has not confirmed all effects.
    Delivering(u64),
    /// The fulfilled order names the same immutable ledger operation.
    Confirmed(u64),
    /// The original ledger plan recorded a business rejection.
    Rejected(u64, TransferState),
    /// Uncredited order awaiting dispute review.
    Disputed,
    /// Final decision to withhold delivery, with no credit posted.
    Withheld,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Order {
    purchase: Purchase,
    total: Money,
    currency: u32,
    units: u64,
    transaction: Option<String>,
    notice: Option<String>,
    paid_at: u64,
    event: Uuid,
    state: OrderStatus,
}
impl Order {
    fn credit(&self) -> io::Result<PurchaseCredit> {
        Ok(PurchaseCredit {
            order: self.purchase.order,
            player: self.purchase.player,
            currency: self.currency,
            units: self.units,
            provider: self.purchase.provider.clone(),
            transaction: self.transaction.clone().ok_or(InvalidData)?,
            notification: self.notice.clone().ok_or(InvalidData)?,
        })
    }
}
#[derive(Default, Serialize, Deserialize)]
struct Journal {
    products: BTreeMap<u64, (Product, u64)>,
    orders: BTreeMap<u64, Order>,
    #[serde(skip)]
    archived: u64,
}

/// Receipt published to a dedicated outbox, with one stream per order.
#[derive(Serialize, Deserialize, Debug)]
pub struct Delivered {
    /// Original merchant order.
    pub order: u64,
    /// Original ledger receipt.
    pub operation: u64,
}
impl Event for Delivered {
    const TOPIC: &'static str = "shop.delivered";
    const VERSION: u32 = 1;
}

/// CAS-backed single merchant. Keep Bank, Mailbox and Outbox namespaces stable.
#[derive(Clone)]
pub struct Shop(Store);

impl Shop {
    /// Open the shared merchant state, including its outstanding work index.
    pub fn new(store: Store) -> Self {
        Self(store)
    }

    /// Set the available quantity for a new catalog revision, excluding all
    /// already held units. An identical revision retry never replenishes stock.
    ///
    /// # Errors
    ///
    /// Rejects invalid prices or quantities, stock overflow, a conflicting or older revision, a
    /// full catalog, or a failed journal update.
    pub async fn publish(&self, product: Product, available: u64) -> io::Result<bool> {
        if product.sku == 0
            || product.revision == 0
            || product.units == 0
            || product.currency == 0
            || product.price.validate().is_err()
        {
            return Err(InvalidInput.into());
        }
        let product = &product;
        self.update(|mut journal| async move {
            if let Some((old, _)) = journal.products.get(&product.sku) {
                if old == product {
                    return Ok((journal, false));
                }
                if old.revision >= product.revision {
                    return Err(AlreadyExists.into());
                }
            } else if journal.products.len() >= 256 {
                return Err(StorageFull.into());
            }
            let held: u64 = journal
                .orders
                .values()
                .filter(|o| o.purchase.sku == product.sku && o.state == OrderStatus::Reserved)
                .map(|o| u64::from(o.purchase.quantity))
                .sum();
            available.checked_add(held).ok_or(InvalidInput)?;
            journal
                .products
                .insert(product.sku, (product.clone(), available));
            Ok((journal, true))
        })
        .await
    }

    /// Remaining units excluding reservations.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an unknown SKU and propagates journal read failures.
    pub async fn stock(&self, sku: u64) -> io::Result<u64> {
        self.journal()
            .await?
            .products
            .get(&sku)
            .map(|v| v.1)
            .ok_or(NotFound.into())
    }

    /// Atomically hold stock and pin the price and credit amount.
    ///
    /// # Errors
    ///
    /// Rejects malformed identities, reused order IDs with different terms, stale catalog
    /// revisions and arithmetic overflow. `WouldBlock` can mean stock exhaustion or write
    /// contention. Reconcile before retrying with the same order ID.
    pub async fn reserve(&self, p: Purchase) -> io::Result<bool> {
        if p.order == 0
            || p.order >= 1 << 63
            || p.quantity == 0
            || matches!(p.player, (0, _, _) | (_, 0, _) | (_, _, 0))
            || p.provider.len() > 64
            || ProviderName::parse(&p.provider).is_err()
            || [&p.payer, &p.environment]
                .into_iter()
                .flatten()
                .any(|s| s.is_empty() || s.len() > 256)
        {
            return Err(InvalidInput.into());
        }
        let event = Uuid::new_v4();
        let p = &p;
        self.update(|mut j| async move {
            if let Some(old) = j.orders.get(&p.order) {
                return if &old.purchase == p {
                    Ok((j, false))
                } else {
                    Err(AlreadyExists.into())
                };
            }
            if j.archived > 0
                && let Some(old) = self.archived(p.order).await?
            {
                return if &old.order.purchase == p {
                    Ok((j, false))
                } else {
                    Err(AlreadyExists.into())
                };
            }
            if j.orders.len() >= archive::CAPACITY {
                return Err(StorageFull.into());
            }
            let (sku, stock) = j.products.get_mut(&p.sku).ok_or(NotFound)?;
            if sku.revision != p.revision {
                return Err(AlreadyExists.into());
            }
            *stock = stock.checked_sub(p.quantity.into()).ok_or(WouldBlock)?;
            let mut total = sku.price.clone();
            total.minor_units = total
                .minor_units
                .checked_mul(p.quantity.into())
                .ok_or(InvalidInput)?;
            let units = sku
                .units
                .checked_mul(p.quantity.into())
                .ok_or(InvalidInput)?;
            j.orders.insert(
                p.order,
                Order {
                    purchase: p.clone(),
                    total,
                    currency: sku.currency,
                    units,
                    event,
                    transaction: None,
                    notice: None,
                    paid_at: 0,
                    state: OrderStatus::Reserved,
                },
            );
            Ok((j, true))
        })
        .await
    }

    /// Release inventory only after the provider has permanently closed the checkout.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an unknown order and `AlreadyExists` if payment or delivery has
    /// advanced. Broken stock accounting returns `InvalidData`.
    pub async fn cancel_unpaid(&self, id: u64) -> io::Result<bool> {
        self.update(|mut j| async move {
            let Some(order) = j.orders.get_mut(&id) else {
                let old = self.archived(id).await?.ok_or(NotFound)?;
                return if old.order.state == OrderStatus::Cancelled {
                    Ok((j, false))
                } else {
                    Err(AlreadyExists.into())
                };
            };
            match order.state {
                OrderStatus::Cancelled => return Ok((j, false)),
                OrderStatus::Reserved => {}
                _ => return Err(AlreadyExists.into()),
            }
            let p = &order.purchase;
            let (_, stock) = j.products.get_mut(&p.sku).ok_or(InvalidData)?;
            *stock = stock.checked_add(p.quantity.into()).ok_or(InvalidData)?;
            order.state = OrderStatus::Cancelled;
            Ok((j, true))
        })
        .await
    }

    async fn order(&self, id: u64) -> io::Result<Order> {
        if let Some(order) = self.journal().await?.orders.remove(&id) {
            return Ok(order);
        }
        Ok(self.archived(id).await?.ok_or(NotFound)?.order)
    }

    /// Immutable expectation for the trusted notification verifier.
    ///
    /// # Errors
    ///
    /// Fails if the active or archived order cannot be read or its provider name is invalid.
    pub async fn expected(&self, id: u64) -> io::Result<ExpectedPayment> {
        let o = self.order(id).await?;
        Ok(ExpectedPayment {
            provider: ProviderName::parse(&o.purchase.provider).map_err(|_| InvalidData)?,
            merchant_order_id: id.to_string(),
            provider_order_id: o.transaction,
            amount: o.total,
            quantity: o.purchase.quantity,
            product_id: Some(o.purchase.sku.to_string()),
        })
    }

    /// Authenticate original callback bytes with the configured channel and
    /// durably bind a successful charge to its existing merchant order.
    /// Returns the order ID and whether this was the first acceptance. The
    /// payment state and permanent replay binding are one CAS. A retry after
    /// a lost response must still resume fulfillment. Callbacks without a
    /// signed merchant order require a separate trusted purchase binding.
    ///
    /// # Errors
    ///
    /// Propagates verification failures. A mismatched charge is rejected. On provider or store
    /// unavailability, check the original order before replaying the notification.
    pub async fn accept_notification(
        &self,
        registry: &PaymentRegistry,
        channel: &str,
        scope: NotificationScope,
        request: NotificationRequest,
        now: u64,
    ) -> ProviderResult<(u64, bool)> {
        request.validate()?;
        let provider = registry.provider(channel)?;
        if !provider.capabilities().notification {
            return Err(ProviderError::Unsupported);
        }
        let event = provider.verify_notification(request).await?;
        let id = event
            .merchant_order_id
            .parse::<u64>()
            .map_err(|_| ProviderError::Rejected("missing merchant order".into()))?;
        let first = self
            .accept(provider.name(), &event, now, scope)
            .await
            .map_err(Self::payment_error)?;
        Ok((id, first))
    }

    fn payment_error(error: io::Error) -> ProviderError {
        match error.kind() {
            PermissionDenied | AlreadyExists | NotFound | InvalidInput => {
                ProviderError::Rejected("charge does not match the order".into())
            }
            _ => ProviderError::Unavailable,
        }
    }

    /// Bind an already authenticated, successful transaction. Never deserialize
    /// a client body directly into this call. Use an independently verified
    /// provider lookup to reconcile lost callbacks or replay-store reservations.
    ///
    /// # Errors
    ///
    /// Rejects invalid events, conflicting transaction bindings and mismatched payment details.
    /// Storage failures may leave the outcome unknown.
    pub async fn accept_verified(
        &self,
        provider: &str,
        event: &PaymentEvent,
        now: u64,
    ) -> io::Result<bool> {
        self.accept(provider, event, now, NotificationScope::Product)
            .await
    }

    async fn accept(
        &self,
        provider: &str,
        event: &PaymentEvent,
        now: u64,
        scope: NotificationScope,
    ) -> io::Result<bool> {
        let id = event
            .merchant_order_id
            .parse::<u64>()
            .map_err(|_| InvalidInput)?;
        if event.status != PaymentStatus::Succeeded
            || event.merchant_order_id != id.to_string()
            || now == 0
            || i64::try_from(now).is_err()
            || [&event.event_id, &event.provider_order_id]
                .iter()
                .any(|s| s.trim().is_empty() || s.len() > 512)
        {
            return Err(InvalidInput.into());
        }
        self.update(|mut j| async move {
            if j.orders.iter().any(|(&other, o)| {
                other != id
                    && o.purchase.provider == provider
                    && (o.transaction.as_ref() == Some(&event.provider_order_id)
                        || o.notice.as_ref() == Some(&event.event_id))
            }) {
                return Err(AlreadyExists.into());
            }
            let archived;
            let o = if let Some(active) = j.orders.get(&id) {
                active
            } else {
                archived = self.archived(id).await?.ok_or(NotFound)?.order;
                &archived
            };
            let p = &o.purchase;
            let matches_items = match scope {
                NotificationScope::Product => {
                    p.quantity == event.quantity
                        && event.product_id.as_deref() == Some(p.sku.to_string().as_str())
                }
                NotificationScope::OrderTotal => event.quantity == 1 && event.product_id.is_none(),
            };
            if p.provider != provider
                || o.total != event.amount
                || !matches_items
                || p.environment != event.environment
                || p.payer != event.payer_id
                || o.state == OrderStatus::Cancelled
            {
                return Err(PermissionDenied.into());
            }
            if j.archived > 0 {
                self.check_retired_charge(id, provider, &event.provider_order_id, &event.event_id)
                    .await?;
            }
            if let Some(tx) = &o.transaction {
                return if tx == &event.provider_order_id {
                    Ok((j, false))
                } else {
                    Err(AlreadyExists.into())
                };
            }
            let o = j.orders.get_mut(&id).ok_or(InvalidData)?;
            if o.state != OrderStatus::Reserved {
                return Err(InvalidData.into());
            }
            o.transaction = Some(event.provider_order_id.clone());
            o.notice = Some(event.event_id.clone());
            o.paid_at = now;
            o.state = OrderStatus::Paid;
            Ok((j, true))
        })
        .await
    }

    /// Read the current durable state and original operation number.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` if neither the active journal nor the immutable archive contains this
    /// order. A corrupt archive fails validation.
    pub async fn status(&self, id: u64) -> io::Result<OrderStatus> {
        Ok(self.order(id).await?.state)
    }

    /// Compare a live or archived order against its original ledger request.
    /// No new payment, posting, receipt mail or event is initiated. An
    /// inconsistent or missing confirmed receipt requires investigation.
    ///
    /// # Errors
    ///
    /// Propagates lookup failures and rejects a receipt inconsistent with the merchant journal.
    /// Never infer a missing credit from a failed lookup.
    pub async fn settlement(&self, id: u64, bank: &dyn Economy) -> io::Result<Settlement> {
        let order = self.order(id).await?;
        Self::check_credit(&order, bank).await
    }

    async fn check_credit(order: &Order, bank: &dyn Economy) -> io::Result<Settlement> {
        let id = order.purchase.order;
        let posted = if matches!(order.state, OrderStatus::Reserved | OrderStatus::Cancelled) {
            let credit = Request {
                player: order.purchase.player,
                asset: AssetKind::Currency(order.currency),
                action: Action::Credit,
                amount: order.units,
                request_id: format!("shop:{id}"),
                reason: "purchase".into(),
            };
            bank.lookup_request(&credit).await?
        } else {
            bank.lookup_purchase(&order.credit()?).await?
        };
        let state = match order.state {
            OrderStatus::Delivering | OrderStatus::Cleared(_) => OrderStatus::Paid,
            other => other,
        };
        match (state, posted) {
            (OrderStatus::Disputed(_), None) => Ok(Settlement::Disputed),
            (OrderStatus::Withheld(_), None) => Ok(Settlement::Withheld),
            (OrderStatus::Reserved | OrderStatus::Cancelled, None) => Ok(Settlement::Unpaid),
            (OrderStatus::Paid, None) => Ok(Settlement::AwaitingCredit),
            (OrderStatus::Paid, Some((op, TransferState::Committed))) => {
                Ok(Settlement::Delivering(op))
            }
            (OrderStatus::Paid, Some((_, TransferState::Reserved))) => Err(WouldBlock.into()),
            (OrderStatus::Paid, Some((op, state))) => Ok(Settlement::Rejected(op, state)),
            (OrderStatus::Credited(saved), Some((op, TransferState::Committed))) if saved == op => {
                Ok(Settlement::Delivering(op))
            }
            (OrderStatus::Fulfilled(saved), Some((op, TransferState::Committed)))
                if saved == op =>
            {
                Ok(Settlement::Confirmed(op))
            }
            _ => Err(InvalidData.into()),
        }
    }

    /// Scan outstanding effects after an exclusive order ID cursor. Repeat
    /// from zero on the next sweep to pick up late notifications.
    ///
    /// # Errors
    ///
    /// Requires a page size in 1..=64 and a readable journal. Held orders are listed separately
    /// by [`Self::disputed_orders`].
    pub async fn pending(&self, after: u64, limit: usize) -> io::Result<Vec<u64>> {
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .journal()
            .await?
            .orders
            .into_iter()
            .filter(|(id, o)| *id > after && o.state.pending())
            .map(|(id, _)| id)
            .take(limit)
            .collect())
    }

    /// Reconcile one bounded page in order. Keep individual failures available
    /// for retry while allowing later orders to make progress. Use the final
    /// order ID as the next cursor and restart each sweep at zero.
    ///
    /// # Errors
    ///
    /// The outer error reports a failed page lookup. Inspect each inner result independently. A
    /// failed order may already have reached the ledger or mailbox.
    pub async fn recover_pending(
        &self,
        after: u64,
        limit: usize,
        bank: &dyn Economy,
        mail: &Mailbox,
        outbox: &dyn OutboxStore,
    ) -> io::Result<Vec<(u64, io::Result<u64>)>> {
        let pending = self.pending(after, limit).await?;
        let mut results = Vec::with_capacity(pending.len());
        for id in pending {
            results.push((id, self.fulfill(id, bank, mail, outbox).await));
        }
        Ok(results)
    }

    /// Retry credits, receipt mail and delivery notifications with stable keys.
    /// Mail IDs in the upper half of the u64 range belong to this merchant.
    /// Consumers deduplicate by event UUID even after queue acknowledgement.
    ///
    /// # Errors
    ///
    /// A dispute hold returns `WouldBlock`. Unpaid or permanently withheld orders return
    /// `PermissionDenied`. An error or cancellation after claiming delivery can leave any
    /// subsequent effect committed. Retry with the original order and stores.
    pub async fn fulfill(
        &self,
        id: u64,
        bank: &dyn Economy,
        mail: &Mailbox,
        outbox: &dyn OutboxStore,
    ) -> io::Result<u64> {
        // Claim in the same journal CAS as a dispute hold. Never start a
        // credit on the strength of an earlier read of Paid.
        let o = self
            .update(|mut journal| async move {
                let Some(order) = journal.orders.get_mut(&id) else {
                    return Ok((journal, self.archived(id).await?.ok_or(NotFound)?.order));
                };
                if order.state == OrderStatus::Paid {
                    order.state = OrderStatus::Delivering;
                }
                let result = order.clone();
                Ok((journal, result))
            })
            .await?;
        let player = o.purchase.player;
        let operation = match o.state {
            OrderStatus::Fulfilled(op) => return Ok(op),
            OrderStatus::Credited(op) => op,
            OrderStatus::Disputed(_) => return Err(WouldBlock.into()),
            OrderStatus::Delivering | OrderStatus::Cleared(_) => {
                if let OrderStatus::Cleared(decision) = o.state {
                    self.retain_decision(id, decision).await?;
                }
                let op = bank.credit_purchase(&o.credit()?).await?.operation_id;
                let delivered = self
                    .update(|mut j| async move {
                        let Some(order) = j.orders.get_mut(&id) else {
                            if self
                                .archived(id)
                                .await?
                                .is_some_and(|o| o.order.state == OrderStatus::Fulfilled(op))
                            {
                                return Ok((j, true));
                            }
                            return Err(InvalidData.into());
                        };
                        match order.state {
                            state if state == o.state => order.state = OrderStatus::Credited(op),
                            OrderStatus::Credited(n) if n == op => {}
                            OrderStatus::Fulfilled(n) if n == op => return Ok((j, true)),
                            _ => return Err(InvalidData.into()),
                        }
                        Ok((j, false))
                    })
                    .await?;
                if delivered {
                    return Ok(op);
                }
                op
            }
            _ => return Err(PermissionDenied.into()),
        };
        mail.send_mail(
            Mail {
                id: id | (1 << 63),
                player,
                title: "Purchase delivered".into(),
                body: format!("Order {id}"),
                attachment: None,
                created_at: o.paid_at,
                expires_at: u64::MAX,
            },
            o.paid_at,
        )
        .await?;
        let event = EventEnvelope::new(
            o.event,
            &format!("order-{id}"),
            1,
            o.paid_at as i64,
            &Delivered {
                order: id,
                operation,
            },
        )?;
        match outbox.append(event.outbox_event()?).await {
            Err(e) if e.kind() == AlreadyExists => {}
            result => result?,
        }
        self.update(|mut j| async move {
            let Some(order) = j.orders.get_mut(&id) else {
                if self
                    .archived(id)
                    .await?
                    .is_some_and(|o| o.order.state == OrderStatus::Fulfilled(operation))
                {
                    return Ok((j, operation));
                }
                return Err(InvalidData.into());
            };
            match order.state {
                OrderStatus::Credited(n) | OrderStatus::Fulfilled(n) if n == operation => {
                    order.state = OrderStatus::Fulfilled(n)
                }
                _ => return Err(InvalidData.into()),
            }
            Ok((j, operation))
        })
        .await
    }
}
