//! Record independently verified reversals. Only an approved case
//! can debit in-game units. No API in this module initiates a provider refund.
use super::{
    Action, AssetKind, Economy, Money, OrderStatus, Request, Settlement, Shop, TransferState,
};
use crate::ops::{OperatorIdentity, Permission};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind::*},
};

/// Provider-side outcome already verified by the merchant.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ReversalKind {
    /// The original payment was refunded in full.
    Refund,
    /// The provider confirmed a final chargeback.
    Chargeback,
    /// One final refund of whole items, strictly fewer than were purchased.
    /// Upgrade every reader before persisting this variant.
    PartialRefund {
        /// Item count verified by the merchant against the refund evidence.
        quantity: u32,
    },
    /// A distinct provider refund, expressed in the original minor currency
    /// units. Use [Shop::open_reversal_case] and retain its returned case ID.
    AmountRefund {
        /// Positive amount that converts exactly into whole game units.
        minor_units: i64,
    },
}

impl ReversalKind {
    // Use only the immutable checkout. Divide before multiplying so even a
    // large original order can be reversed without overflow or rounding.
    fn amounts(self, order: &super::Order) -> io::Result<(Money, u64)> {
        let mut amount = order.total.clone();
        if let Self::AmountRefund { minor_units } = self {
            if minor_units <= 0 || minor_units > amount.minor_units || order.units == 0 {
                return Err(InvalidInput.into());
            }
            // A u64 grant times a positive i64 price fits in u128.
            let numerator = u128::from(order.units) * minor_units as u128;
            let denominator = amount.minor_units as u128;
            if !numerator.is_multiple_of(denominator) {
                return Err(InvalidInput.into());
            }
            amount.minor_units = minor_units;
            return Ok((amount, (numerator / denominator) as u64));
        }
        let Self::PartialRefund { quantity } = self else {
            return Ok((amount, order.units));
        };
        let purchased = order.purchase.quantity;
        if quantity == 0 || quantity >= purchased {
            return Err(InvalidInput.into());
        }
        if amount.minor_units <= 0
            || amount.minor_units % i64::from(purchased) != 0
            || order.units == 0
            || !order.units.is_multiple_of(u64::from(purchased))
        {
            return Err(InvalidData.into());
        }
        amount.minor_units = amount.minor_units / i64::from(purchased) * i64::from(quantity);
        let units = order.units / u64::from(purchased) * u64::from(quantity);
        Ok((amount, units))
    }
}

/// Trusted provider reconciliation result. Never accept this from a client
/// or infer a reversal from a timeout, failed checkout or pending dispute.
pub struct ReversalNotice {
    /// Merchant order number.
    pub order: u64,
    /// Verified final outcome.
    pub kind: ReversalKind,
    /// Original provider.
    pub provider: String,
    /// Original charge ID.
    pub transaction: String,
    /// Provider refund or chargeback reference, unique within the channel.
    pub reference: String,
    /// Verified reversal amount in the original currency.
    pub amount: Money,
    /// Payer binding from the original charge.
    pub payer: Option<String>,
    /// Environment binding from the original charge.
    pub environment: Option<String>,
}

/// Result of the in-game compensation, separate from the original receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReversalState {
    /// Awaiting independent review.
    Submitted,
    /// The debit may have been attempted. Reconcile using the original request.
    Approved,
    /// The ledger confirmed the debit under this operation ID.
    Recovered(u64),
    /// A durable refusal under this operation ID requires manual reconciliation.
    Insufficient(u64),
    /// Verified refund received while the original purchase is still delivering.
    /// [Shop::reconcile_reversal] must bind the completed credit before approval.
    AwaitingFulfillment,
    /// Delivery was withheld and the original ledger confirms no credit.
    NoDelivery,
}

/// Staff attribution for one immutable decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReversalReview {
    /// Authenticated administrator.
    pub operator: u64,
    /// External audit ticket binding the decision and evidence.
    pub ticket: u64,
    /// Trusted Unix seconds.
    pub at: u64,
}

/// One independently reviewed provider outcome. It never replaces the credit receipt.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct ReversalCase {
    /// Merchant order.
    pub order: u64,
    /// Original ledger credit. Zero while awaiting fulfillment or after NoDelivery.
    pub credit: u64,
    /// Reason for the recovery request.
    pub kind: ReversalKind,
    /// Staff member who checked the provider outcome.
    pub requester: u64,
    /// Submission in trusted Unix seconds.
    pub submitted_at: u64,
    /// Last confirmed ledger workflow state.
    pub state: ReversalState,
    /// Independent approval authorizing the exact in-game debit.
    pub review: Option<ReversalReview>,
    /// Manual closure of a submitted or insufficient case. It issues no debit.
    pub resolution: Option<ReversalReview>,
    reference: [u8; 32],
}

impl ReversalCase {
    fn debit_request(&self, order: &super::Order) -> io::Result<Request> {
        let (_, units) = self.kind.amounts(order)?;
        let id = self.case_id();
        Ok(Request {
            player: order.purchase.player,
            asset: AssetKind::Currency(order.currency),
            action: Action::Debit,
            amount: units,
            request_id: format!("shop:reversal:{id}"),
            reason: match self.kind {
                ReversalKind::Refund => "refund",
                ReversalKind::PartialRefund { .. } => "partial_refund",
                ReversalKind::AmountRefund { .. } => "amount_refund",
                ReversalKind::Chargeback => "chargeback",
            }
            .into(),
        })
    }

    // A delivery can finish between reading the order and updating the case shard.
    fn compatible_credit(&self, other: &Self) -> bool {
        self.credit == other.credit
            || self.state == ReversalState::AwaitingFulfillment
            || other.state == ReversalState::AwaitingFulfillment
    }

    /// Stable ID for approval, resolution, ledger replay and scan cursors.
    /// Legacy cases use the original order number. Amount-based cases use
    /// the reserved high bit and stay in the same shard as the original.
    pub fn case_id(&self) -> u64 {
        if matches!(self.kind, ReversalKind::AmountRefund { .. }) {
            let prefix = u64::from_le_bytes(self.reference[..8].try_into().expect("fixed digest"));
            (1 << 63) | (prefix & !63) | (self.order & 63)
        } else {
            self.order
        }
    }
}

type Cases = BTreeMap<u64, ReversalCase>;

fn key(id: u64) -> String {
    format!("shop:reversals:v1:{}", id % 64)
}

impl Shop {
    #[cfg(feature = "statements")]
    pub(super) async fn refund_receipt(
        &self,
        order: &super::Order,
        reference: &str,
        amount: i64,
        credit: Settlement,
        bank: &dyn Economy,
    ) -> io::Result<bool> {
        let digest = blake3::hash(
            &postcard::to_allocvec(&(&order.purchase.provider, reference))
                .map_err(io::Error::other)?,
        );
        let cases = self.0.read::<Cases>(&key(order.purchase.order)).await?;
        let Some((&id, case)) = cases.iter().find(|(_, case)| {
            case.order == order.purchase.order && case.reference == *digest.as_bytes()
        }) else {
            return Ok(false);
        };
        if case.case_id() != id
            || case.kind == ReversalKind::Chargeback
            || case.kind.amounts(order)?.0.minor_units != amount
        {
            return Ok(false);
        }
        match case.state {
            ReversalState::NoDelivery => Ok(credit == Settlement::Withheld),
            ReversalState::Recovered(op)
                if credit == Settlement::Confirmed(case.credit) && case.review.is_some() =>
            {
                let debit = case.debit_request(order)?;
                Ok(bank.lookup_request(&debit).await? == Some((op, TransferState::Committed)))
            }
            _ => Ok(false),
        }
    }

    /// Open a case against a fulfilled order, including an archived one. The
    /// provider reference is permanently bound before recording the case.
    /// This legacy entry point only accepts the original order-keyed variants.
    /// For multiple refunds use [Self::open_reversal_case].
    ///
    /// # Errors
    ///
    /// Rejects amount-based cases. Other errors follow [`Self::open_reversal_case`].
    pub async fn open_reversal(
        &self,
        actor: OperatorIdentity,
        notice: &ReversalNotice,
        at: u64,
    ) -> io::Result<bool> {
        if matches!(notice.kind, ReversalKind::AmountRefund { .. }) {
            return Err(InvalidInput.into());
        }
        self.open_reversal_case(actor, notice, at)
            .await
            .map(|(_, created)| created)
    }

    /// Bind verified evidence and return (case ID, newly created). Each
    /// distinct amount refund reserves its share of the original total even
    /// if awaiting review, refused or manually closed. Retry with the same
    /// provider reference. Never approve using an inferred ID after an error.
    /// Amount refunds before completion wait for delivery or non-delivery reconciliation.
    /// Registration does not interrupt delivery or authorize an automatic debit.
    ///
    /// # Errors
    ///
    /// Rejects untrusted actors, mismatched payment evidence, inexact conversion and refunds
    /// above the original total. A provider reference can be reserved before case insertion
    /// fails. Retry only the original evidence.
    pub async fn open_reversal_case(
        &self,
        actor: OperatorIdentity,
        notice: &ReversalNotice,
        at: u64,
    ) -> io::Result<(u64, bool)> {
        if actor.id == 0 || !matches!(actor.permission, Permission::Operations | Permission::Admin)
        {
            return Err(PermissionDenied.into());
        }
        if notice.reference.trim().is_empty() || notice.reference.len() > 512 || at == 0 {
            return Err(InvalidInput.into());
        }
        let id = notice.order;
        let order = self.order(id).await?;
        let (credit, state) = match order.state {
            OrderStatus::Fulfilled(id) => (id, ReversalState::Submitted),
            OrderStatus::Paid
            | OrderStatus::Credited(_)
            | OrderStatus::Delivering
            | OrderStatus::Disputed(_)
            | OrderStatus::Cleared(_)
            | OrderStatus::Withheld(_)
                if matches!(notice.kind, ReversalKind::AmountRefund { .. }) =>
            {
                (0, ReversalState::AwaitingFulfillment)
            }
            _ => return Err(WouldBlock.into()),
        };
        let (amount, _) = notice.kind.amounts(&order)?;
        if at < order.paid_at
            || order.transaction.as_ref() != Some(&notice.transaction)
            || order.purchase.provider != notice.provider
            || amount != notice.amount
            || order.purchase.environment != notice.environment
            || order.purchase.payer != notice.payer
        {
            return Err(PermissionDenied.into());
        }
        let reference = blake3::hash(
            &postcard::to_allocvec(&(&notice.provider, &notice.reference))
                .map_err(io::Error::other)?,
        );
        let link = format!("shop:reversal-ref:v1:{reference}");
        let bytes = postcard::to_allocvec(&(id, notice.kind)).map_err(io::Error::other)?;
        if !self.0.compare_exchange(&link, None, &bytes).await?
            && self.0.get(&link).await?.as_ref() != Some(&bytes)
        {
            return Err(AlreadyExists.into());
        }
        let case = ReversalCase {
            order: id,
            credit,
            kind: notice.kind,
            requester: actor.id,
            submitted_at: at,
            state,
            review: None,
            resolution: None,
            reference: *reference.as_bytes(),
        };
        let case_id = case.case_id();
        self.0
            .update(&key(id), |cases: &mut Cases| {
                if let Some(existing) = cases.get(&case_id) {
                    // A short-ID collision must never authorize a different case.
                    return if existing.order == id
                        && existing.reference == *reference.as_bytes()
                        && existing.kind == notice.kind
                        && existing.compatible_credit(&case)
                    {
                        Ok((case_id, false))
                    } else {
                        Err(AlreadyExists.into())
                    };
                }
                if cases.len() >= 4096 {
                    return Err(StorageFull.into());
                }
                // Reserve and insert in one CAS. All revisions of the order
                // use this shard, including cases created by older binaries.
                let mut remaining = order.total.minor_units - amount.minor_units;
                for prior in cases.values().filter(|prior| prior.order == id) {
                    if !prior.compatible_credit(&case) {
                        return Err(InvalidData.into());
                    }
                    let (reserved, _) = prior.kind.amounts(&order)?;
                    if reserved.minor_units > remaining {
                        return Err(AlreadyExists.into());
                    }
                    remaining -= reserved.minor_units;
                }
                cases.insert(case_id, case);
                Ok((case_id, true))
            })
            .await
    }

    /// Read one case for an authorized staff workflow.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an absent case or `InvalidData` when its derived ID differs from
    /// the journal key.
    pub async fn reversal(&self, id: u64) -> io::Result<ReversalCase> {
        let case = self
            .0
            .read::<Cases>(&key(id))
            .await?
            .remove(&id)
            .ok_or(NotFound)?;
        if case.case_id() != id {
            return Err(InvalidData.into());
        }
        Ok(case)
    }

    /// List every decision for one merchant order, including completed and
    /// manually closed cases. Page by exclusive case ID, not submission time.
    ///
    /// # Errors
    ///
    /// Requires a positive order below 2^63 and a page size in 1..=64. Invalid case bindings
    /// fail the scan.
    pub async fn order_reversals(
        &self,
        order: u64,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<ReversalCase>> {
        if !(1..(1 << 63)).contains(&order) {
            return Err(InvalidInput.into());
        }
        self.case_page(order, after, limit, |c| c.order == order)
            .await
    }

    /// Scan a shard in 0..64 after an exclusive [ReversalCase::case_id] cursor.
    /// Restart each sweep at zero. Reconcile waiting deliveries separately
    /// and retry debits only for Approved entries.
    ///
    /// # Errors
    ///
    /// Rejects a shard outside 0..64 or a page size outside 1..=64. Propagates storage and case
    /// integrity errors.
    pub async fn unresolved_reversals(
        &self,
        shard: u8,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<ReversalCase>> {
        if shard >= 64 {
            return Err(InvalidInput.into());
        }
        self.case_page(u64::from(shard), after, limit, |c| {
            c.resolution.is_none()
                && !matches!(
                    c.state,
                    ReversalState::Recovered(_) | ReversalState::NoDelivery
                )
        })
        .await
    }

    async fn case_page(
        &self,
        scope: u64,
        after: u64,
        limit: usize,
        include: impl Fn(&ReversalCase) -> bool,
    ) -> io::Result<Vec<ReversalCase>> {
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        self.0
            .read::<Cases>(&key(scope))
            .await?
            .into_iter()
            .filter(|(id, c)| *id > after && include(c))
            .take(limit)
            .map(|(id, c)| {
                if c.case_id() == id && c.order % 64 == scope % 64 {
                    Ok(c)
                } else {
                    Err(InvalidData.into())
                }
            })
            .collect()
    }

    /// Move a waiting refund to independent review after fulfillment or close
    /// it without a debit after verified non-delivery. Never posts ledger operations.
    /// Returns false when the case already advanced.
    ///
    /// # Errors
    ///
    /// Returns `WouldBlock` until delivery finishes or is permanently withheld. Rejects an
    /// inconsistent ledger outcome and conflicting case metadata.
    pub async fn reconcile_reversal(&self, id: u64, bank: &dyn Economy) -> io::Result<bool> {
        let case = self.reversal(id).await?;
        if case.state != ReversalState::AwaitingFulfillment {
            return Ok(false);
        }
        let order = self.order(case.order).await?;
        let (credit, next, expected) = match order.state {
            OrderStatus::Fulfilled(credit) => (
                credit,
                ReversalState::Submitted,
                Settlement::Confirmed(credit),
            ),
            OrderStatus::Withheld(_) => (0, ReversalState::NoDelivery, Settlement::Withheld),
            _ => return Err(WouldBlock.into()),
        };
        if Self::check_credit(&order, bank).await? != expected {
            return Err(InvalidData.into());
        }
        self.0
            .update(&key(id), |cases: &mut Cases| {
                let current = cases.get_mut(&id).ok_or(InvalidData)?;
                if current.order != case.order
                    || current.kind != case.kind
                    || current.reference != case.reference
                {
                    return Err(InvalidData.into());
                }
                if current.state != ReversalState::AwaitingFulfillment {
                    return Ok(false);
                }
                if current.review.is_some() || current.resolution.is_some() || current.credit != 0 {
                    return Err(InvalidData.into());
                }
                current.credit = credit;
                current.state = next;
                Ok(true)
            })
            .await
    }

    /// Approve exactly one recovery against a verified reversal.
    ///
    /// # Errors
    ///
    /// Rejects self-approval, missing privileges and conflicting decisions. A case awaiting
    /// fulfillment returns `WouldBlock`.
    pub async fn approve_reversal(
        &self,
        actor: OperatorIdentity,
        id: u64,
        ticket: u64,
        at: u64,
    ) -> io::Result<bool> {
        self.review_case(actor, id, ticket, at, Decision::Approve)
            .await
    }

    /// Close a submitted or insufficient case after external reconciliation.
    /// An approved, ambiguous debit must first be reconciled by [Self::apply_reversal].
    ///
    /// # Errors
    ///
    /// Rejects unauthorized or conflicting decisions. Reconcile an ambiguous approved debit
    /// before attempting closure.
    pub async fn resolve_reversal(
        &self,
        actor: OperatorIdentity,
        id: u64,
        ticket: u64,
        at: u64,
    ) -> io::Result<bool> {
        self.review_case(actor, id, ticket, at, Decision::Resolve)
            .await
    }

    async fn review_case(
        &self,
        actor: OperatorIdentity,
        id: u64,
        ticket: u64,
        at: u64,
        decision: Decision,
    ) -> io::Result<bool> {
        if actor.id == 0 || actor.permission != Permission::Admin {
            return Err(PermissionDenied.into());
        }
        if ticket == 0 {
            return Err(InvalidInput.into());
        }
        let record = ReversalReview {
            operator: actor.id,
            ticket,
            at,
        };
        self.0
            .update(&key(id), |cases: &mut Cases| {
                let case = cases.get_mut(&id).ok_or(NotFound)?;
                if case.case_id() != id {
                    return Err(InvalidData.into());
                }
                if case.requester == actor.id {
                    return Err(PermissionDenied.into());
                }
                let old = match decision {
                    Decision::Approve => case.review,
                    Decision::Resolve => case.resolution,
                };
                if let Some(old) = old {
                    return if old.operator == actor.id && old.ticket == ticket {
                        Ok(false)
                    } else {
                        Err(AlreadyExists.into())
                    };
                }
                if at < case.submitted_at || case.review.is_some_and(|r| at < r.at) {
                    return Err(InvalidInput.into());
                }
                if case.resolution.is_some() {
                    return Err(AlreadyExists.into());
                }
                match (decision, case.state) {
                    (_, ReversalState::AwaitingFulfillment) => return Err(WouldBlock.into()),
                    (Decision::Approve, ReversalState::Submitted) => {
                        case.state = ReversalState::Approved;
                        case.review = Some(record);
                    }
                    (
                        Decision::Resolve,
                        ReversalState::Submitted | ReversalState::Insufficient(_),
                    ) => case.resolution = Some(record),
                    _ => return Err(AlreadyExists.into()),
                }
                Ok(true)
            })
            .await
    }

    /// Reconcile the original credit and collect in-game units once. A lost
    /// reply leaves the case Approved. The same request key recovers its
    /// outcome, including a durable refusal when the player already spent units.
    ///
    /// # Errors
    ///
    /// Rejects unapproved submissions and inconsistent credits. A lost ledger reply can leave
    /// the case approved. Retry by case ID, including for amount-based refunds.
    pub async fn apply_reversal(&self, id: u64, bank: &dyn Economy) -> io::Result<ReversalState> {
        let case = self.reversal(id).await?;
        match case.state {
            ReversalState::AwaitingFulfillment => return Err(WouldBlock.into()),
            ReversalState::Submitted => return Err(PermissionDenied.into()),
            ReversalState::Approved if case.review.is_some() && case.resolution.is_none() => {}
            ReversalState::Approved => return Err(InvalidData.into()),
            state => return Ok(state),
        }
        let order = self.order(case.order).await?;
        if Self::check_credit(&order, bank).await? != Settlement::Confirmed(case.credit) {
            return Err(InvalidData.into());
        }
        let debit = case.debit_request(&order)?;
        let result = match bank
            .debit(
                debit.player,
                order.currency,
                debit.amount,
                &debit.request_id,
                &debit.reason,
            )
            .await
        {
            Ok(receipt) => ReversalState::Recovered(receipt.operation_id),
            Err(e) if e.kind() == PermissionDenied => match bank.lookup_request(&debit).await? {
                Some((op, TransferState::Insufficient)) => ReversalState::Insufficient(op),
                _ => return Err(e),
            },
            Err(e) => return Err(e),
        };
        self.0
            .update(&key(id), |cases: &mut Cases| {
                let current = cases.get_mut(&id).ok_or(InvalidData)?;
                if current.review != case.review
                    || current.kind != case.kind
                    || current.reference != case.reference
                    || !(current.state == ReversalState::Approved || current.state == result)
                {
                    return Err(InvalidData.into());
                }
                current.state = result;
                Ok(result)
            })
            .await
    }
}
#[derive(Clone, Copy)]
enum Decision {
    Approve,
    Resolve,
}
