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
}

impl ReversalKind {
    // Use only the immutable checkout. Divide before multiplying so even a
    // large original order can be reversed without overflow or rounding.
    fn amounts(self, order: &super::Order) -> io::Result<(Money, u64)> {
        let mut amount = order.total.clone();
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

/// One case per original merchant order. It never replaces the credit receipt.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct ReversalCase {
    /// Merchant order.
    pub order: u64,
    /// Original confirmed ledger credit.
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

type Cases = BTreeMap<u64, ReversalCase>;

fn key(id: u64) -> String {
    format!("shop:reversals:v1:{}", id % 64)
}

impl Shop {
    /// Open a case against a fulfilled order, including an archived one. The
    /// provider reference is permanently bound before recording the case.
    /// Retry interrupted submissions with identical evidence. Only one case
    /// is permitted per order, even for a partial refund. Multiple refunds
    /// and orders still in fulfillment require manual reconciliation.
    pub async fn open_reversal(
        &self,
        actor: OperatorIdentity,
        notice: &ReversalNotice,
        at: u64,
    ) -> io::Result<bool> {
        if actor.id == 0 || !matches!(actor.permission, Permission::Operations | Permission::Admin)
        {
            return Err(PermissionDenied.into());
        }
        if notice.reference.trim().is_empty() || notice.reference.len() > 512 || at == 0 {
            return Err(InvalidInput.into());
        }
        let id = notice.order;
        let order = self.order(id).await?;
        let OrderStatus::Fulfilled(credit) = order.state else {
            return Err(WouldBlock.into());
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
        self.0
            .update(&key(id), |cases: &mut Cases| {
                if let Some(existing) = cases.get(&id) {
                    return if existing.reference == *reference.as_bytes()
                        && existing.kind == notice.kind
                        && existing.credit == credit
                    {
                        Ok(false)
                    } else {
                        Err(AlreadyExists.into())
                    };
                }
                if cases.len() >= 4096 {
                    return Err(StorageFull.into());
                }
                cases.insert(
                    id,
                    ReversalCase {
                        order: id,
                        credit,
                        kind: notice.kind,
                        requester: actor.id,
                        submitted_at: at,
                        state: ReversalState::Submitted,
                        review: None,
                        resolution: None,
                        reference: *reference.as_bytes(),
                    },
                );
                Ok(true)
            })
            .await
    }

    /// Read one case for an authorized staff workflow.
    pub async fn reversal(&self, id: u64) -> io::Result<ReversalCase> {
        let case = self
            .0
            .read::<Cases>(&key(id))
            .await?
            .remove(&id)
            .ok_or(NotFound)?;
        if case.order != id {
            return Err(InvalidData.into());
        }
        Ok(case)
    }

    /// Scan a shard in 0..64 after an exclusive merchant order cursor. Retry
    /// only Approved entries. Other open cases require human review.
    pub async fn unresolved_reversals(
        &self,
        shard: u8,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<ReversalCase>> {
        if shard >= 64 || !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .0
            .read::<Cases>(&key(u64::from(shard)))
            .await?
            .into_values()
            .filter(|c| {
                c.order > after
                    && c.resolution.is_none()
                    && !matches!(c.state, ReversalState::Recovered(_))
            })
            .take(limit)
            .collect())
    }

    /// Approve exactly one recovery against a verified reversal.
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
    pub async fn apply_reversal(&self, id: u64, bank: &dyn Economy) -> io::Result<ReversalState> {
        let case = self.reversal(id).await?;
        match case.state {
            ReversalState::Submitted => return Err(PermissionDenied.into()),
            ReversalState::Approved if case.review.is_some() && case.resolution.is_none() => {}
            ReversalState::Approved => return Err(InvalidData.into()),
            state => return Ok(state),
        }
        let order = self.order(id).await?;
        if Self::check_credit(&order, bank).await? != Settlement::Confirmed(case.credit) {
            return Err(InvalidData.into());
        }
        let (_, units) = case.kind.amounts(&order)?;
        let debit = Request {
            player: order.purchase.player,
            asset: AssetKind::Currency(order.currency),
            action: Action::Debit,
            amount: units,
            request_id: format!("shop:reversal:{id}"),
            reason: match case.kind {
                ReversalKind::Refund => "refund",
                ReversalKind::PartialRefund { .. } => "partial_refund",
                ReversalKind::Chargeback => "chargeback",
            }
            .into(),
        };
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
