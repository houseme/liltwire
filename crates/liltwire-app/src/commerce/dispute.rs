//! One merchant dispute before fulfillment starts. The trusted host binds the
//! ticket to verified channel evidence, environment and merchant order.
use super::{OrderStatus, Shop};
#[cfg(feature = "ops")]
use crate::ops::{OperatorIdentity, Permission};
use serde::{Deserialize, Serialize};
use std::io::{self, ErrorKind::*};

/// A staff hold that prevents the first ledger attempt.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DisputeHold {
    /// External case number scoped to the order.
    pub ticket: u64,
    /// Authenticated staff member.
    pub requester: u64,
    /// Trusted Unix seconds.
    pub at: u64,
}

/// Final, externally verified disposition of the disputed purchase.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum DisputeOutcome {
    /// Resume idempotent fulfillment of the original purchase.
    Release,
    /// Suppress delivery permanently without moving money or inventory.
    Withhold,
}

/// Immutable decision retained after fulfillment and archival.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DisputeDecision {
    /// Original merchant order.
    pub order: u64,
    /// Original dispute.
    pub hold: DisputeHold,
    /// Independent administrator who verified the final outcome.
    pub reviewer: u64,
    /// Verified outcome.
    pub outcome: DisputeOutcome,
    /// Decision time in trusted Unix seconds.
    pub at: u64,
}

fn key(order: u64) -> String {
    format!("shop:dispute:v1:{order}")
}

impl Shop {
    // Before Cleared can advance to Credited, preserve its immutable evidence.
    pub(super) async fn retain_decision(
        &self,
        id: u64,
        decision: DisputeDecision,
    ) -> io::Result<()> {
        let key = key(id);
        let bytes = postcard::to_allocvec(&decision).map_err(io::Error::other)?;
        if decision.order != id
            || decision.outcome != DisputeOutcome::Release
            || (!self.0.compare_exchange(&key, None, &bytes).await?
                && self.0.get(&key).await?.as_deref() != Some(&bytes))
        {
            return Err(InvalidData.into());
        }
        Ok(())
    }

    /// Read the final dispute decision for a live or archived order.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` for an unknown order and `InvalidData` for malformed release
    /// evidence. A pending hold has no decision yet.
    pub async fn dispute_decision(&self, id: u64) -> io::Result<Option<DisputeDecision>> {
        match self.status(id).await? {
            OrderStatus::Cleared(d) | OrderStatus::Withheld(d) => Ok(Some(d)),
            OrderStatus::Credited(_) | OrderStatus::Fulfilled(_) => {
                let Some(raw) = self.0.get(&key(id)).await? else {
                    return Ok(None);
                };
                let (record, tail) =
                    postcard::take_from_bytes::<DisputeDecision>(&raw).map_err(|_| InvalidData)?;
                if !tail.is_empty()
                    || record.order != id
                    || record.outcome != DisputeOutcome::Release
                {
                    return Err(InvalidData.into());
                }
                Ok(Some(record))
            }
            _ => Ok(None),
        }
    }

    /// List held order IDs after an exclusive cursor. Restart each sweep at zero.
    ///
    /// # Errors
    ///
    /// Requires a page size in 1..=64. Propagates failures reading the merchant journal.
    pub async fn disputed_orders(&self, after: u64, limit: usize) -> io::Result<Vec<u64>> {
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .journal()
            .await?
            .orders
            .into_iter()
            .filter_map(|(id, o)| {
                (id > after && matches!(o.state, OrderStatus::Disputed(_))).then_some(id)
            })
            .take(limit)
            .collect())
    }

    /// Hold a paid, uncredited purchase. Use the original bank and a trusted
    /// ticket. Drain all older writers before enabling this protocol.
    /// AlreadyExists means the hold did not win or a different ticket exists.
    ///
    /// # Errors
    ///
    /// Rejects unauthorized actors, invalid tickets and timestamps before payment. A
    /// conflicting hold or an already claimed delivery returns `AlreadyExists`. After a storage
    /// timeout, inspect the order before reporting a successful hold.
    #[cfg(feature = "ops")]
    pub async fn hold_dispute(
        &self,
        actor: OperatorIdentity,
        id: u64,
        ticket: u64,
        at: u64,
        bank: &dyn super::Economy,
    ) -> io::Result<bool> {
        if actor.id == 0 || !matches!(actor.permission, Permission::Operations | Permission::Admin)
        {
            return Err(PermissionDenied.into());
        }
        if ticket == 0 || at == 0 {
            return Err(InvalidInput.into());
        }
        // A pre-upgrade writer could have posted a credit without advancing Paid.
        // Query the bank outside the retryable CAS, then require the same order
        // image inside it so a concurrent delivery claim always wins its fence.
        let original = self.order(id).await?;
        if at < original.paid_at {
            return Err(InvalidInput.into());
        }
        if original.state == OrderStatus::Paid
            && Self::check_credit(&original, bank).await? != super::Settlement::AwaitingCredit
        {
            return Err(AlreadyExists.into());
        }
        let original = &original;
        self.update(|mut journal| async move {
            let order = journal.orders.get_mut(&id).ok_or(AlreadyExists)?;
            match order.state {
                OrderStatus::Disputed(d) if d.ticket == ticket && d.requester == actor.id => {
                    Ok((journal, false))
                }
                OrderStatus::Paid if order == original => {
                    order.state = OrderStatus::Disputed(DisputeHold {
                        ticket,
                        requester: actor.id,
                        at,
                    });
                    Ok((journal, true))
                }
                _ => Err(AlreadyExists.into()),
            }
        })
        .await
    }

    /// Resolve a hold once. The ticket must match and the reviewer must be
    /// independent. Release queues the order for normal recovery. Neither
    /// decision initiates a channel refund, restocks inventory or posts a credit.
    ///
    /// # Errors
    ///
    /// Requires a different administrator, the original ticket and a decision time at or after
    /// the hold. A conflicting final decision returns `AlreadyExists`. An identical retry
    /// returns `false`.
    #[cfg(feature = "ops")]
    pub async fn decide_dispute(
        &self,
        actor: OperatorIdentity,
        id: u64,
        ticket: u64,
        outcome: DisputeOutcome,
        at: u64,
    ) -> io::Result<bool> {
        if actor.id == 0 || actor.permission != Permission::Admin {
            return Err(PermissionDenied.into());
        }
        if ticket == 0 || at == 0 {
            return Err(InvalidInput.into());
        }
        let decided = self
            .update(|mut journal| async move {
                let Some(order) = journal.orders.get_mut(&id) else {
                    return Ok((journal, false));
                };
                let OrderStatus::Disputed(hold) = order.state else {
                    return Ok((journal, false));
                };
                if hold.requester == actor.id || hold.ticket != ticket {
                    return Err(PermissionDenied.into());
                }
                if at < hold.at {
                    return Err(InvalidInput.into());
                }
                let decision = DisputeDecision {
                    order: id,
                    hold,
                    reviewer: actor.id,
                    outcome,
                    at,
                };
                order.state = match outcome {
                    DisputeOutcome::Release => OrderStatus::Cleared(decision),
                    DisputeOutcome::Withhold => OrderStatus::Withheld(decision),
                };
                Ok((journal, true))
            })
            .await?;
        if decided {
            return Ok(true);
        }
        match self.dispute_decision(id).await? {
            Some(d)
                if d.hold.ticket == ticket && d.reviewer == actor.id && d.outcome == outcome =>
            {
                Ok(false)
            }
            _ => Err(AlreadyExists.into()),
        }
    }
}
