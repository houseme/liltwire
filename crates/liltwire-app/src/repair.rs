//! Restricted dead-letter replay. Keep this worker outside public request
//! routing. An uncertain attempt must be reconciled before authorizing a new one.
use crate::{
    adapters::outbox::OutboxStore,
    eventbus::Uuid,
    ops::{OperatorIdentity, Permission},
    profile::Store,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind::*},
    sync::Arc,
};

/// A pending audit record does not prove whether the queue was mutated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplayStatus {
    /// Reserved before dispatch. Investigate interrupted requests manually.
    Pending,
    /// The queue confirmed replay.
    Replayed,
    /// No dead letter existed at dispatch.
    NotDead,
    /// An independent administrator reconciled an interrupted action externally.
    Reviewed {
        /// Reviewer who confirmed the incident.
        reviewer: u64,
        /// External reconciliation record.
        ticket: u64,
    },
}
/// Audit metadata excluding all payloads and credentials.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct ReplayRecord {
    /// Request ID, unique within this queue.
    pub request: u64,
    /// Authenticated operator.
    pub operator: u64,
    /// Target event identifier.
    pub event: Uuid,
    /// Original trusted request time in Unix seconds.
    pub at: u64,
    /// Last confirmed action.
    pub status: ReplayStatus,
}
type Log = BTreeMap<u64, ReplayRecord>;

/// One shared bounded audit book per logical queue. Archive in a coordinated
/// maintenance window before 4096 requests. Never reuse request IDs.
pub struct ReplayBook {
    store: Store,
    queue: Arc<dyn OutboxStore>,
    key: String,
}

fn authorize(operator: OperatorIdentity) -> io::Result<()> {
    if operator.id == 0
        || !matches!(
            operator.permission,
            Permission::Operations | Permission::Admin
        )
    {
        return Err(PermissionDenied.into());
    }
    Ok(())
}

impl ReplayBook {
    /// Bind the operator service to a fixed queue and a protected audit store.
    pub fn new(store: Store, queue: Arc<dyn OutboxStore>, name: &str) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(InvalidInput.into());
        }
        Ok(Self {
            store,
            queue,
            key: format!("repair:v1:{name}"),
        })
    }

    /// Check the producer cursor and correct the underlying failure first.
    /// An identical request returns its existing state without dispatching twice.
    pub async fn replay(
        &self,
        operator: OperatorIdentity,
        request: u64,
        event: Uuid,
        at: u64,
    ) -> io::Result<ReplayStatus> {
        authorize(operator)?;
        if request == 0 || event.is_nil() || at == 0 {
            return Err(InvalidInput.into());
        }
        let prior = self
            .store
            .update(&self.key, |log: &mut Log| {
                if let Some(old) = log.get(&request) {
                    if old.event != event || old.operator != operator.id {
                        return Err(AlreadyExists.into());
                    }
                    return Ok(Some(old.status));
                }
                if log.len() >= 4096 {
                    return Err(StorageFull.into());
                }
                if log
                    .values()
                    .any(|entry| entry.event == event && entry.status == ReplayStatus::Pending)
                {
                    return Err(WouldBlock.into());
                }
                log.insert(
                    request,
                    ReplayRecord {
                        request,
                        operator: operator.id,
                        event,
                        at,
                        status: ReplayStatus::Pending,
                    },
                );
                Ok(None)
            })
            .await?;
        if let Some(status) = prior {
            return Ok(status);
        }
        let result = if self.queue.replay(event).await? {
            ReplayStatus::Replayed
        } else {
            ReplayStatus::NotDead
        };
        self.store
            .update(&self.key, |log: &mut Log| {
                let entry = log.get_mut(&request).ok_or(InvalidData)?;
                if entry.event != event || entry.status != ReplayStatus::Pending {
                    return Err(InvalidData.into());
                }
                entry.status = result;
                Ok(result)
            })
            .await
    }
    /// Close an ambiguous intent only after stopping its worker and reconciling
    /// the authoritative queue and consumer state. Does not dispatch an event or
    /// count it as a confirmed replay. A new action needs its own request ID.
    pub async fn resolve(
        &self,
        operator: OperatorIdentity,
        request: u64,
        ticket: u64,
    ) -> io::Result<bool> {
        if operator.id == 0 || operator.permission != Permission::Admin {
            return Err(PermissionDenied.into());
        }
        if ticket == 0 {
            return Err(InvalidInput.into());
        }
        self.store
            .update(&self.key, |log: &mut Log| {
                let row = log.get_mut(&request).ok_or(NotFound)?;
                if row.operator == operator.id {
                    return Err(PermissionDenied.into());
                }
                let decision = ReplayStatus::Reviewed {
                    reviewer: operator.id,
                    ticket,
                };
                if row.status == decision {
                    return Ok(false);
                }
                if row.status != ReplayStatus::Pending {
                    return Err(AlreadyExists.into());
                }
                row.status = decision;
                Ok(true)
            })
            .await
    }

    /// Restricted history page with an exclusive request ID cursor.
    pub async fn history(
        &self,
        operator: OperatorIdentity,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<ReplayRecord>> {
        authorize(operator)?;
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .store
            .read::<Log>(&self.key)
            .await?
            .into_values()
            .filter(|e| e.request > after)
            .take(limit)
            .collect())
    }
    /// Total confirmed replays in this audit generation.
    pub async fn replayed(&self) -> io::Result<u64> {
        Ok(self
            .store
            .read::<Log>(&self.key)
            .await?
            .values()
            .filter(|e| e.status == ReplayStatus::Replayed)
            .count() as u64)
    }
}
