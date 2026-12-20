use super::*;
use liltwire_adapters::outbox::{OutboxEvent, OutboxStore};

/// Immutable journal reference. Consumers must deduplicate by event UUID.
#[derive(Serialize, Deserialize)]
pub struct Fulfillment {
    /// Journal entry to reconcile on redelivery.
    pub operation_id: u64,
    /// Scoped recipient of the credit.
    pub player: Player,
    /// Credited asset and catalog ID.
    pub asset: AssetKind,
    /// Number of units credited.
    pub amount: u64,
}

impl Bank {
    /// Advance one journal row after durable acceptance. Retry after a lost
    /// reply with the same dedicated queue. Returns false at the current tail.
    pub async fn flush_one(&self, queue: &dyn OutboxStore) -> io::Result<bool> {
        const CURSOR: &str = "econ:cursor";
        let old = self.store.get(CURSOR).await?;
        let id = old
            .as_deref()
            .map(storage::decode::<u64>)
            .transpose()?
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(ErrorKind::InvalidData)?;
        let Some(order) = self.order(id).await? else {
            return Ok(false);
        };
        if let Some(event) = order.event()?
            && let Err(e) = queue.append(event).await
            && e.kind() != ErrorKind::AlreadyExists
        {
            return Err(e);
        }
        self.store
            .compare_exchange(CURSOR, old.as_deref(), &storage::encode(&id)?)
            .await?;
        Ok(true)
    }
}

impl TransferOrder {
    pub(super) fn event(&self) -> io::Result<Option<OutboxEvent>> {
        if self.state != TransferState::Committed || matches!(self.request.action, Action::Debit) {
            return Ok(None);
        }
        let r = &self.request;
        let player = if let Action::Transfer(to) = r.action {
            to
        } else {
            r.player
        };
        Ok(Some(OutboxEvent {
            id: self.fulfillment_id,
            topic: "economy.fulfilled".into(),
            payload: storage::encode(&Fulfillment {
                operation_id: self.operation_id,
                player,
                asset: r.asset,
                amount: r.amount,
            })?,
        }))
    }
}
