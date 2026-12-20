//! Volatile hop only. Keep the original intent until the receiver durably
//! acknowledges processing. Transport numbers are per sender lease/destination
//! epoch, independent of logical topic sequences.
use super::*;
use liltwire_cluster::{Client, Owner};

/// Enqueue a bounded envelope for this owner epoch, retaining the intent until business acknowledgement.
pub async fn send(
    client: &mut Client,
    owner: Owner,
    transport_sequence: u64,
    event: &EventEnvelope,
) -> io::Result<bool> {
    client
        .send(owner, transport_sequence, &event.encode()?)
        .await
}

/// Poll a dedicated stream. On any error the head remains available for
/// recovery. Authorize the registered peer against the declared producer.
pub async fn receive(
    client: &mut Client,
    owner: Owner,
    subscription: &Subscription,
    allowed: impl FnOnce(u64, &str) -> bool,
) -> io::Result<Option<Outcome>> {
    let Some(message) = client.poll(owner).await? else {
        return Ok(None);
    };
    let event = EventEnvelope::decode(&message.payload)?;
    if !allowed(message.sender, &event.producer) {
        return Err(ErrorKind::PermissionDenied.into());
    }
    let outcome = subscription.dispatch(&event).await?;
    client.ack(owner, message.receipt).await?;
    Ok(Some(outcome))
}
