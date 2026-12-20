//! Persistent inboxes and resumable, player-scoped reward claims.
use liltwire_adapters::messaging::{PushTarget, PushTargetResolver, PushTransport};
use liltwire_economy::Economy;
use liltwire_profile::{Player, Store};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

/// Immutable award referenced by an attachment key.
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Attachment {
    /// Positive currency ID.
    pub currency: u32,
    /// Positive units.
    pub amount: u64,
}
/// Trusted delivery instruction. Keep the ID and payload identical across retries.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mail {
    /// Never reuse this ID for another message to this player.
    pub id: u64,
    /// Recipient resolved by the server.
    pub player: Player,
    /// Subject in up to 256 bytes.
    pub title: String,
    /// Up to 4096 bytes.
    pub body: String,
    /// Reference into the immutable reward catalog.
    pub attachment: Option<u64>,
    /// Unix seconds.
    pub created_at: u64,
    /// Exclusive deadline in Unix seconds.
    pub expires_at: u64,
}
/// State of an attached reward.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Claim {
    /// No attempt started.
    Available,
    /// Must reconcile using the same request ID even after expiry.
    Pending,
    /// Confirmed economy operation.
    Posted(u64),
}
/// Stored mail, returned only to the verified recipient.
#[derive(Clone, Serialize, Deserialize)]
pub struct Message {
    /// Delivery contents.
    pub mail: Mail,
    /// Read at least once.
    pub read: bool,
    /// Current reward state.
    pub claim: Claim,
}
#[derive(Default, Serialize, Deserialize)]
struct Inbox {
    active: BTreeMap<u64, Message>,
    // Body-free duplicate suppression. Reserve room for every live entry to retire.
    retired: BTreeMap<u64, u64>,
}
fn key((region, realm, user): Player) -> String {
    format!("mail:{region}:{realm}:{user}")
}
fn missing() -> io::Error {
    ErrorKind::NotFound.into()
}
fn active(message: &Message, player: Player, now: u64) -> bool {
    message.mail.player == player
        && (message.mail.expires_at > now || message.claim == Claim::Pending)
}
/// Supply a trusted, scoped player from the authenticated session on all user calls.
#[derive(Clone)]
pub struct Mailbox(Store);
impl Mailbox {
    /// Start a local mailbox.
    pub fn memory() -> Self {
        Self(Store::memory())
    }
    /// Reuse a store and its connection limits.
    pub fn new(store: Store) -> Self {
        Self(store)
    }
    /// Store an immutable attachment. Reusing a key with different content fails.
    pub async fn put_attachment(&self, id: u64, reward: Attachment) -> io::Result<()> {
        if id == 0 || reward.currency == 0 || reward.amount == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.0
            .update(&format!("gift:{id}"), |value: &mut Option<Attachment>| {
                if value.is_some_and(|v| v != reward) {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                *value = Some(reward);
                Ok(())
            })
            .await
    }
    async fn gift(&self, id: u64) -> io::Result<Attachment> {
        self.0
            .read::<Option<Attachment>>(&format!("gift:{id}"))
            .await?
            .ok_or_else(missing)
    }
    /// Commit before pushing. False means duplicate. Report StorageFull as a capacity rejection.
    pub async fn send_mail(&self, mail: Mail, now: u64) -> io::Result<bool> {
        if mail.id == 0
            || matches!(mail.player, (0, _, _) | (_, 0, _) | (_, _, 0))
            || mail.created_at > now
            || mail.expires_at <= now
            || mail.title.is_empty()
            || mail.title.len() > 256
            || mail.body.len() > 4096
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        if let Some(id) = mail.attachment {
            self.gift(id).await?;
        }
        self.0
            .update(&key(mail.player), |inbox: &mut Inbox| {
                inbox.retired.retain(|_, until| *until > now);
                if inbox.retired.contains_key(&mail.id) {
                    return Ok(false);
                }
                if let Some(prev) = inbox.active.get(&mail.id) {
                    if prev.mail != mail {
                        return Err(ErrorKind::AlreadyExists.into());
                    }
                    return Ok(false);
                }
                inbox
                    .active
                    .retain(|_, m| m.mail.expires_at > now || m.claim == Claim::Pending);
                if inbox.active.len() >= 128 || inbox.active.len() + inbox.retired.len() >= 4096 {
                    return Err(ErrorKind::StorageFull.into());
                }
                inbox.active.insert(
                    mail.id,
                    Message {
                        mail: mail.clone(),
                        read: false,
                        claim: Claim::Available,
                    },
                );
                Ok(true)
            })
            .await
    }
    /// Optional best-effort Postcard u64 notification. Push errors cannot roll back delivery.
    pub async fn notify(
        player: Player,
        mail_id: u64,
        event_id: u16,
        transport: &dyn PushTransport,
        resolver: &dyn PushTargetResolver,
    ) -> io::Result<usize> {
        let target = PushTarget::User {
            region_id: player.0,
            realm_id: player.1,
            user_id: player.2,
        };
        let body = postcard::to_allocvec(&mail_id).map_err(|_| ErrorKind::InvalidData)?;
        transport.push(resolver, &target, event_id, &body).await
    }
    /// Ascending ID page. Four entries fit in the default World body limit.
    pub async fn list(
        &self,
        player: Player,
        after: u64,
        limit: usize,
        now: u64,
    ) -> io::Result<Vec<Message>> {
        if !(1..=4).contains(&limit) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let inbox: Inbox = self.0.read(&key(player)).await?;
        Ok(inbox
            .active
            .into_values()
            .filter(|m| m.mail.id > after && active(m, player, now))
            .take(limit)
            .collect())
    }
    /// Mark one live message as read.
    pub async fn read(&self, player: Player, id: u64, now: u64) -> io::Result<Message> {
        self.0
            .update(&key(player), |inbox: &mut Inbox| {
                let m = inbox
                    .active
                    .get_mut(&id)
                    .filter(|m| active(m, player, now))
                    .ok_or_else(missing)?;
                m.read = true;
                Ok(m.clone())
            })
            .await
    }
    /// Reserve, credit once, then confirm. Return the original operation number on replay.
    ///
    /// If the ledger response is lost, retry with the same verified player
    /// and mail ID. Expiry prevents new claims but leaves pending reservations
    /// available for recovery. Retain the immutable gift until recovery ends.
    pub async fn claim(
        &self,
        player: Player,
        id: u64,
        now: u64,
        economy: &dyn Economy,
    ) -> io::Result<u64> {
        let key = key(player);
        let (gift, claim) = self
            .0
            .update(&key, |inbox: &mut Inbox| {
                let m = inbox
                    .active
                    .get_mut(&id)
                    .filter(|m| active(m, player, now))
                    .ok_or_else(missing)?;
                let gift = m.mail.attachment.ok_or_else(missing)?;
                if m.claim == Claim::Available {
                    m.claim = Claim::Pending
                }
                Ok((gift, m.claim))
            })
            .await?;
        if let Claim::Posted(receipt) = claim {
            return Ok(receipt);
        }
        let a = self.gift(gift).await?;
        // The reservation is durable before this external effect. Do not
        // include the attempt time or connection generation in the key.
        let request = format!("{key}:{id}");
        let receipt = economy
            .credit(player, a.currency, a.amount, &request, "mail")
            .await?
            .operation_id;
        self.0
            .update(&key, |inbox: &mut Inbox| {
                let m = inbox.active.get_mut(&id).ok_or_else(missing)?;
                if m.mail.player != player
                    || m.mail.attachment != Some(gift)
                    || !(m.claim == Claim::Pending || m.claim == Claim::Posted(receipt))
                {
                    return Err(ErrorKind::InvalidData.into());
                }
                m.claim = Claim::Posted(receipt);
                Ok(receipt)
            })
            .await
    }
    /// Remove the body but suppress redelivery until expiry. Unconfirmed attachments cannot be deleted.
    pub async fn delete(&self, player: Player, id: u64) -> io::Result<bool> {
        self.0
            .update(&key(player), |inbox: &mut Inbox| {
                if inbox.retired.contains_key(&id) {
                    return Ok(false);
                }
                let m = inbox
                    .active
                    .get_mut(&id)
                    .filter(|m| m.mail.player == player)
                    .ok_or_else(missing)?;
                if m.mail.attachment.is_some() && !matches!(m.claim, Claim::Posted(_)) {
                    return Err(ErrorKind::WouldBlock.into());
                }
                inbox.retired.insert(id, m.mail.expires_at);
                inbox.active.remove(&id);
                Ok(true)
            })
            .await
    }
    /// Purge expired entries while retaining all pending claims for reconciliation.
    pub async fn purge_expired(&self, player: Player, now: u64) -> io::Result<usize> {
        self.0
            .update(&key(player), |inbox: &mut Inbox| {
                let before = inbox.active.len() + inbox.retired.len();
                inbox.retired.retain(|_, until| *until > now);
                inbox
                    .active
                    .retain(|_, m| m.mail.expires_at > now || m.claim == Claim::Pending);
                Ok(before - inbox.active.len() - inbox.retired.len())
            })
            .await
    }
}
