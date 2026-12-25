//! Small-realm social state. Call with verified identities and trusted server
//! time. The host authorizes staff operations and keeps message bodies private.
//! One bounded CAS record keeps relationships and group membership atomic.
use crate::{
    gateway::identity::Identity,
    matchmaking::MatchRequest,
    moderation::{ModerationService, PenaltyKind, Subject},
    profile::Store,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    io::{self, ErrorKind::*},
};

/// One membership per kind and character.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy, Debug)]
pub enum GroupKind {
    /// At most eight players, accepted together into matchmaking.
    Party,
    /// At most 64 players.
    Guild,
}
#[derive(Serialize, Deserialize)]
struct Group {
    kind: GroupKind,
    limit: usize,
    owner: u64,
    members: BTreeSet<u64>,
    invited: BTreeSet<u64>,
}

/// Scoped conversation target.
#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy, Debug)]
pub enum Channel {
    /// One friend identified by character ID.
    Direct(u64),
    /// A party or guild in this realm.
    Group(u64),
}

/// An authorized message. Do not log its body.
#[derive(Clone, Serialize, Deserialize)]
pub struct Chat {
    /// Realm-local message cursor.
    pub id: u64,
    /// Verified author.
    pub sender: u64,
    /// Original destination.
    pub channel: Channel,
    /// Trusted server timestamp.
    pub at: u64,
    /// Plain text. Escape for the presentation context.
    pub body: String,
}
#[derive(Serialize, Deserialize)]
struct Delivery {
    chat: Chat,
    recipients: BTreeSet<u64>,
}

/// Restricted evidence retained independently of rolling conversation history.
#[derive(Serialize, Deserialize, Clone)]
pub struct Report {
    /// Immutable case number.
    pub id: u64,
    /// Reporting participant.
    pub reporter: u64,
    /// Host-defined reason code.
    pub reason: u16,
    /// Snapshot of the reported message.
    pub evidence: Chat,
    /// Authenticated reviewer and outcome code. No automatic punishment.
    pub decision: Option<(u64, u16)>,
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    requests: BTreeSet<(u64, u64)>,
    friends: BTreeSet<(u64, u64)>,
    blocks: BTreeSet<(u64, u64)>,
    next_group: u64,
    groups: BTreeMap<u64, Group>,
    next_message: u64,
    messages: VecDeque<Delivery>,
    // Last sender sequence, message ID, trusted window and count.
    limits: BTreeMap<u64, (u64, u64, u64, u8)>,
    reports: BTreeMap<u64, Report>,
    next_report: u64,
}
fn pair(a: u64, b: u64) -> (u64, u64) {
    (a.min(b), a.max(b))
}
impl State {
    fn blocked(&self, a: u64, b: u64) -> bool {
        self.blocks.contains(&(a, b)) || self.blocks.contains(&(b, a))
    }
    fn enrolled(&self, who: u64, kind: GroupKind) -> bool {
        self.groups
            .values()
            .any(|g| g.kind == kind && g.members.contains(&who))
    }
    fn visible(&self, delivery: &Delivery, who: u64) -> bool {
        delivery.recipients.contains(&who) && !self.blocked(who, delivery.chat.sender)
    }
    fn unlink(&mut self, a: u64, b: u64) {
        self.friends.remove(&pair(a, b));
        self.requests.remove(&(a, b));
        self.requests.remove(&(b, a));
    }
}

/// Per-host switches for social activity. Existing relationships and evidence
/// survive changes. Use the same policy on all replicas serving the realm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SocialFeatures {
    /// Friend requests, lists and direct messaging.
    pub friends: bool,
    /// Party membership, group sends and matchmaking.
    pub parties: bool,
    /// Guild membership and group sends.
    pub guilds: bool,
    /// Sending and reading chat. Reporting and review remain available.
    pub chat: bool,
}

impl Default for SocialFeatures {
    fn default() -> Self {
        Self {
            friends: true,
            parties: true,
            guilds: true,
            chat: true,
        }
    }
}

impl SocialFeatures {
    fn require_friends(self) -> io::Result<()> {
        self.friends.then_some(()).ok_or_else(|| Unsupported.into())
    }

    fn require_group(self, kind: GroupKind) -> io::Result<()> {
        match kind {
            GroupKind::Party if self.parties => Ok(()),
            GroupKind::Guild if self.guilds => Ok(()),
            _ => Err(Unsupported.into()),
        }
    }
}

/// Realm-local service. Use a dedicated Store shared with moderation.
pub struct Social {
    store: Store,
    scope: (u32, u32),
    key: String,
    moderation: ModerationService,
    features: SocialFeatures,
}
impl Social {
    /// Bind to one nonzero region and realm.
    ///
    /// # Errors
    ///
    /// Requires nonzero region and realm identifiers.
    pub fn new(store: Store, region: u32, realm: u32) -> io::Result<Self> {
        if region == 0 || realm == 0 {
            return Err(InvalidInput.into());
        }
        Ok(Self {
            features: SocialFeatures::default(),
            moderation: ModerationService::new(store.clone()),
            store,
            scope: (region, realm),
            key: format!("social:v1:{region}:{realm}"),
        })
    }
    /// Restrict the default full service. Disabled operations return
    /// `Unsupported`. Players can always remove a friendship, leave, block
    /// or report an earlier delivery. Chat history retains its audience.
    pub fn with_features(mut self, features: SocialFeatures) -> Self {
        self.features = features;
        self
    }

    fn user(&self, id: Identity) -> io::Result<u64> {
        id.validate()?;
        if (id.region_id, id.realm_id) != self.scope {
            return Err(PermissionDenied.into());
        }
        Ok(id.user_id)
    }
    fn peers(&self, id: Identity, target: u64) -> io::Result<u64> {
        let me = self.user(id)?;
        if me == target || target == 0 {
            return Err(InvalidInput.into());
        }
        Ok(me)
    }
    async fn read(&self) -> io::Result<State> {
        self.store.read(&self.key).await
    }
    async fn update<T>(&self, change: impl Fn(&mut State) -> io::Result<T>) -> io::Result<T> {
        self.store.update(&self.key, change).await
    }

    /// Request friendship without adding the recipient until acceptance.
    ///
    /// # Errors
    ///
    /// Rejects disabled friendships, invalid peers, blocked contact and an exhausted request
    /// budget.
    pub async fn request(&self, id: Identity, target: u64) -> io::Result<bool> {
        self.features.require_friends()?;
        let me = self.peers(id, target)?;
        self.update(|s| {
            if s.blocked(me, target) {
                return Err(PermissionDenied.into());
            }
            if s.friends.contains(&pair(me, target)) || s.requests.contains(&(me, target)) {
                return Ok(false);
            }
            if s.requests.len() >= 4096 {
                return Err(StorageFull.into());
            }
            Ok(s.requests.insert((me, target)))
        })
        .await
    }
    /// Accept a pending request addressed to this player.
    ///
    /// # Errors
    ///
    /// Requires enabled friendships and an addressed, unblocked invitation. A full relationship
    /// set rejects the change.
    pub async fn accept(&self, id: Identity, from: u64) -> io::Result<bool> {
        self.features.require_friends()?;
        let me = self.peers(id, from)?;
        self.update(|s| {
            if s.friends.contains(&pair(me, from)) {
                return Ok(false);
            }
            if s.blocked(me, from) || !s.requests.remove(&(from, me)) {
                return Err(PermissionDenied.into());
            }
            if s.friends.len() >= 4096 {
                return Err(StorageFull.into());
            }
            s.requests.remove(&(me, from));
            Ok(s.friends.insert(pair(me, from)))
        })
        .await
    }
    /// Read pending senders in this realm.
    ///
    /// # Errors
    ///
    /// Fails if friendships are disabled, the identity is outside this realm or the
    /// relationship record cannot be read.
    pub async fn requests(&self, id: Identity) -> io::Result<Vec<u64>> {
        self.features.require_friends()?;
        let me = self.user(id)?;
        Ok(self
            .read()
            .await?
            .requests
            .into_iter()
            .filter_map(|(a, b)| (b == me).then_some(a))
            .collect())
    }
    /// Return both directions of accepted relationships.
    ///
    /// # Errors
    ///
    /// Rejects disabled friendships or an invalid scoped identity. Propagates store errors.
    pub async fn friends(&self, id: Identity) -> io::Result<Vec<u64>> {
        self.features.require_friends()?;
        let me = self.user(id)?;
        Ok(self
            .read()
            .await?
            .friends
            .into_iter()
            .filter_map(|(a, b)| {
                if a == me {
                    Some(b)
                } else if b == me {
                    Some(a)
                } else {
                    None
                }
            })
            .collect())
    }
    /// Decline, withdraw or remove a friendship.
    ///
    /// # Errors
    ///
    /// Rejects invalid peers and failed writes. Removal remains available when friendship
    /// creation is disabled.
    pub async fn remove(&self, id: Identity, target: u64) -> io::Result<()> {
        let me = self.peers(id, target)?;
        self.update(|s| {
            s.unlink(me, target);
            Ok(())
        })
        .await
    }
    /// Atomically remove friendship and prevent contact in both directions.
    ///
    /// # Errors
    ///
    /// Rejects invalid peers or an exhausted block list. A failed update must be reconciled
    /// before assuming contact is blocked.
    pub async fn block(&self, id: Identity, target: u64) -> io::Result<bool> {
        let me = self.peers(id, target)?;
        self.update(|s| {
            if !s.blocks.contains(&(me, target)) && s.blocks.len() >= 4096 {
                return Err(StorageFull.into());
            }
            s.unlink(me, target);
            for g in s.groups.values_mut() {
                if g.members.contains(&me) {
                    g.invited.remove(&target);
                }
                if g.members.contains(&target) {
                    g.invited.remove(&me);
                }
            }
            Ok(s.blocks.insert((me, target)))
        })
        .await
    }
    /// Remove only this player's block. Previous friendships remain removed.
    ///
    /// # Errors
    ///
    /// Rejects invalid peers and propagates storage failures. Removing a block never restores
    /// withdrawn invitations.
    pub async fn unblock(&self, id: Identity, target: u64) -> io::Result<bool> {
        let me = self.peers(id, target)?;
        self.update(|s| Ok(s.blocks.remove(&(me, target)))).await
    }

    /// Start a group as its first member and leader.
    ///
    /// # Errors
    ///
    /// Rejects a disabled group type, invalid capacity, duplicate membership or exhausted group
    /// storage.
    pub async fn create(&self, id: Identity, kind: GroupKind, limit: usize) -> io::Result<u64> {
        self.features.require_group(kind)?;
        let me = self.user(id)?;
        if !(2..=match kind {
            GroupKind::Party => 8,
            GroupKind::Guild => 64,
        })
            .contains(&limit)
        {
            return Err(InvalidInput.into());
        }
        self.update(|s| {
            if s.enrolled(me, kind) {
                return Err(AlreadyExists.into());
            }
            if s.groups.len() >= 128 {
                return Err(StorageFull.into());
            }
            s.next_group = s.next_group.checked_add(1).ok_or(StorageFull)?;
            s.groups.insert(
                s.next_group,
                Group {
                    kind,
                    limit,
                    owner: me,
                    members: [me].into(),
                    invited: BTreeSet::new(),
                },
            );
            Ok(s.next_group)
        })
        .await
    }
    /// Leader-only invitation to an unblocked player.
    ///
    /// # Errors
    ///
    /// Requires an enabled group and its current leader. Blocks or exhausted membership and
    /// invitation limits prevent invitations.
    pub async fn invite(&self, id: Identity, group: u64, target: u64) -> io::Result<bool> {
        let me = self.peers(id, target)?;
        self.update(|s| {
            let g = s.groups.get(&group).ok_or(NotFound)?;
            self.features.require_group(g.kind)?;
            if g.owner != me || g.members.iter().any(|m| s.blocked(*m, target)) {
                return Err(PermissionDenied.into());
            }
            if g.invited.contains(&target) || g.members.contains(&target) {
                return Ok(false);
            }
            if g.invited.len() >= 64 || g.members.len() >= g.limit {
                return Err(StorageFull.into());
            }
            Ok(s.groups
                .get_mut(&group)
                .ok_or(NotFound)?
                .invited
                .insert(target))
        })
        .await
    }
    /// Recheck invitation, blocks and capacity at acceptance.
    ///
    /// # Errors
    ///
    /// Rejects a missing invitation, disabled group, blocked contact, conflicting membership or
    /// lack of capacity.
    pub async fn join(&self, id: Identity, group: u64) -> io::Result<bool> {
        let me = self.user(id)?;
        self.update(|s| {
            let g = s.groups.get(&group).ok_or(NotFound)?;
            self.features.require_group(g.kind)?;
            if g.members.contains(&me) {
                return Ok(false);
            }
            if !g.invited.contains(&me) || g.members.iter().any(|m| s.blocked(*m, me)) {
                return Err(PermissionDenied.into());
            }
            if s.enrolled(me, g.kind) {
                return Err(AlreadyExists.into());
            }
            if g.members.len() >= g.limit {
                return Err(StorageFull.into());
            }
            let g = s.groups.get_mut(&group).ok_or(NotFound)?;
            g.invited.remove(&me);
            Ok(g.members.insert(me))
        })
        .await
    }
    /// Leave, transferring leadership to the lowest remaining ID or disbanding.
    ///
    /// # Errors
    ///
    /// Requires a current member and an existing group. Exit remains available when new
    /// membership is disabled.
    pub async fn leave(&self, id: Identity, group: u64) -> io::Result<()> {
        let me = self.user(id)?;
        self.update(|s| {
            let g = s.groups.get_mut(&group).ok_or(NotFound)?;
            if !g.members.remove(&me) {
                return Err(PermissionDenied.into());
            }
            if let Some(&next) = g.members.first() {
                if g.owner == me {
                    g.owner = next;
                    g.invited.clear();
                }
            } else {
                s.groups.remove(&group);
            }
            Ok(())
        })
        .await
    }
    /// Read the roster only as a current member.
    ///
    /// # Errors
    ///
    /// Fails for disabled or missing groups and for callers outside the current roster.
    pub async fn members(&self, id: Identity, group: u64) -> io::Result<Vec<u64>> {
        let me = self.user(id)?;
        let mut s = self.read().await?;
        let g = s.groups.remove(&group).ok_or(NotFound)?;
        self.features.require_group(g.kind)?;
        if !g.members.contains(&me) {
            return Err(PermissionDenied.into());
        }
        Ok(g.members.into_iter().collect())
    }
    /// Build a whole-party ticket with roles in ascending member order.
    ///
    /// # Errors
    ///
    /// Rejects disabled parties, invalid mode or role counts and unauthorized rosters.
    /// Revalidate the roster when the host accepts the ticket.
    pub async fn match_request(
        &self,
        id: Identity,
        group: u64,
        mode: u32,
        roles: &[u16],
    ) -> io::Result<MatchRequest> {
        self.features.require_group(GroupKind::Party)?;
        let me = self.user(id)?;
        let s = self.read().await?;
        let g = s.groups.get(&group).ok_or(NotFound)?;
        if g.kind != GroupKind::Party
            || g.owner != me
            || g.members
                .iter()
                .any(|a| g.members.iter().any(|b| s.blocked(*a, *b)))
        {
            return Err(PermissionDenied.into());
        }
        if roles.len() != g.members.len() || mode == 0 {
            return Err(InvalidInput.into());
        }
        Ok(MatchRequest {
            mode,
            members: g
                .members
                .iter()
                .zip(roles)
                .map(|(&n, &r)| ((self.scope.0, self.scope.1, n), r))
                .collect(),
        })
    }

    /// Deliver to a snapshot of authorized recipients. Use trusted Unix seconds
    /// and a strictly increasing per-sender sequence, retrying identical inputs.
    ///
    /// # Errors
    ///
    /// Rejects invalid text, disabled channels, unauthorized recipients and moderation
    /// restrictions. Rate limiting returns `WouldBlock`. Reuse the same sequence and content
    /// only for an identical retry.
    pub async fn send(
        &self,
        id: Identity,
        channel: Channel,
        sequence: u64,
        body: &str,
        now: u64,
    ) -> io::Result<u64> {
        let me = self.user(id)?;
        if !self.features.chat || matches!(channel, Channel::Direct(_)) && !self.features.friends {
            return Err(Unsupported.into());
        }
        if sequence == 0
            || now == 0
            || body.trim().is_empty()
            || body.len() > 512
            || body.chars().any(char::is_control)
        {
            return Err(InvalidInput.into());
        }
        self.moderation.check_identity(id).await?;
        for subject in [
            Subject::Account(id.account_id),
            Subject::Player(id.region_id, id.realm_id, me),
        ] {
            if self
                .moderation
                .is_restricted(&subject, PenaltyKind::Mute)
                .await?
            {
                return Err(PermissionDenied.into());
            }
        }
        self.update(|s| {
            let recipients = match channel {
                Channel::Direct(to) => {
                    if !s.friends.contains(&pair(me, to)) || s.blocked(me, to) {
                        return Err(PermissionDenied.into());
                    }
                    [me, to].into()
                }
                Channel::Group(group) => {
                    let g = s.groups.get(&group).ok_or(NotFound)?;
                    self.features.require_group(g.kind)?;
                    if !g.members.contains(&me) {
                        return Err(PermissionDenied.into());
                    }
                    g.members
                        .iter()
                        .copied()
                        .filter(|to| !s.blocked(me, *to))
                        .collect()
                }
            };
            if !s.limits.contains_key(&me) && s.limits.len() >= 4096 {
                return Err(StorageFull.into());
            }
            let (last, number, at, count) = s.limits.entry(me).or_default();
            if sequence <= *last {
                if sequence == *last
                    && s.messages.iter().any(|d| {
                        d.chat.id == *number && d.chat.channel == channel && d.chat.body == body
                    })
                {
                    return Ok(*number);
                }
                return Err(AlreadyExists.into());
            }
            if now < *at || now == *at && *count >= 5 {
                return Err(WouldBlock.into());
            }
            *count = if now == *at { *count + 1 } else { 1 };
            *at = now;
            s.next_message = s.next_message.checked_add(1).ok_or(StorageFull)?;
            *number = s.next_message;
            *last = sequence;
            let chat = Chat {
                id: *number,
                sender: me,
                channel,
                body: body.into(),
                at: now,
            };
            if s.messages.len() >= 512 {
                s.messages.pop_front();
            }
            s.messages.push_back(Delivery { chat, recipients });
            Ok(*number)
        })
        .await
    }

    /// Read at most 64 visible messages after the exclusive cursor.
    ///
    /// # Errors
    ///
    /// Requires enabled chat, a scoped identity and a page size in 1..=64.
    pub async fn messages(&self, id: Identity, after: u64, limit: usize) -> io::Result<Vec<Chat>> {
        if !self.features.chat {
            return Err(Unsupported.into());
        }
        let me = self.user(id)?;
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        let s = self.read().await?;
        Ok(s.messages
            .iter()
            .filter(|d| d.chat.id > after && s.visible(d, me))
            .take(limit)
            .map(|d| d.chat.clone())
            .collect())
    }
    /// Preserve evidence once per participant and message, even after a later block.
    ///
    /// # Errors
    ///
    /// Requires a positive reason and a retained message addressed to the reporter by another
    /// player. A conflicting reason or full queue fails.
    pub async fn report(&self, id: Identity, message: u64, reason: u16) -> io::Result<bool> {
        let me = self.user(id)?;
        if reason == 0 {
            return Err(InvalidInput.into());
        }
        self.update(|s| {
            if let Some(r) = s
                .reports
                .values()
                .find(|r| r.reporter == me && r.evidence.id == message)
            {
                return if r.reason == reason {
                    Ok(false)
                } else {
                    Err(AlreadyExists.into())
                };
            }
            let delivery = s
                .messages
                .iter()
                .find(|d| d.chat.id == message)
                .ok_or(NotFound)?;
            if delivery.chat.sender == me || !delivery.recipients.contains(&me) {
                return Err(PermissionDenied.into());
            }
            if s.reports.len() >= 512 {
                return Err(StorageFull.into());
            }
            s.next_report = s.next_report.checked_add(1).ok_or(StorageFull)?;
            s.reports.insert(
                s.next_report,
                Report {
                    id: s.next_report,
                    reporter: me,
                    reason,
                    evidence: delivery.chat.clone(),
                    decision: None,
                },
            );
            Ok(true)
        })
        .await
    }
    /// Restricted staff-only review queue. The host must authenticate staff first.
    ///
    /// # Errors
    ///
    /// Requires a page size in 1..=64 and a readable realm record. The caller must enforce
    /// staff authorization before invoking this method.
    pub async fn reports(&self, after: u64, limit: usize) -> io::Result<Vec<Report>> {
        if !(1..=64).contains(&limit) {
            return Err(InvalidInput.into());
        }
        Ok(self
            .read()
            .await?
            .reports
            .into_values()
            .filter(|r| r.id > after)
            .take(limit)
            .collect())
    }
    /// Record a verified staff decision, retaining immutable attribution.
    ///
    /// # Errors
    ///
    /// Requires a nonzero operator and outcome and an existing report. Changing an earlier
    /// attribution or outcome returns `AlreadyExists`.
    pub async fn review(&self, case: u64, operator: u64, outcome: u16) -> io::Result<bool> {
        if operator == 0 || outcome == 0 {
            return Err(InvalidInput.into());
        }
        self.update(|s| {
            let r = s.reports.get_mut(&case).ok_or(NotFound)?;
            if let Some(old) = r.decision {
                return if old == (operator, outcome) {
                    Ok(false)
                } else {
                    Err(AlreadyExists.into())
                };
            }
            r.decision = Some((operator, outcome));
            Ok(true)
        })
        .await
    }
}
