use super::*;
use async_trait::async_trait;
use liltwire_economy::Economy;
use liltwire_moderation::{ModerationService, Penalty, PenaltyKind, Subject};
use liltwire_profile::{Player, ProfileStore};

/// Authorized domain action with explicit target and scope.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Action {
    /// Read the public operator view.
    Inspect {
        /// Character to inspect.
        player: Player,
    },
    /// Send an approved template.
    Mail {
        /// Verified recipient.
        player: Player,
        /// Host-approved template number.
        template: u32,
    },
    /// Credit a bounded batch with stable per-recipient keys.
    Reward {
        /// Up to 64 distinct scoped recipients.
        players: Vec<Player>,
        /// Positive currency catalog number.
        currency: u32,
        /// Units per recipient.
        amount: u64,
    },
    /// Set the character level using optimistic concurrency.
    SetLevel {
        /// Character to update.
        player: Player,
        /// Required profile revision.
        expected: u64,
        /// Replacement level.
        level: u32,
    },
    /// Disconnect the exact session without touching replacements.
    Kick {
        /// Session UUID as an integer.
        session: u128,
    },
    /// Restrict an account and notify the host.
    Ban {
        /// Account whose characters are affected.
        account: u64,
        /// Numeric classification for review.
        reason: u16,
        /// Lifetime in seconds, absent for a permanent ban.
        seconds: Option<u32>,
    },
    /// Release one previously issued sanction.
    Lift {
        /// Owner of the sanction.
        account: u64,
        /// Original sanction ID.
        penalty: u64,
    },
    /// Start a host-controlled room transfer.
    Move {
        /// Global room ID.
        room: u64,
        /// Required ownership generation.
        epoch: u64,
        /// Target node.
        destination: u64,
    },
    /// Retire a room through the host.
    Drain {
        /// Global room ID.
        room: u64,
        /// Required ownership generation.
        epoch: u64,
    },
}
impl Action {
    pub(super) fn allowed(&self, role: Permission) -> bool {
        match role {
            Permission::None => false,
            Permission::Support => matches!(self, Self::Inspect { .. } | Self::Mail { .. }),
            Permission::Operations => matches!(
                self,
                Self::Inspect { .. }
                    | Self::Mail { .. }
                    | Self::SetLevel { .. }
                    | Self::Reward { .. }
            ),
            Permission::Admin => true,
        }
    }
    pub(super) fn dangerous(&self) -> bool {
        !matches!(self, Self::Inspect { .. } | Self::Mail { .. })
    }
    pub(super) fn targets(&self) -> io::Result<u32> {
        let valid = |&(r, w, p): &Player| r > 0 && w > 0 && p > 0;
        let ok = match self {
            Self::Inspect { player } => valid(player),
            Self::Mail { player, template } => valid(player) && *template != 0,
            Self::Reward {
                players,
                currency,
                amount,
            } => {
                if (1..=64).contains(&players.len())
                    && players.iter().all(valid)
                    && players
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        == players.len()
                    && *currency > 0
                    && *amount > 0
                {
                    return Ok(players.len() as u32);
                }
                false
            }
            Self::SetLevel {
                player,
                expected,
                level,
            } => valid(player) && *expected > 0 && *level > 0,
            Self::Kick { session } => *session > 0,
            Self::Ban {
                account,
                reason,
                seconds,
            } => *account > 0 && *reason > 0 && *seconds != Some(0),
            Self::Lift { account, penalty } => *account > 0 && *penalty > 0,
            Self::Move {
                room,
                epoch,
                destination,
            } => *room > 0 && *epoch > 0 && *destination > 0,
            Self::Drain { room, epoch } => *room > 0 && *epoch > 0,
        };
        if ok {
            Ok(1)
        } else {
            Err(ErrorKind::InvalidInput.into())
        }
    }
    pub(super) fn describe(&self) -> (&'static str, String) {
        match self {
            Self::Inspect { player } => ("inspect", format!("{player:?}")),
            Self::Mail { player, .. } => ("mail", format!("{player:?}")),
            Self::Reward { players, .. } => ("reward", format!("{players:?}")),
            Self::SetLevel { player, .. } => ("level", format!("{player:?}")),
            Self::Kick { session } => ("kick", session.to_string()),
            Self::Ban { account, .. } => ("ban", account.to_string()),
            Self::Lift { account, .. } => ("lift", account.to_string()),
            Self::Move { room, .. } => ("move", room.to_string()),
            Self::Drain { room, .. } => ("drain", room.to_string()),
        }
    }
}

/// Trusted adapter. Implementations must deduplicate effects by request_id.
#[async_trait]
pub trait OpsService: Send + Sync {
    /// Return the current revision and optional level.
    async fn inspect(&self, player: Player) -> io::Result<(u64, Option<i64>)>;
    /// Apply the audited intent using stable downstream effect IDs.
    async fn apply(&self, intent: &AuditRecord, action: &Action) -> io::Result<Outcome>;
}
/// Supply host-specific routing and template actions. Recheck the exact
/// session or room epoch at commit. Persist the result by operation ID.
#[async_trait]
pub trait HostActions: Send + Sync {
    /// Execute the deployment-specific effect with request deduplication.
    async fn perform(&self, intent: &AuditRecord, action: &Action) -> io::Result<()>;
}
/// Domain adapter for the standard operator actions.
pub struct Domains {
    /// Character ownership and versioned attributes.
    pub profiles: ProfileStore,
    /// Shared ledger used for batch awards.
    pub economy: Arc<dyn Economy>,
    /// Sanction state persisted before notification.
    pub moderation: ModerationService,
    /// Deployment-specific side effects.
    pub host: Arc<dyn HostActions>,
}
#[async_trait]
impl OpsService for Domains {
    async fn inspect(&self, player: Player) -> io::Result<(u64, Option<i64>)> {
        let profile = self
            .profiles
            .get(player)
            .await?
            .ok_or(ErrorKind::NotFound)?;
        Ok((profile.revision, profile.attributes.get("level").copied()))
    }
    async fn apply(&self, intent: &AuditRecord, action: &Action) -> io::Result<Outcome> {
        let id = intent.request_id;
        let mut result = Outcome {
            affected: action.targets()?,
            reference: id,
        };
        match action {
            Action::Inspect { .. } => return Err(ErrorKind::InvalidInput.into()),
            Action::Reward {
                players,
                currency,
                amount,
            } => {
                for (index, player) in players.iter().enumerate() {
                    let key = format!("gm:{id}:{index}");
                    result.reference = self
                        .economy
                        .credit(*player, *currency, *amount, &key, "gm")
                        .await?
                        .operation_id;
                }
            }
            Action::SetLevel {
                player,
                expected,
                level,
            } => {
                let mut p = self
                    .profiles
                    .get(*player)
                    .await?
                    .ok_or(ErrorKind::NotFound)?;
                let revision = expected.checked_add(1).ok_or(ErrorKind::InvalidInput)?;
                let level = i64::from(*level);
                if p.revision == *expected {
                    p.attributes.insert("level".into(), level);
                    p.revision = revision;
                    p.updated_at = p.updated_at.max(intent.started);
                    if !self
                        .profiles
                        .put_compare_and_swap(Some(*expected), &p)
                        .await?
                    {
                        return Err(ErrorKind::WouldBlock.into());
                    }
                } else if p.revision != revision || p.attributes.get("level") != Some(&level) {
                    return Err(ErrorKind::AlreadyExists.into());
                }
                result.reference = revision;
            }
            Action::Ban {
                account,
                reason,
                seconds,
            } => {
                let record = self
                    .moderation
                    .apply_penalty(Penalty {
                        id,
                        subject: Subject::Account(*account),
                        kind: PenaltyKind::Ban,
                        reason_code: *reason,
                        issued_at: intent.started,
                        expires_at: seconds.map(|s| intent.started + u64::from(s)),
                        issued_by: intent.operator,
                        incident: id,
                    })
                    .await?;
                if record.active(timestamp()?) {
                    self.host.perform(intent, action).await?
                }
            }
            Action::Lift { account, penalty } => {
                self.moderation
                    .lift_penalty(&Subject::Account(*account), *penalty, intent.operator)
                    .await?;
            }
            _ => self.host.perform(intent, action).await?,
        }
        Ok(result)
    }
}
