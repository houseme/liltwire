//! Revision-pinned tasks and achievements consuming authoritative domain events.
use async_trait::async_trait;
use liltwire_economy::Economy;
use liltwire_eventbus::{Event, EventEnvelope, Subscriber};
use liltwire_profile::{Player, Store};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    sync::Arc,
};

/// Trusted contribution to a metric at the event's occurrence time.
#[derive(Clone, Serialize, Deserialize)]
pub struct Activity {
    /// Scoped character.
    pub player: Player,
    /// Configured activity key.
    pub metric: u32,
    /// Positive increment.
    pub amount: u64,
    /// Pinned rule revision at production.
    pub revision: u64,
}
impl Event for Activity {
    const TOPIC: &'static str = "game.activity";
    const VERSION: u32 = 1;
}
/// Deterministic UTC boundaries.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Period {
    /// First completion is a permanent achievement.
    Lifetime,
    /// Reset at midnight.
    Daily,
    /// Reset Monday at midnight.
    Weekly,
    /// Unix seconds, inclusive start and exclusive end.
    Season {
        /// Opening timestamp.
        start: u64,
        /// Closing timestamp.
        end: u64,
    },
}
impl Period {
    fn window(self, at: u64) -> Option<String> {
        match self {
            Self::Daily => Some(format!("d{}", at / 86400)),
            Self::Weekly => Some(format!("w{}", (at / 86400 + 3) / 7)),
            Self::Lifetime => Some("life".into()),
            Self::Season { start, end } => (start..end).contains(&at).then(|| format!("s{start}")),
        }
    }
}
/// One counter and its credit on completion.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDefinition {
    /// Unique task key.
    pub id: u32,
    /// Accepted activity metric.
    pub metric: u32,
    /// Required count, capped at 65,536.
    pub target: u64,
    /// Window calculation.
    pub period: Period,
    /// Award currency.
    pub currency: u32,
    /// Amount credited on successful claim.
    pub amount: u64,
}
/// Load one immutable snapshot from the application's configuration center.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rules {
    /// Positive publication revision.
    pub revision: u64,
    /// Tasks and lifetime achievements.
    pub tasks: Vec<TaskDefinition>,
}
/// Read model of one task in a single window.
#[derive(Default, Clone, Copy, Serialize, Deserialize)]
pub struct ProgressState {
    /// Progress, capped at the target.
    pub count: u64,
    /// Confirmed economy operation.
    pub receipt: Option<u64>,
}
#[derive(Serialize, Deserialize)]
struct Counter {
    task: TaskDefinition,
    seen: BTreeSet<[u8; 16]>,
    state: ProgressState,
}
/// A consumer for one rules snapshot. Keep previous revisions for late events.
#[derive(Clone)]
pub struct Progression {
    store: Store,
    rules: Arc<Rules>,
}
fn key(p: Player, id: u32, window: &str) -> String {
    format!("progress:{}:{}:{}:{id}:{window}", p.0, p.1, p.2)
}
impl Progression {
    /// Validate once before switching to this consumer at a tick boundary.
    pub fn new(store: Store, rules: Rules) -> io::Result<Self> {
        let mut ids = BTreeSet::new();
        if rules.revision == 0
            || rules.tasks.len() > 256
            || rules.tasks.iter().any(|t| {
                t.id == 0
                    || !ids.insert(t.id)
                    || t.metric == 0
                    || !(1..=65536).contains(&t.target)
                    || t.currency == 0
                    || t.amount == 0
                    || matches!(t.period,Period::Season{start,end} if start>=end)
            })
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            store,
            rules: Arc::new(rules),
        })
    }
    /// Advance matching tasks. Partial failure is safe to replay with the same envelope.
    ///
    /// Each task has its own CAS record. Use the event's original rule
    /// revision and occurrence time even after publishing new definitions.
    pub async fn advance_event(&self, event: &EventEnvelope) -> io::Result<()> {
        let a = event.read::<Activity>()?;
        let at = u64::try_from(event.occurred_at).map_err(|_| ErrorKind::InvalidData)?;
        if a.revision != self.rules.revision
            || a.metric == 0
            || a.amount == 0
            || matches!(a.player, (0, _, _) | (_, 0, _) | (_, _, 0))
        {
            return Err(ErrorKind::InvalidData.into());
        }
        for task in self.rules.tasks.iter().filter(|t| t.metric == a.metric) {
            let Some(window) = task.period.window(at) else {
                continue;
            };
            self.store
                .update(
                    &key(a.player, task.id, &window),
                    |slot: &mut Option<Counter>| {
                        let c = slot.get_or_insert_with(|| Counter {
                            task: task.clone(),
                            seen: BTreeSet::new(),
                            state: ProgressState::default(),
                        });
                        if &c.task != task {
                            return Err(ErrorKind::InvalidData.into());
                        }
                        if c.state.count < task.target && c.seen.insert(*event.id.as_bytes()) {
                            c.state.count = c.state.count.saturating_add(a.amount).min(task.target);
                            if c.state.count == task.target {
                                // Progress is capped permanently for this window.
                                // Future deliveries cannot increase it again.
                                c.seen.clear()
                            }
                        }
                        Ok(())
                    },
                )
                .await?;
        }
        Ok(())
    }
    async fn load(
        &self,
        p: Player,
        id: u32,
        at: u64,
    ) -> io::Result<(String, ProgressState, &TaskDefinition)> {
        let task = self
            .rules
            .tasks
            .iter()
            .find(|t| t.id == id)
            .ok_or(ErrorKind::NotFound)?;
        let k = key(
            p,
            id,
            &task.period.window(at).ok_or(ErrorKind::InvalidInput)?,
        );
        let state = match self.store.read::<Option<Counter>>(&k).await? {
            None => ProgressState::default(),
            Some(c) if &c.task == task => c.state,
            _ => return Err(ErrorKind::InvalidData.into()),
        };
        Ok((k, state, task))
    }
    /// Read progress for the window containing at.
    pub async fn query_progress(&self, p: Player, id: u32, at: u64) -> io::Result<ProgressState> {
        Ok(self.load(p, id, at).await?.1)
    }
    /// Identify lifetime achievements reached by this character.
    pub async fn evaluate_achievements(&self, p: Player) -> io::Result<Vec<u32>> {
        let mut result = vec![];
        for t in self
            .rules
            .tasks
            .iter()
            .filter(|t| t.period == Period::Lifetime)
        {
            if self.query_progress(p, t.id, 0).await?.count == t.target {
                result.push(t.id)
            }
        }
        Ok(result)
    }
    /// Credits are idempotent per player, task and window, including after ambiguous errors.
    pub async fn claim_reward(
        &self,
        p: Player,
        id: u32,
        at: u64,
        economy: &dyn Economy,
    ) -> io::Result<u64> {
        let (k, state, task) = self.load(p, id, at).await?;
        if state.count < task.target {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if let Some(receipt) = state.receipt {
            return Ok(receipt);
        }
        let receipt = economy
            .credit(p, task.currency, task.amount, &k, "task")
            .await?
            .operation_id;
        self.store
            .update(&k, |slot: &mut Option<Counter>| {
                let c = slot.as_mut().ok_or(ErrorKind::NotFound)?;
                if &c.task != task
                    || c.state.count != task.target
                    || c.state.receipt.is_some_and(|r| r != receipt)
                {
                    return Err(ErrorKind::InvalidData.into());
                }
                c.state.receipt = Some(receipt);
                Ok(receipt)
            })
            .await
    }
}
#[async_trait]
impl Subscriber for Progression {
    async fn consume(&self, event: &EventEnvelope) -> io::Result<()> {
        self.advance_event(event).await
    }
}
