use super::*;
use std::{collections::BTreeMap, ops::Range};
/// Statistics for one level in a half-open time window.
#[derive(Default, Debug)]
pub struct Metrics {
    /// Entry events, including repeated visits.
    pub enters: u64,
    /// Exit events, including incomplete runs.
    pub exits: u64,
    /// Sum of exit durations in milliseconds.
    pub total_ms: u128,
    /// Distinct players with any event.
    pub players: u64,
    /// Distinct players with a same-session entry followed by an exit.
    pub entered_then_exited: u64,
    /// Exit events explicitly marked complete.
    pub completed: u64,
}
/// Aggregate a bounded window of UTC seconds. Count distinct players who
/// entered and subsequently exited the same level within the same session.
pub fn aggregate(events: &[AnalyticsEvent], level: u32, window: Range<u64>) -> Metrics {
    let mut metrics = Metrics::default();
    let mut sessions = BTreeMap::new();
    let mut players = BTreeMap::new();
    for e in events
        .iter()
        .filter(|e| e.level == level && window.contains(&e.occurred_at))
    {
        players.entry(e.player_alias).or_insert(false);
        let (enter, exit) = sessions
            .entry((e.player_alias, e.session_alias))
            .or_insert((None, None));
        match e.name {
            Name::LevelEnter => {
                metrics.enters += 1;
                *enter = Some(e.occurred_at.min(enter.unwrap_or(u64::MAX)));
            }
            Name::LevelExit => {
                metrics.exits += 1;
                metrics.total_ms += u128::from(e.duration_ms.unwrap_or(0));
                metrics.completed += u64::from(e.completed == Some(true));
                *exit = Some(e.occurred_at.max(exit.unwrap_or(0)));
            }
        }
    }
    for ((player, _), (enter, exit)) in sessions {
        if matches!((enter,exit),(Some(a),Some(b)) if b>=a) {
            players.insert(player, true);
        }
    }
    metrics.players = players.len() as u64;
    metrics.entered_then_exited = players.into_values().filter(|&b| b).count() as u64;
    metrics
}

/// Distinct entrants and returning entrants across two disjoint UTC windows.
/// Feed events from a single alias-key epoch.
pub fn retention(
    events: &[AnalyticsEvent],
    cohort: Range<u64>,
    follow_up: Range<u64>,
) -> std::io::Result<(usize, usize)> {
    if cohort.is_empty() || follow_up.is_empty() || cohort.end > follow_up.start {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let entrants = |window: Range<u64>| {
        events
            .iter()
            .filter(|e| e.name == Name::LevelEnter && window.contains(&e.occurred_at))
            .map(|e| e.player_alias)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let initial = entrants(cohort);
    let subsequent = entrants(follow_up);
    Ok((initial.len(), initial.intersection(&subsequent).count()))
}
