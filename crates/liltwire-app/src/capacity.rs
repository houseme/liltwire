//! Publish a pre-sampled aggregate without I/O on the HTTP scrape path.
use crate::{adapters::outbox::OutboxStats, cluster::DirectoryStats, game::netcode::ViewStats};
use std::{fmt::Write, time::Duration};
use tokio::{sync::watch, time::Instant};

/// Local alert thresholds for one sampling scope.
#[derive(Clone, Copy, Debug)]
pub struct CapacityLimits {
    /// Stop trusting a sample at this age. Zero rejects every sample.
    pub stale_after: Duration,
    /// Warn when the shortest known lease has at most this much time left.
    pub minimum_lease: Duration,
    /// Warn when a ready event has waited this long at capture time.
    pub outbox_lag: Duration,
    /// Maximum number of dead letters tolerated without an alert.
    pub tolerated_dead: u64,
}

/// Conditions a host can use for alerting or a local readiness probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacityAlert {
    /// No successful sample yet.
    Missing,
    /// Last sample is too old for individual alerts.
    Stale,
    /// The shortest observed lease is expiring or has elapsed.
    LeaseExpiring,
    /// A ready event reached the configured waiting time.
    OutboxLag,
    /// Too many events require manual handling.
    DeadLetters,
}

#[derive(Clone, Copy)]
struct Sample {
    directory: DirectoryStats,
    outbox: OutboxStats,
    views: ViewStats,
    replays: u64,
    captured: Instant,
}

/// Share one handle with the service and its background sampler.
/// Keep one sample per deployment scope, without IDs or message contents.
#[derive(Clone, Default)]
pub struct CapacityMetrics(watch::Sender<Option<Sample>>);

impl CapacityMetrics {
    /// Replace the complete sample only after all sources succeed. On error
    /// retain the previous sample and alert on its increasing age.
    pub fn record(
        &self,
        directory: DirectoryStats,
        outbox: OutboxStats,
        views: ViewStats,
        replays: u64,
    ) {
        self.0.send_replace(Some(Sample {
            directory,
            outbox,
            views,
            replays,
            captured: Instant::now(),
        }));
    }

    /// Evaluate one coherent snapshot without I/O. Only report data quality
    /// when the sample is missing or stale. Leases count down between samples.
    pub fn alerts(&self, limits: CapacityLimits) -> Vec<CapacityAlert> {
        let Some(sample) = *self.0.borrow() else {
            return vec![CapacityAlert::Missing];
        };
        let age = sample.captured.elapsed();
        if age >= limits.stale_after {
            return vec![CapacityAlert::Stale];
        }
        let mut alerts = Vec::new();
        if sample
            .directory
            .minimum_lease
            .is_some_and(|ttl| ttl.saturating_sub(age) <= limits.minimum_lease)
        {
            alerts.push(CapacityAlert::LeaseExpiring);
        }
        let lag = sample.outbox.oldest_lag;
        if !lag.is_zero() && lag >= limits.outbox_lag {
            alerts.push(CapacityAlert::OutboxLag);
        }
        if sample.outbox.dead > limits.tolerated_dead {
            alerts.push(CapacityAlert::DeadLetters);
        }
        alerts
    }

    /// Append fixed-cardinality Prometheus text to a host scrape.
    pub fn append_metrics(&self, out: &mut String) {
        let Some(Sample {
            directory: d,
            outbox: o,
            views: v,
            replays,
            captured,
        }) = *self.0.borrow()
        else {
            out.push_str("liltwire_capacity_sample_available 0\n");
            return;
        };
        out.push_str("liltwire_capacity_sample_available 1\n");
        let _ = writeln!(
            out,
            "liltwire_capacity_sample_age_ms {}",
            captured.elapsed().as_millis()
        );
        let _ = writeln!(out, "liltwire_directory_revision {}", d.revision);
        let _ = writeln!(out, "liltwire_directory_rooms {}", d.rooms);
        let _ = writeln!(out, "liltwire_directory_queued {}", d.queued);
        let _ = writeln!(out, "liltwire_directory_queued_bytes {}", d.queued_bytes);
        let _ = writeln!(out, "liltwire_directory_rejected_total {}", d.rejected);
        if let Some(ttl) = d.minimum_lease {
            let _ = writeln!(
                out,
                "liltwire_directory_minimum_lease_ms {}",
                ttl.as_millis()
            );
        }
        let _ = writeln!(out, "liltwire_outbox_pending {}", o.pending);
        let _ = writeln!(out, "liltwire_outbox_dead {}", o.dead);
        let _ = writeln!(
            out,
            "liltwire_outbox_oldest_ms {}",
            o.oldest_lag.as_millis()
        );
        let _ = writeln!(out, "liltwire_dead_letter_replays_total {replays}");
        let _ = writeln!(out, "liltwire_view_applied_total {}", v.applied);
        let _ = writeln!(out, "liltwire_view_full_total {}", v.full);
        let _ = writeln!(
            out,
            "liltwire_view_full_ratio {}",
            v.full as f64 / v.applied.max(1) as f64
        );
        let _ = writeln!(out, "liltwire_view_resyncs_total {}", v.resyncs);
        let _ = writeln!(out, "liltwire_view_overflows_total {}", v.overflows);
    }
}
