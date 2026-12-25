//! Publish a pre-sampled aggregate without I/O on the HTTP scrape path.
use crate::{adapters::outbox::OutboxStats, cluster::DirectoryStats, game::netcode::ViewStats};
use std::{fmt::Write, time::Instant};
use tokio::sync::watch;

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
