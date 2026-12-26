//! Publish a pre-sampled aggregate without I/O on the HTTP scrape path.
//!
//! Share a handle per deployment scope. Record only after all sources succeed.
//! A failed poll must leave the last capture time unchanged so stale samples
//! remain detectable. Export alerts explicitly with [CapacityMetrics::with_alerts].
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
#[cfg_attr(feature = "eventbus", derive(serde::Serialize, serde::Deserialize))]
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
pub struct CapacityMetrics {
    samples: watch::Sender<Option<Sample>>,
    limits: Option<CapacityLimits>,
}

impl CapacityMetrics {
    /// Include five fixed reason gauges on this handle's Prometheus scrapes.
    /// Other clones share samples but keep their own thresholds.
    ///
    /// # Examples
    ///
    /// ```
    /// use liltwire_app::capacity::{CapacityLimits, CapacityMetrics};
    /// use std::time::Duration;
    ///
    /// let sampler = CapacityMetrics::default();
    /// let scrape = sampler.clone().with_alerts(CapacityLimits {
    ///     stale_after: Duration::from_secs(5),
    ///     minimum_lease: Duration::from_secs(1),
    ///     outbox_lag: Duration::from_secs(2),
    ///     tolerated_dead: 0,
    /// });
    /// let mut text = String::new();
    /// scrape.append_metrics(&mut text);
    /// assert!(text.contains("liltwire_capacity_alert{reason=\"missing\"} 1"));
    /// ```
    pub fn with_alerts(mut self, limits: CapacityLimits) -> Self {
        self.limits = Some(limits);
        self
    }

    /// Replace the complete sample only after all sources succeed. On error
    /// retain the previous sample and alert on its increasing age.
    pub fn record(
        &self,
        directory: DirectoryStats,
        outbox: OutboxStats,
        views: ViewStats,
        replays: u64,
    ) {
        self.samples.send_replace(Some(Sample {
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
        let sample = *self.samples.borrow();
        Self::evaluate(sample, limits)
    }

    fn evaluate(sample: Option<Sample>, limits: CapacityLimits) -> Vec<CapacityAlert> {
        let Some(sample) = sample else {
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
        // Lease deadlines advance without traffic. Queue age is a measurement
        // at capture time because the oldest item may already have been drained.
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
    ///
    /// Raw gauges reflect the last sample even after expiry. Alert gauges
    /// suppress business conditions while the sample is missing or stale.
    /// A failed HTTP scrape must be monitored independently.
    pub fn append_metrics(&self, out: &mut String) {
        let sample = *self.samples.borrow();
        if let Some(limits) = self.limits {
            let active = Self::evaluate(sample, limits);
            for (alert, reason) in [
                (CapacityAlert::Missing, "missing"),
                (CapacityAlert::Stale, "stale"),
                (CapacityAlert::LeaseExpiring, "lease_expiring"),
                (CapacityAlert::OutboxLag, "outbox_lag"),
                (CapacityAlert::DeadLetters, "dead_letters"),
            ] {
                let value = u8::from(active.contains(&alert));
                let _ = writeln!(
                    out,
                    "liltwire_capacity_alert{{reason=\"{reason}\"}} {value}"
                );
            }
        }
        let Some(Sample {
            directory: d,
            outbox: o,
            views: v,
            replays,
            captured,
        }) = sample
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

#[cfg(feature = "eventbus")]
pub use notifications::CapacityNotice;

#[cfg(feature = "eventbus")]
pub(crate) mod notifications {
    use super::{CapacityAlert, CapacityMetrics};
    use crate::{
        eventbus::{Event, EventEnvelope, Publisher, Uuid},
        profile::Store,
    };
    use serde::{Deserialize, Serialize};
    use std::io::{self, ErrorKind};

    /// Complete active set for one deployment scope. An empty set signals
    /// recovery. Missing or stale samples indicate unknown business health.
    #[derive(Default, PartialEq, Serialize, Deserialize)]
    pub struct CapacityNotice {
        /// Same ordered conditions as [CapacityMetrics::alerts]. No player data.
        pub active: Vec<CapacityAlert>,
    }

    impl Event for CapacityNotice {
        const TOPIC: &'static str = "capacity.alerts";
        const VERSION: u32 = 1;
    }

    #[derive(Serialize, Deserialize)]
    struct Publication {
        event: EventEnvelope,
        pending: bool,
    }

    impl CapacityMetrics {
        /// Publish a changed alert set from a supervised periodic worker.
        ///
        /// Use one serial producer per stable scope and a dedicated durable queue.
        /// Supply trusted Unix seconds. Poll even without new samples so time-based
        /// changes are observed. Each call sends at most one pending notification
        /// and one fresh transition. Returns the number of accepted publications.
        /// A healthy initial sample is silent. Consumers deduplicate by event ID.
        ///
        /// # Errors
        ///
        /// Requires [Self::with_alerts] and a valid event producer. A failed or
        /// cancelled call can leave an accepted event pending. Retry using the
        /// same store, producer and destination to preserve its ID and sequence.
        pub async fn publish_alerts(
            &self,
            store: &Store,
            bus: &dyn Publisher,
            producer: &str,
            at: i64,
        ) -> io::Result<usize> {
            let limits = self.limits.ok_or(ErrorKind::InvalidInput)?;
            publish_transition(store, bus, producer, at, "capacity", || CapacityNotice {
                active: self.alerts(limits),
            })
            .await
        }
    }

    // A single pending envelope per producer survives failures between
    // publication and acknowledgement. Preserve the original capacity key.
    pub(crate) async fn publish_transition<T: Event + Default + PartialEq>(
        store: &Store,
        bus: &dyn Publisher,
        producer: &str,
        at: i64,
        scope: &str,
        sample: impl Fn() -> T,
    ) -> io::Result<usize> {
        if at <= 0 || !(1..=96).contains(&producer.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let key = format!("{scope}:v1:{producer}");
        let mut sent = 0;
        for _ in 0..2 {
            let notice = sample();
            let id = Uuid::new_v4();
            let reserved = store
                .update(&key, |slot: &mut Option<Publication>| {
                    let sequence = if let Some(last) = slot {
                        let previous = last.event.read::<T>()?;
                        if last.event.producer != producer {
                            return Err(ErrorKind::InvalidData.into());
                        }
                        if last.pending {
                            return Ok(Some((last.event.clone(), true)));
                        }
                        if previous == notice {
                            return Ok(None);
                        }
                        if last.event.occurred_at > at {
                            return Err(ErrorKind::InvalidInput.into());
                        }
                        last.event
                            .sequence
                            .checked_add(1)
                            .ok_or(ErrorKind::StorageFull)?
                    } else {
                        1
                    };
                    let event = EventEnvelope::new(id, producer, sequence, at, &notice)?;
                    if slot.is_none() && notice == T::default() {
                        return Ok(None);
                    }
                    *slot = Some(Publication {
                        event: event.clone(),
                        pending: true,
                    });
                    Ok(Some((event, false)))
                })
                .await?;
            let Some((event, replay)) = reserved else {
                break;
            };
            // Persist before enqueue. Never perform I/O inside a retryable CAS.
            bus.publish(&event).await?;
            store
                .update(&key, |slot: &mut Option<Publication>| {
                    let current = slot.as_mut().ok_or(ErrorKind::InvalidData)?;
                    if current.event == event {
                        current.pending = false;
                    } else if current.event.sequence <= event.sequence {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    Ok(())
                })
                .await?;
            sent += 1;
            if !replay {
                break;
            }
        }
        Ok(sent)
    }
}
