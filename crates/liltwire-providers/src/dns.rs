//! A bounded pool of interchangeable endpoints from one trusted DNS name.
use crate::{Config, Discovery, DiscoverySnapshot, Source};
use liltwire_gateway::Backend;
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    net::{SocketAddr, ToSocketAddrs},
    sync::Arc,
};
use tokio::sync::{Mutex, Semaphore};

// Match the development server's limit. The gateway keeps each identity,
// including inactive ones, until restart.
const MAX_ENDPOINTS: usize = 64;

/// A shared DNS lookup and revision history. See [Source::dns].
#[derive(Clone)]
pub struct DnsSource(Arc<Mutex<Resolver>>);

struct Resolver {
    service: String,
    host: String,
    port: u16,
    capacity: usize,
    previous: Option<DiscoverySnapshot>,
}

impl Source {
    /// Resolve one trusted host on each read, treating all returned addresses
    /// as interchangeable healthy backends with the same per-instance capacity.
    /// Start a gateway from this source and refresh it with clones of the same
    /// handle. Revisions start at one and are local to the source.
    ///
    /// # Errors
    /// Rejects missing service or host, whitespace in the host, zero port or
    /// invalid capacity. DNS errors are reported by [Source::load].
    pub fn dns(service: &str, host: &str, port: u16, capacity: usize) -> io::Result<Self> {
        if service.trim().is_empty()
            || host.is_empty()
            || host.contains(char::is_whitespace)
            || host.contains('\0')
            || port == 0
            || !(1..=Semaphore::MAX_PERMITS).contains(&capacity)
        {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid DNS pool"));
        }
        let resolver = Resolver {
            service: service.to_owned(),
            host: host.to_owned(),
            port,
            capacity,
            previous: None,
        };
        Ok(Self::Dns(DnsSource(Arc::new(Mutex::new(resolver)))))
    }
}

impl DnsSource {
    pub(super) async fn load(&self) -> io::Result<DiscoverySnapshot> {
        // OS resolution can outlive a caller's deadline. Move the guard into
        // the worker to keep one lookup in flight across clones even then.
        // Only a caller still waiting for the result can advance the revision.
        let resolver = self.0.clone().lock_owned().await;
        let (mut resolver, answer) = tokio::task::spawn_blocking(move || {
            let answer = (resolver.host.as_str(), resolver.port).to_socket_addrs();
            (resolver, answer)
        })
        .await?;
        resolver.publish(answer?)
    }
}

impl Resolver {
    fn publish(
        &mut self,
        answer: impl IntoIterator<Item = SocketAddr>,
    ) -> io::Result<DiscoverySnapshot> {
        let mut current = BTreeSet::new();
        for addr in answer {
            current.insert(addr);
            if current.len() > MAX_ENDPOINTS {
                return Err(ErrorKind::FileTooLarge.into());
            }
        }
        if current.is_empty() {
            return Err(io::Error::new(ErrorKind::NotFound, "empty DNS answer"));
        }
        let mut backends = self
            .previous
            .as_ref()
            .map(|old| old.routes.backends.clone())
            .unwrap_or_default();
        let mut healthy = BTreeSet::new();
        for addr in current {
            // Stable local names keep endpoint addresses out of metric labels.
            let name = match backends.iter().find(|(_, backend)| backend.addr == addr) {
                Some((name, _)) => name.clone(),
                None => {
                    if backends.len() == MAX_ENDPOINTS {
                        return Err(io::Error::new(
                            ErrorKind::FileTooLarge,
                            "DNS endpoint history full",
                        ));
                    }
                    let name = format!("dns-{}", backends.len() + 1);
                    backends.insert(
                        name.clone(),
                        Backend {
                            addr,
                            capacity: self.capacity,
                        },
                    );
                    name
                }
            };
            healthy.insert(name);
        }
        let revision = match &self.previous {
            Some(old) if old.discovery.healthy == healthy => return Ok(old.clone()),
            Some(old) => old
                .routes
                .revision
                .checked_add(1)
                .ok_or_else(|| io::Error::other("DNS revision exhausted"))?,
            None => 1,
        };
        let snapshot = DiscoverySnapshot {
            routes: Config {
                service: self.service.clone(),
                revision,
                target: healthy.first().expect("nonempty DNS answer").clone(),
                backends,
                window_ms: 10_000,
                max_pause_ms: 1_000,
                parallelism: 1,
            },
            discovery: Discovery {
                healthy,
                failure_threshold: 3,
                cooldown_ms: 5_000,
            },
        };
        snapshot.routes.validate()?;
        snapshot.discovery.validate(&snapshot.routes)?;
        self.previous = Some(snapshot.clone());
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GatewayLimits, Update};

    fn address(number: u8) -> SocketAddr {
        ([127, 0, 0, number], 7001).into()
    }

    #[tokio::test]
    async fn deadline_covers_waiting_for_an_inflight_query_on_a_clone() -> io::Result<()> {
        use std::time::Duration;
        let source = Source::dns("test", "127.0.0.1", 7001, 10)?;
        let Source::Dns(dns) = source.clone() else {
            unreachable!()
        };
        let held = dns.0.lock().await;
        let err = source.load(Duration::from_millis(1)).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(held.previous.is_none());
        drop(held);
        let first = source.load(Duration::from_secs(3)).await?;
        assert_eq!(first.routes.revision, 1);
        Ok(())
    }

    #[tokio::test]
    async fn changes_only_update_membership_and_never_reuse_an_identity() -> io::Result<()> {
        let Source::Dns(source) = Source::dns("test", "localhost", 7001, 10)? else {
            unreachable!()
        };
        let mut resolver = source.0.lock().await;
        let [a, b, c] = [address(1), address(2), address(3)];
        let first = resolver.publish([b, a, b])?;
        assert_eq!(first.routes.backends["dns-1"].addr, a);
        assert_eq!(first.routes.backends["dns-2"].addr, b);
        let gateway = first.gateway(GatewayLimits::default())?;
        assert_eq!(
            resolver.publish([a, b])?.apply(&gateway)?,
            Update::Unchanged(1)
        );
        let old = resolver.publish([b, c])?;
        assert_eq!(old.clone().apply(&gateway)?, Update::Applied(2));
        assert_eq!(gateway.config().backends["dns-3"].addr, c);
        assert!(!gateway.backend_stats(Some("dns-1"))[0].eligible);
        assert_eq!(resolver.publish([a])?.apply(&gateway)?, Update::Applied(3));
        assert!(gateway.backend_stats(Some("dns-1"))[0].eligible);
        assert!(old.apply(&gateway).is_err());
        assert_eq!(gateway.config().revision, 3);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_bad_answers_and_history_overflow_without_advancing() -> io::Result<()> {
        let Source::Dns(source) = Source::dns("test", "localhost", 7001, 10)? else {
            unreachable!()
        };
        let mut resolver = source.0.lock().await;
        assert_eq!(
            resolver.publish([]).unwrap_err().kind(),
            ErrorKind::NotFound
        );
        let a = address(1);
        let first = resolver.publish([a])?;
        assert_eq!(first.routes.revision, 1);
        assert!(
            resolver
                .publish([address(2), ([0; 4], 7001).into()])
                .is_err()
        );
        assert!(resolver.publish([]).is_err());
        assert!(resolver.publish((1..=65).map(address)).is_err());
        assert!(resolver.publish((2..=65).map(address)).is_err());
        let still = resolver.publish([a])?;
        assert_eq!(still.routes.revision, 1);
        assert_eq!(still.routes.backends, first.routes.backends);
        let full = resolver.publish((1..=64).map(address))?;
        assert_eq!(full.routes.revision, 2);
        assert_eq!(full.routes.backends.len(), MAX_ENDPOINTS);
        assert!(resolver.publish([address(65)]).is_err());
        assert_eq!(resolver.publish([a])?.routes.revision, 3);
        Ok(())
    }
}
