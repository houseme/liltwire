//! Repeatable local workload. Timings include allocation and UUID generation.
use liltwire_adapters::{
    Identity, SessionId,
    online::{MemoryOnlineDirectory, OnlineAdmission, OnlineAdmissionPolicy, OnlineDirectory},
    outbox::{MemoryOutbox, OutboxEvent, OutboxStore},
};
use std::{
    io,
    time::{Duration, Instant},
};
#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let ttl = Duration::from_secs(300);
    for n in [1000, 4000] {
        let dir = MemoryOnlineDirectory::new();
        let start = Instant::now();
        for user_id in 1..=n {
            let id = Identity {
                user_id,
                account_id: user_id,
                region_id: 1,
                realm_id: 1,
                generation: 1,
            };
            assert!(matches!(
                dir.acquire(
                    SessionId::new_v4(),
                    "gw",
                    id,
                    ttl,
                    OnlineAdmissionPolicy::default()
                )
                .await?,
                OnlineAdmission::Accepted { .. }
            ));
        }
        let login = start.elapsed();
        let start = Instant::now();
        for user in 1..=n {
            assert_eq!(dir.user_sessions(1, 1, user).await?.len(), 1);
        }
        let lookup = start.elapsed();
        let queue = MemoryOutbox::with_capacity(n as usize)?;
        let start = Instant::now();
        for _ in 0..n {
            queue.append(OutboxEvent::new("score", [0; 64])?).await?;
        }
        for _ in 0..n {
            let lease = queue.claim("worker", ttl).await?.expect("pending event");
            assert!(queue.ack(&lease).await?);
        }
        println!(
            "n={n} login={login:?} lookup={lookup:?} outbox={:?}",
            start.elapsed()
        );
    }
    Ok(())
}
