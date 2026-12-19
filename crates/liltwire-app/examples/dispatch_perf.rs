//! Same workload for an unmodified baseline checkout and the expanded app.
use liltwire_app::prelude::*;
use std::{
    io,
    time::{Duration, Instant},
};

struct Echo;
impl Route for Echo {
    const ID: u16 = 43;
    const NAME: &'static str = "perf.echo";
    type Request = u64;
    type Response = u64;
}
impl Module for Echo {
    fn register(self, r: &mut Routes) -> io::Result<()> {
        r.register::<Echo, _, _>(|_, n| async move { Ok(n) })
    }
}

struct Counter(u64);
impl Game for Counter {
    type Command = u64;
    type Snapshot = u64;
    fn apply(&mut self, value: u64) {
        self.0 += value;
    }
    fn tick(&mut self, _: u64) {}
    fn snapshot(&self) -> u64 {
        self.0
    }
}
fn report(label: &str, mut values: Vec<Duration>) {
    values.sort_unstable();
    println!(
        "{label} n={} p95={:?} p99={:?}",
        values.len(),
        values[values.len() * 95 / 100],
        values[values.len() * 99 / 100]
    );
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let w = World::ticketed(1, TicketPolicy::default())
        .mount(Echo)?
        .build(1, Duration::from_secs(3))?;
    let id = Identity {
        account_id: 1,
        region_id: 1,
        realm_id: 1,
        user_id: 1,
        generation: 1,
    };
    let mut client = w.local_client(w.issue_login(id, 0)?.as_bytes()).await?;
    for i in 0..1000 {
        assert_eq!(client.call::<Echo>(i).await?, i);
    }
    let (room, owner) = Room::spawn(
        Counter(0),
        RoomConfig {
            tick_period: Duration::from_millis(2),
            ..Default::default()
        },
    )?;
    let mut sub = room.subscribe();
    let mut ticks = Vec::new();
    let mut calls = Vec::new();
    let mut last = Instant::now();
    let mut seen = 0;
    let mut skipped = 0;
    for i in 0..50_000 {
        let t = Instant::now();
        assert_eq!(client.call::<Echo>(i).await?, i);
        calls.push(t.elapsed());
        let s = sub.latest();
        if s.tick != seen {
            ticks.push(last.elapsed());
            skipped += s.tick - seen - 1;
            last = Instant::now();
            seen = s.tick;
            room.try_send(1).map_err(io::Error::other)?;
        }
    }
    report("dispatch", calls);
    report("tick", ticks);
    println!("skipped={skipped}");
    room.shutdown();
    owner.await?;
    client.logout().await?;
    w.stop().await
}
