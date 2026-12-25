//! Reproducible receive-side stress test for a pipelined stream with a full
//! checkpoint every 32 ticks. No socket or production throughput is measured.
use liltwire_game::{
    net_sim::{NetSimConfig, SendOutcome, SimulatedLink},
    netcode::{Apply, BufferedReplica, Frame, Replica},
};
use std::{
    error::Error,
    time::{Duration, Instant},
};

fn main() -> Result<(), Box<dyn Error>> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "buffered".into());
    if !matches!(mode.as_str(), "plain" | "buffered") {
        return Err("expected plain or buffered".into());
    }
    for loss in [0.0, 0.02, 0.10] {
        run(&mode, loss)?;
    }
    Ok(())
}

fn run(mode: &str, loss: f64) -> Result<(), Box<dyn Error>> {
    const STEPS: u64 = 50000;
    let mut link = SimulatedLink::<Vec<u8>>::new(NetSimConfig {
        seed: 17,
        latency: Duration::from_millis(15),
        jitter: Duration::from_millis(8),
        loss_rate: loss,
        reorder_rate: 0.18,
        reorder_delay: Duration::from_millis(60),
        ..Default::default()
    })?;
    let mut plain = Replica::new(1, 64)?;
    let mut buffer = BufferedReplica::new(1, 64, 8)?;
    let mut dropped = 0;
    let mut rejected = 0;
    let mut applied = 0;
    let mut full = 0;
    let mut requests = 0;
    let mut times = Vec::with_capacity(STEPS as usize);
    let mut age = Vec::with_capacity(STEPS as usize);
    let elapsed = Instant::now();
    for step in 0..STEPS + 8 {
        let now = Duration::from_millis(step * 20);
        for encoded in link.receive(now)? {
            let start = Instant::now();
            let frame: Frame<u64> = postcard::from_bytes(&encoded)?;
            let complete = frame.base.is_none();
            let result = if mode == "plain" {
                Some(plain.apply(frame)?)
            } else {
                buffer.push(frame)?
            };
            match result {
                Some(Apply::NeedFull) => requests += 1,
                Some(Apply::Applied) => {
                    applied += 1;
                    full += u64::from(complete);
                }
                _ => {}
            }
            times.push(start.elapsed().as_nanos());
        }
        if step >= STEPS {
            continue;
        }
        let replica = if mode == "plain" {
            &plain
        } else {
            buffer.replica()
        };
        if let Some(tick) = replica.tick() {
            assert!(replica.state().values().all(|v| *v <= tick));
            age.push((step - tick) * 20);
        }
        let complete = step % 32 == 0;
        let entries = if complete {
            (1..=64).map(|id| (id, Some(step))).collect()
        } else {
            vec![(step % 64 + 1, Some(step))]
        };
        let frame = Frame {
            epoch: 1,
            tick: step,
            base: if complete { None } else { Some(step - 1) },
            entries,
        };
        let bytes = postcard::to_allocvec(&frame)?;
        match link.send(now, bytes.len(), bytes)? {
            SendOutcome::DroppedByLoss => dropped += 1,
            SendOutcome::DroppedByCapacity => rejected += 1,
            _ => {}
        }
    }
    let seconds = elapsed.elapsed().as_secs_f64();
    if mode == "buffered" {
        applied = buffer.stats().applied;
        full = buffer.stats().full;
    }
    assert_eq!(times.len() as u64 + dropped + rejected, STEPS);
    times.sort_unstable();
    age.sort_unstable();
    let p = |n: usize| times[(times.len() * n).div_ceil(100) - 1];
    println!(
        "mode={mode} loss={loss} packets={} simulated_drops={dropped} rejected={rejected} applied={applied} full={full} need_full={requests} age_p95_ms={} receive_ns_p50={} p95={} p99={} loop_steps_per_s={:.0}",
        times.len(),
        age[age.len() * 95 / 100],
        p(50),
        p(95),
        p(99),
        STEPS as f64 / seconds
    );
    Ok(())
}
