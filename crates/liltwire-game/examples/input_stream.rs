//! Lost movement packet, redundant recovery, then two authoritative steps.
use liltwire_game::{
    FixedStepClock,
    netcode::{InputReceiver, InputSender, TickProbe, TickResponse},
};
use std::{io, time::Duration};

fn main() -> io::Result<()> {
    let ms = Duration::from_millis;
    let period = ms(10);
    let probe = TickProbe {
        sequence: 1,
        client_sent_at: ms(0),
    };
    let reply = TickResponse {
        probe,
        server_received_at: ms(110),
        server_sent_at: ms(112),
        server_tick: 20,
    };
    let target = reply.estimate(probe, ms(22), period)?.target_tick;
    let mut client = InputSender::new(1, 0, 8, 3)?;
    client.record(target, 1_i32)?;
    let _lost = client.packet().unwrap();
    client.record(target + 1, 1)?;

    let mut server = InputReceiver::new(1, 0, 8, 0, 4)?;
    let mut clock = FixedStepClock::new(22, period, 2)?;
    let received = server.receive(clock.tick() + 1, client.packet().unwrap())?;
    client.acknowledge(received.ack)?;
    assert!(client.packet().is_none());

    // One two-input batch. Stage by simulation step, independent of arrival order.
    let mut staged = received.accepted;
    staged.sort_unstable_by_key(|input| (input.target_tick, input.sequence));
    let mut staged = staged.into_iter().peekable();
    let mut position = 0;
    clock.advance(ms(20), |tick| {
        while let Some(input) = staged.next_if(|input| input.target_tick == tick) {
            position += input.value.clamp(-1, 1);
        }
    })?;
    assert_eq!(position, 2);
    println!(
        "ack={} tick={} position={position}",
        received.ack.sequence,
        clock.tick()
    );
    Ok(())
}
