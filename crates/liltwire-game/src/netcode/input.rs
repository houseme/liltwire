//! Estimate target ticks and exchange redundant inputs for one authenticated
//! player. The host schedules accepted commands and tracks applied sequences
//! separately from cumulative transport receipts.

use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, VecDeque},
    io::{self, ErrorKind},
    time::Duration,
};

/// One client probe. Keep a local copy and match the reply before using a sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickProbe {
    /// Unique probe ID within the stream.
    pub sequence: u64,
    /// Client monotonic time when sending the probe.
    pub client_sent_at: Duration,
}

/// Reply from the simulation owner. Client and server clocks need no shared origin.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickResponse {
    /// Exact echo of the request.
    pub probe: TickProbe,
    /// Server monotonic time at receipt.
    pub server_received_at: Duration,
    /// Server monotonic time at send.
    pub server_sent_at: Duration,
    /// Last completed authoritative step at send.
    pub server_tick: u64,
}

/// A single round-trip sample. Only the server decides which target ticks to accept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TickEstimate {
    /// Elapsed time excluding server processing.
    pub network_rtt: Duration,
    /// Estimated server step at receipt, assuming symmetric network delay.
    pub current_tick: u64,
    /// First step after the estimated arrival of an immediately sent input.
    pub target_tick: u64,
}

impl TickResponse {
    /// Match an outstanding probe and project from the server's send tick.
    /// Discard late samples at the application boundary. Sub-tick server phase is unknown.
    ///
    /// # Errors
    /// A zero period yields [`ErrorKind::InvalidInput`]. Mismatched probes,
    /// inconsistent timestamps and tick overflow yield [`ErrorKind::InvalidData`].
    pub fn estimate(
        self,
        request: TickProbe,
        received_at: Duration,
        period: Duration,
    ) -> io::Result<TickEstimate> {
        if period.is_zero() {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.probe != request {
            return Err(ErrorKind::InvalidData.into());
        }
        let processing = self
            .server_sent_at
            .checked_sub(self.server_received_at)
            .ok_or(ErrorKind::InvalidData)?;
        let network_rtt = received_at
            .checked_sub(request.client_sent_at)
            .and_then(|elapsed| elapsed.checked_sub(processing))
            .ok_or(ErrorKind::InvalidData)?;
        let ticks = u64::try_from(network_rtt.as_nanos() / period.as_nanos())
            .map_err(|_| ErrorKind::InvalidData)?;
        let target_tick = self
            .server_tick
            .checked_add(ticks)
            .and_then(|tick| tick.checked_add(1))
            .ok_or(ErrorKind::InvalidData)?;
        Ok(TickEstimate {
            network_rtt,
            current_tick: self.server_tick + ticks / 2,
            target_tick,
        })
    }
}

/// One input in a player's authenticated stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Input<I> {
    /// Positive sequence assigned once, retained on retransmission.
    pub sequence: u64,
    /// Requested simulation step, with zero reserved for the initial state.
    pub target_tick: u64,
    /// Application-defined action.
    pub value: I,
}

/// One redundant packet. Authenticate the stream and bound the decoded size before receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputPacket<I> {
    /// Nonzero stream generation agreed by both peers.
    pub epoch: u64,
    /// Strictly increasing sequences. Packets may overlap and arrive out of order.
    pub inputs: Vec<Input<I>>,
}

/// Cumulative transport receipt, including expired inputs. Never use this
/// as the applied watermark for [super::Prediction::reconcile].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputAck {
    /// Stream generation.
    pub epoch: u64,
    /// All sequences up through this value have been seen.
    pub sequence: u64,
}

/// Client-side retransmission queue for one stream.
#[derive(Debug)]
pub struct InputSender<I> {
    epoch: u64,
    issued: u64,
    capacity: usize,
    packet_size: usize,
    pending: VecDeque<Input<I>>,
}

impl<I> InputSender<I> {
    /// Start after a trusted checkpoint (zero for a new stream). Capacity must
    /// fit the receiver's sequence window. Packet size counts inputs, not bytes.
    pub fn new(
        epoch: u64,
        last_sequence: u64,
        capacity: usize,
        packet_size: usize,
    ) -> io::Result<Self> {
        if epoch == 0 || packet_size == 0 || packet_size > capacity {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            epoch,
            issued: last_sequence,
            capacity,
            packet_size,
            pending: VecDeque::new(),
        })
    }

    /// Assign the next sequence. A full queue returns WouldBlock without evicting an input.
    pub fn record(&mut self, target_tick: u64, value: I) -> io::Result<u64> {
        if target_tick == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.pending.len() == self.capacity {
            return Err(ErrorKind::WouldBlock.into());
        }
        let sequence = self.issued.checked_add(1).ok_or(ErrorKind::InvalidInput)?;
        self.pending.push_back(Input {
            sequence,
            target_tick,
            value,
        });
        self.issued = sequence;
        Ok(sequence)
    }

    /// Include the oldest outstanding sequence to unblock cumulative ACKs
    /// after burst loss. Fill any remaining slots with the newest inputs.
    /// Returns `None` when the queue is empty. Calling this method leaves
    /// every input pending until [`Self::acknowledge`] confirms its receipt.
    pub fn packet(&self) -> Option<InputPacket<I>>
    where
        I: Clone,
    {
        let oldest = self.pending.front()?;
        let count = self.pending.len().min(self.packet_size);
        let mut inputs = Vec::with_capacity(count);
        inputs.push(oldest.clone());
        inputs.extend(
            self.pending
                .range(self.pending.len() - count + 1..)
                .cloned(),
        );
        Some(InputPacket {
            epoch: self.epoch,
            inputs,
        })
    }

    /// Forget a received prefix. Ignore delayed ACKs. Reject wrong epochs and unsent sequences.
    pub fn acknowledge(&mut self, ack: InputAck) -> io::Result<()> {
        if ack.epoch != self.epoch || ack.sequence > self.issued {
            return Err(ErrorKind::InvalidData.into());
        }
        while self
            .pending
            .front()
            .is_some_and(|i| i.sequence <= ack.sequence)
        {
            self.pending.pop_front();
        }
        Ok(())
    }
}

/// Receipt for a structurally valid packet.
#[derive(Debug)]
pub struct ReceivedInputs<I> {
    /// New inputs to stage by target tick and sequence, independent of arrival order.
    pub accepted: Vec<Input<I>>,
    /// Newly seen sequences already too old to stage.
    pub expired: usize,
    /// Send this even for duplicates so a lost reply does not stall the stream.
    pub ack: InputAck,
}

/// Server-side deduplication and gap tracking. Use one per authenticated stream.
#[derive(Debug)]
pub struct InputReceiver {
    ack: InputAck,
    window: u64,
    past_ticks: u64,
    future_ticks: u64,
    seen: BTreeSet<u64>,
}

impl InputReceiver {
    /// Seed from the same checkpoint as [InputSender]. The nonzero window
    /// bounds sequence distance from the ACK and the number of inputs per packet.
    /// Past and future tick limits are inclusive distances from the supplied tick.
    pub fn new(
        epoch: u64,
        last_sequence: u64,
        window: usize,
        past_ticks: u64,
        future_ticks: u64,
    ) -> io::Result<Self> {
        if epoch == 0 || window == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            ack: InputAck {
                epoch,
                sequence: last_sequence,
            },
            window: window as u64,
            past_ticks,
            future_ticks,
            seen: BTreeSet::new(),
        })
    }

    /// Validate the entire packet before advancing receipt. Too-far future
    /// targets fail atomically. Expired inputs close gaps without running
    /// gameplay. Pass the next simulation tick with zero past allowance to
    /// exclude all completed steps. The host bounds and schedules accepted work.
    ///
    /// # Errors
    /// Returns [`ErrorKind::InvalidData`] for an epoch mismatch, an empty or
    /// oversized packet, invalid sequence order or window, a zero target tick
    /// or a target beyond the configured future limit.
    pub fn receive<I>(
        &mut self,
        now: u64,
        mut packet: InputPacket<I>,
    ) -> io::Result<ReceivedInputs<I>> {
        if packet.epoch != self.ack.epoch
            || packet.inputs.is_empty()
            || packet.inputs.len() as u64 > self.window
        {
            return Err(ErrorKind::InvalidData.into());
        }
        let mut previous = 0;
        for input in &packet.inputs {
            if input.sequence <= previous
                || input.sequence > self.ack.sequence.saturating_add(self.window)
                || input.target_tick == 0
                || input.target_tick > now.saturating_add(self.future_ticks)
            {
                return Err(ErrorKind::InvalidData.into());
            }
            previous = input.sequence;
        }
        let mut expired = 0;
        packet.inputs.retain(|input| {
            if input.sequence <= self.ack.sequence {
                return false;
            }
            // The common in-order path never allocates a set entry.
            if input.sequence - self.ack.sequence == 1 {
                self.ack.sequence = input.sequence;
                while let Some(&next) = self.seen.first() {
                    if next - self.ack.sequence != 1 {
                        break;
                    }
                    self.seen.pop_first();
                    self.ack.sequence = next;
                }
            } else if !self.seen.insert(input.sequence) {
                return false;
            }
            if input.target_tick < now.saturating_sub(self.past_ticks) {
                expired += 1;
                return false;
            }
            true
        });
        Ok(ReceivedInputs {
            accepted: packet.inputs,
            expired,
            ack: self.ack,
        })
    }
}
