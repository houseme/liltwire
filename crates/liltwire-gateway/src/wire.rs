//! Version 1 backend messages for a single gateway and dedicated session connections.
//!
//! The body begins with `LWG\x01` and one tag byte. The enclosing liltwire frame has
//! a four-byte little-endian length, including those four bytes. The connection
//! state machine determines which endpoint may send each message.

use std::io::{self, ErrorKind};

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Maximum length of a backend frame, including the liltwire length prefix.
pub const MAX_TOTAL: usize = 262_144;
const MAX_BODY: usize = MAX_TOTAL - size_of::<u32>();
const MAGIC: &[u8; 4] = b"LWG\x01";
const HEADER_LEN: usize = MAGIC.len() + 1;
const BINDING_LEN: usize = 2 * size_of::<u64>();

/// Version-one application and control messages on a trusted upstream stream.
#[derive(Debug, Eq, PartialEq, Clone)]
pub enum Message {
    /// Establish a new upstream session before forwarding application traffic.
    Attach {
        /// Connection assigned by this gateway.
        id: u64,
        /// Initial generation of this binding.
        epoch: u64,
    },
    /// Accept normal forwarding on the attached stream.
    Attached,
    /// Nonempty application payload in either direction.
    Data(Bytes),
    /// Prepare a destination without pausing the active session.
    Reserve {
        /// Existing connection that will keep its frontend.
        id: u64,
        /// Proposed next generation, pending a successful handoff.
        epoch: u64,
    },
    /// Destination has reserved resources and can receive a snapshot.
    Ready,
    /// Stop source mutations and emit earlier replies before the snapshot.
    Freeze,
    /// Serialized session state that marks the end of source output.
    Snapshot(Bytes),
    /// Install the source state on the destination without activating it.
    Restore(Bytes),
    /// Destination finished staging and awaits the ownership decision.
    Restored,
    /// Authorize destination traffic after committing the new binding.
    Activate,
    /// Confirm that the destination has begun serving.
    Active,
    /// Request source recovery after a failure before commit.
    Resume,
    /// The source has returned to normal forwarding.
    Resumed,
    /// Discard frozen source state after destination activation.
    Release,
    /// Confirm that no session state remains on the old backend.
    Released,
    /// Open a dedicated control stream for retirement notifications.
    Watch,
    /// Request evacuation of the watched backend.
    Drain,
    /// Grant shutdown permission after the gateway reconciles all moves.
    SafeToStop,
    /// Acknowledge receipt of shutdown permission.
    StopAccepted,
    /// Explicitly decline the pending operation on this stream.
    Rejected,
}

impl Message {
    /// Encodes a message body for liltwire framing.
    pub fn encode(&self) -> io::Result<Bytes> {
        let (tag, payload_len) = match self {
            Self::Attach { .. } => (1, BINDING_LEN),
            Self::Attached => (2, 0),
            Self::Data(payload) if !payload.is_empty() => (3, payload.len()),
            Self::Data(_) => return Err(io::Error::new(ErrorKind::InvalidInput, "empty data")),
            Self::Reserve { .. } => (4, BINDING_LEN),
            Self::Ready => (5, 0),
            Self::Freeze => (6, 0),
            Self::Snapshot(payload) => (7, payload.len()),
            Self::Restore(payload) => (8, payload.len()),
            Self::Restored => (9, 0),
            Self::Activate => (10, 0),
            Self::Active => (11, 0),
            Self::Resume => (12, 0),
            Self::Resumed => (13, 0),
            Self::Release => (14, 0),
            Self::Released => (15, 0),
            Self::Watch => (16, 0),
            Self::Drain => (17, 0),
            Self::SafeToStop => (18, 0),
            Self::StopAccepted => (19, 0),
            Self::Rejected => (20, 0),
        };
        if payload_len > MAX_BODY - HEADER_LEN {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "backend message exceeds frame size limit",
            ));
        }

        let mut body = BytesMut::with_capacity(HEADER_LEN + payload_len);
        body.put_slice(MAGIC);
        body.put_u8(tag);
        match self {
            Self::Attach { id, epoch } | Self::Reserve { id, epoch } => {
                if *id == 0 || *epoch == 0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidInput,
                        "zero session id or epoch",
                    ));
                }
                body.put_u64_le(*id);
                body.put_u64_le(*epoch);
            }
            Self::Data(payload) | Self::Snapshot(payload) | Self::Restore(payload) => {
                body.put_slice(payload);
            }
            _ => {}
        }
        Ok(body.freeze())
    }

    /// Decodes a single body, validating the protocol version, size and field lengths.
    pub fn decode(mut body: Bytes) -> io::Result<Self> {
        if !(HEADER_LEN..=MAX_BODY).contains(&body.len()) || !body.starts_with(MAGIC) {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid backend message header or size",
            ));
        }
        body.advance(MAGIC.len());
        let tag = body.get_u8();
        let message = match tag {
            1 | 4 if body.len() == BINDING_LEN => {
                let id = body.get_u64_le();
                let epoch = body.get_u64_le();
                if id == 0 || epoch == 0 {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        "zero session id or epoch",
                    ));
                }
                if tag == 1 {
                    Self::Attach { id, epoch }
                } else {
                    Self::Reserve { id, epoch }
                }
            }
            3 if !body.is_empty() => Self::Data(body),
            7 => Self::Snapshot(body),
            8 => Self::Restore(body),
            2 if body.is_empty() => Self::Attached,
            5 if body.is_empty() => Self::Ready,
            6 if body.is_empty() => Self::Freeze,
            9 if body.is_empty() => Self::Restored,
            10 if body.is_empty() => Self::Activate,
            11 if body.is_empty() => Self::Active,
            12 if body.is_empty() => Self::Resume,
            13 if body.is_empty() => Self::Resumed,
            14 if body.is_empty() => Self::Release,
            15 if body.is_empty() => Self::Released,
            16 if body.is_empty() => Self::Watch,
            17 if body.is_empty() => Self::Drain,
            18 if body.is_empty() => Self::SafeToStop,
            19 if body.is_empty() => Self::StopAccepted,
            20 if body.is_empty() => Self::Rejected,
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "unknown backend message tag or invalid payload length",
                ));
            }
        };
        Ok(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_version_one_tags_and_little_endian_binding() {
        let binding = b"\x08\x07\x06\x05\x04\x03\x02\x01\x01\x02\x03\x04\x05\x06\x07\x08";
        let payload = Bytes::from_static(b"payload");
        let id = 0x0102_0304_0506_0708;
        let epoch = 0x0807_0605_0403_0201;
        let cases: [(Message, u8, &[u8]); 20] = [
            (Message::Attach { id, epoch }, 1, binding),
            (Message::Attached, 2, b""),
            (Message::Data(payload.clone()), 3, &payload),
            (Message::Reserve { id, epoch }, 4, binding),
            (Message::Ready, 5, b""),
            (Message::Freeze, 6, b""),
            (Message::Snapshot(payload.clone()), 7, &payload),
            (Message::Restore(payload.clone()), 8, &payload),
            (Message::Restored, 9, b""),
            (Message::Activate, 10, b""),
            (Message::Active, 11, b""),
            (Message::Resume, 12, b""),
            (Message::Resumed, 13, b""),
            (Message::Release, 14, b""),
            (Message::Released, 15, b""),
            (Message::Watch, 16, b""),
            (Message::Drain, 17, b""),
            (Message::SafeToStop, 18, b""),
            (Message::StopAccepted, 19, b""),
            (Message::Rejected, 20, b""),
        ];
        for (message, tag, payload) in cases {
            let encoded = message.encode().unwrap();
            assert_eq!(&encoded[..5], &[b'L', b'W', b'G', 1, tag]);
            assert_eq!(&encoded[5..], payload);
            assert_eq!(Message::decode(encoded).unwrap(), message);
        }
    }

    #[test]
    fn rejects_malformed_bodies() {
        for body in [
            b"".as_slice(),
            b"LWG\x01",
            b"LWG\x02\x02",
            b"BAD\x01\x02",
            b"LWG\x01\xff",
            b"LWG\x01\x03",
            b"LWG\x01\x02x",
            b"LWG\x01\x01short",
            b"LWG\x01\x04\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00",
            b"LWG\x01\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
            b"LWG\x01\x04\x01\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00x",
        ] {
            assert_eq!(
                Message::decode(Bytes::copy_from_slice(body))
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData,
                "{body:?}"
            );
        }

        for message in [
            Message::Data(Bytes::new()),
            Message::Attach { id: 0, epoch: 1 },
            Message::Reserve { id: 1, epoch: 0 },
        ] {
            assert_eq!(
                message.encode().unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
    }

    #[test]
    fn enforces_total_size_and_allows_empty_snapshots() {
        let max_payload = MAX_BODY - HEADER_LEN;
        let message = Message::Data(Bytes::from(vec![1; max_payload]));
        let body = message.encode().unwrap();
        assert_eq!(body.len() + size_of::<u32>(), MAX_TOTAL);
        assert_eq!(Message::decode(body.clone()).unwrap(), message);

        let mut oversized = BytesMut::from(body.as_ref());
        oversized.put_u8(1);
        assert_eq!(
            Message::decode(oversized.freeze()).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        let message = Message::Snapshot(Bytes::from(vec![1; max_payload + 1]));
        assert_eq!(
            message.encode().unwrap_err().kind(),
            ErrorKind::InvalidInput
        );

        for message in [
            Message::Snapshot(Bytes::new()),
            Message::Restore(Bytes::new()),
        ] {
            assert_eq!(Message::decode(message.encode().unwrap()).unwrap(), message);
        }
    }
}
