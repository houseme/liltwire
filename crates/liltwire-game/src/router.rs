//! Decode one application message into a typed game command. The first two
//! bytes select an opcode (nonzero little-endian u16). Payload validation is
//! specific to the selected decoder. Player identity comes from the host.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

type Decode<C> = fn(u64, &[u8]) -> io::Result<C>;

/// Bounded registry of nonzero opcodes and their typed input decoders.
pub struct Router<C> {
    routes: BTreeMap<u16, Decode<C>>,
    max_routes: usize,
    max_payload: usize,
}

impl<C> Router<C> {
    /// The payload limit excludes the two-byte opcode.
    pub fn new(max_routes: usize, max_payload: usize) -> io::Result<Self> {
        if !(1..=u16::MAX as usize).contains(&max_routes) || max_payload == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid router limits",
            ));
        }
        Ok(Self {
            routes: BTreeMap::new(),
            max_routes,
            max_payload,
        })
    }

    /// The decoder receives the authenticated player ID and payload. A
    /// duplicate registration preserves the existing decoder.
    pub fn register(&mut self, opcode: u16, decode: Decode<C>) -> io::Result<()> {
        if opcode == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        if self.routes.contains_key(&opcode) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        if self.routes.len() >= self.max_routes {
            return Err(io::Error::new(ErrorKind::WouldBlock, "route limit reached"));
        }
        self.routes.insert(opcode, decode);
        Ok(())
    }

    /// Read a little-endian opcode and dispatch the remaining payload with the host-supplied player ID.
    ///
    /// # Errors
    /// A zero player ID yields [`ErrorKind::InvalidInput`]. A truncated or zero
    /// opcode or excessive payload yields [`ErrorKind::InvalidData`]. Unknown
    /// opcodes yield [`ErrorKind::NotFound`]. The selected decoder may also
    /// reject the payload according to the game's own schema.
    pub fn dispatch(&self, player: u64, frame: &[u8]) -> io::Result<C> {
        if player == 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (header, payload) = frame
            .split_first_chunk::<2>()
            .ok_or(ErrorKind::InvalidData)?;
        let opcode = u16::from_le_bytes(*header);
        if opcode == 0 || payload.len() > self.max_payload {
            return Err(ErrorKind::InvalidData.into());
        }
        let decode = self.routes.get(&opcode).ok_or(ErrorKind::NotFound)?;
        decode(player, payload)
    }
}
