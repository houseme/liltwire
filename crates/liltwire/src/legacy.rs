//! Per-frame transforms for the legacy client and gateway protocol.

use std::{io, sync::Arc};

use bytes::{BufMut, BytesMut};
use rc4::{KeyInit, Rc4, StreamCipher};
use zeroize::Zeroizing;

use crate::tcp::Role;

pub(crate) struct Legacy {
    role: Role,
    key: Arc<Zeroizing<[u8; 8]>>,
    pending: bool,
    // The next outbound serial for a client, or the next expected serial for a server.
    serial: u8,
    mismatches: u8,
}

/// The key and optional serial at the time a frame enters the write queue.
pub(crate) struct Seal {
    key: Arc<Zeroizing<[u8; 8]>>,
    serial: Option<u8>,
}

impl Legacy {
    pub(crate) fn new(role: Role, key: [u8; 8]) -> Self {
        Self {
            role,
            key: Arc::new(Zeroizing::new(key)),
            pending: true,
            serial: 0,
            mismatches: 0,
        }
    }

    pub(crate) fn pending(&self) -> bool {
        self.pending
    }

    pub(crate) fn switch_key(&mut self, key: [u8; 8]) {
        self.key = Arc::new(Zeroizing::new(key));
        self.pending = false;
        if matches!(self.role, Role::Server) {
            self.serial = 1;
        }
    }

    pub(crate) fn open(&mut self, body: &mut BytesMut) -> io::Result<()> {
        crypt(&self.key, body)?;
        if matches!(self.role, Role::Server) {
            let Some((&serial, payload)) = body.split_last() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing client serial",
                ));
            };
            if serial == self.serial {
                self.mismatches = 0;
            } else if self.mismatches == 5 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "client serial mismatch",
                ));
            } else {
                self.mismatches += 1;
            }
            self.serial = self.serial.wrapping_add(1);
            body.truncate(payload.len());
        }
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> Seal {
        Seal {
            key: Arc::clone(&self.key),
            serial: matches!(self.role, Role::Client).then_some(self.serial),
        }
    }

    pub(crate) fn advance(&mut self) {
        if matches!(self.role, Role::Client) {
            self.serial = self.serial.wrapping_add(1);
        }
    }
}

impl Seal {
    pub(crate) fn extra(&self) -> usize {
        usize::from(self.serial.is_some())
    }

    pub(crate) fn apply(&self, body: &mut BytesMut) -> io::Result<()> {
        if let Some(serial) = self.serial {
            body.put_u8(serial);
        }
        crypt(&self.key, body)
    }
}

fn crypt(key: &[u8; 8], body: &mut [u8]) -> io::Result<()> {
    let mut cipher = Rc4::new_from_slice(key)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid legacy key length"))?;
    // Preserve the RustCrypto state machine. Vectorize only the independent
    // byte XOR, with fixed-size, zeroized scratch and no heap allocation.
    #[cfg(any(feature = "simd", feature = "simd-wide"))]
    // Small frames are faster on the single-pass transform: they avoid
    // dispatch and the extra write, read and zeroization of the scratch.
    if body.len() >= 8 * 1024 {
        let mut block = Zeroizing::new([0u8; 1024]);
        for chunk in body.chunks_mut(block.len()) {
            let mask = &mut block[..chunk.len()];
            cipher
                .try_write_keystream(mask)
                .map_err(|_| io::ErrorKind::InvalidData)?;
            xor_bytes(chunk, mask);
        }
        return Ok(());
    }
    cipher
        .try_apply_keystream(body)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid legacy frame body"))
}

#[cfg(feature = "simd")]
fn xor_bytes(data: &mut [u8], mask: &[u8]) {
    use fearless_simd::{Level, dispatch, prelude::*};
    fn apply<S: Simd>(simd: S, data: &mut [u8], mask: &[u8]) {
        let width = S::u8s::LEN;
        let mut left = data.chunks_exact_mut(width);
        let mut right = mask.chunks_exact(width);
        for (dst, src) in left.by_ref().zip(right.by_ref()) {
            (S::u8s::from_slice(simd, dst) ^ S::u8s::from_slice(simd, src)).store_slice(dst);
        }
        for (dst, src) in left.into_remainder().iter_mut().zip(right.remainder()) {
            *dst ^= src;
        }
    }
    let level = Level::new();
    #[cfg(feature = "simd-wide")]
    if level.is_fallback() {
        return xor_wide(data, mask);
    }
    dispatch!(level, simd => apply(simd, data, mask));
}

#[cfg(all(feature = "simd-wide", not(feature = "simd")))]
use xor_wide as xor_bytes;

#[cfg(feature = "simd-wide")]
fn xor_wide(data: &mut [u8], mask: &[u8]) {
    let (left, tail) = data.as_chunks_mut::<32>();
    let (right, rest) = mask.as_chunks::<32>();
    for (dst, src) in left.iter_mut().zip(right) {
        *dst = (wide::u8x32::from(*dst) ^ wide::u8x32::from(*src)).into();
    }
    for (dst, src) in tail.iter_mut().zip(rest) {
        *dst ^= src;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_transform_matches_rustcrypto_at_vector_and_scratch_boundaries() {
        for size in [
            0, 1, 255, 256, 257, 287, 512, 1023, 1024, 1025, 4097, 8191, 8192, 8193, 9215, 9216,
            9217, 65531,
        ] {
            let mut actual: Vec<u8> = (0..size).map(|n| n as u8).collect();
            let mut expected = actual.clone();
            Rc4::new_from_slice(&INITIAL_KEY)
                .unwrap()
                .apply_keystream(&mut expected);
            crypt(&INITIAL_KEY, &mut actual).unwrap();
            assert_eq!(actual, expected, "length {size}");
        }
    }

    // The two 64-bit test keys from RFC 6229, section 2.
    const INITIAL_KEY: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
    const NEXT_KEY: [u8; 8] = [0x64, 0x19, 0x10, 0x83, 0x32, 0x22, 0x77, 0x2a];
    const INITIAL_STREAM_BYTE: u8 = 0x97;
    const NEXT_STREAM_BYTE: u8 = 0xbb;

    fn seal_frame(seal: &Seal, payload: &[u8]) -> BytesMut {
        let mut body = BytesMut::from(payload);
        seal.apply(&mut body).unwrap();
        body
    }

    #[test]
    fn frames_match_known_bytes_in_both_directions() {
        let mut client = Legacy::new(Role::Client, INITIAL_KEY);
        let mut server = Legacy::new(Role::Server, INITIAL_KEY);
        let payload = [0x10, 0x08];
        // RFC 6229 starts this stream with 97 ab 8a.
        let client_body = [0x87, 0xa3, 0x8a];
        let server_body = [0x87, 0xa3];

        let to_server = client.snapshot();
        assert_eq!(to_server.extra(), 1);
        assert_eq!(&seal_frame(&to_server, &payload)[..], &client_body);
        let mut body = BytesMut::from(client_body.as_slice());
        server.open(&mut body).unwrap();
        assert_eq!(&body[..], &payload);

        let to_client = server.snapshot();
        assert_eq!(to_client.extra(), 0);
        assert_eq!(&seal_frame(&to_client, &payload)[..], &server_body);
        let mut body = BytesMut::from(server_body.as_slice());
        client.open(&mut body).unwrap();
        assert_eq!(&body[..], &payload);
    }

    #[test]
    fn reply_keeps_its_key_and_client_keeps_its_serial_after_switch() {
        let mut client = Legacy::new(Role::Client, INITIAL_KEY);
        let mut server = Legacy::new(Role::Server, INITIAL_KEY);
        assert!(client.pending() && server.pending());

        let request = client.snapshot();
        assert_eq!(&seal_frame(&request, &[])[..], &[INITIAL_STREAM_BYTE]);
        let mut body = seal_frame(&client.snapshot(), &[]);
        client.advance();
        server.open(&mut body).unwrap();
        assert!(body.is_empty());
        assert_eq!(&seal_frame(&request, &[])[..], &[INITIAL_STREAM_BYTE]);

        let reply = server.snapshot();
        server.switch_key(NEXT_KEY);
        let mut body = seal_frame(&reply, &[0x00]);
        assert_eq!(&body[..], &[INITIAL_STREAM_BYTE]);
        client.open(&mut body).unwrap();
        assert_eq!(&body[..], &[0x00]);
        client.switch_key(NEXT_KEY);
        assert!(!client.pending() && !server.pending());

        let mut body = seal_frame(&client.snapshot(), &[]);
        assert_eq!(&body[..], &[NEXT_STREAM_BYTE ^ 1]);
        server.open(&mut body).unwrap();
        assert!(body.is_empty());
    }

    #[test]
    fn client_and_server_serials_wrap() {
        let mut client = Legacy::new(Role::Client, INITIAL_KEY);
        let mut server = Legacy::new(Role::Server, INITIAL_KEY);
        for serial in (0..=u8::MAX).chain([0, 1]) {
            let mut body = seal_frame(&client.snapshot(), &[]);
            assert_eq!(&body[..], &[INITIAL_STREAM_BYTE ^ serial]);
            client.advance();
            server.open(&mut body).unwrap();
            assert!(body.is_empty());
            assert_eq!(server.mismatches, 0);
        }
    }

    #[test]
    fn sixth_consecutive_mismatch_fails_and_match_clears_the_count() {
        let mut server = Legacy::new(Role::Server, INITIAL_KEY);
        let mut open_serial = |serial| {
            let mut body = BytesMut::from([INITIAL_STREAM_BYTE ^ serial].as_slice());
            server.open(&mut body)
        };

        for _ in 0..5 {
            open_serial(200).unwrap();
        }
        open_serial(5).unwrap();

        for _ in 0..5 {
            open_serial(200).unwrap();
        }
        let err = open_serial(200).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "client serial mismatch");
    }

    #[test]
    fn switching_resets_server_serial_and_preserves_mismatch_count() {
        let mut server = Legacy::new(Role::Server, INITIAL_KEY);
        for _ in 0..5 {
            let mut body = BytesMut::from([INITIAL_STREAM_BYTE ^ 200].as_slice());
            server.open(&mut body).unwrap();
        }
        server.switch_key(NEXT_KEY);
        let mut wrong = BytesMut::from([NEXT_STREAM_BYTE ^ 5].as_slice());
        assert_eq!(
            server.open(&mut wrong).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
