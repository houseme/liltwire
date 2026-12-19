//! Opt-in envelope for application payloads and offline assets. Apply before
//! framing, after agreeing on the format with the receiver. CRC detects damage,
//! not forgery. Do not compress secrets together with attacker-controlled input.
//! LZMA2 is CPU-bound: use blocking workers for large assets.
use lzma_rust2::{Lzma2Options, Lzma2Reader, Lzma2Writer};
use std::{
    borrow::Cow,
    io::{self, ErrorKind, Read, Write},
};

pub use crc_fast::{crc32_iscsi as crc32c, crc32_iso_hdlc as crc32, crc64_nvme};

const MAGIC: &[u8; 4] = b"LWC1";
const DICT: u32 = 256 * 1024;
const HEADER: usize = 16;
/// Envelope header plus a CRC32C trailer over all preceding bytes.
pub const OVERHEAD: usize = HEADER + 4;

/// Compression policy for one LWC1 envelope. The header identifies the encoding actually used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Compression {
    /// Keep the original bytes, with length and checksums.
    None,
    /// Try LZMA2 for payloads of at least 256 bytes, retaining it only if smaller.
    #[default]
    Auto,
    /// Always emit a raw LZMA2 stream, even for small or incompressible input.
    Lzma2,
}

/// Bound both the original data and the encoded body (excluding OVERHEAD).
#[derive(Debug, Clone, Copy)]
pub struct Codec {
    limit: usize,
}

impl Codec {
    /// Require a positive byte limit representable on the wire and safe to allocate with the envelope.
    pub fn new(limit: usize) -> io::Result<Self> {
        if limit == 0 || limit > u32::MAX as usize || limit > isize::MAX as usize - OVERHEAD {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(Self { limit })
    }

    /// Encode one bounded body. Allow an additional [OVERHEAD] bytes when sizing the transport frame.
    /// Forced compression can exceed the configured limit even when the input fits.
    pub fn encode(self, data: &[u8], mode: Compression) -> io::Result<Vec<u8>> {
        if data.len() > self.limit {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let compress =
            mode == Compression::Lzma2 || (mode == Compression::Auto && data.len() >= 256);
        let mut output = Vec::new();
        if !compress {
            // Leave space for the trailing CRC as well as the payload.
            output
                .try_reserve_exact(data.len() + OVERHEAD)
                .map_err(io::Error::other)?;
        }
        output.resize(HEADER, 0);
        if compress {
            let mut options = Lzma2Options::with_preset(0);
            options.lzma_options.dict_size = DICT;
            let mut writer = Lzma2Writer::new(&mut output, options);
            writer.write_all(data)?;
            writer.finish()?;
        }
        let compressed =
            compress && (mode == Compression::Lzma2 || output.len() - HEADER < data.len());
        if !compressed {
            output.truncate(HEADER);
            output.extend_from_slice(data);
        }
        if output.len() - HEADER > self.limit {
            return Err(ErrorKind::FileTooLarge.into());
        }
        output[..4].copy_from_slice(MAGIC);
        output[4] = u8::from(compressed);
        output[8..12].copy_from_slice(&(data.len() as u32).to_le_bytes());
        output[12..16].copy_from_slice(&crc32c(data).to_le_bytes());
        output.extend_from_slice(&crc32c(&output).to_le_bytes());
        Ok(output)
    }

    /// Verify the wire CRC before allocating the output. Uncompressed messages
    /// borrow the caller's buffer. Reject short, oversized and trailing data.
    pub fn decode(self, wire: &[u8]) -> io::Result<Cow<'_, [u8]>> {
        if wire.len() < OVERHEAD || &wire[..4] != MAGIC || wire[5..8] != [0; 3] || wire[4] > 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        let len = u32::from_le_bytes(wire[8..12].try_into().unwrap()) as usize;
        if len > self.limit || wire.len() - OVERHEAD > self.limit {
            return Err(ErrorKind::FileTooLarge.into());
        }
        let (packet, check) = wire.split_at(wire.len() - 4);
        if check != crc32c(packet).to_le_bytes() {
            return Err(ErrorKind::InvalidData.into());
        }
        let body = &packet[HEADER..];
        let plain = if packet[4] == 0 {
            if body.len() != len {
                return Err(ErrorKind::InvalidData.into());
            }
            Cow::Borrowed(body)
        } else {
            let mut reader = Lzma2Reader::new_mem_limit(body, DICT, 1024, None)?;
            let mut out = Vec::new();
            // The CRC covers corruption, not the truth of the advertised size.
            // Require actual output before growing past the first 64 KiB.
            while out.len() < len {
                let start = out.len();
                let chunk = (len - start).min(start.max(64 * 1024));
                out.try_reserve_exact(chunk).map_err(io::Error::other)?;
                out.resize(start + chunk, 0);
                reader.read_exact(&mut out[start..])?;
            }
            if reader.read(&mut [0])? != 0 || !reader.into_inner().is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            Cow::Owned(out)
        };
        if packet[12..16] != crc32c(&plain).to_le_bytes() {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(plain)
    }
}
