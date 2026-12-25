//! Versioned, host-persisted ownership records for a drained directory.

use super::Owner;
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind::InvalidData},
};

const MAGIC: [u8; 4] = *b"LWD1";

/// A sealed directory, without leases, mailboxes or game state. Keep the
/// latest bytes and the trusted epoch allocation record in durable storage.
/// The checksum detects damage, not tampering or rollback.
#[derive(Debug)]
pub struct DirectorySnapshot {
    pub(super) realm: u32,
    pub(super) last_epoch: u64,
    pub(super) serial: u64,
    pub(super) owners: Vec<Owner>,
}

impl DirectorySnapshot {
    /// All assignments in room ID order, including expired ones.
    pub fn owners(&self) -> &[Owner] {
        &self.owners
    }

    /// Epoch watermark, including released rooms and aborted reservations.
    pub fn last_epoch(&self) -> u64 {
        self.last_epoch
    }

    /// Encode outside the directory lock. Publish the complete result atomically.
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = postcard::to_allocvec(&(
            MAGIC,
            self.realm,
            self.last_epoch,
            self.serial,
            &self.owners,
        ))
        .map_err(|_| InvalidData)?;
        let digest = blake3::hash(&bytes);
        bytes.extend_from_slice(digest.as_bytes());
        Ok(bytes)
    }

    /// Validate the checksum, version, room count, ordering and epochs before restore.
    /// Bound the input at the storage boundary as well as limiting the decoded room count.
    pub fn decode(bytes: &[u8], max_rooms: usize) -> io::Result<Self> {
        let (data, digest) = bytes.split_at(
            bytes
                .len()
                .checked_sub(blake3::OUT_LEN)
                .ok_or(InvalidData)?,
        );
        if blake3::hash(data).as_bytes() != digest {
            return Err(InvalidData.into());
        }
        // Decode the sequence length before allocating. Each owner needs at
        // least one byte for each of three varints.
        let ((magic, realm, last_epoch, serial, count), mut rest) =
            postcard::take_from_bytes::<([u8; 4], u32, u64, u64, usize)>(data)
                .map_err(|_| InvalidData)?;
        if magic != MAGIC || count > max_rooms || count > rest.len() / 3 {
            return Err(InvalidData.into());
        }
        let mut owners = Vec::with_capacity(count);
        let mut epochs = BTreeSet::new();
        let mut previous = 0;
        for _ in 0..count {
            let (owner, tail) =
                postcard::take_from_bytes::<Owner>(rest).map_err(|_| InvalidData)?;
            if owner.room <= previous
                || owner.node == 0
                || owner.epoch == 0
                || owner.epoch > last_epoch
                || !epochs.insert(owner.epoch)
            {
                return Err(InvalidData.into());
            }
            previous = owner.room;
            owners.push(owner);
            rest = tail;
        }
        if !rest.is_empty() {
            return Err(InvalidData.into());
        }
        Ok(Self {
            realm,
            last_epoch,
            serial,
            owners,
        })
    }
}
