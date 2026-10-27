// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! A simple file-based, rotating write-ahead log with checksumming.
//!
//! # Example
//!
//! ```
//! use hwal::{DurabilityLevel, Wal};
//! # use tempfile::tempdir;
//!
//! # fn main() -> hwal::Result<()> {
//! # let dir = tempdir()?;
//! // Open a WAL and write some stuff
//! let mut wal = Wal::create(&dir)?;
//! wal.append(b"hello, WAL!")?;
//! wal.flush(DurabilityLevel::SyncAll)?;
//! drop(wal);
//!
//! // Recover the WAL
//! let mut recovered = Vec::new();
//!
//! let mut recovery = Wal::recover(&dir)?;
//!
//! for record in recovery.by_ref() {
//!     let record = record?;
//!     recovered.push(record.payload().to_vec());
//! }
//!
//! assert_eq!(recovered, vec![b"hello, WAL!".to_vec()]);
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![deny(clippy::all, missing_docs)]
#![deny(clippy::unwrap_used)]
#![deny(clippy::indexing_slicing)]
#![warn(clippy::pedantic, clippy::nursery)]
#![warn(clippy::expect_used, clippy::cargo)]
#![allow(clippy::missing_const_for_fn, clippy::significant_drop_tightening)]
#![warn(clippy::multiple_crate_versions)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod builder;
mod checksum;
mod error;
mod file;
mod io;
mod record;
mod recovery;

#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::fs::File;
use std::hash::Hasher;
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use byteorder::{WriteBytesExt, LE};
pub use error::{Error, Result};
use varint_rs::VarintWriter;

use crate::builder::Options;
pub use crate::builder::{Builder, DefaultNameStrategy, NameStrategy};
use crate::checksum::ChecksummedWriter;
use crate::file::fsync_directory;
use crate::io::CountingWriter;
use crate::recovery::Recovery;

/// Fragment ID
///
/// Monotonically increasing
pub type FragmentId = u64;

/// WAL sequence number
///
/// Monotonically increasing
pub type SeqNo = u64;

const HEADER: [u8; 4] = [b'H', b'W', 0x0, 0x0];

/// Possible durability levels when flushing
#[derive(Clone, Copy)]
pub enum DurabilityLevel {
    /// Flushes to OS buffers.
    ///
    /// Corresponds to `write()` on Unix.
    Buffer,

    /// Flushes data and syncs using `fsyncdata` or equivalent.
    SyncData,

    /// Flushes data and syncs using `fsync` or equivalent.
    SyncAll,
}

/// A file-based write-ahead log
pub struct Wal {
    path: PathBuf,
    opts: Options,

    writer: BufWriter<File>,

    current_fragment: FragmentId,
    sealed_fragments: VecDeque<FragmentId>,

    seqno: SeqNo,
    active_size: u64,
    base_seqno: u64,
}

impl Wal {
    /// Creates a new WAL builder.
    #[must_use]
    pub fn builder() -> Builder {
        Builder::default()
    }

    /// Creates a new WAL, failing if it conflicts with existing data.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub(crate) fn create(path: PathBuf, opts: Options) -> crate::Result<Self> {
        log::debug!("Creating WAL at {}", path.display());

        let writer = {
            let file = File::create_new(opts.name_strategy.fmt(&path, FragmentId::default()))?;

            if opts.preallocation_bytes > 0 {
                file.set_len(opts.preallocation_bytes)?;
            }
            file.sync_all()?;

            BufWriter::new(file)
        };

        #[expect(clippy::expect_used)]
        fsync_directory(path.parent().expect("should have parent"))?;

        Ok(Self {
            path,
            writer,
            current_fragment: 0,
            seqno: SeqNo::default(),
            active_size: 0,
            base_seqno: 0,
            sealed_fragments: VecDeque::new(),
            opts,
        })
    }

    /// Returns the size of the active (latest) WAL fragments in bytes.
    #[must_use]
    pub fn active_fragment_size(&self) -> u64 {
        self.active_size
    }

    /// Returns the number of sealed (non-active) WAL fragments.
    #[must_use]
    pub fn sealed_fragment_count(&self) -> usize {
        self.sealed_fragments.len()
    }

    /// Returns the disk usage of the WAL.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn disk_usage(&self) -> crate::Result<u64> {
        let mut size = self.active_fragment_size();

        for &id in &self.sealed_fragments {
            let fsize = std::fs::File::open(self.opts.name_strategy.fmt(&self.path, id))?
                .metadata()?
                .len();

            size += fsize;
        }

        Ok(size)
    }

    /// Rotates the WAL to a new fragment.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn rotate(&mut self) -> crate::Result<PathBuf> {
        log::trace!("Rotating active WAL fragment #{}", self.current_fragment);

        self.flush(DurabilityLevel::SyncAll)?;

        let next_fragment = self.current_fragment + 1;
        let new_path = self.opts.name_strategy.fmt(&self.path, next_fragment);

        self.writer = {
            let file = File::create(&new_path)?;

            if self.opts.preallocation_bytes > 0 {
                file.set_len(self.opts.preallocation_bytes)?;
            }

            file.sync_all()?;

            #[expect(clippy::expect_used, clippy::missing_panics_doc)]
            fsync_directory(new_path.parent().expect("should have parent"))?;

            BufWriter::new(file)
        };

        self.sealed_fragments.push_back(self.current_fragment);
        self.current_fragment = next_fragment;
        self.active_size = 0;

        log::trace!(
            "Rotated WAL, active fragment now #{}",
            self.current_fragment,
        );

        Ok(new_path)
    }

    /// Adds a new WAL record.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn append(&mut self, payload: &[u8]) -> crate::Result<()> {
        // WAL record frame format (integers are little-endian):
        //
        // +------------+--------+-----------+--------------+-------------+---------+
        // | header     | seqno  | -         | payload hash | payload len | payload |
        // | 4 bytes    | ?      |           | 4 bytes      | ? bytes     | N bytes |
        // +------------+--------+-----------+--------------+-------------+---------+
        // | "HW\0\0"   | ???    | -         | u32          | ?           | bytes   |
        // +------------+--------+-----------+--------------+-------------+---------+

        // 36 byte values:
        //
        // initial: 28816
        // | header     | seqno  | hash type | payload hash | payload len | payload | trailer  |
        // | 4 bytes    | 8      | 1 byte    | 4 bytes      | 4 bytes     | N bytes | 2 bytes  |
        //
        // move hash type into header: 28328
        //
        // change payload len to u64 varint: 26860
        //
        // change seqno format: 24404

        let mut counter = CountingWriter::new(&mut self.writer);

        // Write WAL header
        let checksum = {
            let mut writer = ChecksummedWriter::new(&mut counter);

            writer.write_all(&HEADER)?;

            if self.active_size == 0 {
                writer.write_u64::<LE>(self.seqno)?;
                self.base_seqno = self.seqno;
            } else {
                writer.write_u64_varint(self.seqno - self.base_seqno)?;
            }

            #[expect(
                clippy::cast_possible_truncation,
                reason = "we purposefully only use the lower 32 bits of the hash"
            )]
            writer.write_u32::<LE>({
                let mut h = xxhash_rust::xxh3::Xxh3Default::default();
                h.write(payload);

                h.digest() as u32
            })?;
            writer.write_u64_varint(payload.len() as u64)?;

            #[expect(
                clippy::cast_possible_truncation,
                reason = "we purposefully only use the lower 16 bits of the hash"
            )]
            {
                writer.checksum() as u16
            }
        };
        counter.write_u16::<LE>(checksum)?;

        // Write payload
        counter.write_all(payload)?;

        self.seqno += 1;
        self.active_size += counter.count() as u64;

        Ok(())
    }

    /// Flushes the active WAL contents.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn flush(&mut self, level: DurabilityLevel) -> crate::Result<()> {
        self.writer.flush()?;

        match level {
            DurabilityLevel::Buffer => Ok(()),
            DurabilityLevel::SyncData => self.writer.get_mut().sync_data(),
            DurabilityLevel::SyncAll => self.writer.get_mut().sync_all(),
        }
        .map_err(Into::into)
    }

    /// Prunes sealed WAL fragments from oldest to newest as long as `f` returns `true`.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn prune(&mut self, f: impl Fn(FragmentId) -> bool) -> crate::Result<()> {
        while let Some(&fragment_id) = self.sealed_fragments.front() {
            if !f(fragment_id) {
                break;
            }

            log::trace!("Removing sealed WAL fragment #{fragment_id}");

            std::fs::remove_file(self.opts.name_strategy.fmt(&self.path, fragment_id))?;
            fsync_directory(&self.path)?;

            self.sealed_fragments.pop_front();
        }

        Ok(())
    }
}
