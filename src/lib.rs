// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! A simple file-based, rotating write-ahead log with checksumming.
//!
//! # Example
//!
//! ```
//! use hadrians_wal::{DurabilityLevel, Wal};
//! # use tempfile::tempdir;
//!
//! # fn main() -> hadrians_wal::Result<()> {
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
//! Wal::recover(&dir).replay(|fragment| {
//!     for record in fragment {
//!         let record = record?;
//!         recovered.push(record.payload().to_vec());
//!     }
//!     Ok(())
//! })?;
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

mod checksum;
mod error;
mod file;
mod io;
mod record;
mod recovery;

use std::collections::VecDeque;
use std::fs::File;
use std::hash::Hasher;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use byteorder::{WriteBytesExt, LE};
pub use error::{Error, Result};
use varint_rs::VarintWriter;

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
const PREALLOCATED_BYTES: u64 = 32 * 1_024 * 1_024; // 32 MiB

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
    writer: BufWriter<File>,
    current_fragment: FragmentId,
    seqno: SeqNo,
    active_size: u64,

    base_seqno: u64,

    sealed_fragments: VecDeque<FragmentId>,
}

fn format_wal_fragment_name(path: &Path, id: FragmentId) -> PathBuf {
    path.join(format!("{id}.wal"))
}

impl Wal {
    /// Prepares a WAL recovery.
    pub fn recover(path: impl AsRef<Path>) -> Recovery {
        let path = std::path::absolute(path.as_ref()).expect("path should be valid");

        log::debug!("Initializing WAL recovery at {}", path.display());

        Recovery {
            path,
            current_fragment: 0,
            highest_seqno: None,
            last_valid_pos: 0,
            base_seqno: 0,
            sealed_fragments: VecDeque::new(),
        }
    }

    // TODO: On unix, fsync parent folder

    /// Creates a new WAL, failing if it conflicts with existing data.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn create(path: impl AsRef<Path>) -> crate::Result<Self> {
        let path = std::path::absolute(path.as_ref()).expect("path should be valid");
        log::debug!("Creating WAL at {}", path.display());

        let writer = {
            let file = File::create_new(format_wal_fragment_name(&path, FragmentId::default()))?;
            file.set_len(PREALLOCATED_BYTES)?;
            file.sync_all()?;
            BufWriter::new(file)
        };

        fsync_directory(path.parent().expect("should have parent"))?;

        Ok(Self {
            path,
            writer,
            current_fragment: 0,
            seqno: SeqNo::default(),
            active_size: 0,
            base_seqno: 0,
            sealed_fragments: VecDeque::new(),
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

    /// Rotates the WAL to a new fragment.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn rotate(&mut self) -> crate::Result<()> {
        log::trace!("Rotating active WAL fragment #{}", self.current_fragment);

        self.flush(DurabilityLevel::SyncAll)?;

        let next_fragment = self.current_fragment + 1;
        self.writer = {
            let path = format_wal_fragment_name(&self.path, next_fragment);
            let file = File::create(&path)?;
            file.set_len(PREALLOCATED_BYTES)?;
            file.sync_all()?;
            fsync_directory(path.parent().expect("should have parent"))?;
            BufWriter::new(file)
        };

        self.sealed_fragments.push_back(self.current_fragment);
        self.current_fragment = next_fragment;
        self.active_size = 0;

        log::trace!(
            "Rotated WAL, active fragment now #{}",
            self.current_fragment,
        );

        Ok(())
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

            std::fs::remove_file(format_wal_fragment_name(&self.path, fragment_id))?;
            fsync_directory(&self.path)?;

            self.sealed_fragments.pop_front();
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};

    use tempfile::tempdir;
    use test_log::test;

    use super::*;
    use crate::recovery::FragmentIter;
    use crate::DurabilityLevel::SyncAll;

    #[test]
    fn decoder_reads_record_and_stops_at_eof() -> crate::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("0.wal");

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"hello world!")?;
            wal.flush(SyncAll)?;
        }

        let mut fragment = FragmentIter::new(path, 0)?;
        assert_eq!(
            fragment
                .next()
                .transpose()?
                .map(|record| record.payload().to_vec()),
            Some(b"hello world!".to_vec()),
        );
        assert!(fragment.next().is_none());

        Ok(())
    }

    #[test]
    fn decoder_rejects_checksum_mismatch() -> crate::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("0.wal");

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"hello world!")?;
            wal.flush(SyncAll)?;
        }

        {
            let mut file = OpenOptions::new().write(true).open(&path)?;
            file.seek(SeekFrom::Start(13))?;
            file.write_all(&u64::to_le_bytes(0))?;
        }

        let mut fragment = FragmentIter::new(path, 0)?;
        assert!(matches!(fragment.next(), Some(Err(_))));

        Ok(())
    }

    #[test]
    fn wal_smoke_test() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"hello world!")?;
            wal.flush(SyncAll)?;
        }

        {
            let mut recovered = Vec::new();

            let recovery = Wal::recover(dir.path());

            recovery.replay(|fragment| {
                for record in fragment {
                    recovered.push(record?.payload().to_vec());
                }
                Ok(())
            })?;

            assert_eq!(
                [b"hello world!".to_vec()],
                &*recovered,
                "should have recovered 'hello world!'",
            );
        }

        Ok(())
    }

    #[test]
    fn wal_rotate_recovery() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"hello world!")?;
            wal.rotate()?;
            wal.append(b"see you world!")?;
            wal.flush(SyncAll)?;
        }

        {
            let mut recovered = Vec::new();

            let recovery = Wal::recover(dir.path());

            recovery.replay(|fragment| {
                for record in fragment {
                    recovered.push(record?.payload().to_vec());
                }
                Ok(())
            })?;

            assert_eq!(
                [b"hello world!".to_vec(), b"see you world!".to_vec()],
                &*recovered,
                "should have recovered both records",
            );
        }

        Ok(())
    }

    #[test]
    fn wal_rotate_continue_after_recovery() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"hello world!")?;
            wal.rotate()?;
            wal.append(b"see you world!")?;
            wal.flush(SyncAll)?;
        }

        {
            let mut recovered = Vec::new();

            let recovery = Wal::recover(dir.path());

            let mut wal = recovery.replay(|fragment| {
                for record in fragment {
                    let record = record?;
                    recovered.push((record.seqno(), record.payload().to_vec()));
                }
                Ok(())
            })?;

            assert_eq!(
                [
                    (0, b"hello world!".to_vec()),
                    (1, b"see you world!".to_vec()),
                ],
                &*recovered,
                "should have recovered both records",
            );

            wal.append(b"1234")?;
            wal.append(b"5678")?;
            wal.flush(SyncAll)?;
        }

        {
            let mut recovered = Vec::new();

            let recovery = Wal::recover(dir.path());

            recovery.replay(|fragment| {
                for record in fragment {
                    let record = record?;
                    recovered.push((record.seqno(), record.payload().to_vec()));
                }
                Ok(())
            })?;

            assert_eq!(
                [
                    (0, b"hello world!".to_vec()),
                    (1, b"see you world!".to_vec()),
                    (2, b"1234".to_vec()),
                    (3, b"5678".to_vec()),
                ],
                &*recovered,
                "should have recovered both records",
            );
        }

        Ok(())
    }

    #[test]
    fn wal_tracks_sealed_fragments() -> crate::Result<()> {
        let dir = tempdir()?;
        let mut wal = Wal::create(dir.path())?;

        assert_eq!(wal.sealed_fragment_count(), 0);

        wal.append(b"first")?;
        wal.rotate()?;
        assert_eq!(wal.sealed_fragment_count(), 1);

        wal.append(b"second")?;
        wal.rotate()?;
        assert_eq!(wal.sealed_fragment_count(), 2);

        assert!(dir.path().join("0.wal").exists());
        assert!(dir.path().join("1.wal").exists());
        assert!(dir.path().join("2.wal").exists());

        Ok(())
    }

    #[test]
    fn wal_prunes_sealed_fragments_in_order() -> crate::Result<()> {
        let dir = tempdir()?;
        let mut wal = Wal::create(dir.path())?;

        wal.append(b"0")?;
        wal.rotate()?;
        wal.append(b"1")?;
        wal.rotate()?;
        wal.append(b"2")?;
        wal.rotate()?;
        wal.append(b"3")?;
        wal.flush(SyncAll)?;

        assert_eq!(wal.sealed_fragment_count(), 3);

        // A middle fragment cannot be removed while an older fragment remains.
        wal.prune(|fragment_id| fragment_id == 1)?;
        assert_eq!(wal.sealed_fragment_count(), 3);

        wal.prune(|fragment_id| fragment_id < 2)?;
        assert_eq!(wal.sealed_fragment_count(), 1);
        assert!(!dir.path().join("0.wal").exists());
        assert!(!dir.path().join("1.wal").exists());
        assert!(dir.path().join("2.wal").exists());
        assert!(dir.path().join("3.wal").exists());

        wal.prune(|_| true)?;
        assert_eq!(wal.sealed_fragment_count(), 0);
        assert!(!dir.path().join("2.wal").exists());
        assert!(dir.path().join("3.wal").exists());

        Ok(())
    }

    #[test]
    fn recovery_restores_sealed_fragments() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"0")?;
            wal.rotate()?;
            wal.append(b"1")?;
            wal.rotate()?;
            wal.append(b"2")?;
            wal.flush(SyncAll)?;
        }

        let mut wal = Wal::recover(dir.path()).replay(|fragment| {
            for record in fragment {
                let _record = record?;
            }
            Ok(())
        })?;

        assert_eq!(wal.sealed_fragment_count(), 2);

        wal.prune(|fragment_id| fragment_id == 0)?;
        assert_eq!(wal.sealed_fragment_count(), 1);
        assert!(!dir.path().join("0.wal").exists());
        assert!(dir.path().join("1.wal").exists());

        Ok(())
    }

    #[test]
    fn wal_detects_gap_after_first_fragment_is_truncated() -> crate::Result<()> {
        let dir = tempdir()?;

        let first_fragment_size = {
            let mut wal = Wal::create(dir.path())?;
            wal.append(b"1")?;
            wal.append(b"2")?;
            let first_fragment_size = wal.active_fragment_size();
            wal.append(b"3")?;
            wal.rotate()?;
            wal.append(b"4")?;
            wal.append(b"5")?;
            wal.flush(SyncAll)?;

            first_fragment_size
        };

        // Overwrite the first segment to create a gap in the sequence numbers
        {
            let first_fragment = OpenOptions::new()
                .write(true)
                .open(dir.path().join("0.wal"))?;
            first_fragment.set_len(first_fragment_size)?;
            first_fragment.sync_all()?;
        }

        let mut seqnos = Vec::new();
        let mut expected = Option::<SeqNo>::None;
        let mut found_gap = false;

        Wal::recover(dir.path()).replay(|fragment| {
            for record in fragment {
                let seqno = record?.seqno();

                match expected {
                    Some(s) => {
                        if seqno == s {
                            expected = Some(seqno + 1);
                        } else {
                            found_gap = true;
                        }
                    }
                    None => {
                        expected = Some(seqno + 1);
                    }
                }

                seqnos.push(seqno);
            }
            Ok(())
        })?;

        assert_eq!(seqnos, vec![0, 1, 3, 4]);
        assert!(found_gap, "must have found a gap");

        Ok(())
    }
}
