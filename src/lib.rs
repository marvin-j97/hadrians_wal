//! Copyright (c) 2026-present, fjall-rs
//! This source code is licensed under both the Apache 2.0 and MIT License
//! (found in the LICENSE-* files in the repository)

// A write-ahead log

#![forbid(unsafe_code)]
#![deny(clippy::all, missing_docs)]
#![deny(clippy::unwrap_used)]
#![deny(clippy::indexing_slicing)]
#![warn(clippy::pedantic, clippy::nursery)]
#![warn(clippy::expect_used, clippy::cargo)]
#![allow(clippy::missing_const_for_fn, clippy::significant_drop_tightening)]
#![warn(clippy::multiple_crate_versions)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;

use std::fs::{DirEntry, File, OpenOptions};
use std::hash::Hasher;
use std::io::{BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};

use byteorder::{ReadBytesExt, WriteBytesExt, LE};
pub use error::{Error, Result};

type FragmentId = u64;
type SeqNo = u64;

const TRAILER: [u8; 4] = *b"HWAL";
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

/// WAL record
#[derive(Debug)]
pub struct Record {
    payload: Vec<u8>,
    seqno: SeqNo,
}

impl Record {
    /// Returns the record seqno.
    #[must_use]
    pub fn seqno(&self) -> SeqNo {
        self.seqno
    }

    /// Returns the user payload.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

struct CountingReader<R: Read> {
    inner: R,
    count: u64,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.count += n as u64;
        Ok(n)
    }
}

impl<R: Read> CountingReader<R> {
    pub fn new(inner: R) -> Self {
        Self { inner, count: 0 }
    }
}

/// A WAL fragment
pub struct FragmentIter {
    id: FragmentId,
    reader: BufReader<File>,
    highest_seqno: u64,
    item_count: usize,
    last_valid_pos: u64,
}

impl FragmentIter {
    fn new(path: PathBuf, id: FragmentId) -> crate::Result<Self> {
        let file = File::open(path)?;

        Ok(Self {
            id,
            reader: BufReader::new(file),
            highest_seqno: 0,
            item_count: 0,
            last_valid_pos: 0,
        })
    }

    /// The fragment ID.
    #[must_use]
    pub fn id(&self) -> FragmentId {
        self.id
    }

    /// Whether the fragment is the active (last) one.
    #[must_use]
    pub fn is_active(&self) -> bool {
        unimplemented!()
    }

    fn last_valid_pos(&self) -> u64 {
        self.last_valid_pos
    }

    fn get_highest_seqno(&self) -> Option<SeqNo> {
        if self.item_count == 0 {
            None
        } else {
            Some(self.highest_seqno)
        }
    }

    fn decode_next_record(&mut self) -> crate::Result<Option<Record>> {
        let mut header = [0; 4];

        let mut counter = CountingReader::new(&mut self.reader);

        match counter.read_exact(&mut header) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        }

        // Fragments are preallocated, so the unwritten tail is zero-filled.
        if header == [0; 4] {
            return Ok(None);
        }

        if header != [b'H', b'W', 0x0, 0x0] {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid WAL record header",
            )
            .into());
        }

        let seqno = counter.read_u64::<LE>()?;

        let hash_type = counter.read_u8()?;

        if hash_type != 0x0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unsupported WAL hash type",
            )
            .into());
        }

        let expected_hash = counter.read_u64::<LE>()?;
        let payload_size = counter.read_u32::<LE>()? as usize;
        let mut payload = vec![0; payload_size];
        counter.read_exact(&mut payload)?;

        let mut trailer = [0; 4];
        counter.read_exact(&mut trailer)?;

        if trailer != TRAILER {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid WAL record trailer",
            )
            .into());
        }

        let mut hasher = xxhash_rust::xxh3::Xxh3Default::default();
        hasher.write(&payload);

        if hasher.digest() != expected_hash {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "WAL record checksum mismatch",
            )
            .into());
        }

        self.item_count += 1;
        self.highest_seqno = seqno;

        self.last_valid_pos += counter.count;

        Ok(Some(Record { payload, seqno }))
    }
}

impl Iterator for FragmentIter {
    type Item = crate::Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        self.decode_next_record().transpose()
    }
}

/// WAL recovery
pub struct Recovery {
    path: PathBuf,
    current_fragment: FragmentId,
    highest_seqno: Option<SeqNo>,
    last_valid_pos: u64,
}

// TODO: error handling
#[allow(clippy::unwrap_used)]
fn extract_fragment_id(dirent: &DirEntry) -> FragmentId {
    let filename = dirent.file_name();
    let s = filename.to_str().unwrap();
    let s = s.strip_suffix(".wal").unwrap();
    s.parse().unwrap()
}

impl Recovery {
    /// Converts the recovery into a `Wal`.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn into_writer(self) -> crate::Result<Wal> {
        Ok(Wal {
            writer: {
                let path = format_wal_fragment_name(&self.path, self.current_fragment);
                eprintln!(
                    "Restoring active fragment as writer: {} @ 0x{:X}",
                    path.display(),
                    self.last_valid_pos,
                );
                let mut file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(self.last_valid_pos)?;
                if self.last_valid_pos < PREALLOCATED_BYTES {
                    file.set_len(PREALLOCATED_BYTES)?;
                }
                file.seek(std::io::SeekFrom::Start(self.last_valid_pos))?;
                BufWriter::new(file)
            },
            current_fragment: self.current_fragment,
            path: self.path,
            seqno: self.highest_seqno.map(|x| x + 1).unwrap_or_default(),
            active_size: self.last_valid_pos, // TODO: should be the as --------v | need to truncate file
        })
    }

    /// Replays the WAL.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn replay(
        mut self,
        mut f: impl FnMut(&mut FragmentIter) -> crate::Result<()>,
    ) -> crate::Result<Wal> {
        let mut fragment_paths = std::fs::read_dir(&self.path)?
            .filter_map(|dirent| match dirent {
                Ok(dirent) => {
                    if dirent
                        .path()
                        .as_os_str()
                        .to_string_lossy()
                        .ends_with(".wal")
                    {
                        Some(Ok(dirent))
                    } else {
                        None
                    }
                }
                Err(e) => Some(Err(e)),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;

        fragment_paths.sort_by(|a, b| {
            let a_id = extract_fragment_id(a);
            let b_id = extract_fragment_id(b);
            a_id.cmp(&b_id)
        });
        eprintln!(
            "Recovered {} WAL fragments: {:#?}",
            fragment_paths.len(),
            fragment_paths,
        );

        self.current_fragment = fragment_paths.len() as u64 - 1;

        for fragment in fragment_paths.into_iter().map(|dirent| {
            let id = extract_fragment_id(&dirent);
            eprintln!("Opening fragment #{id}");
            FragmentIter::new(dirent.path(), id)
        }) {
            let mut fragment = fragment?;
            f(&mut fragment)?;

            // TODO: handle error
            assert!(fragment.next().is_none(), "Fragment was not fully replayed",);

            if let Some(seqno) = fragment.get_highest_seqno() {
                self.highest_seqno = Some(seqno);
            }

            self.last_valid_pos = fragment.last_valid_pos();
        }

        self.into_writer()
    }
}

/// A file-based write-ahead log
pub struct Wal {
    path: PathBuf,
    writer: BufWriter<File>,
    current_fragment: FragmentId,
    seqno: SeqNo,
    active_size: u64,
}

fn format_wal_fragment_name(path: &Path, id: FragmentId) -> PathBuf {
    path.join(format!("{id}.wal"))
}

impl Wal {
    /// Prepares a WAL recovery.
    pub fn recover(path: impl AsRef<Path>) -> Recovery {
        Recovery {
            path: std::path::absolute(path.as_ref()).expect("path should be valid"),
            current_fragment: 0,
            highest_seqno: None,
            last_valid_pos: 0,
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

        let file = File::create_new(format_wal_fragment_name(&path, FragmentId::default()))?;
        file.set_len(PREALLOCATED_BYTES)?;
        let writer = BufWriter::new(file);

        Ok(Self {
            path,
            writer,
            current_fragment: 1,
            seqno: SeqNo::default(),
            active_size: 0,
        })
    }

    /// Returns the size of the active (latest) WAL fragments in bytes.
    #[must_use]
    pub fn active_fragment_size(&self) -> u64 {
        self.active_size
    }

    /// Rotates the WAL to a new fragment.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn rotate(&mut self) -> crate::Result<()> {
        eprintln!("Rotating WAL");

        self.flush(DurabilityLevel::SyncAll)?;

        self.writer = {
            let path = format_wal_fragment_name(&self.path, self.current_fragment);
            let file = File::create(&path)?;
            file.set_len(PREALLOCATED_BYTES)?;
            BufWriter::new(file)
        };

        self.current_fragment += 1;
        self.active_size = 0;

        Ok(())
    }

    /// Adds a new WAL record.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn append(&mut self, payload: &[u8]) -> crate::Result<()> {
        // Write WAL header
        self.writer.write_all(&[b'H', b'W', 0x0, 0x0])?;
        self.writer.write_u64::<LE>(self.seqno)?;

        // Write payload + hash
        self.writer.write_u8(0x0)?;
        self.writer.write_u64::<LE>({
            let mut h = xxhash_rust::xxh3::Xxh3Default::default();
            h.write(payload);
            h.digest()
        })?;
        self.writer.write_u32::<LE>(
            payload
                .len()
                .try_into()
                .map_err(|_| crate::Error::PayloadLimitExceeded)?,
        )?;
        self.writer.write_all(payload)?;
        self.writer.write_all(&TRAILER)?;

        self.seqno += 1;

        self.active_size += 4 // Header
            + std::mem::size_of::<u64>() as u64 // Seqno
            + 1 // Hash byte
            + std::mem::size_of::<u64>() as u64 // Payload hash
            + std::mem::size_of::<u32>() as u64 // Payload size
            + payload.len() as u64 // Payload
            + 4; // Trailer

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

    /// Prunes WAL fragments.
    pub fn prune(&mut self, f: impl Fn() -> bool) -> crate::Result<()> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};

    use tempfile::tempdir;
    use test_log::test;

    use super::*;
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
                    recovered.push(record?.payload().to_vec());
                }
                Ok(())
            })?;

            assert_eq!(
                [b"hello world!".to_vec(), b"see you world!".to_vec()],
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
                    recovered.push(record?.payload().to_vec());
                }
                Ok(())
            })?;

            assert_eq!(
                [
                    b"hello world!".to_vec(),
                    b"see you world!".to_vec(),
                    b"1234".to_vec(),
                    b"5678".to_vec()
                ],
                &*recovered,
                "should have recovered both records",
            );
        }

        Ok(())
    }
}
