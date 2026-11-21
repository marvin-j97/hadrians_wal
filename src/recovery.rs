// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::collections::VecDeque;
use std::fs::{DirEntry, File};
use std::hash::Hasher;
use std::io::{BufReader, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use byteorder::{ReadBytesExt, LE};
use varint_rs::VarintReader;

use crate::builder::{NameStrategy, RecoveryMode};
use crate::checksum::ChecksummedReader;
use crate::io::CountingReader;
use crate::record::Record;
use crate::{FragmentId, SeqNo, Wal, HEADER};

struct Replay {
    path: PathBuf,
    fragments: VecDeque<FragmentId>,
    inner: Option<FragmentIter>,
    name_strategy: Arc<dyn NameStrategy>,
    mode: RecoveryMode,
}

impl Replay {
    pub fn new(
        path: PathBuf,
        mut fragments: VecDeque<FragmentId>,
        name_strategy: Arc<dyn NameStrategy>,
        mode: RecoveryMode,
    ) -> crate::Result<Self> {
        let id = fragments
            .pop_front()
            .expect("should have at least one fragment");

        let inner = Some(FragmentIter::new(&path, id, &*name_strategy, mode)?);

        Ok(Self {
            path,
            fragments,
            inner,
            name_strategy,
            mode,
        })
    }
}

enum ReplayItem {
    Record(Record),

    /// A record with a corrupted payload was discarded (see [`RecoveryMode::SkipCorruptedPayloads`])
    Skipped(SeqNo),

    EndFragment(FragmentIter),
}

impl Iterator for Replay {
    type Item = crate::Result<ReplayItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(frame) = self.inner.as_mut()?.next() {
            Some(frame.map(|frame| match frame {
                Frame::Record(record) => ReplayItem::Record(record),
                Frame::Skipped(seqno) => ReplayItem::Skipped(seqno),
            }))
        } else {
            let next = match self
                .fragments
                .pop_front()
                .map(|id| FragmentIter::new(&self.path, id, &*self.name_strategy, self.mode))
                .transpose()
            {
                Ok(next) => next,
                Err(e) => {
                    // NOTE: Fuse the replay, we cannot continue past a fragment that cannot be opened
                    self.inner = None;
                    return Some(Err(e));
                }
            };

            let prev = std::mem::replace(&mut self.inner, next).expect("should exist");

            Some(Ok(ReplayItem::EndFragment(prev)))
        }
    }
}

/// A decoded WAL frame
pub(crate) enum Frame {
    Record(Record),

    /// The frame header is valid, but the payload is corrupted, so it was discarded
    Skipped(SeqNo),
}

/// A WAL fragment
pub(crate) struct FragmentIter {
    id: FragmentId,
    reader: BufReader<File>,
    highest_seqno: u64,
    item_count: usize,
    last_valid_pos: u64,
    base_seqno: u64,
    mode: RecoveryMode,
}

impl FragmentIter {
    pub(crate) fn new(
        path: &Path,
        id: FragmentId,
        name_strategy: &dyn NameStrategy,
        mode: RecoveryMode,
    ) -> crate::Result<Self> {
        let path = name_strategy.fmt(path, id);

        log::trace!("Opening fragment reader at {}", path.display());
        let file = File::open(path)?;

        Ok(Self {
            id,
            reader: BufReader::new(file),
            highest_seqno: 0,
            item_count: 0,
            last_valid_pos: 0,
            base_seqno: 0,
            mode,
        })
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

    fn base_seqno(&self) -> u64 {
        self.base_seqno
    }

    fn decode_next_record(&mut self) -> crate::Result<Option<Frame>> {
        let mut header = [0; 4];

        let mut counter = CountingReader::new(&mut self.reader);

        // Decode header
        let mut reader = ChecksummedReader::new(&mut counter);

        match reader.read_exact(&mut header) {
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

        if header != HEADER {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid WAL record header",
            )
            .into());
        }

        let seqno = if self.item_count == 0 {
            reader.read_u64::<LE>().inspect(|seqno| {
                self.base_seqno = *seqno;
            })?
        } else {
            reader.read_u64_varint()? + self.base_seqno
        };

        let expected_hash = reader.read_u32::<LE>()?;

        let payload_len = reader
            .read_u64_varint()?
            .try_into()
            .expect("should fit into usize");

        #[expect(
            clippy::cast_possible_truncation,
            reason = "we purposefully only use the lower 16 bits of the hash"
        )]
        let checksum = reader.checksum() as u16;

        let counter = reader.into_inner();

        {
            let expected_header_checksum = counter.read_u16::<LE>()?;

            if checksum != expected_header_checksum {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "WAL record checksum mismatch",
                )
                .into());
            }
        }

        let mut payload = vec![0; payload_len];
        counter.read_exact(&mut payload)?;

        let mut hasher = xxhash_rust::xxh3::Xxh3Default::default();
        hasher.write(&payload);

        #[expect(
            clippy::cast_possible_truncation,
            reason = "we purposefully only use the lower 32 bits of the hash"
        )]
        let payload_is_valid = hasher.digest() as u32 == expected_hash;

        if !payload_is_valid && self.mode != RecoveryMode::SkipCorrupted {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "WAL record checksum mismatch",
            )
            .into());
        }

        // NOTE: Even a discarded record moves the position and seqno forward:
        // its frame is valid, so the next record starts right after it
        self.item_count += 1;
        self.highest_seqno = seqno;
        self.last_valid_pos += counter.count() as u64;

        if !payload_is_valid {
            log::warn!(
                "Discarding WAL record #{seqno} in fragment #{} (payload checksum mismatch)",
                self.id,
            );
            return Ok(Some(Frame::Skipped(seqno)));
        }

        Ok(Some(Frame::Record(Record {
            payload,
            seqno,
            fragment_id: self.id,
        })))
    }
}

impl Iterator for FragmentIter {
    type Item = crate::Result<Frame>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.decode_next_record() {
            // NOTE: The fragment ends in the middle of a record, so its last write was torn;
            // the fragment ends after the last complete record (`last_valid_pos`)
            Err(crate::Error::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                log::warn!(
                    "WAL fragment #{} ends with a torn record after position {}",
                    self.id,
                    self.last_valid_pos,
                );
                None
            }
            result => result.transpose(),
        }
    }
}

/// WAL recovery
pub struct Recovery<'a> {
    wal: &'a mut Wal,

    pub(crate) current_fragment: FragmentId,
    pub(crate) highest_seqno: Option<SeqNo>,
    pub(crate) last_valid_pos: u64,
    pub(crate) base_seqno: u64,
    pub(crate) sealed_fragments: VecDeque<FragmentId>,

    replay: Replay,

    expected_seqno: Option<SeqNo>,

    /// Records discarded because of a corrupted payload
    skipped_count: usize,
}

pub fn find_active_fragment_file(
    path: &Path,
    name_strategy: &dyn NameStrategy,
) -> crate::Result<Option<DirEntry>> {
    Ok(collect_fragment_files(path, name_strategy)?.pop())
}

fn collect_fragment_files(
    path: &Path,
    name_strategy: &dyn NameStrategy,
) -> crate::Result<Vec<DirEntry>> {
    let mut fragment_paths = std::fs::read_dir(path)?
        .filter_map(|dirent| match dirent {
            Ok(dirent) => {
                if name_strategy.is_wal_file(&dirent) {
                    Some(Ok(dirent))
                } else {
                    None
                }
            }
            Err(e) => Some(Err(e)),
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;

    fragment_paths.sort_by(|a, b| {
        let a_id = name_strategy.extract_id(&a.file_name());
        let b_id = name_strategy.extract_id(&b.file_name());
        a_id.cmp(&b_id)
    });

    log::trace!(
        "Recovered {} WAL fragments: {:#?}",
        fragment_paths.len(),
        fragment_paths,
    );

    Ok(fragment_paths)
}

impl Recovery<'_> {
    /// Checks that `seqno` directly follows the previous record, so no record is missing.
    fn check_seqno(&mut self, seqno: SeqNo) -> crate::Result<()> {
        if let Some(expected) = self.expected_seqno {
            if seqno != expected {
                return Err(crate::Error::SequenceGap(expected));
            }
        }

        self.expected_seqno = Some(seqno + 1);
        Ok(())
    }

    /// Returns the number of records that were discarded because of a corrupted payload
    /// (see [`RecoveryMode::SkipCorruptedPayloads`]).
    #[doc(hidden)]
    #[must_use]
    pub fn skipped_count(&self) -> usize {
        self.skipped_count
    }
}

impl Iterator for Recovery<'_> {
    type Item = crate::Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.replay.next()? {
                Ok(ReplayItem::Record(record)) => {
                    if let Err(e) = self.check_seqno(record.seqno()) {
                        return Some(Err(e));
                    }

                    return Some(Ok(record));
                }
                Ok(ReplayItem::Skipped(seqno)) => {
                    // NOTE: The record is discarded, but its seqno still counts,
                    // so the skip itself is not a gap
                    if let Err(e) = self.check_seqno(seqno) {
                        return Some(Err(e));
                    }

                    self.skipped_count += 1;
                }
                Ok(ReplayItem::EndFragment(fragment)) => {
                    if let Some(seqno) = fragment.get_highest_seqno() {
                        self.highest_seqno = Some(seqno);
                    }

                    self.last_valid_pos = fragment.last_valid_pos();
                    self.base_seqno = fragment.base_seqno();
                }
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

impl<'a> Recovery<'a> {
    pub(crate) fn new(wal: &'a mut Wal) -> crate::Result<Self> {
        let path = wal.path();

        log::debug!("Initializing WAL recovery at {}", path.display());

        let name_strategy = &wal.opts.name_strategy;

        let fragment_paths = collect_fragment_files(path, &**name_strategy)?;

        let replay = Replay::new(
            path.to_path_buf(),
            fragment_paths
                .iter()
                .map(|dirent| name_strategy.extract_id(&dirent.file_name()))
                .collect::<VecDeque<_>>(),
            name_strategy.clone(),
            wal.opts.recovery_mode,
        )?;

        Ok(Self {
            current_fragment: fragment_paths
                .last()
                .map(|dirent| name_strategy.extract_id(&dirent.file_name()))
                .unwrap_or_default(),
            highest_seqno: None,
            last_valid_pos: 0,
            base_seqno: 0,

            sealed_fragments: fragment_paths
                .iter()
                .take(fragment_paths.len().saturating_sub(1))
                .map(|dirent| name_strategy.extract_id(&dirent.file_name()))
                .collect::<VecDeque<_>>(),

            replay,

            expected_seqno: None,
            skipped_count: 0,

            wal,
        })
    }

    pub fn finish(self) -> crate::Result<()> {
        let prealloc_bytes = self.wal.opts.preallocation_bytes;

        let file = self.wal.writer().get_mut();

        log::trace!("Truncating active fragment to {}", self.last_valid_pos);
        file.set_len(self.last_valid_pos)?;

        if self.last_valid_pos < prealloc_bytes {
            file.set_len(prealloc_bytes)?;
        }

        file.seek(std::io::SeekFrom::Start(self.last_valid_pos))?;
        file.sync_all()?;

        self.wal.seqno = self.highest_seqno.map(|x| x + 1).unwrap_or_default();
        self.wal.active_size = self.last_valid_pos;
        self.wal.base_seqno = self.base_seqno;
        self.wal.sealed_fragments = self.sealed_fragments;

        Ok(())
    }
}
