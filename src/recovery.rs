// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::collections::VecDeque;
use std::fs::DirEntry;
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::builder::{NameStrategy, RecoveryMode};
use crate::fragment_iter::{FragmentReader, Frame};
use crate::record::Record;
use crate::{FragmentId, SeqNo, Wal};

struct Replay {
    path: PathBuf,
    fragments: VecDeque<FragmentId>,
    inner: Option<FragmentReader>,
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

        let inner = Some(FragmentReader::new(&path, id, &*name_strategy, mode, None)?);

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

    EndFragment(FragmentReader),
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
                .map(|id| {
                    FragmentReader::new(
                        &self.path,
                        id,
                        &*self.name_strategy,
                        self.mode,
                        self.next_seqno,
                    )
                })
                .transpose()
            {
                Ok(next) => next,
                Err(e) => {
                    // NOTE: Fuse the replay, we cannot continue past a fragment that cannot be opened
                    self.inner = None;
                    return Some(Err(e));
                }
            };

            #[expect(clippy::expect_used, reason = "at least one iterator should exist")]
            let prev = std::mem::replace(&mut self.inner, next).expect("should exist");

            Some(Ok(ReplayItem::EndFragment(prev)))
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
