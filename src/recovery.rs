// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::collections::VecDeque;
use std::fs::DirEntry;
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::builder::{NameStrategy, RecoveryMode};
use crate::file::fsync_directory;
use crate::fragment_reader::{FragmentReader, Frame};
use crate::record::Record;
use crate::{FragmentId, SeqNo, Wal};

struct Replay {
    path: PathBuf,
    fragments: VecDeque<FragmentId>,
    inner: Option<FragmentReader>,
    name_strategy: Arc<dyn NameStrategy>,
    mode: RecoveryMode,

    /// The seqno the next record has to have (unknown before the first record)
    next_seqno: Option<SeqNo>,
}

impl Replay {
    pub fn new(
        path: PathBuf,
        mut fragments: VecDeque<FragmentId>,
        name_strategy: Arc<dyn NameStrategy>,
        mode: RecoveryMode,
    ) -> crate::Result<Self> {
        let Some(id) = fragments.pop_front() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no WAL fragment found in {}", path.display()),
            )
            .into());
        };

        let inner = Some(FragmentReader::new(&path, id, &*name_strategy, mode, None)?);

        Ok(Self {
            path,
            fragments,
            inner,
            name_strategy,
            mode,
            next_seqno: None,
        })
    }
}

enum ReplayItem {
    Record(Record),

    /// A record with a corrupted payload was discarded (see [`RecoveryMode::SkipCorrupted`])
    Skipped,

    EndFragment(FragmentReader),
}

impl Iterator for Replay {
    type Item = crate::Result<ReplayItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(frame) = self.inner.as_mut()?.next() {
            Some(frame.and_then(|frame| match frame {
                Frame::Record(record) => {
                    // NOTE: Every record has to directly follow the previous one,
                    // otherwise a record is missing
                    if let Some(expected) = self.next_seqno {
                        if record.seqno() != expected {
                            return Err(crate::Error::SequenceGap(expected));
                        }
                    }

                    self.next_seqno = Some(record.seqno() + 1);

                    Ok(ReplayItem::Record(record))
                }
                Frame::Skipped(seqno) => {
                    // NOTE: The record is discarded, but its seqno still counts, so the next
                    // record follows it (the fragment reader already checked that `seqno`
                    // is the expected one)
                    self.next_seqno = Some(seqno + 1);

                    Ok(ReplayItem::Skipped)
                }
            }))
        } else {
            // NOTE: A sealed fragment is never empty (an empty fragment is not rotated), so if
            // a sealed fragment ends before any record was replayed, it starts with an invalid
            // record.
            //
            // Without a seqno to check the newer fragments against, records lost there
            // would go unnoticed, so the valid records end here, and the newer fragments are
            // cut off (by `finish`)
            if self.next_seqno.is_none() && !self.fragments.is_empty() {
                self.fragments.clear();
            }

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

    pub(crate) highest_seqno: Option<SeqNo>,

    /// The last valid position, which the file will be truncated to
    /// in case of a corrupted tail
    pub(crate) last_valid_pos: u64,

    /// The base seqno
    pub(crate) base_seqno: u64,

    /// Sealed fragments to replay
    pub(crate) sealed_fragments: VecDeque<FragmentId>,

    /// The last replayed fragment, which holds the end of the valid records
    last_fragment: FragmentId,

    replay: Replay,

    /// Records discarded because of a corrupted payload
    skipped_count: usize,

    /// All records were replayed
    done: bool,

    /// Replay returned an error, so it cannot continue
    failed: bool,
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
    /// Returns the number of records that were discarded because of a corrupted payload.
    #[doc(hidden)]
    #[must_use]
    pub fn skipped_count(&self) -> usize {
        self.skipped_count
    }
}

impl Iterator for Recovery<'_> {
    type Item = crate::Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }

        let item = self.next_record();

        match &item {
            None => self.done = true,
            Some(Err(_)) => self.failed = true,
            Some(Ok(_)) => {}
        }

        item
    }
}

impl Recovery<'_> {
    fn next_record(&mut self) -> Option<crate::Result<Record>> {
        loop {
            match self.replay.next()? {
                Ok(ReplayItem::Record(record)) => return Some(Ok(record)),
                Ok(ReplayItem::Skipped) => self.skipped_count += 1,
                Ok(ReplayItem::EndFragment(fragment)) => {
                    if let Some(seqno) = fragment.get_highest_seqno() {
                        self.highest_seqno = Some(seqno);
                    }

                    self.last_valid_pos = fragment.last_valid_pos();
                    self.base_seqno = fragment.base_seqno();
                    self.last_fragment = fragment.id();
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

        let fragment_ids = fragment_paths
            .iter()
            .map(|dirent| name_strategy.extract_id(&dirent.file_name()))
            .collect::<VecDeque<_>>();

        // NOTE: All but the last (active) fragment are sealed
        let mut sealed_fragments = fragment_ids.clone();
        sealed_fragments.pop_back();

        let replay = Replay::new(
            path.to_path_buf(),
            fragment_ids,
            name_strategy.clone(),
            wal.opts.recovery_mode,
        )?;

        Ok(Self {
            highest_seqno: None,
            last_valid_pos: 0,
            base_seqno: 0,

            sealed_fragments,
            last_fragment: 0,

            replay,

            skipped_count: 0,
            done: false,
            failed: false,

            wal,
        })
    }

    /// Finishes recovery.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    ///
    /// Returns [`crate::Error::IncompleteRecovery`], if not all records were replayed.
    pub fn finish(mut self) -> crate::Result<()> {
        if self.failed || !self.done {
            return Err(crate::Error::IncompleteRecovery);
        }

        // NOTE: The valid records end before the newer fragments, so they are removed (newest first)
        //
        // The removal is made durable before that fragment is truncated, otherwise a crash
        // could leave a valid-looking WAL with the newer fragments.
        //
        // NOTE: A full replay ends in the newest (active) fragment, so ending in an older one
        // means the newer fragments were cut off. Fragment IDs are contiguous, but a previous,
        // interrupted cut off may have left gaps, so missing fragments are fine.
        let newest_fragment = self.wal.active_fragment_id();

        if self.last_fragment != newest_fragment {
            let path = self.wal.path().to_path_buf();
            let name_strategy = self.wal.opts.name_strategy.clone();

            self.wal.set_active_fragment(self.last_fragment)?;

            for id in (self.last_fragment + 1..=newest_fragment).rev() {
                log::warn!("Removing WAL fragment #{id}, it is after the end of the valid records");

                match std::fs::remove_file(name_strategy.fmt(&path, id)) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            fsync_directory(&path)?;

            let last_fragment = self.last_fragment;
            self.sealed_fragments.retain(|&id| id < last_fragment);
        }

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
