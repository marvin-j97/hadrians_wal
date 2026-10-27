// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::collections::VecDeque;
use std::fs::{DirEntry, File, OpenOptions};
use std::hash::Hasher;
use std::io::{BufReader, BufWriter, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use byteorder::{ReadBytesExt, LE};
use varint_rs::VarintReader;

use crate::builder::{NameStrategy, Options};
use crate::checksum::ChecksummedReader;
use crate::io::CountingReader;
use crate::record::Record;
use crate::{FragmentId, SeqNo, Wal, HEADER};

struct Replay {
    path: PathBuf,
    fragments: VecDeque<FragmentId>,
    inner: Option<FragmentIter>,
    name_strategy: Arc<dyn NameStrategy>,
}

impl Replay {
    pub fn new(
        path: PathBuf,
        mut fragments: VecDeque<FragmentId>,
        name_strategy: Arc<dyn NameStrategy>,
    ) -> crate::Result<Self> {
        let id = fragments
            .pop_front()
            .expect("should have at least one fragment");

        let inner = Some(FragmentIter::new(&path, id, &*name_strategy)?);

        Ok(Self {
            path,
            fragments,
            inner,
            name_strategy,
        })
    }
}

enum ReplayItem {
    Record(Record),
    EndFragment(FragmentIter),
}

impl Iterator for Replay {
    type Item = crate::Result<ReplayItem>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(record) = self.inner.as_mut()?.next() {
            Some(record.map(ReplayItem::Record))
        } else {
            let next_id = self.fragments.pop_front();

            // TODO: handle error
            let prev = std::mem::replace(
                &mut self.inner,
                next_id.map(|id| {
                    FragmentIter::new(&self.path, id, &*self.name_strategy).expect("fix")
                }),
            )
            .expect("should exist");

            Some(Ok(ReplayItem::EndFragment(prev)))
        }
    }
}

/// A WAL fragment
pub struct FragmentIter {
    id: FragmentId,
    reader: BufReader<File>,
    highest_seqno: u64,
    item_count: usize,
    last_valid_pos: u64,
    base_seqno: u64,
}

impl FragmentIter {
    pub(crate) fn new(
        path: &Path,
        id: FragmentId,
        name_strategy: &dyn NameStrategy,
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

    fn decode_next_record(&mut self) -> crate::Result<Option<Record>> {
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
        if hasher.digest() as u32 != expected_hash {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "WAL record checksum mismatch",
            )
            .into());
        }

        self.item_count += 1;
        self.highest_seqno = seqno;
        self.last_valid_pos += counter.count() as u64;

        Ok(Some(Record {
            payload,
            seqno,
            fragment_id: self.id,
        }))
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
    pub(crate) path: PathBuf,
    pub(crate) current_fragment: FragmentId,
    pub(crate) highest_seqno: Option<SeqNo>,
    pub(crate) last_valid_pos: u64,
    pub(crate) base_seqno: u64,
    pub(crate) sealed_fragments: VecDeque<FragmentId>,

    replay: Replay,

    expected_seqno: Option<SeqNo>,

    opts: Options,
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

impl Iterator for Recovery {
    type Item = crate::Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.replay.next()? {
                Ok(ReplayItem::Record(record)) => {
                    let seqno = record.seqno();

                    match self.expected_seqno {
                        Some(s) => {
                            if seqno == s {
                                self.expected_seqno = Some(seqno + 1);
                            } else {
                                return Some(Err(crate::Error::SequenceGap(s)));
                            }
                        }
                        None => {
                            self.expected_seqno = Some(seqno + 1);
                        }
                    }

                    return Some(Ok(record));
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

impl Recovery {
    pub(crate) fn new(path: PathBuf, opts: Options) -> crate::Result<Self> {
        log::debug!("Initializing WAL recovery at {}", path.display());

        let name_strategy = &opts.name_strategy;

        let fragment_paths = collect_fragment_files(&path, &**name_strategy)?;

        let replay = Replay::new(
            path.clone(),
            fragment_paths
                .iter()
                .map(|dirent| name_strategy.extract_id(&dirent.file_name()))
                .collect::<VecDeque<_>>(),
            name_strategy.clone(),
        )?;

        Ok(Self {
            path,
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

            opts,
        })
    }

    /// Converts the recovery into a `Wal`.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn into_writer(self) -> crate::Result<Wal> {
        Ok(Wal {
            writer: {
                let path = self
                    .opts
                    .name_strategy
                    .fmt(&self.path, self.current_fragment);

                log::trace!(
                    "Restoring active fragment as writer: {} @ 0x{:X}",
                    path.display(),
                    self.last_valid_pos,
                );

                let mut file = OpenOptions::new().write(true).open(&path)?;

                log::trace!("Truncating active fragment to {}", self.last_valid_pos);
                file.set_len(self.last_valid_pos)?;

                if self.last_valid_pos < self.opts.preallocation_bytes {
                    file.set_len(self.opts.preallocation_bytes)?;
                }

                file.seek(std::io::SeekFrom::Start(self.last_valid_pos))?;
                file.sync_all()?;

                BufWriter::new(file)
            },
            path: self.path,
            current_fragment: self.current_fragment,
            seqno: self.highest_seqno.map(|x| x + 1).unwrap_or_default(),
            active_size: self.last_valid_pos,
            base_seqno: self.base_seqno,
            sealed_fragments: self.sealed_fragments,

            opts: self.opts,
        })
    }
}
