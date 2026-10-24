use std::collections::VecDeque;
use std::fs::{DirEntry, File, OpenOptions};
use std::hash::Hasher;
use std::io::{BufReader, BufWriter, Read, Seek};
use std::path::PathBuf;

use byteorder::{ReadBytesExt, LE};
use varint_rs::VarintReader;

use crate::checksum::ChecksummedReader;
use crate::io::CountingReader;
use crate::record::Record;
use crate::{format_wal_fragment_name, FragmentId, SeqNo, Wal, HEADER, PREALLOCATED_BYTES};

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
    pub(crate) fn new(path: PathBuf, id: FragmentId) -> crate::Result<Self> {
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
                file.sync_all()?;

                BufWriter::new(file)
            },
            current_fragment: self.current_fragment,
            path: self.path,
            seqno: self.highest_seqno.map(|x| x + 1).unwrap_or_default(),
            active_size: self.last_valid_pos, // TODO: should be the as --------v | need to truncate file
            base_seqno: self.base_seqno,
            sealed_fragments: self.sealed_fragments,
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
        log::trace!(
            "Recovered {} WAL fragments: {:#?}",
            fragment_paths.len(),
            fragment_paths,
        );

        self.current_fragment = fragment_paths
            .last()
            .map(extract_fragment_id)
            .unwrap_or_default();

        self.sealed_fragments = fragment_paths
            .iter()
            .take(fragment_paths.len().saturating_sub(1))
            .map(extract_fragment_id)
            .collect();

        for fragment in fragment_paths.into_iter().map(|dirent| {
            let id = extract_fragment_id(&dirent);
            log::trace!("Opening WAL fragment #{id}");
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
            self.base_seqno = fragment.base_seqno();
        }

        log::trace!("WAL recovery completed");

        self.into_writer()
    }
}
