use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::hash::Hasher;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use byteorder::{WriteBytesExt, LE};
use varint_rs::VarintWriter;

use crate::builder::Options;
pub use crate::builder::{Builder, NameStrategy};
use crate::checksum::ChecksummedWriter;
use crate::file::fsync_directory;
use crate::io::CountingWriter;
use crate::recovery::{find_active_fragment_file, Recovery};
use crate::{DurabilityLevel, FragmentId, SeqNo, HEADER, MAX_PAYLOAD_LEN};

/// A file-based write-ahead log
pub struct Wal {
    path: PathBuf,

    pub(crate) opts: Options,

    writer: BufWriter<File>,

    current_fragment: FragmentId,
    pub(crate) sealed_fragments: VecDeque<FragmentId>,

    pub(crate) seqno: SeqNo,
    pub(crate) active_size: u64,
    pub(crate) base_seqno: u64,
}

impl Drop for Wal {
    fn drop(&mut self) {
        log::trace!("Flushing WAL at {} with SyncAll", self.path.display());
        self.flush(DurabilityLevel::SyncAll).ok();
    }
}

impl Wal {
    /// Returns the folder the write-ahead log is contained in.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Creates a new WAL builder.
    #[must_use]
    pub fn builder() -> Builder {
        Builder::default()
    }

    pub(crate) fn writer(&mut self) -> &mut BufWriter<File> {
        &mut self.writer
    }

    /// Makes an existing fragment the active fragment (when recovery cut off newer fragments).
    pub(crate) fn set_active_fragment(&mut self, id: FragmentId) -> crate::Result<()> {
        let path = self.opts.name_strategy.fmt(&self.path, id);
        self.writer = BufWriter::new(OpenOptions::new().write(true).open(path)?);
        self.current_fragment = id;
        Ok(())
    }

    /// Prepares a write-ahead log replay.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn recover(&mut self) -> crate::Result<Recovery<'_>> {
        Recovery::new(self)
    }

    pub(crate) fn open(path: PathBuf, opts: Options) -> crate::Result<Self> {
        let Some(active_fragment) = find_active_fragment_file(&path, &*opts.name_strategy)? else {
            log::error!("No WAL fragment found in {}", path.display());

            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("no WAL fragment found in {}", path.display()),
            )
            .into());
        };

        let active_path = active_fragment.path();

        log::trace!(
            "Restoring active fragment as writer: {}",
            active_path.display(),
        );

        let active = OpenOptions::new().write(true).open(active_path)?;
        active.sync_all()?;

        Ok(Self {
            path,
            writer: BufWriter::new(active),
            current_fragment: opts.name_strategy.extract_id(&active_fragment.file_name()),
            seqno: SeqNo::default(),
            active_size: 0,
            base_seqno: 0,
            sealed_fragments: VecDeque::new(),
            opts,
        })
    }

    /// Creates a new WAL, failing if it conflicts with existing data.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub(crate) fn create(path: PathBuf, opts: Options) -> crate::Result<Self> {
        log::debug!("Creating WAL at {}", path.display());

        if let Some(existing) = find_active_fragment_file(&path, &*opts.name_strategy)? {
            log::error!(
                "Cannot create WAL, fragment {} already exists",
                existing.path().display(),
            );

            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("WAL fragment {} already exists", existing.path().display()),
            )
            .into());
        }

        let writer = {
            let file = File::create_new(opts.name_strategy.fmt(&path, FragmentId::default()))?;

            if opts.preallocation_bytes > 0 {
                file.set_len(opts.preallocation_bytes)?;
            }
            file.sync_all()?;

            BufWriter::new(file)
        };

        fsync_directory(&path)?;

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

    /// Returns the current active fragment ID.
    #[must_use]
    pub fn active_fragment_id(&self) -> FragmentId {
        self.current_fragment
    }

    /// Returns the size of the active (latest) WAL fragments in bytes.
    #[must_use]
    pub fn active_fragment_size(&self) -> u64 {
        self.active_size
    }

    /// Returns the number of sealed (non-active) WAL fragments.
    #[must_use]
    #[doc(hidden)]
    pub fn sealed_fragment_count(&self) -> usize {
        self.sealed_fragments.len()
    }

    /// Returns the paths of the sealed (non-active) WAL fragments, oldest first.
    ///
    /// Sealed fragments are never written to again.
    #[doc(hidden)]
    pub fn sealed_fragment_paths(&self) -> impl Iterator<Item = PathBuf> + '_ {
        self.sealed_fragments
            .iter()
            .map(|&id| self.opts.name_strategy.fmt(&self.path, id))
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

    /// Rotates the WAL to a new fragment, returning the path of the new fragment.
    ///
    /// Returns `None` (and does nothing) if the active fragment is empty.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn rotate(&mut self) -> crate::Result<Option<PathBuf>> {
        if self.active_size == 0 {
            log::trace!(
                "Not rotating empty active WAL fragment #{}",
                self.current_fragment,
            );
            return Ok(None);
        }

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

        Ok(Some(new_path))
    }

    /// Adds a new WAL record.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred, or if the payload is larger than 1 GiB
    pub fn append(&mut self, payload: &[u8]) -> crate::Result<()> {
        if payload.len() as u64 > MAX_PAYLOAD_LEN {
            log::error!("Payload too large: {} bytes", payload.len());
            return Err(crate::Error::PayloadTooLarge);
        }

        // WAL record frame format (integers are little-endian):
        //
        // +------------+--------+-----------+--------------+-------------+---------+
        // | header     | seqno  | -         | payload hash | payload len | payload |
        // | 4 bytes    | ?      |           | 4 bytes      | ? bytes     | N bytes |
        // +------------+--------+-----------+--------------+-------------+---------+
        // | "HW\0\0"   | ???    | -         | u32          | ?           | bytes   |
        // +------------+--------+-----------+--------------+-------------+---------+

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
    pub fn prune(&mut self, mut f: impl FnMut(FragmentId) -> bool) -> crate::Result<()> {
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
