// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::ffi::OsStr;
use std::fs::DirEntry;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::FragmentId;

/// Defines a naming strategy for WAL fragments to use
pub trait NameStrategy: Send + Sync {
    /// Returns the path of a WAL fragment.
    fn fmt(&self, path: &Path, id: FragmentId) -> PathBuf;

    /// Returns `true` if the given file is a WAL fragment.
    fn is_wal_file(&self, dirent: &DirEntry) -> bool;

    /// Extracts the fragment ID from the file name.
    fn extract_id(&self, filename: &OsStr) -> FragmentId;
}

/// The default naming strategy (`{id}.hwal`)
pub struct DefaultNameStrategy;

impl DefaultNameStrategy {
    fn parse_id(filename: &OsStr) -> Option<FragmentId> {
        let stem = filename.to_str()?.strip_suffix(".hwal")?;

        // NOTE: Only the canonical form counts (no `+1` or `01`),
        // otherwise `fmt` would not map the ID back to the same file
        if stem.is_empty() || !stem.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if stem.len() > 1 && stem.starts_with('0') {
            return None;
        }

        stem.parse().ok()
    }
}

impl NameStrategy for DefaultNameStrategy {
    #[expect(clippy::expect_used)]
    fn extract_id(&self, filename: &OsStr) -> FragmentId {
        Self::parse_id(filename).expect("should be a WAL file")
    }

    fn fmt(&self, path: &Path, id: FragmentId) -> PathBuf {
        path.join(format!("{id}.hwal"))
    }

    // NOTE: Only `{id}.hwal` counts, so other files ending in `.hwal`
    // (e.g. macOS' `._0.hwal`) are ignored, instead of panicking in `extract_id`
    fn is_wal_file(&self, dirent: &DirEntry) -> bool {
        Self::parse_id(&dirent.file_name()).is_some()
    }
}

/// How WAL recovery treats corrupted records.
#[doc(hidden)]
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub enum RecoveryMode {
    /// Ignores trailing corruption and recovers up to the last valid record
    #[default]
    TolerateCorruptTail,

    /// Recovers as much as possible: a record with
    /// a valid frame header and a corrupted payload (checksum mismatch) is discarded,
    /// and recovery continues with the next record
    SkipCorrupted,
}

pub struct Options {
    pub(crate) preallocation_bytes: u64,
    pub(crate) name_strategy: Arc<dyn NameStrategy>,
    pub(crate) recovery_mode: RecoveryMode,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            preallocation_bytes: 0,
            name_strategy: Arc::new(DefaultNameStrategy),
            recovery_mode: RecoveryMode::default(),
        }
    }
}

/// WAL builder
#[derive(Default)]
pub struct Builder(Options);

impl Builder {
    /// Preallocates bytes in a file to avoid metadata updates.
    #[must_use]
    #[doc(hidden)]
    pub fn with_preallocation_bytes(mut self, bytes: u64) -> Self {
        self.0.preallocation_bytes = bytes;
        self
    }

    /// Sets a naming strategy.
    #[must_use]
    pub fn with_name_strategy(mut self, strategy: Arc<dyn NameStrategy>) -> Self {
        self.0.name_strategy = strategy;
        self
    }

    /// Sets how recovery treats corrupted records, see [`RecoveryMode`].
    #[doc(hidden)]
    #[must_use]
    pub fn with_recovery_mode(mut self, mode: RecoveryMode) -> Self {
        self.0.recovery_mode = mode;
        self
    }

    /// Creates a new WAL, failing if it conflicts with existing data.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn create_new(self, path: impl AsRef<Path>) -> crate::Result<crate::Wal> {
        #[expect(clippy::expect_used, clippy::missing_panics_doc)]
        let path = std::path::absolute(path.as_ref()).expect("path should be valid");
        crate::Wal::create(path, self.0)
    }

    /// Opens an existing WAL.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn open(self, path: impl AsRef<Path>) -> crate::Result<crate::Wal> {
        #[expect(clippy::expect_used, clippy::missing_panics_doc)]
        let path: PathBuf = std::path::absolute(path.as_ref()).expect("path should be valid");
        crate::Wal::open(path, self.0)
    }
}
