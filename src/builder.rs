// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::ffi::OsStr;
use std::fs::DirEntry;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::recovery::Recovery;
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

impl NameStrategy for DefaultNameStrategy {
    #[warn(clippy::unwrap_used)]
    fn extract_id(&self, filename: &OsStr) -> FragmentId {
        let s = filename.to_str().unwrap();
        let s = s.strip_suffix(".hwal").unwrap();
        s.parse().unwrap()
    }

    fn fmt(&self, path: &Path, id: FragmentId) -> PathBuf {
        path.join(format!("{id}.hwal"))
    }

    fn is_wal_file(&self, dirent: &DirEntry) -> bool {
        dirent
            .path()
            .as_os_str()
            .to_string_lossy()
            .ends_with(".hwal")
    }
}

pub struct Options {
    pub(crate) preallocation_bytes: u64,
    pub(crate) name_strategy: Arc<dyn NameStrategy>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            preallocation_bytes: 0,
            name_strategy: Arc::new(DefaultNameStrategy),
        }
    }
}

/// WAL builder
#[derive(Default)]
pub struct Builder(Options);

impl Builder {
    /// Preallocates bytes in a file to avoid metadata updates.
    #[must_use]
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

    /// Prepares a WAL recovery.
    ///
    /// # Errors
    ///
    /// Errors if an I/O error occurred.
    pub fn recover(self, path: impl AsRef<Path>) -> crate::Result<crate::Recovery> {
        #[expect(clippy::expect_used, clippy::missing_panics_doc)]
        let path = std::path::absolute(path.as_ref()).expect("path should be valid");
        Recovery::new(path, self.0)
    }
}
