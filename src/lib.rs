// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! A simple file-based, rotating write-ahead log with checksumming.
//!
//! # Example
//!
//! ```
//! use hwal::{DurabilityLevel, Wal};
//! # use tempfile::tempdir;
//!
//! # fn main() -> hwal::Result<()> {
//! # let dir = tempdir()?;
//! // Create a WAL and write some stuff
//! let mut wal = Wal::builder().create_new(dir.path())?;
//! wal.append(b"hello, WAL!")?;
//! wal.flush(DurabilityLevel::SyncAll)?;
//! drop(wal);
//!
//! // Open the WAL again, and recover its records
//! let mut wal = Wal::builder().open(dir.path())?;
//! let mut recovery = wal.recover()?;
//!
//! let mut recovered = Vec::new();
//!
//! for record in recovery.by_ref() {
//!     let record = record?;
//!     recovered.push(record.payload().to_vec());
//! }
//!
//! // NOTE: Cuts off a half-written record at the end (e.g. after a crash),
//! // so new appends continue after the last valid record
//! recovery.finish()?;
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

mod builder;
mod checksum;
mod error;
mod file;
mod fragment_reader;
mod io;
mod record;
mod recovery;

#[cfg(test)]
mod tests;

mod wal;

pub use error::{Error, Result};
pub use wal::Wal;

pub use crate::builder::{Builder, DefaultNameStrategy, NameStrategy};

#[doc(hidden)]
pub use crate::builder::RecoveryMode;

/// Fragment ID
///
/// Monotonically increasing
pub type FragmentId = u64;

/// WAL sequence number
///
/// Monotonically increasing
pub type SeqNo = u64;

const HEADER: [u8; 4] = [b'H', b'W', 0x0, 0x0];

/// The maximum payload length of a record (1 GiB)
///
/// NOTE: This is a soft limit, the frame format can encode larger lengths. Recovery treats
/// a larger length as an invalid record, so garbage that passes the header checksum by
/// chance cannot cause a huge allocation.
const MAX_PAYLOAD_LEN: u64 = 1_024 * 1_024 * 1_024;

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
