// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::SeqNo;

/// Possible WAL errors
#[derive(Debug)]
pub enum Error {
    /// I/O error
    Io(std::io::Error),

    /// A gap in the sequence number was detected,
    /// implying a WAL record is missing
    SequenceGap(SeqNo),

    /// WAL contents are corrupted
    Corrupted,
}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "{e:?}"),
            Self::SequenceGap(s) => write!(f, "SequenceGap({s})"),
            Self::Corrupted => write!(f, "Corrupted"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::SequenceGap(_) | Self::Corrupted => None,
        }
    }
}

/// WAL result helper
pub type Result<T> = std::result::Result<T, Error>;
