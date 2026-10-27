// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{FragmentId, SeqNo};

/// WAL record
#[derive(Debug)]
pub struct Record {
    pub(crate) payload: Vec<u8>,
    pub(crate) seqno: SeqNo,
    pub(crate) fragment_id: FragmentId,
}

impl Record {
    /// Returns the record seqno.
    #[must_use]
    pub(crate) fn seqno(&self) -> SeqNo {
        self.seqno
    }

    /// Returns the ID of the fragment this record is contained in.
    #[must_use]
    pub fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    /// Returns the user payload.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}
