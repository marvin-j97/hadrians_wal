use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};

use tempfile::tempdir;
use test_log::test;

use super::*;
use crate::DurabilityLevel::SyncAll;

#[test]
fn garbage_tail_is_truncated() -> crate::Result<()> {
    let dir = tempdir()?;

    let valid_size = {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"1")?;
        wal.append(b"2")?;
        wal.append(b"3")?;
        wal.flush(SyncAll)?;
        wal.active_fragment_size()
    };

    let garbage = b"abc";

    {
        let mut file = OpenOptions::new()
            .write(true)
            .open(dir.path().join("0.hwal"))?;

        file.seek(SeekFrom::Start(valid_size))?;
        file.write_all(garbage)?;
        file.set_len(valid_size + garbage.len() as u64)?;
        file.sync_all()?;
    }

    {
        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push(record.payload().to_vec());
        }
        recovery.finish()?;

        assert_eq!(recovered, vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()]);

        wal.append(b"4")?;
        wal.flush(SyncAll)?;
    }

    for _ in 0..10 {
        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push(record.payload().to_vec());
        }
        recovery.finish()?;

        assert_eq!(
            recovered,
            vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()],
        );
    }

    Ok(())
}

/// A torn (partially written) last record must not fail recovery
#[test]
fn torn_tail_record_is_truncated() -> crate::Result<()> {
    let dir = tempdir()?;

    let valid_size = {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"1")?;
        wal.flush(SyncAll)?;
        let valid_size = wal.active_fragment_size();
        wal.append(b"2")?;
        valid_size
    };

    // Cut off the last byte of the second record, as if it was only partially written
    {
        let file = OpenOptions::new()
            .write(true)
            .open(dir.path().join("0.hwal"))?;
        file.set_len(file.metadata()?.len() - 1)?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();

    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(vec![b"1".to_vec()], recovered);
    assert_eq!(valid_size, wal.active_fragment_size());

    Ok(())
}

#[test]
fn garbage_tail_in_sealed_fragment_is_ignored() -> crate::Result<()> {
    let dir = tempdir()?;

    let valid_size = {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"1")?;
        wal.append(b"2")?;
        wal.append(b"3")?;
        let valid_size = wal.active_fragment_size();
        wal.rotate()?;
        wal.append(b"4")?;
        wal.flush(SyncAll)?;
        valid_size
    };

    let garbage = b"abc";

    {
        let mut file = OpenOptions::new()
            .write(true)
            .open(dir.path().join("0.hwal"))?;

        file.seek(SeekFrom::Start(valid_size))?;
        file.write_all(garbage)?;
        file.sync_all()?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();

    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(
        recovered,
        vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec(), b"4".to_vec()],
    );

    let sealed_fragment = dir.path().join("0.hwal");
    assert_eq!(
        std::fs::metadata(&sealed_fragment)?.len(),
        valid_size + garbage.len() as u64,
    );
    assert!(std::fs::read(sealed_fragment)?.ends_with(garbage));

    Ok(())
}

#[test]
fn wal_preallocates_fragments() -> crate::Result<()> {
    let dir = tempdir()?;

    let prealloc = 1_024;
    let builder = || Wal::builder().with_preallocation_bytes(prealloc);

    {
        let mut wal = builder().create_new(dir.path())?;

        assert_eq!(
            std::fs::metadata(dir.path().join("0.hwal"))?.len(),
            prealloc,
        );
        assert_eq!(wal.active_fragment_size(), 0);

        wal.append(b"first")?;
        wal.flush(SyncAll)?;
        assert!(wal.active_fragment_size() < prealloc);

        wal.rotate()?;

        assert_eq!(
            std::fs::metadata(dir.path().join("0.hwal"))?.len(),
            prealloc,
        );
        assert_eq!(
            std::fs::metadata(dir.path().join("1.hwal"))?.len(),
            prealloc,
        );
        assert_eq!(wal.active_fragment_size(), 0);

        wal.append(b"second")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut wal = builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            recovered.push(record?.payload().to_vec());
        }
        recovery.finish()?;

        assert_eq!(recovered, [b"first".to_vec(), b"second".to_vec()]);

        assert_eq!(
            std::fs::metadata(dir.path().join("1.hwal"))?.len(),
            prealloc,
        );
    }

    Ok(())
}

#[test]
fn decoder_rejects_checksum_mismatch() -> crate::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder()
            .with_preallocation_bytes(0)
            .create_new(dir.path())?;
        wal.append(b"hello world!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.path().join("0.hwal"))?;

        // Corrupt the last payload byte without depending on the record layout.
        file.seek(SeekFrom::End(-1))?;
        file.write_all(b"$")?;
        file.sync_all()?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    assert!(
        matches!(
            recovery.next(),
            Some(Err(crate::Error::Io(error)))
                if error.kind() == std::io::ErrorKind::InvalidData
                    && error.to_string() == "WAL record checksum mismatch"
        ),
        "recovery should reject the checksum mismatch",
    );

    recovery.finish()?;

    Ok(())
}

#[test]
fn wal_rotate_continue_after_recovery() -> crate::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"hello world!")?;
        wal.rotate()?;
        wal.append(b"see you world!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.seqno(), record.payload().to_vec()));
        }

        recovery.finish()?;

        assert_eq!(
            [
                (0, b"hello world!".to_vec()),
                (1, b"see you world!".to_vec()),
            ],
            &*recovered,
            "should have recovered both records",
        );

        wal.append(b"1234")?;
        wal.append(b"5678")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.seqno(), record.payload().to_vec()));
        }

        assert_eq!(
            [
                (0, b"hello world!".to_vec()),
                (1, b"see you world!".to_vec()),
                (2, b"1234".to_vec()),
                (3, b"5678".to_vec()),
            ],
            &*recovered,
            "should have recovered all records",
        );

        recovery.finish()?;
    }

    Ok(())
}

#[test]
fn wal_tracks_sealed_fragments() -> crate::Result<()> {
    let dir = tempdir()?;

    let mut wal = Wal::builder().create_new(dir.path())?;

    assert_eq!(wal.sealed_fragment_count(), 0);

    wal.append(b"first")?;
    wal.rotate()?;
    assert_eq!(wal.sealed_fragment_count(), 1);

    wal.append(b"second")?;
    wal.rotate()?;
    assert_eq!(wal.sealed_fragment_count(), 2);

    assert!(dir.path().join("0.hwal").exists());
    assert!(dir.path().join("1.hwal").exists());
    assert!(dir.path().join("2.hwal").exists());

    Ok(())
}

#[test]
fn wal_prunes_sealed_fragments_in_order() -> crate::Result<()> {
    let dir = tempdir()?;

    let mut wal = Wal::builder().create_new(dir.path())?;

    wal.append(b"0")?;
    wal.rotate()?;
    wal.append(b"1")?;
    wal.rotate()?;
    wal.append(b"2")?;
    wal.rotate()?;
    wal.append(b"3")?;
    wal.flush(SyncAll)?;

    assert_eq!(wal.sealed_fragment_count(), 3);

    // A middle fragment cannot be removed while an older fragment remains.
    wal.prune(|fragment_id| fragment_id == 1)?;
    assert_eq!(wal.sealed_fragment_count(), 3);

    wal.prune(|fragment_id| fragment_id < 2)?;
    assert_eq!(wal.sealed_fragment_count(), 1);
    assert!(!dir.path().join("0.hwal").exists());
    assert!(!dir.path().join("1.hwal").exists());
    assert!(dir.path().join("2.hwal").exists());
    assert!(dir.path().join("3.hwal").exists());

    wal.prune(|_| true)?;
    assert_eq!(wal.sealed_fragment_count(), 0);
    assert!(!dir.path().join("2.hwal").exists());
    assert!(dir.path().join("3.hwal").exists());

    Ok(())
}

#[test]
fn recovery_restores_sealed_fragments() -> crate::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"0")?;
        wal.rotate()?;
        wal.append(b"1")?;
        wal.rotate()?;
        wal.append(b"2")?;
        wal.flush(SyncAll)?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    // Replay
    for x in recovery.by_ref() {
        x?;
    }
    recovery.finish()?;

    assert_eq!(wal.sealed_fragment_count(), 2);

    wal.prune(|fragment_id| fragment_id == 0)?;
    assert_eq!(wal.sealed_fragment_count(), 1);
    assert!(!dir.path().join("0.hwal").exists());
    assert!(dir.path().join("1.hwal").exists());

    Ok(())
}

#[test]
fn recovery_reports_fragment_open_error() -> crate::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"0")?;
        wal.rotate()?;
        wal.append(b"1")?;
        wal.rotate()?;
        wal.append(b"2")?;
        wal.flush(SyncAll)?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    // Remove a sealed fragment after it was listed, so opening it fails during replay
    std::fs::remove_file(dir.path().join("1.hwal"))?;

    assert!(matches!(recovery.next(), Some(Ok(record)) if record.payload() == b"0"));

    assert!(
        matches!(
            recovery.next(),
            Some(Err(crate::Error::Io(e))) if e.kind() == std::io::ErrorKind::NotFound,
        ),
        "should report the missing fragment",
    );

    assert!(recovery.next().is_none(), "replay should be fused");

    Ok(())
}

#[test]
fn wal_detects_gap_after_first_fragment_is_truncated() -> crate::Result<()> {
    let dir = tempdir()?;

    let first_fragment_size = {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"0")?;
        wal.append(b"1")?;
        let first_fragment_size = wal.active_fragment_size();
        wal.append(b"2")?;
        wal.rotate()?;
        wal.append(b"3")?;
        wal.append(b"4")?;
        wal.flush(SyncAll)?;

        first_fragment_size
    };

    // Overwrite the first segment to create a gap in the sequence numbers
    {
        let first_fragment = OpenOptions::new()
            .write(true)
            .open(dir.path().join("0.hwal"))?;
        first_fragment.set_len(first_fragment_size)?;
        first_fragment.sync_all()?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;
    let mut found_gap = false;

    for item in recovery.by_ref() {
        if matches!(item, Err(crate::Error::SequenceGap(2))) {
            found_gap = true;
            break;
        }
    }
    recovery.finish()?;

    if found_gap {
        return Ok(());
    }

    panic!("should have detected sequence gap at 3");
}

/// Recovery with `RecoveryMode::SkipCorrupted`
mod skip_corrupted {
    use super::*;
    use test_log::test;

    /// Flips a byte inside the first occurrence of `needle` in the fragment file
    #[expect(clippy::indexing_slicing)]
    fn corrupt_bytes(path: &std::path::Path, needle: &[u8]) -> std::io::Result<()> {
        let mut bytes = std::fs::read(path)?;

        let pos = bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("needle should be in the file");

        bytes[pos + needle.len() / 2] ^= 0xFF;
        std::fs::write(path, bytes)
    }

    /// Recovers all records, returns (seqno, payload) pairs and the number of skipped records
    #[expect(clippy::type_complexity)]
    fn recover_all(
        dir: &std::path::Path,
        mode: RecoveryMode,
    ) -> crate::Result<(Vec<(SeqNo, Vec<u8>)>, usize)> {
        let mut wal = Wal::builder().with_recovery_mode(mode).open(dir)?;
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.seqno(), record.payload().to_vec()));
        }

        let skipped = recovery.skipped_count();
        recovery.finish()?;

        Ok((recovered, skipped))
    }

    #[test]
    #[expect(clippy::unwrap_used)]
    fn discards_corrupted_payload_and_continues() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::builder().create_new(dir.path())?;
            wal.append(b"payload-one")?;
            wal.append(b"payload-two")?;
            wal.append(b"payload-three")?;
            wal.flush(SyncAll)?;
        }

        corrupt_bytes(&dir.path().join("0.hwal"), b"payload-two")?;

        // NOTE: The default mode still rejects the corrupted record
        {
            let mut wal = Wal::builder().open(dir.path())?;
            let mut recovery = wal.recover()?;

            assert_eq!(b"payload-one", recovery.next().unwrap()?.payload());
            assert!(matches!(
                recovery.next(),
                Some(Err(crate::Error::Io(error))) if error.kind() == std::io::ErrorKind::InvalidData,
            ));
        }

        let (recovered, skipped) = recover_all(dir.path(), RecoveryMode::SkipCorrupted)?;

        assert_eq!(
            vec![(0, b"payload-one".to_vec()), (2, b"payload-three".to_vec())],
            recovered,
        );
        assert_eq!(1, skipped);

        // NOTE: New records continue after the discarded one, with the next seqno
        {
            let mut wal = Wal::builder()
                .with_recovery_mode(RecoveryMode::SkipCorrupted)
                .open(dir.path())?;

            let mut recovery = wal.recover()?;

            for record in recovery.by_ref() {
                record?;
            }

            recovery.finish()?;

            wal.append(b"payload-four")?;
            wal.flush(SyncAll)?;
        }

        let (recovered, skipped) = recover_all(dir.path(), RecoveryMode::SkipCorrupted)?;
        assert_eq!(
            vec![
                (0, b"payload-one".to_vec()),
                (2, b"payload-three".to_vec()),
                (3, b"payload-four".to_vec()),
            ],
            recovered,
        );
        assert_eq!(1, skipped);

        Ok(())
    }

    /// The first record of a fragment carries its base seqno; discarding its payload
    /// must not change the seqnos of the following records
    #[test]
    fn discards_first_record_of_fragment() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::builder().create_new(dir.path())?;
            wal.append(b"payload-one")?;
            wal.append(b"payload-two")?;
            wal.flush(SyncAll)?;
        }

        corrupt_bytes(&dir.path().join("0.hwal"), b"payload-one")?;

        let (recovered, skipped) = recover_all(dir.path(), RecoveryMode::SkipCorrupted)?;
        assert_eq!(vec![(1, b"payload-two".to_vec())], recovered);
        assert_eq!(1, skipped);

        Ok(())
    }

    /// A corrupted payload in a sealed fragment is discarded, recovery continues
    /// in the next fragment without a sequence gap
    #[test]
    fn discards_corrupted_payload_in_sealed_fragment() -> crate::Result<()> {
        let dir = tempdir()?;

        {
            let mut wal = Wal::builder().create_new(dir.path())?;
            wal.append(b"payload-one")?;
            wal.append(b"payload-two")?;
            wal.rotate()?;
            wal.append(b"payload-three")?;
            wal.flush(SyncAll)?;
        }

        corrupt_bytes(&dir.path().join("0.hwal"), b"payload-two")?;

        let (recovered, skipped) = recover_all(dir.path(), RecoveryMode::SkipCorrupted)?;

        assert_eq!(
            vec![(0, b"payload-one".to_vec()), (2, b"payload-three".to_vec())],
            recovered,
        );
        assert_eq!(1, skipped);

        Ok(())
    }

    /// The frame header tells where the next record starts, so a corrupted header
    /// is still an error, also in skip mode
    #[test]
    #[expect(clippy::unwrap_used, clippy::indexing_slicing)]
    fn rejects_corrupted_header() -> crate::Result<()> {
        let dir = tempdir()?;

        let first_record_size = {
            let mut wal = Wal::builder().create_new(dir.path())?;
            wal.append(b"payload-one")?;
            let size = wal.active_fragment_size();
            wal.append(b"payload-two")?;
            wal.flush(SyncAll)?;
            size
        };

        // NOTE: Corrupt the payload length of the second record, which is covered by the
        // header checksum (the byte before its 2-byte header checksum)
        {
            let path = dir.path().join("0.hwal");
            let mut bytes = std::fs::read(&path)?;

            let payload_len_pos = first_record_size as usize + "HW\0\0".len() + 1 + 4;
            bytes[payload_len_pos] ^= 0x01;

            std::fs::write(&path, bytes)?;
        }

        let mut wal = Wal::builder()
            .with_recovery_mode(RecoveryMode::SkipCorrupted)
            .open(dir.path())?;

        let mut recovery = wal.recover()?;

        assert_eq!(b"payload-one", recovery.next().unwrap()?.payload());
        assert!(matches!(
            recovery.next(),
            Some(Err(crate::Error::Io(error))) if error.kind() == std::io::ErrorKind::InvalidData,
        ));

        Ok(())
    }
}

#[test]
fn wal_lists_sealed_fragment_paths() -> crate::Result<()> {
    let dir = tempdir()?;

    let mut wal = Wal::builder().create_new(dir.path())?;
    assert_eq!(0, wal.sealed_fragment_paths().count());

    wal.append(b"0")?;
    wal.rotate()?;
    wal.append(b"1")?;
    wal.rotate()?;
    wal.append(b"2")?;

    let paths = wal.sealed_fragment_paths().collect::<Vec<_>>();
    assert_eq!(
        vec![dir.path().join("0.hwal"), dir.path().join("1.hwal")],
        paths,
        "only the sealed fragments, oldest first",
    );
    assert!(paths.iter().all(|path| path.exists()));

    wal.prune(|fragment_id| fragment_id == 0)?;
    assert_eq!(
        vec![dir.path().join("1.hwal")],
        wal.sealed_fragment_paths().collect::<Vec<_>>(),
    );

    Ok(())
}
