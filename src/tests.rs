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
