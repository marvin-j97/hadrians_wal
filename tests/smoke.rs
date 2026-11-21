use hwal::DurabilityLevel::SyncAll;
use hwal::Wal;
use tempfile::tempdir;

#[test_log::test]
fn wal_recover_hello_world() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"hello world!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut recovered = Vec::new();

        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        for record in recovery.by_ref() {
            recovered.push(record?.payload().to_vec());
        }
        recovery.finish()?;

        assert_eq!(
            [b"hello world!".to_vec()],
            &*recovered,
            "should have recovered 'hello world!'",
        );
    }

    Ok(())
}

#[test_log::test]
fn wal_empty_rotates() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"hello world!")?;
        assert!(wal.rotate()?.is_some());

        // NOTE: The new fragment is still empty, so these do nothing
        assert!(wal.rotate()?.is_none());
        assert!(wal.rotate()?.is_none());
        assert!(wal.rotate()?.is_none());

        assert_eq!(1, wal.sealed_fragment_count());
        assert_eq!(1, wal.active_fragment_id());
        assert_eq!(2, std::fs::read_dir(dir.path())?.count());

        wal.append(b"goodbye!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut recovered = Vec::new();

        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.fragment_id(), record.payload().to_vec()));
        }
        recovery.finish()?;

        assert_eq!(
            [(0, b"hello world!".to_vec()), (1, b"goodbye!".to_vec())],
            &*recovered,
            "should have recovered the 2 records",
        );
    }

    Ok(())
}

#[test_log::test]
fn wal_rotate_recovery() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"hello world!")?;
        wal.rotate()?;
        wal.append(b"see you world!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut recovered = Vec::new();

        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.fragment_id(), record.payload().to_vec()));
        }
        recovery.finish()?;

        assert_eq!(
            [
                (0, b"hello world!".to_vec()),
                (1, b"see you world!".to_vec())
            ],
            &*recovered,
            "should have recovered both records",
        );
    }

    Ok(())
}

#[test_log::test]
fn wal_pruning_sealed_fragments_preserves_recovery() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"pruned 0")?;
        wal.rotate()?;
        wal.append(b"pruned 1")?;
        wal.rotate()?;
        wal.append(b"retained 2")?;
        wal.rotate()?;
        wal.append(b"retained 3")?;

        wal.prune(|fragment_id| fragment_id < 2)?;
        wal.flush(SyncAll)?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();
    for record in recovery.by_ref() {
        let record = record?;
        recovered.push((record.fragment_id(), record.payload().to_vec()));
    }
    recovery.finish()?;

    assert_eq!(
        recovered,
        [(2, b"retained 2".to_vec()), (3, b"retained 3".to_vec())],
        "recovery should continue after sealed fragments are pruned",
    );

    Ok(())
}

#[test_log::test]
fn wal_finish_after_partial_recovery_fails() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"first")?;
        wal.append(b"second")?;
        wal.flush(SyncAll)?;
    }

    // NOTE: Stopping early means the end of the valid records is unknown,
    // so `finish` must not touch the WAL
    {
        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        assert_eq!(b"first", recovery.next().expect("should exist")?.payload());

        assert!(matches!(
            recovery.finish(),
            Err(hwal::Error::IncompleteRecovery),
        ));
    }

    {
        let mut recovered = Vec::new();

        let mut wal = Wal::builder().open(dir.path())?;
        let mut recovery = wal.recover()?;

        for record in recovery.by_ref() {
            recovered.push(record?.payload().to_vec());
        }
        recovery.finish()?;

        assert_eq!(
            [b"first".to_vec(), b"second".to_vec()],
            &*recovered,
            "should still have both records",
        );
    }

    Ok(())
}
