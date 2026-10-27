use hwal::{DurabilityLevel::SyncAll, Wal};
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

        let recovery = Wal::builder().recover(dir.path())?;

        for record in recovery {
            recovered.push(record?.payload().to_vec());
        }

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
        wal.rotate()?;
        wal.rotate()?;
        wal.rotate()?;
        wal.rotate()?;
        wal.append(b"goodbye!")?;
        wal.flush(SyncAll)?;
    }

    {
        let mut recovered = Vec::new();

        let recovery = Wal::builder().recover(dir.path())?;

        for record in recovery {
            recovered.push(record?.payload().to_vec());
        }

        assert_eq!(
            [b"hello world!".to_vec(), b"goodbye!".to_vec()],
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

        let mut recovery = Wal::builder().recover(dir.path())?;

        for record in recovery.by_ref() {
            recovered.push(record?.payload().to_vec());
        }

        assert_eq!(
            [b"hello world!".to_vec(), b"see you world!".to_vec()],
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

    let mut recovered = Vec::new();
    for record in Wal::builder().recover(dir.path())? {
        recovered.push(record?.payload().to_vec());
    }

    assert_eq!(
        recovered,
        [b"retained 2".to_vec(), b"retained 3".to_vec()],
        "recovery should continue after sealed fragments are pruned",
    );

    Ok(())
}
