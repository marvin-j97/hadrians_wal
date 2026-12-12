// - 0.hwal (sealed): "hello", "world"
// - 1.hwal (sealed): "" (empty), 300 x 0xAB
// - 2.hwal (active): "goodbye"

use hwal::DurabilityLevel::SyncAll;
use hwal::Wal;
use std::path::Path;
use tempfile::tempdir;

const FRAGMENTS: [&str; 3] = ["0.hwal", "1.hwal", "2.hwal"];

#[test_log::test]
fn fixture_v1_recover() -> hwal::Result<()> {
    let dir = tempdir()?;

    for name in FRAGMENTS {
        std::fs::copy(
            Path::new("test_fixture/v1").join(name),
            dir.path().join(name),
        )?;
    }

    let mut wal = Wal::builder().open(dir.path())?;

    let mut recovered = Vec::new();
    let mut recovery = wal.recover()?;

    for record in recovery.by_ref() {
        let record = record?;
        recovered.push((record.fragment_id(), record.payload().to_vec()));
    }

    assert_eq!(0, recovery.skipped_count());
    recovery.finish()?;

    let expected = vec![
        (0, b"hello".to_vec()),
        (0, b"world".to_vec()),
        (1, b"".to_vec()),
        (1, vec![0xAB; 300]),
        (2, b"goodbye".to_vec()),
    ];

    assert_eq!(expected, recovered);
    assert_eq!(2, wal.sealed_fragment_count());
    assert_eq!(2, wal.active_fragment_id());

    // NOTE: Nothing was cut off
    for name in FRAGMENTS {
        assert_eq!(
            std::fs::read(Path::new("test_fixture/v1").join(name))?,
            std::fs::read(dir.path().join(name))?,
            "{name} should be unchanged",
        );
    }

    Ok(())
}

#[test_log::test]
fn fixture_v1_write_is_byte_identical() -> hwal::Result<()> {
    let dir = tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"hello")?;
        wal.append(b"world")?;
        wal.rotate()?;
        wal.append(b"")?;
        wal.append(&[0xAB; 300])?;
        wal.rotate()?;
        wal.append(b"goodbye")?;
        wal.flush(SyncAll)?;
    }

    for name in FRAGMENTS {
        assert_eq!(
            std::fs::read(Path::new("test_fixture/v1").join(name))?,
            std::fs::read(dir.path().join(name))?,
            "{name} should match the v1 fixture",
        );
    }

    Ok(())
}
