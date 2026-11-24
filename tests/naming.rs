use std::sync::Arc;

use hwal::DurabilityLevel::SyncAll;
use hwal::{DefaultNameStrategy, FragmentId, NameStrategy, Wal};
use tempfile::tempdir;

#[test_log::test]
fn default_name_strategy() -> hwal::Result<()> {
    let dir = tempdir()?;
    let strategy = DefaultNameStrategy;

    assert_eq!(strategy.fmt(dir.path(), 7), dir.path().join("7.hwal"),);

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"first")?;
        wal.rotate()?;
        wal.append(b"second")?;
        wal.flush(SyncAll)?;
    }

    assert!(dir.path().join("0.hwal").exists());
    assert!(dir.path().join("1.hwal").exists());

    // NOTE: Files that only end in `.hwal` are not WAL fragments (e.g. macOS AppleDouble files)
    for name in ["._0.hwal", "._1.hwal", ".hwal", "x.hwal", "2.hwal.bak"] {
        std::fs::File::create(dir.path().join(name))?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();

    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(recovered, [b"first".to_vec(), b"second".to_vec()]);

    Ok(())
}

#[test_log::test]
fn custom_name_strategy_with_prefix_and_extension() -> hwal::Result<()> {
    struct SegmentNameStrategy;

    impl NameStrategy for SegmentNameStrategy {
        fn fmt(&self, path: &std::path::Path, id: FragmentId) -> std::path::PathBuf {
            path.join(format!("segment-{id}.log"))
        }

        fn is_wal_file(&self, dirent: &std::fs::DirEntry) -> bool {
            dirent.file_name().to_string_lossy().starts_with("segment-")
                && dirent.file_name().to_string_lossy().ends_with(".log")
        }

        fn extract_id(&self, filename: &std::ffi::OsStr) -> FragmentId {
            filename
                .to_str()
                .expect("custom fragment names should be valid UTF-8")
                .strip_prefix("segment-")
                .and_then(|name| name.strip_suffix(".log"))
                .expect("custom fragment name should have the expected format")
                .parse()
                .expect("custom fragment ID should be numeric")
        }
    }

    let dir = tempdir()?;

    {
        let mut wal = Wal::builder()
            .with_name_strategy(Arc::new(SegmentNameStrategy))
            .create_new(dir.path())?;
        wal.append(b"first")?;
        wal.rotate()?;
        wal.append(b"second")?;
        wal.flush(SyncAll)?;
    }

    assert!(dir.path().join("segment-0.log").exists());
    assert!(dir.path().join("segment-1.log").exists());
    assert!(!dir.path().join("0.hwal").exists());

    let mut wal = Wal::builder()
        .with_name_strategy(Arc::new(SegmentNameStrategy))
        .open(dir.path())?;

    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();

    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(recovered, [b"first".to_vec(), b"second".to_vec()]);

    Ok(())
}

#[test_log::test]
fn custom_name_strategy_with_fixed_width_ids() -> hwal::Result<()> {
    struct FixedWidthNameStrategy;

    impl NameStrategy for FixedWidthNameStrategy {
        fn fmt(&self, path: &std::path::Path, id: FragmentId) -> std::path::PathBuf {
            path.join(format!("wal-{id:04}.segment"))
        }

        fn is_wal_file(&self, dirent: &std::fs::DirEntry) -> bool {
            dirent.file_name().to_string_lossy().starts_with("wal-")
                && dirent.file_name().to_string_lossy().ends_with(".segment")
        }

        fn extract_id(&self, filename: &std::ffi::OsStr) -> FragmentId {
            filename
                .to_str()
                .expect("custom fragment names should be valid UTF-8")
                .strip_prefix("wal-")
                .and_then(|name| name.strip_suffix(".segment"))
                .expect("custom fragment name should have the expected format")
                .parse()
                .expect("custom fragment ID should be numeric")
        }
    }

    let dir = tempdir()?;

    let mut wal = Wal::builder()
        .with_name_strategy(Arc::new(FixedWidthNameStrategy))
        .create_new(dir.path())?;

    // NOTE: Rotating an empty fragment does nothing
    assert_eq!(None, wal.rotate()?);

    wal.append(b"sealed")?;

    assert_eq!(Some(dir.path().join("wal-0001.segment")), wal.rotate()?);
    assert!(dir.path().join("wal-0000.segment").exists());
    assert!(dir.path().join("wal-0001.segment").exists());

    wal.append(b"payload")?;
    wal.flush(SyncAll)?;

    drop(wal);

    let mut wal = Wal::builder()
        .with_name_strategy(Arc::new(FixedWidthNameStrategy))
        .open(dir.path())?;
    let mut recovery = wal.recover()?;

    let mut recovered = Vec::new();

    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(recovered, [b"sealed".to_vec(), b"payload".to_vec()]);

    wal.prune(|fragment_id| fragment_id == 0)?;

    assert!(!dir.path().join("wal-0000.segment").exists());
    assert!(dir.path().join("wal-0001.segment").exists());

    Ok(())
}

#[test]
fn default_name_strategy_ignores_non_canonical_ids() -> hwal::Result<()> {
    let dir = tempfile::tempdir()?;

    {
        let mut wal = Wal::builder().create_new(dir.path())?;
        wal.append(b"a")?;
        wal.flush(hwal::DurabilityLevel::SyncAll)?;
    }

    for name in ["+1.hwal", "01.hwal", "00.hwal", ".hwal", "._0.hwal"] {
        std::fs::write(dir.path().join(name), b"junk")?;
    }

    let mut wal = Wal::builder().open(dir.path())?;
    assert_eq!(0, wal.active_fragment_id());

    let mut recovery = wal.recover()?;
    let mut recovered = Vec::new();
    for record in recovery.by_ref() {
        recovered.push(record?.payload().to_vec());
    }
    recovery.finish()?;

    assert_eq!(recovered, vec![b"a".to_vec()]);

    Ok(())
}
