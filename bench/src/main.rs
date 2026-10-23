use std::path::Path;
use wal::{DurabilityLevel::SyncAll, Wal};

const ITEM_COUNT: usize = 500_000;

fn main() -> anyhow::Result<()> {
    let dir = Path::new(".data");

    if dir.try_exists()? {
        std::fs::remove_dir_all(dir)?;
    }

    std::fs::create_dir_all(dir)?;

    {
        let mut wal = Wal::create(dir)?;

        for _ in 0..ITEM_COUNT {
            wal.append(
                "ケロケロ Bonito in the place - Bonito on the mic, Kero's on the bass".as_bytes(),
            )?;
        }

        wal.flush(SyncAll)?;
    }

    {
        let mut recovered = 0;

        let recovery = Wal::recover(dir);

        recovery.replay(|fragment| {
            for record in fragment {
                recovered += 1;
            }
            Ok(())
        })?;

        assert_eq!(ITEM_COUNT, recovered, "should have recovered both records",);
    }

    Ok(())
}
