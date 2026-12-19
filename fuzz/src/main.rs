//! Model-based fuzzer for hwal
//!
//! Runs random WAL operations (append, rotate, prune, recover, write a garbage tail) and checks
//! after every recovery that the recovered records (and the fragments they are in) match an
//! in-memory model.
//!
//! Usage: `cargo run --release -- [--seed <SEED>] [--runs <RUNS>] [--base-path <DIR>]`
//!
//! Every run uses its own seed (`seed + run`), so a failing run can be replayed with
//! `cargo run --release -- --seed <failing seed> --runs 1`.
//!
//! A failing run (wrong recovery result, error or panic) is written to
//! `crashes/crash-<seed>.txt`, with its configuration and all of its operations.

use std::fmt::Write as _;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};

use clap::Parser;
use hwal::{DurabilityLevel, FragmentId, RecoveryMode, Wal};

const OPS_PER_RUN: usize = 1_000;

/// The WAL magic bytes, so garbage can look like the start of a record
const MAGIC: &[u8] = b"HW\0\0";

/// A recovered (or expected) record: the fragment it is in, and its payload
type Record = (FragmentId, Vec<u8>);

#[derive(Debug)]
enum Op {
    Append(usize),
    Rotate,

    /// Prunes the oldest `n` sealed fragments (`n` modulo the number of sealed fragments + 1,
    /// so it can prune none or all of them)
    Prune(usize),

    Recover,
    WriteGarbageTail(Vec<u8>),
}

struct Config {
    preallocation_bytes: u64,
    recovery_mode: RecoveryMode,
}

impl Config {
    fn builder(&self) -> hwal::Builder {
        Wal::builder()
            .with_preallocation_bytes(self.preallocation_bytes)
            .with_recovery_mode(self.recovery_mode)
    }
}

/// Model-based fuzzer for hwal
#[derive(Parser)]
struct Args {
    /// Seed of the first run (random if not set)
    #[arg(long)]
    seed: Option<u64>,

    /// Number of runs
    #[arg(long, default_value_t = 1_000)]
    runs: u64,

    /// Directory the reports of failing runs are written to
    #[arg(long, default_value = "./crashes")]
    crashes: PathBuf,

    /// Directory the WALs of the runs are created in (e.g. a tmpfs)
    #[arg(long, alias = "dir", default_value_os_t = std::env::temp_dir())]
    base_path: PathBuf,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    if !args.base_path.is_dir() {
        return Err(format!("base path {} is not a directory", args.base_path.display()).into());
    }

    let seed = args.seed.unwrap_or_else(|| fastrand::u64(..));
    let runs = args.runs;

    println!(
        "seed={seed} runs={runs} ops_per_run={OPS_PER_RUN} base_path={}",
        args.base_path.display(),
    );

    for run in 0..runs {
        let run_seed = seed.wrapping_add(run);

        if let Err(report) = fuzz_run(run_seed, &args.base_path) {
            let report =
                format!("replay: cargo run --release -- --seed {run_seed} --runs 1\n{report}");

            std::fs::create_dir_all(&args.crashes)?;
            let path = args.crashes.join(format!("crash-{run_seed}.txt"));
            std::fs::write(&path, &report)?;

            eprintln!("run #{run} FAILED, report written to {}", path.display());
            eprintln!("{}", report.lines().take(6).collect::<Vec<_>>().join("\n"));
            return Err("fuzz run failed".into());
        }

        if (run + 1) % 100 == 0 {
            println!("{} runs ok", run + 1);
        }
    }

    println!("all {runs} runs ok");

    Ok(())
}

/// Runs random operations, returns a report if the run failed
fn fuzz_run(seed: u64, base_path: &Path) -> Result<(), String> {
    let mut rng = fastrand::Rng::with_seed(seed);

    let config = Config {
        preallocation_bytes: *rng.choice(&[0, 4_096, 64 * 1_024]).expect("not empty"),
        recovery_mode: if rng.bool() {
            RecoveryMode::TolerateCorruptTail
        } else {
            RecoveryMode::SkipCorrupted
        },
    };

    // The records that have to be recovered, in order
    let mut model: Vec<Record> = Vec::new();

    let mut log: Vec<Op> = Vec::new();

    let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
        run_ops(&mut rng, &config, base_path, &mut model, &mut log)
    }))
    .unwrap_or_else(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        Err(format!("panic: {message}").into())
    });

    result.map_err(|error| {
        let mut report = format!(
            "seed: {seed}\npreallocation_bytes: {}\nrecovery_mode: {:?}\nerror: {error}\nmodel records: {}\nops ({}):\n",
            config.preallocation_bytes,
            config.recovery_mode,
            model.len(),
            log.len(),
        );
        for op in &log {
            let _ = writeln!(report, "  {op:?}");
        }
        report
    })
}

/// Runs the operations of one run, checking the WAL against the model after every recovery
///
/// NOTE: `log` also contains the operation that failed
fn run_ops(
    rng: &mut fastrand::Rng,
    config: &Config,
    base_path: &Path,
    model: &mut Vec<Record>,
    log: &mut Vec<Op>,
) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir_in(base_path)?;

    let mut wal = config.builder().create_new(dir.path())?;

    for _ in 0..OPS_PER_RUN {
        log.push(random_op(rng));
        let op = log.last().expect("just pushed");

        match op {
            Op::Append(len) => {
                let payload: Vec<u8> = std::iter::repeat_with(|| rng.u8(..)).take(*len).collect();
                wal.append(&payload)?;
                model.push((wal.active_fragment_id(), payload));
            }
            Op::Rotate => {
                wal.rotate()?;
            }
            Op::Prune(n) => {
                let sealed_before: Vec<PathBuf> = wal.sealed_fragment_paths().collect();
                let mut left = n % (sealed_before.len() + 1);

                let mut pruned: Vec<FragmentId> = Vec::new();
                wal.prune(|id| {
                    if left == 0 {
                        return false;
                    }
                    left -= 1;
                    pruned.push(id);
                    true
                })?;

                if wal.sealed_fragment_count() != sealed_before.len() - pruned.len() {
                    return Err(format!(
                        "{} sealed fragments after pruning {}, expected {}",
                        wal.sealed_fragment_count(),
                        pruned.len(),
                        sealed_before.len() - pruned.len(),
                    )
                    .into());
                }

                // NOTE: Only the oldest fragments are pruned, and their files are gone
                for (path, id) in sealed_before.iter().zip(&pruned) {
                    if fragment_id_of(path) != *id {
                        return Err(
                            format!("pruned fragment #{id}, expected {}", path.display()).into(),
                        );
                    }
                    if path.exists() {
                        return Err(
                            format!("pruned fragment {} still exists", path.display()).into()
                        );
                    }
                }
                if let Some(path) = wal.sealed_fragment_paths().find(|path| !path.exists()) {
                    return Err(format!("sealed fragment {} is missing", path.display()).into());
                }

                model.retain(|(id, _)| !pruned.contains(id));
            }
            Op::Recover => {
                let expected_size = wal.active_fragment_size();
                drop(wal);

                let (reopened, result) = reopen(config, dir.path(), model, expected_size)?;
                wal = reopened;
                result?;
            }
            Op::WriteGarbageTail(garbage) => {
                // NOTE: Garbage goes right after the last valid record of the active fragment,
                // so recovery has to cut it off again
                let expected_size = wal.active_fragment_size();
                let active_path = dir
                    .path()
                    .join(format!("{}.hwal", wal.active_fragment_id()));
                drop(wal);

                let mut file = OpenOptions::new().write(true).open(active_path)?;
                file.seek(SeekFrom::Start(expected_size))?;
                file.write_all(garbage)?;
                file.sync_all()?;
                drop(file);

                let (reopened, result) = reopen(config, dir.path(), model, expected_size)?;
                wal = reopened;
                result?;
            }
        }
    }

    wal.flush(DurabilityLevel::SyncAll)?;

    Ok(())
}

fn random_op(rng: &mut fastrand::Rng) -> Op {
    match rng.u8(..100) {
        0..65 => {
            // NOTE: Mostly small records, sometimes records that span several pages
            let len = if rng.u8(..10) == 0 {
                rng.usize(..20_000)
            } else {
                rng.usize(..64)
            };
            Op::Append(len)
        }
        65..77 => Op::Rotate,
        77..80 => Op::Prune(rng.usize(..)),
        80..90 => Op::Recover,
        _ => {
            let len = rng.usize(1..64);
            let mut garbage: Vec<u8> = std::iter::repeat_with(|| rng.u8(..)).take(len).collect();

            // NOTE: Sometimes start with the magic, so the garbage looks like a record header
            if rng.bool() {
                garbage.splice(0..0, MAGIC.iter().copied());
            }

            Op::WriteGarbageTail(garbage)
        }
    }
}

fn fragment_id_of(path: &Path) -> FragmentId {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.parse().ok())
        .expect("fragment should have a numeric name")
}

/// Reopens and recovers the WAL, and compares it to the model
#[expect(clippy::type_complexity)]
fn reopen(
    config: &Config,
    path: &Path,
    model: &[Record],
    expected_size: u64,
) -> Result<(Wal, Result<(), Box<dyn std::error::Error>>), Box<dyn std::error::Error>> {
    let mut wal = config.builder().open(path)?;

    let result = (|| {
        let mut recovery = wal.recover()?;

        let mut recovered = Vec::new();
        for record in recovery.by_ref() {
            let record = record?;
            recovered.push((record.fragment_id(), record.payload().to_vec()));
        }
        recovery.finish()?;

        if recovered.len() != model.len() {
            return Err(format!(
                "recovered {} records, expected {}",
                recovered.len(),
                model.len(),
            )
            .into());
        }

        if let Some(idx) = recovered.iter().zip(model).position(|(a, b)| a != b) {
            return Err(format!(
                "record #{idx} differs from the model (fragment #{}, expected #{})",
                recovered[idx].0, model[idx].0,
            )
            .into());
        }

        if wal.active_fragment_size() != expected_size {
            return Err(format!(
                "active fragment size is {}, expected {expected_size}",
                wal.active_fragment_size(),
            )
            .into());
        }

        Ok(())
    })();

    Ok((wal, result))
}
