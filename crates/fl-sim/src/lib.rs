//! Deterministic simulator (D3, D7). One seeded ChaCha8 stream drives every
//! choice, so a seed replays the same run byte for byte.

pub mod net;

use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use fl_storage::{Db, Op};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;

#[derive(Default)]
struct File {
    data: Vec<u8>,
    synced: usize,
}

/// In-memory disk with crash semantics. BTreeMap, not HashMap: iteration order must not depend on the process.
#[derive(Default)]
pub struct SimDisk {
    files: BTreeMap<String, File>,
    /// Fault (D7): `sync` reports success but makes nothing durable.
    pub lying_fsync: bool,
}

impl SimDisk {
    /// Power loss. Each file keeps its synced bytes plus a random prefix of the
    /// unsynced ones, and half the time one bit of that kept tail is flipped (a torn write).
    pub fn crash(&mut self, rng: &mut impl Rng) {
        for f in self.files.values_mut() {
            let keep = rng.random_range(f.synced..=f.data.len());
            f.data.truncate(keep);
            if keep > f.synced && rng.random_bool(0.5) {
                let i = rng.random_range(f.synced..keep);
                f.data[i] ^= 1 << rng.random_range(0..8);
            }
            f.synced = keep;
        }
    }
}

impl Disk for SimDisk {
    fn append(&mut self, file: &str, data: &[u8]) -> io::Result<()> {
        self.files
            .entry(file.into())
            .or_default()
            .data
            .extend_from_slice(data);
        Ok(())
    }

    fn sync(&mut self, file: &str) -> io::Result<()> {
        let f = self.files.entry(file.into()).or_default();
        if !self.lying_fsync {
            f.synced = f.data.len();
        }
        Ok(())
    }

    fn read(&self, file: &str) -> io::Result<Vec<u8>> {
        Ok(self
            .files
            .get(file)
            .map(|f| f.data.clone())
            .unwrap_or_default())
    }

    fn truncate(&mut self, file: &str, len: u64) -> io::Result<()> {
        let f = self.files.entry(file.into()).or_default();
        f.data.truncate(len as usize);
        f.synced = f.synced.min(f.data.len());
        Ok(())
    }
}

pub struct SimEnv {
    pub rng: ChaCha8Rng,
    pub now: Nanos,
    pub disk: SimDisk,
    pub outbox: Vec<(NodeId, Vec<u8>)>,
}

impl SimEnv {
    pub fn new(seed: u64) -> SimEnv {
        SimEnv {
            rng: ChaCha8Rng::seed_from_u64(seed),
            now: 0,
            disk: SimDisk::default(),
            outbox: Vec::new(),
        }
    }

    pub fn crash(&mut self) {
        self.disk.crash(&mut self.rng);
    }
}

impl Env for SimEnv {
    fn now(&self) -> Nanos {
        self.now
    }
    fn rng(&mut self) -> &mut dyn RngCore {
        &mut self.rng
    }
    fn disk(&mut self) -> &mut dyn Disk {
        &mut self.disk
    }
    fn send(&mut self, to: NodeId, msg: Vec<u8>) {
        self.outbox.push((to, msg));
    }
}

const STEPS: usize = 500;
/// Small enough that the memtable flushes every few writes, so crashes land
/// between flushes, right after them, and with many tables live.
const FLUSH_BYTES: usize = 256;

/// Random batched writes to one storage engine, with crashes. After every
/// recovery the contents must equal the first `k` batches written, for some
/// `k` at least the number of batches acknowledged as synced: nothing
/// acknowledged is lost, no batch is half applied, nothing is reordered.
///
/// Returns a hash of the run's event trace, or a description of the violation.
pub fn run_storage(seed: u64, lying_fsync: bool) -> Result<u64, String> {
    let mut env = SimEnv::new(seed);
    env.disk.lying_fsync = lying_fsync;
    let fail = |step: usize, what: String| format!("seed {seed} step {step}: {what}");
    let mut db = Db::open_with_flush_bytes(&mut env.disk, FLUSH_BYTES)
        .map_err(|e| fail(0, e.to_string()))?;
    let mut log: Vec<Vec<Op>> = Vec::new();
    let mut durable = 0;
    let mut trace = DefaultHasher::new();

    for step in 0..STEPS {
        env.now += env.rng.random_range(1_000..1_000_000);
        if env.rng.random_bool(0.05) {
            env.crash();
            db = Db::open_with_flush_bytes(&mut env.disk, FLUSH_BYTES)
                .map_err(|e| fail(step, format!("recovery failed: {e}")))?;
            let got = db
                .contents()
                .map_err(|e| fail(step, format!("read after recovery failed: {e}")))?;
            let k = recovered_prefix(&log, durable, &got).ok_or_else(|| {
                fail(
                    step,
                    format!(
                        "recovered state is no prefix of batches {durable}..={}",
                        log.len()
                    ),
                )
            })?;
            log.truncate(k);
            durable = k;
            ("crash", env.now, k).hash(&mut trace);
        } else {
            let batch: Vec<Op> = (0..env.rng.random_range(1..=4))
                .map(|_| {
                    let key = format!("k{}", env.rng.random_range(0..16)).into_bytes();
                    if env.rng.random_bool(0.8) {
                        Op::Put(key, env.rng.random::<u32>().to_le_bytes().to_vec())
                    } else {
                        Op::Delete(key)
                    }
                })
                .collect();
            let sync = env.rng.random_bool(0.3);
            db.write(&mut env.disk, &batch, sync)
                .map_err(|e| fail(step, e.to_string()))?;
            ("write", env.now, &batch, sync).hash(&mut trace);
            log.push(batch);
            if sync {
                durable = log.len();
            }
        }
    }
    Ok(trace.finish())
}

/// Smallest `k >= durable` such that replaying `log[..k]` gives `got`.
fn recovered_prefix(
    log: &[Vec<Op>],
    durable: usize,
    got: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> Option<usize> {
    let mut model = BTreeMap::new();
    fl_storage::apply(&mut model, log[..durable].iter().flatten().cloned());
    for k in durable..=log.len() {
        if model == *got {
            return Some(k);
        }
        if let Some(batch) = log.get(k) {
            fl_storage::apply(&mut model, batch.iter().cloned());
        }
    }
    None
}
