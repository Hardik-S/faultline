//! Deterministic simulator (D3, D7). One seeded ChaCha8 stream drives every
//! choice, so a seed replays the same run byte for byte.

pub mod net;
pub mod raft;

use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use fl_storage::{Db, Op};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::ops::Range;

#[derive(Default)]
struct File {
    data: Vec<u8>,
    synced: usize,
    /// What a truncate cut into since the last sync: the synced bytes as they
    /// were, which are still on the disk until the truncate is synced too.
    before_cut: Option<Vec<u8>>,
    /// Bytes a failed sync gave up on. They read back fine from the OS's
    /// cache, but no later sync writes them: power loss leaves zeros.
    holes: Vec<Range<usize>>,
}

/// In-memory disk with crash semantics. BTreeMap, not HashMap: iteration order must not depend on the process.
#[derive(Default)]
pub struct SimDisk {
    files: BTreeMap<String, File>,
    /// Fault (D7): `sync` reports success but makes nothing durable.
    pub lying_fsync: bool,
    /// Fault (D7): the node dies after this many more appends, syncs or
    /// truncates. Every later one fails, as if power went out mid-call,
    /// until `crash` brings the node back.
    pub die_after: Option<u32>,
    /// Fault: the append, sync or truncate after this many more fails, and
    /// only that one. The node lives and gets the error. A failed append may
    /// have written part of its bytes. A failed sync behaves as on Linux
    /// (Rebello et al., *Can Applications Recover from fsync Failures?*,
    /// ATC '20): the OS drops what it couldn't write but still serves it to
    /// reads, and the next sync succeeds without it.
    pub fail_after: Option<u32>,
    /// Whether `fail_after` has struck since the last `crash` or `kill`.
    pub failed: bool,
    /// Bytes returned by reads so far, for tests on what a lookup costs.
    pub bytes_read: Cell<u64>,
}

impl SimDisk {
    /// Power loss. Each file keeps its synced bytes plus a random prefix of the
    /// unsynced ones, and half the time one bit of that kept tail is flipped (a torn write).
    /// A truncate that wasn't synced is undone half the time, and what was
    /// appended after it is then lost with it.
    pub fn crash(&mut self, rng: &mut impl Rng) {
        for f in self.files.values_mut() {
            if let Some(old) = f.before_cut.take()
                && rng.random_bool(0.5)
            {
                f.synced = old.len();
                f.data = old;
                f.holes.clear();
            }
            let keep = rng.random_range(f.synced..=f.data.len());
            f.data.truncate(keep);
            for hole in f.holes.drain(..) {
                let end = hole.end.min(keep);
                f.data[hole.start.min(end)..end].fill(0);
            }
            if keep > f.synced && rng.random_bool(0.5) {
                let i = rng.random_range(f.synced..keep);
                f.data[i] ^= 1 << rng.random_range(0..8);
            }
            f.synced = keep;
        }
        self.kill();
    }

    /// The process dies but the machine stays up. The OS still has every byte
    /// written, so a restart reads all of it, synced or not. What wasn't
    /// synced still isn't: a later `crash` can take it.
    pub fn kill(&mut self) {
        self.die_after = None;
        self.fail_after = None;
        self.failed = false;
    }

    /// Bit rot (D7): flips one bit in the synced bytes of a random file, at
    /// rest, as a bad sector would. Returns where, or `None` if nothing is
    /// synced yet.
    pub fn rot(&mut self, rng: &mut impl Rng) -> Option<(String, usize)> {
        let synced: Vec<&String> = self
            .files
            .iter()
            .filter(|(_, f)| f.synced > 0)
            .map(|(name, _)| name)
            .collect();
        let name = synced.get(rng.random_range(0..synced.len().max(1)))?;
        let name = (*name).clone();
        let f = self.files.get_mut(&name).expect("listed above");
        let i = rng.random_range(0..f.synced);
        f.data[i] ^= 1 << rng.random_range(0..8);
        Some((name, i))
    }

    pub fn is_dead(&self) -> bool {
        self.die_after == Some(0)
    }

    /// Whether a disk call has failed that the node can't carry on after:
    /// power went out, or `fail_after` struck.
    pub fn stops_node(&self) -> bool {
        self.is_dead() || self.failed
    }

    /// Counts one append, sync or truncate. Returns whether it must fail.
    fn tick(&mut self) -> io::Result<bool> {
        let fails = self.fail_after == Some(0);
        self.fail_after = self.fail_after.and_then(|n| n.checked_sub(1));
        self.failed |= fails;
        match &mut self.die_after {
            Some(0) => Err(io::Error::other("simulated power loss")),
            Some(n) => {
                *n -= 1;
                Ok(fails)
            }
            None => Ok(fails),
        }
    }
}

fn disk_error() -> io::Error {
    io::Error::other("simulated disk error")
}

impl Disk for SimDisk {
    fn append(&mut self, file: &str, data: &[u8]) -> io::Result<()> {
        let fails = self.tick()?;
        let written = if fails { &data[..data.len() / 2] } else { data };
        self.files
            .entry(file.into())
            .or_default()
            .data
            .extend_from_slice(written);
        if fails { Err(disk_error()) } else { Ok(()) }
    }

    fn sync(&mut self, file: &str) -> io::Result<()> {
        let fails = self.tick()?;
        let f = self.files.entry(file.into()).or_default();
        if fails {
            f.holes.push(f.synced..f.data.len());
            return Err(disk_error());
        }
        if !self.lying_fsync {
            f.synced = f.data.len();
            f.before_cut = None;
        }
        Ok(())
    }

    fn read(&self, file: &str) -> io::Result<Vec<u8>> {
        self.read_at(file, 0, self.size(file)? as usize)
    }

    fn size(&self, file: &str) -> io::Result<u64> {
        Ok(self.files.get(file).map_or(0, |f| f.data.len() as u64))
    }

    fn read_at(&self, file: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let data = self.files.get(file).map_or(&[][..], |f| &f.data);
        usize::try_from(offset)
            .ok()
            .and_then(|start| data.get(start..start.checked_add(len)?))
            .map(|b| {
                self.bytes_read.update(|n| n + len as u64);
                b.to_vec()
            })
            .ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }

    fn truncate(&mut self, file: &str, len: u64) -> io::Result<()> {
        if self.tick()? {
            return Err(disk_error());
        }
        let f = self.files.entry(file.into()).or_default();
        if (len as usize) < f.synced && f.before_cut.is_none() {
            let mut old = f.data[..f.synced].to_vec();
            for hole in &f.holes {
                let end = hole.end.min(old.len());
                old[hole.start.min(end)..end].fill(0);
            }
            f.before_cut = Some(old);
        }
        f.data.truncate(len as usize);
        f.synced = f.synced.min(f.data.len());
        for hole in &mut f.holes {
            hole.end = hole.end.min(f.data.len());
        }
        f.holes.retain(|hole| !hole.is_empty());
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

/// Random batched writes to one storage engine, with crashes between writes and
/// in the middle of them, at any disk operation of the write or of the flush and
/// compactions it triggers. After every
/// recovery the contents must equal the first `k` batches written, for some
/// `k` at least the number of batches acknowledged as synced: nothing
/// acknowledged is lost, no batch is half applied, nothing is reordered.
///
/// Half the crashes are power losses, and half kill only the process
/// (`SimDisk::kill`). Between crashes, lookups and scans must agree with the
/// batches written so far.
///
/// In a fifth of the runs one bit rots at rest. From then on the engine may
/// refuse with `InvalidData`, which ends the run, but every answer it does
/// give must still be right.
///
/// Returns a hash of the run's event trace, or a description of the violation.
pub fn run_storage(seed: u64, lying_fsync: bool) -> Result<u64, String> {
    let mut env = SimEnv::new(seed);
    env.disk.lying_fsync = lying_fsync;
    let fail = |step: usize, what: String| format!("seed {seed} step {step}: {what}");
    let mut db = Db::open_with_flush_bytes(&mut env.disk, FLUSH_BYTES)
        .map_err(|e| fail(0, e.to_string()))?;
    let mut log: Vec<Vec<Op>> = Vec::new();
    // What `log` adds up to.
    let mut model = BTreeMap::new();
    let mut durable = 0;
    let mut trace = DefaultHasher::new();
    let rot_at = env
        .rng
        .random_bool(0.2)
        .then(|| env.rng.random_range(0..STEPS));
    let mut rotted = None;

    for step in 0..STEPS {
        if rot_at == Some(step) {
            rotted = env.disk.rot(&mut env.rng);
        }
        let detected = |e: &io::Error| rotted.is_some() && e.kind() == io::ErrorKind::InvalidData;
        env.now += env.rng.random_range(1_000..1_000_000);
        let crashed = if env.rng.random_bool(0.05) {
            true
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
            if env.rng.random_bool(0.1) {
                // A synced write is 4 disk calls, the flush it triggers 10,
                // and each compaction after that 12, so this reaches past
                // the end of a second compaction.
                let calls = Some(env.rng.random_range(0..40));
                if env.rng.random_bool(0.5) {
                    env.disk.die_after = calls;
                } else {
                    env.disk.fail_after = calls;
                }
            }
            let result = db.write(&mut env.disk, &batch, sync);
            ("write", env.now, &batch, sync, result.is_ok()).hash(&mut trace);
            fl_storage::apply(&mut model, batch.iter().cloned());
            // Logged even if the write failed: it may have reached the disk, so
            // recovery may or may not show it, but never ahead of older batches.
            log.push(batch);
            match result {
                Ok(()) => {
                    env.disk.die_after = None;
                    env.disk.fail_after = None;
                    if sync {
                        durable = log.len();
                    }
                    false
                }
                Err(_) if env.disk.is_dead() => true,
                // The process is still up, so it may well try again before it
                // is restarted. If it is told that worked, it must have.
                Err(_) if env.disk.failed => {
                    let batch = vec![Op::Put(b"again".to_vec(), step.to_le_bytes().to_vec())];
                    let result = db.write(&mut env.disk, &batch, true);
                    fl_storage::apply(&mut model, batch.iter().cloned());
                    log.push(batch);
                    if result.is_ok() {
                        durable = log.len();
                    }
                    true
                }
                Err(e) if detected(&e) => return Ok(trace.finish()),
                Err(e) => return Err(fail(step, e.to_string())),
            }
        };
        if crashed {
            if env.rng.random_bool(0.5) {
                env.disk.kill();
            } else {
                env.crash();
            }
            db = match Db::open_with_flush_bytes(&mut env.disk, FLUSH_BYTES) {
                Err(e) if detected(&e) => return Ok(trace.finish()),
                r => r.map_err(|e| fail(step, format!("recovery failed: {e}")))?,
            };
            let got = match db.contents(&env.disk) {
                Err(e) if detected(&e) => return Ok(trace.finish()),
                r => r.map_err(|e| fail(step, format!("read after recovery failed: {e}")))?,
            };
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
            model = got;
            durable = k;
            ("crash", env.now, k).hash(&mut trace);
        }
        // One more key than is ever written, so some lookups find nothing.
        let key = format!("k{}", env.rng.random_range(0..=16)).into_bytes();
        let got = match db.get(&env.disk, &key) {
            Err(e) if detected(&e) => return Ok(trace.finish()),
            r => r.map_err(|e| fail(step, format!("lookup failed: {e}")))?,
        };
        if got.as_ref() != model.get(&key) {
            let want = model.get(&key);
            return Err(fail(step, format!("{key:?} is {got:?}, not {want:?}")));
        }
        // A short scan from the same key.
        let got: io::Result<Vec<_>> = db
            .scan(&env.disk, &key)
            .and_then(|entries| entries.take(3).collect());
        let got = match got {
            Err(e) if detected(&e) => return Ok(trace.finish()),
            r => r.map_err(|e| fail(step, format!("scan failed: {e}")))?,
        };
        let want = model.range(key.clone()..).take(3);
        if !want.eq(got.iter().map(|(k, v)| (k, v))) {
            return Err(fail(step, format!("scan from {key:?} gave {got:?}")));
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
