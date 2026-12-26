//! `Env` on the real machine: files in a directory, the OS monotonic clock,
//! and one queue per peer that a writer thread drains onto TCP.

use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::SeedableRng;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// One file per name under `dir`, kept open.
pub struct FileDisk {
    dir: PathBuf,
    /// Locked for as long as it is open, so no other node uses `dir`. The
    /// OS drops the lock if the process dies.
    _lock: File,
    files: HashMap<String, File>,
}

impl FileDisk {
    /// Fails if another `FileDisk`, in this process or not, has `dir` open.
    pub fn new(dir: impl Into<PathBuf>) -> io::Result<FileDisk> {
        let dir = dir.into();
        let missing: Vec<&Path> = dir
            .ancestors()
            .take_while(|d| !d.as_os_str().is_empty() && !d.exists())
            .collect();
        fs::create_dir_all(&dir)?;
        for made in missing {
            sync_dir(&made.join(".."))?;
        }
        let lock = File::create(dir.join("LOCK"))?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::ResourceBusy,
                format!("{} is in use by another node", dir.display()),
            ),
            TryLockError::Error(e) => e,
        })?;
        // The last process may have been killed between creating a file and
        // syncing its name. The file exists now, so `file` won't sync it.
        sync_dir(&dir)?;
        Ok(FileDisk {
            dir,
            _lock: lock,
            files: HashMap::new(),
        })
    }

    fn file(&mut self, name: &str) -> io::Result<&mut File> {
        if !self.files.contains_key(name) {
            let path = self.dir.join(name);
            let new = !path.exists();
            let f = OpenOptions::new()
                // Not `append(true)`: on Windows an append-only handle
                // can't be truncated.
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            if new {
                sync_dir(&self.dir)?;
            }
            self.files.insert(name.into(), f);
        }
        Ok(self.files.get_mut(name).expect("inserted above"))
    }
}

/// Makes the names in `dir` durable. Syncing a file covers its bytes, but on
/// Linux not its entry in the directory: after a power loss the file could
/// be gone, and a vote or log entry with it.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Windows can't open a directory as a file, and has no such call.
#[cfg(not(unix))]
fn sync_dir(_: &Path) -> io::Result<()> {
    Ok(())
}

impl Disk for FileDisk {
    fn append(&mut self, file: &str, data: &[u8]) -> io::Result<()> {
        let f = self.file(file)?;
        f.seek(SeekFrom::End(0))?;
        f.write_all(data)
    }

    /// `sync_data`: the bytes and the length, not the timestamps.
    fn sync(&mut self, file: &str) -> io::Result<()> {
        self.file(file)?.sync_data()
    }

    fn read(&self, file: &str) -> io::Result<Vec<u8>> {
        match fs::read(self.dir.join(file)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            r => r,
        }
    }

    fn size(&self, file: &str) -> io::Result<u64> {
        match fs::metadata(self.dir.join(file)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            r => Ok(r?.len()),
        }
    }

    // ponytail: opens the file on every call; keep read handles next to the
    // write handles in `files` if that shows up in a benchmark.
    fn read_at(&self, file: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut f = File::open(self.dir.join(file)).map_err(|e| match e.kind() {
            io::ErrorKind::NotFound => io::ErrorKind::UnexpectedEof.into(),
            _ => e,
        })?;
        f.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0; len];
        f.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Appends go on at the new end: each one seeks there first.
    fn truncate(&mut self, file: &str, len: u64) -> io::Result<()> {
        self.file(file)?.set_len(len)
    }
}

pub struct OsEnv {
    start: Instant,
    rng: ChaCha8Rng,
    pub disk: FileDisk,
    /// Where messages to each peer go, by its id.
    pub peers: HashMap<NodeId, SyncSender<Vec<u8>>>,
}

impl OsEnv {
    /// The rng drives election timeouts. Seeding it from the wall clock and
    /// the node's id keeps two nodes started together from drawing the same
    /// timeouts and splitting every vote. In the simulator a seed replays a
    /// run; here nothing needs replaying.
    pub fn new(id: NodeId, disk: FileDisk, peers: HashMap<NodeId, SyncSender<Vec<u8>>>) -> OsEnv {
        let clock = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        OsEnv {
            start: Instant::now(),
            rng: ChaCha8Rng::seed_from_u64(clock ^ u64::from(id).rotate_left(32)),
            disk,
            peers,
        }
    }
}

impl Env for OsEnv {
    fn now(&self) -> Nanos {
        self.start.elapsed().as_nanos() as Nanos
    }
    fn rng(&mut self) -> &mut dyn RngCore {
        &mut self.rng
    }
    fn disk(&mut self) -> &mut dyn Disk {
        &mut self.disk
    }
    /// Hands `msg` to the peer's writer at once, not when the node returns:
    /// a leader sends before it syncs so that its followers can sync at the
    /// same time. The queues are bounded, and a message to a peer that can't
    /// keep up is dropped here instead of piling up.
    fn send(&mut self, to: NodeId, msg: Vec<u8>) {
        if let Some(tx) = self.peers.get(&to)
            && let Err(TrySendError::Disconnected(_)) = tx.try_send(msg)
        {
            panic!("the writer for peer {to} died");
        }
    }
}

#[cfg(test)]
pub(crate) fn temp_dir(name: &str) -> PathBuf {
    let dir = temp_path(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// Where `temp_dir(name)` is, with whatever is in it left alone.
#[cfg(test)]
pub(crate) fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("faultline-{}-{name}", std::process::id()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fl_storage::wal::Wal;
    use std::sync::mpsc;

    /// A message is with the writer as soon as `send` returns, and a full
    /// queue drops what comes next instead of blocking the node.
    #[test]
    fn send_queues_at_once_and_never_blocks() {
        let dir = temp_dir("send");
        let (tx, rx) = mpsc::sync_channel(1);
        let disk = FileDisk::new(&dir).unwrap();
        let mut env = OsEnv::new(0, disk, HashMap::from([(1, tx)]));
        env.send(1, b"a".to_vec());
        env.send(1, b"b".to_vec());
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [b"a".to_vec()]);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn file_disk_keeps_the_disk_contract() {
        let dir = temp_dir("disk");
        let mut d = FileDisk::new(&dir).unwrap();
        assert!(d.read("f").unwrap().is_empty(), "missing reads as empty");
        assert_eq!(d.size("f").unwrap(), 0);
        let eof = |r: io::Result<Vec<u8>>| r.unwrap_err().kind() == io::ErrorKind::UnexpectedEof;
        assert!(eof(d.read_at("f", 0, 1)), "missing file");
        d.append("f", b"hello ").unwrap();
        assert_eq!(d.read("f").unwrap(), b"hello ", "unsynced bytes are read");
        d.append("f", b"world").unwrap();
        d.sync("f").unwrap();
        d.truncate("f", 5).unwrap();
        d.append("f", b"!").unwrap();
        assert_eq!(d.read("f").unwrap(), b"hello!", "append after truncate");
        assert_eq!(d.size("f").unwrap(), 6, "unsynced bytes count");
        assert_eq!(d.read_at("f", 4, 2).unwrap(), b"o!");
        assert!(eof(d.read_at("f", 4, 3)), "past the end");
        d.sync("f").unwrap();
        drop(d);
        assert_eq!(FileDisk::new(&dir).unwrap().read("f").unwrap(), b"hello!");
        fs::remove_dir_all(dir).unwrap();
    }

    /// Two nodes appending to one log would corrupt it.
    #[test]
    fn a_directory_in_use_is_refused() {
        let dir = temp_dir("lock");
        let first = FileDisk::new(&dir).unwrap();
        let e = FileDisk::new(&dir).err().expect("it is in use");
        assert_eq!(e.kind(), io::ErrorKind::ResourceBusy);
        drop(first);
        FileDisk::new(&dir).unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    /// The storage layers only see `Disk`, so the WAL on real files must
    /// replay what it wrote after a reopen, as it does on `SimDisk`.
    #[test]
    fn a_wal_on_real_files_replays_after_reopen() {
        let dir = temp_dir("wal");
        let mut d = FileDisk::new(&dir).unwrap();
        let (mut wal, records) = Wal::open(&mut d, "log").unwrap();
        assert!(records.is_empty());
        wal.append(&mut d, b"a").unwrap();
        wal.append(&mut d, b"bc").unwrap();
        wal.sync(&mut d).unwrap();
        drop(d);
        let mut d = FileDisk::new(&dir).unwrap();
        let (_, records) = Wal::open(&mut d, "log").unwrap();
        assert_eq!(records, [b"a".to_vec(), b"bc".to_vec()]);
        drop(d);
        fs::remove_dir_all(dir).unwrap();
    }
}
