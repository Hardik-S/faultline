//! The latest Raft snapshot (D5, Raft paper §7): the state machine as of
//! `index`, and the term of the entry there, which the log needs for the
//! consistency check once the entries up to `index` are gone.
//!
//! It is alone in one of two WAL-framed files, and a save writes the new one
//! to the other:
//!
//! 1. empty the other file (a crash may have left something there) and sync;
//! 2. write the new snapshot there in pieces, each synced;
//! 3. empty the old file and sync.
//!
//! The caller decides when each piece is written, so a node can do other work
//! between two pieces of a large state. For its own snapshot it calls `begin`
//! and `write_piece`; for one that arrives in chunks, `begin_receiving` and
//! `write_chunk`. The last
//! piece is marked. A crash before it is synced leaves a file without it,
//! which counts for nothing, so the old snapshot stays in force. A crash
//! between 2 and 3 leaves both, and the higher index is the newer. The WAL
//! reports rot in a synced piece instead of falling back to an older snapshot
//! silently.
//! Record: `index: u64 LE | term: u64 LE | last: u8 | piece`.

use fl_env::Disk;
use fl_storage::wal::Wal;
use std::io;

pub const FILE: &str = "raft-snapshot";
pub const FILES: [&str; 2] = [FILE, "raft-snapshot.1"];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// The last log index the state covers. 0: no snapshot yet.
    pub index: u64,
    pub term: u64,
    /// The state machine's own encoding (`fl_kv::Kv::snapshot`).
    pub data: Vec<u8>,
}

pub struct Snapshots {
    /// Which of `FILES` holds `latest`.
    live: usize,
    latest: Snapshot,
    saving: Option<Saving>,
}

/// A snapshot on its way into the file that isn't live.
struct Saving {
    wal: Wal,
    snap: Snapshot,
    /// How much of `snap.data` is on disk.
    written: usize,
    /// Whether `snap.data` is still arriving.
    receiving: bool,
}

impl Snapshots {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Snapshots> {
        let mut s = Snapshots {
            live: 0,
            latest: Snapshot::default(),
            saving: None,
        };
        for (i, file) in FILES.iter().enumerate() {
            let (_, records) = Wal::open(disk, file)?;
            let snap = join(&records).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{file} passed its checksums but doesn't hold a snapshot"),
                )
            })?;
            if let Some(snap) = snap
                && snap.index >= s.latest.index
            {
                (s.live, s.latest) = (i, snap);
            }
        }
        Ok(s)
    }

    pub fn latest(&self) -> &Snapshot {
        &self.latest
    }

    /// Whether `write_piece` has more to write.
    pub fn saving(&self) -> bool {
        self.saving.as_ref().is_some_and(|s| !s.receiving)
    }

    /// Begins to save `snap`, in place of any save under way. `latest` stays
    /// what it is until `write_piece` has written all of it. Refuses one
    /// older than the latest: applied state never goes back.
    pub fn begin(&mut self, disk: &mut dyn Disk, snap: Snapshot) -> io::Result<()> {
        if snap.index < self.latest.index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "snapshot at {} is older than the one at {}",
                    snap.index, self.latest.index
                ),
            ));
        }
        let file = FILES[1 - self.live];
        disk.truncate(file, 0)?;
        disk.sync(file)?;
        let (wal, _) = Wal::open(disk, file)?;
        self.saving = Some(Saving {
            wal,
            snap,
            written: 0,
            receiving: false,
        });
        Ok(())
    }

    /// As `begin`, for a snapshot whose data `write_chunk` brings.
    pub fn begin_receiving(
        &mut self,
        disk: &mut dyn Disk,
        index: u64,
        term: u64,
    ) -> io::Result<()> {
        let data = Vec::new();
        self.begin(disk, Snapshot { index, term, data })?;
        self.saving.as_mut().expect("just begun").receiving = true;
        Ok(())
    }

    /// Writes up to `max` more bytes of the snapshot being saved, and syncs
    /// them. Returns whether that made it the latest. Does nothing if there
    /// is none, or it is still being received.
    pub fn write_piece(&mut self, disk: &mut dyn Disk, max: usize) -> io::Result<bool> {
        match &self.saving {
            Some(s) if !s.receiving => {
                let left = s.snap.data.len() - s.written;
                self.write(disk, left.min(max), left <= max)
            }
            _ => Ok(false),
        }
    }

    /// Adds `chunk` to the snapshot being received and syncs it. `last` says
    /// that it is all here now. Returns whether that made it the latest.
    pub fn write_chunk(
        &mut self,
        disk: &mut dyn Disk,
        chunk: &[u8],
        last: bool,
    ) -> io::Result<bool> {
        let s = self.saving.as_mut().filter(|s| s.receiving);
        let s = s.expect("begin_receiving comes first");
        s.snap.data.extend_from_slice(chunk);
        self.write(disk, chunk.len(), last)
    }

    /// Writes the next `len` bytes as a piece, and if it is the last one,
    /// makes the snapshot the latest.
    fn write(&mut self, disk: &mut dyn Disk, len: usize, last: bool) -> io::Result<bool> {
        let s = self.saving.as_mut().expect("the callers checked");
        let piece = &s.snap.data[s.written..][..len];
        let mut record = s.snap.index.to_le_bytes().to_vec();
        record.extend_from_slice(&s.snap.term.to_le_bytes());
        record.push(last.into());
        record.extend_from_slice(piece);
        s.wal.append(disk, &record)?;
        s.wal.sync(disk)?;
        s.written += piece.len();
        if !last {
            return Ok(false);
        }
        let old = FILES[self.live];
        disk.truncate(old, 0)?;
        disk.sync(old)?;
        self.live = 1 - self.live;
        self.latest = self.saving.take().expect("as above").snap;
        Ok(true)
    }
}

/// The snapshot whose pieces a file holds: `Some(None)` if there is none or
/// its save never finished, `None` if these aren't the pieces of one.
fn join(records: &[Vec<u8>]) -> Option<Option<Snapshot>> {
    let mut snap = Snapshot::default();
    let mut whole = false;
    for (i, r) in records.iter().enumerate() {
        let index = u64::from_le_bytes(r.get(0..8)?.try_into().ok()?);
        let term = u64::from_le_bytes(r.get(8..16)?.try_into().ok()?);
        if i == 0 {
            (snap.index, snap.term) = (index, term);
        }
        if whole || (index, term) != (snap.index, snap.term) {
            return None;
        }
        whole = match r.get(16)? {
            0 => false,
            1 => true,
            _ => return None,
        };
        snap.data.extend_from_slice(&r[17..]);
    }
    Some(whole.then_some(snap))
}
