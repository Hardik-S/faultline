//! The latest Raft snapshot (D5, Raft paper §7): the state machine as of
//! `index`, and the term of the entry there, which the log needs for the
//! consistency check once the entries up to `index` are gone.
//!
//! It is the only record in one of two WAL-framed files, and a save writes
//! the new one to the other:
//!
//! 1. empty the other file (a crash may have left something there) and sync;
//! 2. write the new snapshot there and sync;
//! 3. empty the old file and sync.
//!
//! A crash before 2 ends leaves at most a torn record there, which the WAL
//! drops, so the old snapshot stays in force. One between 2 and 3 leaves
//! both, and the higher index is the newer. The WAL reports rot in a synced
//! snapshot instead of falling back to an older one silently.
//! Record: `index: u64 LE | term: u64 LE | data`.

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
}

impl Snapshots {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Snapshots> {
        let mut s = Snapshots {
            live: 0,
            latest: Snapshot::default(),
        };
        for (i, file) in FILES.iter().enumerate() {
            // Versions before #60 left up to two in a file, the newer last.
            let (_, records) = Wal::open(disk, file)?;
            for r in records {
                let snap = decode(&r).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{file} record passed its checksum but isn't a snapshot"),
                    )
                })?;
                if snap.index >= s.latest.index {
                    (s.live, s.latest) = (i, snap);
                }
            }
        }
        Ok(s)
    }

    pub fn latest(&self) -> &Snapshot {
        &self.latest
    }

    /// Makes `snap` durable, then the latest. Refuses one older than the
    /// latest: applied state never goes back.
    pub fn save(&mut self, disk: &mut dyn Disk, snap: Snapshot) -> io::Result<()> {
        if snap.index < self.latest.index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "snapshot at {} is older than the one at {}",
                    snap.index, self.latest.index
                ),
            ));
        }
        let mut record = snap.index.to_le_bytes().to_vec();
        record.extend_from_slice(&snap.term.to_le_bytes());
        record.extend_from_slice(&snap.data);
        let (old, new) = (FILES[self.live], FILES[1 - self.live]);
        disk.truncate(new, 0)?;
        disk.sync(new)?;
        let (mut wal, _) = Wal::open(disk, new)?;
        wal.append(disk, &record)?;
        wal.sync(disk)?;
        disk.truncate(old, 0)?;
        disk.sync(old)?;
        self.live = 1 - self.live;
        self.latest = snap;
        Ok(())
    }
}

fn decode(r: &[u8]) -> Option<Snapshot> {
    Some(Snapshot {
        index: u64::from_le_bytes(r.get(0..8)?.try_into().ok()?),
        term: u64::from_le_bytes(r.get(8..16)?.try_into().ok()?),
        data: r[16..].to_vec(),
    })
}
