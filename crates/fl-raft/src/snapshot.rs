//! The latest Raft snapshot (D5, Raft paper §7): the state machine as of
//! `index`, and the term of the entry there, which the log needs for the
//! consistency check once the entries up to `index` are gone.
//!
//! Stored like `stable`: an append-only file in WAL framing where the last
//! intact record is the snapshot. A crash while a new one is written leaves
//! the old one in force, and the WAL reports rot in a synced snapshot
//! instead of falling back to an older one silently. Each save switches to
//! the other file first (`latest` with limit 0), so the disk holds the
//! latest snapshot and at most the one before it, never the whole history.
//! Record: `index: u64 LE | term: u64 LE | data`.

use crate::latest::Latest;
use fl_env::Disk;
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
    file: Latest,
    latest: Snapshot,
}

impl Snapshots {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Snapshots> {
        let (file, records) = Latest::open(disk, FILES, 0)?;
        let mut latest = Snapshot::default();
        for r in records {
            latest = decode(&r)
                .filter(|s| s.index >= latest.index)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "raft-snapshot record passed its checksum but isn't a later snapshot",
                    )
                })?;
        }
        Ok(Snapshots { file, latest })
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
        self.file.put(disk, &record)?;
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
