//! The Raft log, in its own WAL-framed file (D5).
//!
//! Record: `index: u64 LE | term: u64 LE | data`. Replay applies records in
//! order, and a record at or below the current last index replaces the log
//! from that index on. So deleting a conflicting suffix is an append, never an
//! in-place rewrite. If a crash tears that record, replay falls back to the
//! log as it was, which is the log the node last acknowledged (nothing is
//! acknowledged before `append` has synced).
//!
//! Indexes start at 1. Index 0 is the empty prefix, with term 0.

// ponytail: the whole log is kept in memory and the file is never compacted.
// Snapshots (D5) will cut both down to the entries after the snapshot.

use fl_env::Disk;
use fl_storage::wal::Wal;
use std::io;

pub const FILE: &str = "raft-log";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub data: Vec<u8>,
}

pub struct Log {
    wal: Wal,
    /// `entries[i]` is the entry at index `i + 1`.
    entries: Vec<Entry>,
}

impl Log {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Log> {
        let (wal, records) = Wal::open(disk, FILE)?;
        let mut entries: Vec<Entry> = Vec::new();
        for r in records {
            let bad = || {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "raft-log record passed its checksum but doesn't fit the log",
                )
            };
            let (index, term, data) = decode(&r).ok_or_else(bad)?;
            // A record may replace a suffix but never leave a gap.
            if index == 0 || index > entries.len() as u64 + 1 {
                return Err(bad());
            }
            entries.truncate(index as usize - 1);
            entries.push(Entry { term, data });
        }
        Ok(Log { wal, entries })
    }

    pub fn last_index(&self) -> u64 {
        self.entries.len() as u64
    }

    pub fn last_term(&self) -> u64 {
        self.entries.last().map_or(0, |e| e.term)
    }

    /// The term of the entry at `index`, or `None` past the end.
    pub fn term_at(&self, index: u64) -> Option<u64> {
        match index {
            0 => Some(0),
            i => self.entries.get(i as usize - 1).map(|e| e.term),
        }
    }

    /// Every entry from `index` on (`index >= 1`), at most `max` of them.
    pub fn entries_from(&self, index: u64, max: usize) -> &[Entry] {
        let start = (index as usize - 1).min(self.entries.len());
        let end = start.saturating_add(max).min(self.entries.len());
        &self.entries[start..end]
    }

    /// Puts `entries` at `prev + 1, prev + 2, ...` and syncs. The caller has
    /// checked that the log holds `prev`.
    ///
    /// An entry already present with the same term is the same entry (Log
    /// Matching), so it is skipped. Only the first entry whose term differs
    /// cuts the log, and everything from there is replaced. Cutting on mere
    /// presence would let a delayed, shorter AppendEntries erase entries a
    /// newer one had added and the leader had counted toward a commit.
    pub fn append(&mut self, disk: &mut dyn Disk, prev: u64, entries: &[Entry]) -> io::Result<()> {
        assert!(prev <= self.last_index(), "log has no entry at {prev}");
        let mut index = prev;
        let mut new = entries;
        while let Some((e, rest)) = new.split_first() {
            if self.term_at(index + 1) != Some(e.term) {
                break;
            }
            index += 1;
            new = rest;
        }
        if new.is_empty() {
            return Ok(());
        }
        self.entries.truncate(index as usize);
        for e in new {
            index += 1;
            let mut r = index.to_le_bytes().to_vec();
            r.extend_from_slice(&e.term.to_le_bytes());
            r.extend_from_slice(&e.data);
            self.wal.append(disk, &r)?;
            self.entries.push(e.clone());
        }
        self.wal.sync(disk)
    }
}

fn decode(r: &[u8]) -> Option<(u64, u64, Vec<u8>)> {
    let index = u64::from_le_bytes(r.get(0..8)?.try_into().ok()?);
    let term = u64::from_le_bytes(r.get(8..16)?.try_into().ok()?);
    Some((index, term, r[16..].to_vec()))
}
