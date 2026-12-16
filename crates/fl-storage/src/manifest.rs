//! MANIFEST (D4): which SSTables are live, and which WAL holds the writes
//! that aren't in any table yet.
//!
//! An append-only log framed by the WAL code, so a torn last record is
//! truncated on open, exactly like a torn WAL tail. A table becomes visible
//! only once its record has been synced: until then a crash leaves the table
//! file as an orphan that no reader ever opens.
//!
//! Each record is an edit, all `u64 LE`: `log | added | removed...`.
//! - `added` is a new table number, greater than every number used before, so
//!   a number is never reused and a stale file can't be mistaken for a live one.
//! - `removed` (possibly empty) must be a run of adjacent live tables. The new
//!   table takes their place in the list, which is ordered by the age of the
//!   data, not by number: a compacted table is older than a flush before it.
//! - `log` is the WAL that writes go to from here on. A flush moves it to the
//!   flushed table's own number; a compaction leaves it where it was.
//!
//! Because the whole edit is one record, a compaction's "add the merged table,
//! drop its inputs" commits atomically: after a crash either the inputs or the
//! merged table are live, never both and never neither.

use crate::wal::Wal;
use fl_env::Disk;
use std::io;

pub const FILE: &str = "MANIFEST";

pub struct Manifest {
    log: Wal,
    state: State,
}

#[derive(Clone, Default)]
struct State {
    /// Live tables, oldest data first.
    tables: Vec<u64>,
    log_number: u64,
    /// The highest table number any record has used.
    last_number: u64,
}

impl Manifest {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Manifest> {
        let (log, records) = Wal::open(disk, FILE)?;
        let mut state = State::default();
        for r in records {
            let (log, n, removed) = decode(&r).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "MANIFEST record isn't an edit")
            })?;
            state.apply(log, n, &removed).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("MANIFEST record passed its checksum but can't apply: {e}"),
                )
            })?;
        }
        Ok(Manifest { log, state })
    }

    /// Live tables, oldest data first.
    pub fn tables(&self) -> &[u64] {
        &self.state.tables
    }

    /// The number of the WAL that holds writes not yet in any table.
    pub fn log_number(&self) -> u64 {
        self.state.log_number
    }

    /// The number the next new table (and, for a flush, WAL) must take.
    pub fn next_number(&self) -> u64 {
        self.state.last_number + 1
    }

    /// Records flushed table `n`, which also becomes the WAL number, and
    /// syncs. This is the commit point of a flush.
    pub fn add(&mut self, disk: &mut dyn Disk, n: u64) -> io::Result<()> {
        self.commit(disk, n, n, &[])
    }

    /// Records table `n` in place of the adjacent run `removed`, and syncs.
    /// This is the commit point of a compaction.
    pub fn replace(&mut self, disk: &mut dyn Disk, n: u64, removed: &[u64]) -> io::Result<()> {
        self.commit(disk, self.state.log_number, n, removed)
    }

    fn commit(&mut self, disk: &mut dyn Disk, log: u64, n: u64, removed: &[u64]) -> io::Result<()> {
        // Apply to a copy first, so an invalid edit is never written.
        let mut next = self.state.clone();
        next.apply(log, n, removed)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let record: Vec<u8> = [log, n]
            .iter()
            .chain(removed)
            .flat_map(|x| x.to_le_bytes())
            .collect();
        self.log.append(disk, &record)?;
        self.log.sync(disk)?;
        self.state = next;
        Ok(())
    }
}

impl State {
    fn apply(&mut self, log: u64, n: u64, removed: &[u64]) -> Result<(), &'static str> {
        if n <= self.last_number {
            return Err("table numbers must increase");
        }
        if log < self.log_number || log > n {
            return Err("the WAL number must not go back or past the new table");
        }
        let at = match removed.first() {
            None => self.tables.len(),
            Some(first) => self
                .tables
                .iter()
                .position(|t| t == first)
                .filter(|&at| self.tables[at..].starts_with(removed))
                .ok_or("removed tables must be a run of adjacent live tables")?,
        };
        self.tables.splice(at..at + removed.len(), [n]);
        self.log_number = log;
        self.last_number = n;
        Ok(())
    }
}

/// `(log, added, removed)`, or `None` if `r` isn't at least two whole `u64`s.
fn decode(r: &[u8]) -> Option<(u64, u64, Vec<u64>)> {
    let (words, rest) = r.as_chunks::<8>();
    if words.len() < 2 || !rest.is_empty() {
        return None;
    }
    let mut words = words.iter().map(|&w| u64::from_le_bytes(w));
    Some((words.next()?, words.next()?, words.collect()))
}
