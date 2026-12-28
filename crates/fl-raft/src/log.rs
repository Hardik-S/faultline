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
//!
//! **Compaction** (Raft paper §7). Once a snapshot covers the entries up to
//! some index, they go: the log then starts after its *base*, and keeps the
//! base's term for the consistency check. `Disk` has no rename, so the log
//! lives in one of two files, and compaction copies what is left into the
//! other one, under a header record (index 0, the base's term, then
//! `base: u64 LE | generation: u64 LE`). Emptying the old file is the commit
//! point: on open, if both files hold records, the compaction never
//! finished, and the older generation (the file that was never emptied, and
//! still whole) wins. A file with no header is generation 0, base 0.

use fl_env::Disk;
use fl_storage::wal::Wal;
use std::io;

/// Generation `g` lives in `FILES[g % 2]`.
pub const FILES: [&str; 2] = ["raft-log", "raft-log.1"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub data: Vec<u8>,
}

pub struct Log {
    wal: Wal,
    generation: u64,
    /// Every entry up to `base` is compacted away.
    base: u64,
    base_term: u64,
    /// `entries[i]` is the entry at index `base + i + 1`.
    entries: Vec<Entry>,
    /// The size of `entries` as records.
    bytes: usize,
}

impl Log {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Log> {
        let a = Log::load(disk, FILES[0])?;
        let b = Log::load(disk, FILES[1])?;
        let (log, loser) = match (a, b) {
            (Some(a), Some(b)) if a.generation < b.generation => (a, Some(b)),
            (Some(a), Some(b)) => (b, Some(a)),
            (Some(l), None) | (None, Some(l)) => (l, None),
            (None, None) => (Log::load_empty(disk)?, None),
        };
        if let Some(loser) = loser {
            // An unfinished compaction: drop the copy so the next one
            // starts from an empty file.
            let file = FILES[(loser.generation % 2) as usize];
            disk.truncate(file, 0)?;
            disk.sync(file)?;
        }
        Ok(log)
    }

    fn load_empty(disk: &mut dyn Disk) -> io::Result<Log> {
        let (wal, _) = Wal::open(disk, FILES[0])?;
        Ok(Log {
            wal,
            generation: 0,
            base: 0,
            base_term: 0,
            entries: Vec::new(),
            bytes: 0,
        })
    }

    /// The log in `file`, or `None` if it holds no records.
    fn load(disk: &mut dyn Disk, file: &str) -> io::Result<Option<Log>> {
        let (wal, records) = Wal::open(disk, file)?;
        if records.is_empty() {
            return Ok(None);
        }
        let bad = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{file} record passed its checksum but doesn't fit the log"),
            )
        };
        let mut log = Log {
            wal,
            generation: 0,
            base: 0,
            base_term: 0,
            entries: Vec::new(),
            bytes: 0,
        };
        for (n, r) in records.iter().enumerate() {
            let (index, term, data) = decode(r).ok_or_else(bad)?;
            if index == 0 {
                // The header, which only a compacted file has, first.
                let h = data.get(0..16).filter(|_| n == 0 && data.len() == 16);
                let h = h.ok_or_else(bad)?;
                log.base = u64::from_le_bytes(h[0..8].try_into().expect("8 bytes"));
                log.generation = u64::from_le_bytes(h[8..16].try_into().expect("8 bytes"));
                log.base_term = term;
                continue;
            }
            // A record may replace a suffix but never leave a gap, and never
            // reach into the compacted prefix.
            if index <= log.base || index > log.last_index() + 1 {
                return Err(bad());
            }
            log.cut((index - log.base - 1) as usize);
            log.push(Entry { term, data });
        }
        // Each generation has its own file (a headerless one is generation 0).
        if FILES[(log.generation % 2) as usize] != file {
            return Err(bad());
        }
        Ok(Some(log))
    }

    fn push(&mut self, e: Entry) {
        self.bytes += size(&e);
        self.entries.push(e);
    }

    /// Keeps the first `len` entries.
    fn cut(&mut self, len: usize) {
        let gone = self.entries.drain(len..);
        self.bytes -= gone.map(|e| size(&e)).sum::<usize>();
    }

    /// How many bytes the entries past the base take up.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// The last compacted index: entries up to it are gone. 0 if none are.
    pub fn base(&self) -> u64 {
        self.base
    }

    pub fn last_index(&self) -> u64 {
        self.base + self.entries.len() as u64
    }

    pub fn last_term(&self) -> u64 {
        self.entries.last().map_or(self.base_term, |e| e.term)
    }

    /// The term of the entry at `index`, or `None` past the end or below the
    /// base.
    pub fn term_at(&self, index: u64) -> Option<u64> {
        match index.checked_sub(self.base)? {
            0 => Some(self.base_term),
            i => self.entries.get(i as usize - 1).map(|e| e.term),
        }
    }

    /// Every entry from `index` on, at most `max` of them. `index` must be
    /// past the base.
    pub fn entries_from(&self, index: u64, max: usize) -> &[Entry] {
        assert!(index > self.base, "entry {index} is compacted away");
        let start = ((index - self.base - 1) as usize).min(self.entries.len());
        let end = start.saturating_add(max).min(self.entries.len());
        &self.entries[start..end]
    }

    /// `write`, then `sync`: the entries are durable when it returns.
    pub fn append(&mut self, disk: &mut dyn Disk, prev: u64, entries: &[Entry]) -> io::Result<()> {
        if self.write(disk, prev, entries)? {
            self.sync(disk)?;
        }
        Ok(())
    }

    /// Makes every entry written so far durable.
    pub fn sync(&mut self, disk: &mut dyn Disk) -> io::Result<()> {
        self.wal.sync(disk)
    }

    /// Puts `entries` at `prev + 1, prev + 2, ...`, not yet synced, and
    /// returns whether that wrote anything. Until `sync` returns, a crash may
    /// take them back: this node must not count or ack them. The caller has
    /// checked that the log holds `prev`, or that `prev` is below the base.
    ///
    /// An entry already present with the same term is the same entry (Log
    /// Matching), so it is skipped. Only the first entry whose term differs
    /// cuts the log, and everything from there is replaced. Cutting on mere
    /// presence would let a delayed, shorter AppendEntries erase entries a
    /// newer one had added and the leader had counted toward a commit.
    /// Entries at or below the base are committed, so they match too.
    pub fn write(&mut self, disk: &mut dyn Disk, prev: u64, entries: &[Entry]) -> io::Result<bool> {
        assert!(prev <= self.last_index(), "log has no entry at {prev}");
        let skip = self.base.saturating_sub(prev);
        let Some(entries) = entries.get(skip as usize..) else {
            return Ok(false);
        };
        let mut index = prev + skip;
        let mut new = entries;
        while let Some((e, rest)) = new.split_first() {
            if self.term_at(index + 1) != Some(e.term) {
                break;
            }
            index += 1;
            new = rest;
        }
        if new.is_empty() {
            return Ok(false);
        }
        self.cut((index - self.base) as usize);
        for e in new {
            index += 1;
            self.wal.append(disk, &encode(index, e.term, &e.data))?;
            self.push(e.clone());
        }
        Ok(true)
    }

    /// Drops every entry up to `index`, which a snapshot taken at `index`,
    /// where the entry's term is `term`, now covers. If the log holds that
    /// entry, the entries after it stay; if not (a snapshot from the leader
    /// that is past our end, or disagrees with us there), the whole log
    /// goes, as the snapshot supersedes it (§7). Durable when it returns.
    pub fn compact(&mut self, disk: &mut dyn Disk, index: u64, term: u64) -> io::Result<()> {
        if index <= self.base {
            return Ok(());
        }
        let keep = match self.term_at(index) {
            Some(t) if t == term => self.entries_from(index + 1, usize::MAX).to_vec(),
            _ => Vec::new(),
        };
        let generation = self.generation + 1;
        let (old, new) = (
            FILES[(self.generation % 2) as usize],
            FILES[(generation % 2) as usize],
        );
        // Whatever an earlier, unfinished compaction left there.
        disk.truncate(new, 0)?;
        disk.sync(new)?;
        let (mut wal, _) = Wal::open(disk, new)?;
        let mut header = index.to_le_bytes().to_vec();
        header.extend_from_slice(&generation.to_le_bytes());
        wal.append(disk, &encode(0, term, &header))?;
        for (i, e) in (index + 1..).zip(&keep) {
            wal.append(disk, &encode(i, e.term, &e.data))?;
        }
        wal.sync(disk)?;
        // The commit point: from here on, only the new file holds records.
        disk.truncate(old, 0)?;
        disk.sync(old)?;
        *self = Log {
            wal,
            generation,
            base: index,
            base_term: term,
            bytes: keep.iter().map(size).sum(),
            entries: keep,
        };
        Ok(())
    }
}

/// The length of an entry's record: see `encode`.
fn size(e: &Entry) -> usize {
    16 + e.data.len()
}

fn encode(index: u64, term: u64, data: &[u8]) -> Vec<u8> {
    let mut r = index.to_le_bytes().to_vec();
    r.extend_from_slice(&term.to_le_bytes());
    r.extend_from_slice(data);
    r
}

fn decode(r: &[u8]) -> Option<(u64, u64, Vec<u8>)> {
    let index = u64::from_le_bytes(r.get(0..8)?.try_into().ok()?);
    let term = u64::from_le_bytes(r.get(8..16)?.try_into().ok()?);
    Some((index, term, r[16..].to_vec()))
}
