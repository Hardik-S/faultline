//! Storage engine (D4): WAL, memtable, SSTables with bloom filters, and a
//! MANIFEST that says which tables are live, and compaction that merges tables.

pub mod bloom;
pub mod manifest;
pub mod merge;
pub mod sstable;
pub mod wal;

use fl_env::Disk;
use manifest::Manifest;
use merge::{Merge, Source};
use sstable::{Table, Value};
use std::collections::BTreeMap;
use std::io;
use std::ops::{Bound, Range};
use wal::Wal;

/// D4: the memtable is flushed once it holds this many bytes of keys and values.
pub const FLUSH_BYTES: usize = 4 << 20;

/// D4, size-tiered compaction: once this many adjacent tables are within 2x of
/// each other in size, they are merged into one.
pub const TIER: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

pub struct Db {
    manifest: Manifest,
    wal: Wal,
    /// `None` is a tombstone: it must shadow the key in every older table.
    mem: BTreeMap<Vec<u8>, Value>,
    mem_bytes: usize,
    flush_bytes: usize,
    /// Oldest first, matching `manifest.tables()`.
    tables: Vec<Table>,
    /// A disk call failed partway through a write, flush or compaction.
    failed: bool,
}

fn wal_file(n: u64) -> String {
    format!("wal-{n}")
}

fn table_file(n: u64) -> String {
    format!("sst-{n}")
}

impl Db {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Db> {
        Db::open_with_flush_bytes(disk, FLUSH_BYTES)
    }

    /// Like `open`, with a smaller flush threshold so tests flush often.
    pub fn open_with_flush_bytes(disk: &mut dyn Disk, flush_bytes: usize) -> io::Result<Db> {
        let manifest = Manifest::open(disk)?;
        let tables = manifest
            .tables()
            .iter()
            .map(|&n| Table::open(disk, &table_file(n)))
            .collect::<io::Result<_>>()?;
        let (wal, records) = Wal::open(disk, &wal_file(manifest.log_number()))?;
        let mut db = Db {
            manifest,
            wal,
            mem: BTreeMap::new(),
            mem_bytes: 0,
            flush_bytes,
            tables,
            failed: false,
        };
        for record in records {
            let batch = decode_batch(&record).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WAL record passed its checksum but isn't a batch",
                )
            })?;
            db.apply(batch);
        }
        Ok(db)
    }

    /// Writes the batch as one WAL record, so after a crash it is all there or not
    /// at all. With `sync`, this batch and every earlier one are durable on return.
    ///
    /// After an error the batch may or may not be there, and the `Db` takes no
    /// more writes, flushes or compactions: reopen it. The error leaves the
    /// files in a state that isn't known. Half a record at the end of the WAL
    /// would hide every record after it from replay; a sync that worked after
    /// one that failed wouldn't cover what the first one lost; and a MANIFEST
    /// record that failed may still name a new WAL, while writes go on to the
    /// old one.
    pub fn write(&mut self, disk: &mut dyn Disk, batch: &[Op], sync: bool) -> io::Result<()> {
        self.stop_on_error(|db| db.write_batch(disk, batch, sync))
    }

    fn stop_on_error(&mut self, f: impl FnOnce(&mut Db) -> io::Result<()>) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("an earlier write failed: reopen the Db"));
        }
        let result = f(self);
        self.failed = result.is_err();
        result
    }

    fn write_batch(&mut self, disk: &mut dyn Disk, batch: &[Op], sync: bool) -> io::Result<()> {
        self.wal.append(disk, &encode_batch(batch))?;
        if sync {
            self.wal.sync(disk)?;
        }
        self.apply(batch.iter().cloned());
        if self.mem_bytes >= self.flush_bytes {
            self.flush_memtable(disk)?;
            self.compact_tiers(disk)?;
        }
        Ok(())
    }

    /// Writes the memtable to a new table and starts an empty WAL.
    ///
    /// Order is what makes this crash-safe: the table is synced before the
    /// MANIFEST names it, and the WAL is switched only after the MANIFEST record
    /// is synced. A crash anywhere before that record leaves the old WAL as the
    /// live one, still holding every write in the memtable.
    pub fn flush(&mut self, disk: &mut dyn Disk) -> io::Result<()> {
        self.stop_on_error(|db| db.flush_memtable(disk))
    }

    fn flush_memtable(&mut self, disk: &mut dyn Disk) -> io::Result<()> {
        let old_wal = self.manifest.log_number();
        let n = self.manifest.next_number();
        let file = table_file(n);
        // An earlier flush may have crashed after writing part of this file.
        disk.truncate(&file, 0)?;
        let entries = self.mem.iter().map(|(k, v)| (k.as_slice(), v.as_deref()));
        sstable::write(disk, &file, entries)?;
        let table = Table::open(disk, &file)?;
        self.manifest.add(disk, n)?;
        // Committed. The old WAL is dead; `Disk` has no delete, so empty it.
        disk.truncate(&wal_file(old_wal), 0)?;
        self.wal = Wal::open(disk, &wal_file(n))?.0;
        self.tables.push(table);
        self.mem.clear();
        self.mem_bytes = 0;
        Ok(())
    }

    /// Merges the adjacent live tables `range` (positions in the live list,
    /// oldest first) into one new table that takes their place.
    ///
    /// Tombstones are dropped only when `range` starts at the oldest table:
    /// otherwise a table older than the range may still hold the key, and
    /// dropping its tombstone would bring the deleted value back.
    ///
    /// Crash-safe like `flush`: the merged table is synced before the MANIFEST
    /// edit that swaps it in, and the inputs are emptied only after that edit.
    pub fn compact(&mut self, disk: &mut dyn Disk, range: Range<usize>) -> io::Result<()> {
        if range.len() < 2 || range.end > self.tables.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "compaction needs at least two live tables",
            ));
        }
        self.stop_on_error(|db| db.merge_tables(disk, range))
    }

    fn merge_tables(&mut self, disk: &mut dyn Disk, range: Range<usize>) -> io::Result<()> {
        let keep_tombstones = range.start > 0;
        let n = self.manifest.next_number();
        let file = table_file(n);
        // A compaction that crashed before its MANIFEST edit may have left part of this file.
        disk.truncate(&file, 0)?;
        let newest_first = self.tables[range.clone()].iter().rev();
        let mut merge = Merge::new(disk, newest_first.map(|t| Source::Table(t.cursor(b""))))?;
        let mut out = sstable::Writer::new(&file, sstable::BLOCK_SIZE);
        while let Some((key, value)) = merge.next(disk)? {
            if keep_tombstones || value.is_some() {
                out.add(disk, &key, value.as_deref())?;
            }
        }
        out.finish(disk)?;
        let table = Table::open(disk, &file)?;
        let inputs = self.manifest.tables()[range.clone()].to_vec();
        self.manifest.replace(disk, n, &inputs)?;
        self.tables.splice(range, [table]);
        // Committed. The inputs are dead; `Disk` has no delete, so empty them.
        for t in inputs {
            disk.truncate(&table_file(t), 0)?;
        }
        Ok(())
    }

    /// Merges tiers until no `TIER` adjacent tables are of similar size. Each
    /// merge makes a table about `TIER` times bigger, so the tables form tiers
    /// and their count grows with the log of the data written, not linearly.
    fn compact_tiers(&mut self, disk: &mut dyn Disk) -> io::Result<()> {
        // Newest first: fresh flushes are the small tables that pile up.
        while let Some(start) = self.tables.windows(TIER).rposition(|w| {
            let min = w.iter().map(Table::size).min().unwrap_or(0);
            let max = w.iter().map(Table::size).max().unwrap_or(0);
            max <= 2 * min
        }) {
            self.merge_tables(disk, start..start + TIER)?;
        }
        Ok(())
    }

    /// Memtable first, then tables newest first: the first answer found is the latest.
    pub fn get(&self, disk: &dyn Disk, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        if let Some(v) = self.mem.get(key) {
            return Ok(v.clone());
        }
        for t in self.tables.iter().rev() {
            if let Some(v) = t.get(disk, key)? {
                return Ok(v);
            }
        }
        Ok(None)
    }

    /// Every live key at or after `start`, in order, with its value. Reads
    /// blocks as it goes, so stopping early costs nothing more. An error ends
    /// the scan.
    pub fn scan<'a>(
        &'a self,
        disk: &'a dyn Disk,
        start: &[u8],
    ) -> io::Result<impl Iterator<Item = io::Result<(Vec<u8>, Vec<u8>)>> + use<'a>> {
        let from_start = (Bound::Included(start), Bound::Unbounded);
        let mem = Source::Memtable(self.mem.range::<[u8], _>(from_start));
        let tables = self.tables.iter().rev();
        let tables = tables.map(|t| Source::Table(t.cursor(start)));
        let mut merge = Merge::new(disk, std::iter::once(mem).chain(tables))?;
        let entries = std::iter::from_fn(move || merge.next(disk).transpose());
        Ok(entries.filter_map(|entry| match entry {
            Ok((key, value)) => Some(Ok((key, value?))), // `None` is deleted
            Err(e) => Some(Err(e)),
        }))
    }

    /// Every live key, for checkers.
    pub fn contents(&self, disk: &dyn Disk) -> io::Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        self.scan(disk, b"")?.collect()
    }

    /// Number of live tables.
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    fn apply(&mut self, batch: impl IntoIterator<Item = Op>) {
        for op in batch {
            let (k, v) = match op {
                Op::Put(k, v) => (k, Some(v)),
                Op::Delete(k) => (k, None),
            };
            // ponytail: counts bytes added, not net change; an overwrite counts
            // twice. Flushing a little early is harmless.
            self.mem_bytes += k.len() + v.as_ref().map_or(0, Vec::len);
            self.mem.insert(k, v);
        }
    }
}

/// Applies ops to a plain map. The simulator uses this to build its model.
pub fn apply(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, batch: impl IntoIterator<Item = Op>) {
    for op in batch {
        match op {
            Op::Put(k, v) => map.insert(k, v),
            Op::Delete(k) => map.remove(&k),
        };
    }
}

// Batch encoding: per op, `tag: u8 | klen: u32 LE | key`, then for puts `vlen: u32 LE | value`.
fn encode_batch(batch: &[Op]) -> Vec<u8> {
    fn bytes(out: &mut Vec<u8>, b: &[u8]) {
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    }
    let mut out = Vec::new();
    for op in batch {
        match op {
            Op::Put(k, v) => {
                out.push(0);
                bytes(&mut out, k);
                bytes(&mut out, v);
            }
            Op::Delete(k) => {
                out.push(1);
                bytes(&mut out, k);
            }
        }
    }
    out
}

fn decode_batch(mut buf: &[u8]) -> Option<Vec<Op>> {
    fn bytes(buf: &mut &[u8]) -> Option<Vec<u8>> {
        let len = u32::from_le_bytes(buf.get(0..4)?.try_into().ok()?) as usize;
        let b = buf.get(4..4usize.checked_add(len)?)?.to_vec();
        *buf = &buf[4 + len..];
        Some(b)
    }
    let mut ops = Vec::new();
    while let Some((&tag, rest)) = buf.split_first() {
        buf = rest;
        ops.push(match tag {
            0 => Op::Put(bytes(&mut buf)?, bytes(&mut buf)?),
            1 => Op::Delete(bytes(&mut buf)?),
            _ => return None,
        });
    }
    Some(ops)
}
