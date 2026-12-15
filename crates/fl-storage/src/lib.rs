//! Storage engine (D4). Today: WAL, an in-memory memtable, SSTables and their bloom filter.
//! Flushing, the MANIFEST and compaction come next.

pub mod bloom;
pub mod manifest;
pub mod sstable;
pub mod wal;

use fl_env::Disk;
use std::collections::BTreeMap;
use std::io;
use wal::Wal;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

pub struct Db {
    wal: Wal,
    // ponytail: plain BTreeMap, deletes remove the key. Tombstones and the 4 MiB
    // flush arrive with SSTables, when an older table could still hold the key.
    mem: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Db {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Db> {
        let (wal, records) = Wal::open(disk, "wal")?;
        let mut db = Db {
            wal,
            mem: BTreeMap::new(),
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
    pub fn write(&mut self, disk: &mut dyn Disk, batch: &[Op], sync: bool) -> io::Result<()> {
        self.wal.append(disk, &encode_batch(batch))?;
        if sync {
            self.wal.sync(disk)?;
        }
        self.apply(batch.iter().cloned());
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.mem.get(key).map(Vec::as_slice)
    }

    /// Every live key, for checkers.
    pub fn contents(&self) -> &BTreeMap<Vec<u8>, Vec<u8>> {
        &self.mem
    }

    fn apply(&mut self, batch: impl IntoIterator<Item = Op>) {
        apply(&mut self.mem, batch);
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
