//! Immutable sorted tables (D4).
//!
//! Layout:
//! ```text
//! data block 0 | data block 1 | ... | index | bloom filter | footer
//! ```
//! - A data block holds whole entries, sorted by key, and is cut once it reaches
//!   `BLOCK_SIZE`. Entry: `klen: u32 LE | key | tag: u8`, then for a put `vlen: u32 LE | value`.
//!   Tag 1 is a tombstone: the key was deleted, and older tables must not be consulted.
//! - The index is sparse, one entry per block: `klen: u32 LE | last key | offset: u64 LE |
//!   len: u32 LE | crc32c(block): u32 LE`.
//! - The bloom filter covers every key, tombstones included (see `bloom`).
//! - Footer (28 bytes): `index offset: u64 LE | index len: u32 LE | filter len: u32 LE |
//!   crc32c(index | filter): u32 LE | MAGIC: u64 LE`.
//!
//! Every byte is under a checksum or the magic, so corruption is reported as an
//! error, never returned as data (D7).

use crate::bloom;
use fl_env::Disk;
use std::io;

pub const BLOCK_SIZE: usize = 4096;
const MAGIC: u64 = 0x6661_756c_746c_6e32; // "faultln2": v1 had no filter
const FOOTER: usize = 28;

/// `None` is a tombstone.
pub type Value = Option<Vec<u8>>;

/// Writes `entries` (strictly ascending keys) to `file` and syncs it. The file must not exist yet.
pub fn write<'a>(
    disk: &mut dyn Disk,
    file: &str,
    entries: impl IntoIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
) -> io::Result<()> {
    write_with_block_size(disk, file, entries, BLOCK_SIZE)
}

/// Like `write`, with a smaller block size so tests get many blocks from little data.
pub fn write_with_block_size<'a>(
    disk: &mut dyn Disk,
    file: &str,
    entries: impl IntoIterator<Item = (&'a [u8], Option<&'a [u8]>)>,
    block_size: usize,
) -> io::Result<()> {
    let mut out = Vec::new();
    let mut index = Vec::new();
    let mut block = Vec::new();
    let mut hashes = Vec::new();
    let mut last: Option<&[u8]> = None;
    for (key, value) in entries {
        if last.is_some_and(|l| l >= key) {
            return Err(invalid_input("SSTable keys must be strictly ascending"));
        }
        put_bytes(&mut block, key)?;
        match value {
            Some(v) => {
                block.push(0);
                put_bytes(&mut block, v)?;
            }
            None => block.push(1),
        }
        hashes.push(bloom::hash(key));
        last = Some(key);
        if block.len() >= block_size {
            finish_block(&mut out, &mut index, &mut block, key)?;
        }
    }
    if let Some(key) = last.filter(|_| !block.is_empty()) {
        finish_block(&mut out, &mut index, &mut block, key)?;
    }
    let index_offset = out.len() as u64;
    let filter = bloom::build(&hashes);
    let index_len = u32::try_from(index.len()).map_err(|_| invalid_input("index over 4 GiB"))?;
    let filter_len = u32::try_from(filter.len()).map_err(|_| invalid_input("filter over 4 GiB"))?;
    out.extend_from_slice(&index);
    out.extend_from_slice(&filter);
    let meta_crc = crc32c::crc32c(&out[index_offset as usize..]);
    out.extend_from_slice(&index_offset.to_le_bytes());
    out.extend_from_slice(&index_len.to_le_bytes());
    out.extend_from_slice(&filter_len.to_le_bytes());
    out.extend_from_slice(&meta_crc.to_le_bytes());
    out.extend_from_slice(&MAGIC.to_le_bytes());
    disk.append(file, &out)?;
    disk.sync(file)
}

fn finish_block(
    out: &mut Vec<u8>,
    index: &mut Vec<u8>,
    block: &mut Vec<u8>,
    last_key: &[u8],
) -> io::Result<()> {
    let len = u32::try_from(block.len()).map_err(|_| invalid_input("block over 4 GiB"))?;
    put_bytes(index, last_key)?;
    index.extend_from_slice(&(out.len() as u64).to_le_bytes());
    index.extend_from_slice(&len.to_le_bytes());
    index.extend_from_slice(&crc32c::crc32c(block).to_le_bytes());
    out.append(block);
    Ok(())
}

struct BlockHandle {
    last_key: Vec<u8>,
    offset: u64,
    len: usize,
    crc: u32,
}

/// Holds only the index and the filter in memory. Blocks are read when needed.
pub struct Table {
    file: String,
    size: u64,
    index: Vec<BlockHandle>,
    filter: Vec<u8>,
}

impl Table {
    /// Checks the footer and the checksum over the index and filter. Block
    /// checksums are checked on each read.
    pub fn open(disk: &dyn Disk, file: &str) -> io::Result<Table> {
        let bad = || corrupt(file);
        let size = disk.size(file)?;
        let footer_at = size.checked_sub(FOOTER as u64).ok_or_else(bad)?;
        let footer = disk.read_at(file, footer_at, FOOTER)?;
        if u64_at(&footer, 20) != MAGIC {
            return Err(bad());
        }
        let index_offset = u64_at(&footer, 0);
        let index_len = u32_at(&footer, 8) as usize;
        let filter_len = u32_at(&footer, 12) as usize;
        // The index and filter must fill the gap up to the footer. Checked
        // before reading them, so a bad length can't ask for a huge buffer.
        let meta_len = index_len.checked_add(filter_len).ok_or_else(bad)?;
        if index_offset.checked_add(meta_len as u64) != Some(footer_at) {
            return Err(bad());
        }
        let mut meta = disk.read_at(file, index_offset, meta_len)?;
        if crc32c::crc32c(&meta) != u32_at(&footer, 16) {
            return Err(bad());
        }
        let filter = meta.split_off(index_len);
        let index = decode_index(&meta, index_offset).ok_or_else(bad)?;
        Ok(Table {
            file: file.into(),
            size,
            index,
            filter,
        })
    }

    /// Bytes on disk.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// `None` if the key isn't in this table; `Some(None)` if it was deleted
    /// here. Reads one block, or nothing if the filter rules the key out.
    pub fn get(&self, disk: &dyn Disk, key: &[u8]) -> io::Result<Option<Value>> {
        if !bloom::may_contain(&self.filter, key) {
            return Ok(None);
        }
        // Blocks are sorted, so the only block that can hold `key` is the first
        // whose last key is >= it.
        let i = self.index.partition_point(|b| b.last_key.as_slice() < key);
        let Some(h) = self.index.get(i) else {
            return Ok(None);
        };
        let block = self.read_block(disk, h)?;
        let mut rest = block.as_slice();
        while !rest.is_empty() {
            let (k, v) = decode_entry(&mut rest).ok_or_else(|| corrupt(&self.file))?;
            if k == key {
                return Ok(Some(v.map(<[u8]>::to_vec)));
            }
            if k > key {
                break;
            }
        }
        Ok(None)
    }

    /// Every entry in key order, tombstones included. Checks every block's checksum.
    pub fn entries(&self, disk: &dyn Disk) -> io::Result<Vec<(Vec<u8>, Value)>> {
        let mut out = Vec::new();
        for h in &self.index {
            let block = self.read_block(disk, h)?;
            let mut rest = block.as_slice();
            while !rest.is_empty() {
                let (k, v) = decode_entry(&mut rest).ok_or_else(|| corrupt(&self.file))?;
                out.push((k.to_vec(), v.map(<[u8]>::to_vec)));
            }
        }
        Ok(out)
    }

    fn read_block(&self, disk: &dyn Disk, h: &BlockHandle) -> io::Result<Vec<u8>> {
        let block = disk.read_at(&self.file, h.offset, h.len)?;
        if crc32c::crc32c(&block) != h.crc {
            return Err(corrupt(&self.file));
        }
        Ok(block)
    }
}

/// Bounds-checks every handle against the data region that precedes the index.
fn decode_index(mut raw: &[u8], data_end: u64) -> Option<Vec<BlockHandle>> {
    let mut index = Vec::new();
    while !raw.is_empty() {
        let last_key = take_bytes(&mut raw)?.to_vec();
        let offset = u64::from_le_bytes(take(&mut raw, 8)?.try_into().ok()?);
        let len = u32::from_le_bytes(take(&mut raw, 4)?.try_into().ok()?) as usize;
        let crc = u32::from_le_bytes(take(&mut raw, 4)?.try_into().ok()?);
        offset
            .checked_add(len as u64)
            .filter(|&end| end <= data_end)?;
        index.push(BlockHandle {
            last_key,
            offset,
            len,
            crc,
        });
    }
    Some(index)
}

fn decode_entry<'a>(buf: &mut &'a [u8]) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let key = take_bytes(buf)?;
    let value = match take(buf, 1)?[0] {
        0 => Some(take_bytes(buf)?),
        1 => None,
        _ => return None,
    };
    Some((key, value))
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) -> io::Result<()> {
    let len = u32::try_from(b.len()).map_err(|_| invalid_input("key or value over 4 GiB"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(b);
    Ok(())
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = buf.split_at_checked(n)?;
    *buf = tail;
    Some(head)
}

fn take_bytes<'a>(buf: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u32::from_le_bytes(take(buf, 4)?.try_into().ok()?) as usize;
    take(buf, len)
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn corrupt(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{what}: checksum or format mismatch"),
    )
}

fn invalid_input(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}
