//! Write-ahead log. Each record is framed as `len: u32 LE | crc32c(len ++ payload): u32 LE | payload`.

use fl_env::Disk;
use std::io;

const HEADER: usize = 8;

pub struct Wal {
    file: String,
}

impl Wal {
    /// Opens the log and returns every intact record in order.
    ///
    /// Replay stops at the first short or corrupt record and truncates the file
    /// there (D4), so a torn write is never skipped over to reach a valid-looking
    /// record after it.
    // ponytail: a corrupt record in the *synced* region looks the same as a torn
    // tail and is truncated too; detecting that needs a synced-length marker (D7).
    pub fn open(disk: &mut dyn Disk, file: &str) -> io::Result<(Wal, Vec<Vec<u8>>)> {
        let buf = disk.read(file)?;
        let mut records = Vec::new();
        let mut pos = 0;
        while let Some(payload) = decode(&buf[pos..]) {
            pos += HEADER + payload.len();
            records.push(payload.to_vec());
        }
        if pos < buf.len() {
            disk.truncate(file, pos as u64)?;
            disk.sync(file)?;
        }
        Ok((Wal { file: file.into() }, records))
    }

    /// Buffers one record. It isn't durable until `sync`.
    pub fn append(&self, disk: &mut dyn Disk, payload: &[u8]) -> io::Result<()> {
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL record over 4 GiB"))?;
        let mut frame = Vec::with_capacity(HEADER + payload.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&checksum(len, payload).to_le_bytes());
        frame.extend_from_slice(payload);
        disk.append(&self.file, &frame)
    }

    pub fn sync(&self, disk: &mut dyn Disk) -> io::Result<()> {
        disk.sync(&self.file)
    }
}

/// Covers the length too, so a flipped length bit can't frame garbage as a record.
fn checksum(len: u32, payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), payload)
}

fn decode(buf: &[u8]) -> Option<&[u8]> {
    let len = u32::from_le_bytes(buf.get(0..4)?.try_into().ok()?);
    let crc = u32::from_le_bytes(buf.get(4..HEADER)?.try_into().ok()?);
    let payload = buf.get(HEADER..HEADER.checked_add(len as usize)?)?;
    (checksum(len, payload) == crc).then_some(payload)
}
