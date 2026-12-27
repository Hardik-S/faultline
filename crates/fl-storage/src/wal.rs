//! Write-ahead log. Each record is framed as `len: u32 LE | crc32c(len ++ payload): u32 LE | payload`.
//!
//! After every sync the log appends a *marker*, a frame with `len = u32::MAX`
//! and an 8-byte payload: the file length that sync made durable. The marker
//! is synced too before `sync` returns, so every durable byte has a durable
//! marker after it claiming it. That is how replay tells bit rot in synced
//! data (an error) from a torn tail (truncated): see `open`.

use fl_env::Disk;
use std::io;

const HEADER: usize = 8;
const MARKER: u32 = u32::MAX;
const MARKER_FRAME: usize = HEADER + 8;

pub struct Wal {
    file: String,
    /// Bytes in the file, synced or not.
    len: u64,
}

enum Frame<'a> {
    Record(&'a [u8]),
    /// A sync marker: the file length that was durable when it was written.
    Synced(u64),
}

impl Wal {
    /// Opens the log and returns every intact record in order.
    ///
    /// Replay stops at the first short or corrupt frame (D4), so a torn write
    /// is never skipped over to reach a valid-looking record after it. What
    /// happens next depends on whether that frame was synced:
    /// - A valid marker further on that claims more than the frame's offset
    ///   means the bytes there were durable and have since changed: bit rot
    ///   (D7). `open` fails with `InvalidData` and leaves the file alone.
    ///   Truncating would silently drop records that were acknowledged.
    /// - Otherwise it is a torn tail, never acknowledged, and the file is
    ///   truncated there.
    ///
    /// A marker is written only after its sync returned, so it never claims
    /// bytes that weren't durable, and a torn tail has no marker after it
    /// that covers it.
    ///
    /// Everything returned is durable. If the last process was killed, not
    /// cut off by power loss, the file can end in records it never synced:
    /// the OS had them, and they read back fine. A caller that trusted them
    /// could ack an entry, or stand by a vote, that a power loss then takes.
    /// So `open` syncs them. An empty file is synced as well, or a truncate
    /// that emptied it could still be undone.
    ///
    /// Syncing alone isn't enough if the last process stopped because a sync
    /// failed. The OS may have given up on those bytes and marked them clean:
    /// they read back fine, and the next sync skips them and reports success.
    /// So `open` first cuts off everything after the last marker's claim and
    /// writes it again. That needs a promise from the user of a `Wal`: once
    /// `append` or `sync` fails, drop it. A marker written after a failed
    /// sync would claim bytes that were lost.
    ///
    /// ponytail: that rewrites the last marker on every open, and if power
    /// goes out before it is back, rot in the last synced batch would pass
    /// for a torn tail until the next sync. Closing that takes a second copy
    /// of the tail.
    pub fn open(disk: &mut dyn Disk, file: &str) -> io::Result<(Wal, Vec<Vec<u8>>)> {
        let buf = disk.read(file)?;
        let mut records = Vec::new();
        let mut pos = 0;
        let mut marked = true;
        // What the last marker vouches for.
        let mut synced = 0;
        while let Some((frame, size)) = decode(&buf[pos..]) {
            pos += size;
            marked = matches!(frame, Frame::Synced(_));
            match frame {
                Frame::Record(payload) => records.push(payload.to_vec()),
                Frame::Synced(len) => synced = (len as usize).min(pos),
            }
        }
        if pos < buf.len() {
            // A random bit flip matches a CRC32C by chance about once in
            // 2^32 tries, so a marker found by scanning every offset is real.
            let claimed = (pos + 1..buf.len())
                .filter_map(|q| match decode(&buf[q..]) {
                    Some((Frame::Synced(len), _)) => Some(len),
                    _ => None,
                })
                .max();
            if let Some(claimed) = claimed.filter(|&c| c > pos as u64) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{file}: corrupt frame at byte {pos}, inside the {claimed} synced bytes"
                    ),
                ));
            }
        }
        if synced < buf.len() {
            disk.truncate(file, synced as u64)?;
            disk.append(file, &buf[synced..pos])?;
        }
        let mut wal = Wal {
            file: file.into(),
            len: pos as u64,
        };
        if marked {
            disk.sync(file)?;
        } else {
            wal.sync(disk)?;
        }
        Ok((wal, records))
    }

    /// Bytes in the file, synced or not, sync markers included.
    pub fn size(&self) -> u64 {
        self.len
    }

    /// Buffers one record. It isn't durable until `sync`.
    pub fn append(&mut self, disk: &mut dyn Disk, payload: &[u8]) -> io::Result<()> {
        let len = u32::try_from(payload.len())
            .ok()
            .filter(|&l| l != MARKER)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "WAL record over 4 GiB"))?;
        self.write(disk, len, payload)
    }

    /// Makes every record appended so far durable, then records that with a
    /// marker, itself synced. Why that takes two fsyncs: D12.
    pub fn sync(&mut self, disk: &mut dyn Disk) -> io::Result<()> {
        disk.sync(&self.file)?;
        let synced = self.len.to_le_bytes();
        self.write(disk, MARKER, &synced)?;
        disk.sync(&self.file)
    }

    fn write(&mut self, disk: &mut dyn Disk, len: u32, payload: &[u8]) -> io::Result<()> {
        let mut frame = Vec::with_capacity(HEADER + payload.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&checksum(len, payload).to_le_bytes());
        frame.extend_from_slice(payload);
        disk.append(&self.file, &frame)?;
        self.len += frame.len() as u64;
        Ok(())
    }
}

/// Covers the length too, so a flipped length bit can't frame garbage as a record.
fn checksum(len: u32, payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), payload)
}

/// The frame at the start of `buf` and its size, if it is whole and intact.
fn decode(buf: &[u8]) -> Option<(Frame<'_>, usize)> {
    let len = u32::from_le_bytes(buf.get(0..4)?.try_into().ok()?);
    let crc = u32::from_le_bytes(buf.get(4..HEADER)?.try_into().ok()?);
    if len == MARKER {
        let payload = buf.get(HEADER..MARKER_FRAME)?;
        let synced = u64::from_le_bytes(payload.try_into().ok()?);
        return (checksum(len, payload) == crc).then_some((Frame::Synced(synced), MARKER_FRAME));
    }
    let size = HEADER.checked_add(len as usize)?;
    let payload = buf.get(HEADER..size)?;
    (checksum(len, payload) == crc).then_some((Frame::Record(payload), size))
}
