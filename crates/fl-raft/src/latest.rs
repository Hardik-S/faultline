//! A value kept as "the last intact record of an append-only file", which
//! is how `stable` and `snapshot` store theirs, without the file growing
//! forever.
//!
//! Appending is the only crash-safe write this `Disk` offers (no rename,
//! and an overwrite in place can be torn). So the value lives in one of two
//! WAL-framed files, and once the live one passes a size limit, the next
//! write first switches files:
//!
//! 1. empty the other file (left over from the last switch) and sync;
//! 2. copy the current value there, as its only record, and sync;
//! 3. empty the live file and sync. The other file is now the live one.
//!
//! and then appends the new record to it as usual. The copy is what makes
//! a crash anywhere in the switch harmless: between 2 and 3 both files hold
//! records and both end with the current value. So on open, two non-empty
//! files must end with the same record (anything else is corruption), and
//! either holds the value. The longer one is emptied, which finishes the
//! switch. Writing the new record straight into the fresh file would leave
//! two files ending in different values, and nothing on disk to say which
//! one is newer.

use fl_env::Disk;
use fl_storage::wal::Wal;
use std::io;

pub struct Latest {
    files: [&'static str; 2],
    /// Which of `files` is live.
    live: usize,
    wal: Wal,
    /// The value: the live file's last record. `None` while it has none.
    last: Option<Vec<u8>>,
    /// Switch files before a write once the live one is at least this big.
    /// 0: switch before every write, so the files hold at most the value
    /// before the latest and the latest.
    limit: u64,
}

impl Latest {
    /// Opens whichever file is live and returns its records in order: the
    /// last is the value. A switch a crash interrupted is finished first.
    pub fn open(
        disk: &mut dyn Disk,
        files: [&'static str; 2],
        limit: u64,
    ) -> io::Result<(Latest, Vec<Vec<u8>>)> {
        let (a, ra) = Wal::open(disk, files[0])?;
        let (b, rb) = Wal::open(disk, files[1])?;
        let (live, wal, records) = match (ra.last(), rb.last()) {
            (Some(x), Some(y)) if x != y => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "{} and {} disagree on the latest record",
                        files[0], files[1]
                    ),
                ));
            }
            (Some(_), Some(_)) => {
                // An interrupted switch: keep the shorter file, the fresh
                // copy, and empty the other one.
                let (keep, drop) = if b.size() <= a.size() { (1, 0) } else { (0, 1) };
                disk.truncate(files[drop], 0)?;
                disk.sync(files[drop])?;
                if keep == 1 { (1, b, rb) } else { (0, a, ra) }
            }
            (None, Some(_)) => (1, b, rb),
            _ => (0, a, ra),
        };
        Ok((
            Latest {
                files,
                live,
                wal,
                last: records.last().cloned(),
                limit,
            },
            records,
        ))
    }

    /// Makes `record` the value, durably, before it returns.
    pub fn put(&mut self, disk: &mut dyn Disk, record: &[u8]) -> io::Result<()> {
        if self.wal.size() >= self.limit
            && let Some(last) = &self.last
        {
            let next = 1 - self.live;
            let (old, new) = (self.files[self.live], self.files[next]);
            disk.truncate(new, 0)?;
            disk.sync(new)?;
            let (mut wal, _) = Wal::open(disk, new)?;
            wal.append(disk, last)?;
            wal.sync(disk)?;
            disk.truncate(old, 0)?;
            disk.sync(old)?;
            self.live = next;
            self.wal = wal;
        }
        self.wal.append(disk, record)?;
        self.wal.sync(disk)?;
        self.last = Some(record.to_vec());
        Ok(())
    }

    /// Bytes in the live file.
    pub fn size(&self) -> u64 {
        self.wal.size()
    }
}
