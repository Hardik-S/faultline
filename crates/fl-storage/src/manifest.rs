//! MANIFEST (D4): which SSTables are live.
//!
//! An append-only log framed by the WAL code, so a torn last record is
//! truncated on open, exactly like a torn WAL tail. Each record is one table
//! number, `u64 LE`, strictly greater than the one before. A table becomes
//! visible only once its record has been synced: until then a crash leaves the
//! table file as an orphan that no reader ever opens.
//!
//! Table `N` and the WAL `wal-N` share one number. Recording table `N` also
//! says that everything in `wal-(N-1)` and older now lives in tables, and that
//! writes from here on go to `wal-N`.

// ponytail: records only ever add a table. Compaction will need a record that
// also removes tables; change the format then (no data written by v0 exists).

use crate::wal::Wal;
use fl_env::Disk;
use std::io;

pub const FILE: &str = "MANIFEST";

pub struct Manifest {
    log: Wal,
    tables: Vec<u64>,
}

impl Manifest {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Manifest> {
        let (log, records) = Wal::open(disk, FILE)?;
        let mut tables: Vec<u64> = Vec::with_capacity(records.len());
        for r in records {
            let n = <[u8; 8]>::try_from(r.as_slice())
                .map(u64::from_le_bytes)
                .ok()
                .filter(|&n| tables.last().is_none_or(|&last| n > last))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "MANIFEST record passed its checksum but isn't a newer table number",
                    )
                })?;
            tables.push(n);
        }
        Ok(Manifest { log, tables })
    }

    /// Live tables, oldest first.
    pub fn tables(&self) -> &[u64] {
        &self.tables
    }

    /// The number of the WAL that holds writes not yet in any table.
    pub fn log_number(&self) -> u64 {
        self.tables.last().copied().unwrap_or(0)
    }

    /// Records table `n` and syncs. This is the commit point of a flush.
    pub fn add(&mut self, disk: &mut dyn Disk, n: u64) -> io::Result<()> {
        if n <= self.log_number() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "table numbers must increase",
            ));
        }
        self.log.append(disk, &n.to_le_bytes())?;
        self.log.sync(disk)?;
        self.tables.push(n);
        Ok(())
    }
}
