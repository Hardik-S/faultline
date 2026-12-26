//! Merges sorted sources into one sorted stream, where a newer source's
//! entry hides the older ones for the same key.

use crate::sstable::{Cursor, Value};
use fl_env::Disk;
use std::collections::btree_map;
use std::io;

type Entry = (Vec<u8>, Value);

/// One sorted input of a merge.
pub enum Source<'a> {
    Memtable(btree_map::Range<'a, Vec<u8>, Value>),
    Table(Cursor<'a>),
}

impl Source<'_> {
    fn next(&mut self, disk: &dyn Disk) -> io::Result<Option<Entry>> {
        match self {
            Source::Memtable(range) => Ok(range.next().map(|(k, v)| (k.clone(), v.clone()))),
            Source::Table(cursor) => cursor.next(disk),
        }
    }
}

/// Holds one block per table, however big the tables are.
pub struct Merge<'a> {
    /// Newest first, each with its next entry. A source leaves when it ends.
    sources: Vec<(Entry, Source<'a>)>,
}

impl<'a> Merge<'a> {
    /// `inputs` must be newest first.
    pub fn new(
        disk: &dyn Disk,
        inputs: impl IntoIterator<Item = Source<'a>>,
    ) -> io::Result<Merge<'a>> {
        let mut sources = Vec::new();
        for mut source in inputs {
            if let Some(first) = source.next(disk)? {
                sources.push((first, source));
            }
        }
        Ok(Merge { sources })
    }

    /// The next key in order with its newest value, tombstones included.
    /// After an error the merge is over: going on could skip entries.
    ///
    /// The disk is an argument, not a field, so that a compaction can write
    /// its output between calls.
    // ponytail: scans every source per entry. Tiering keeps tables to about a
    // dozen; use a heap if that grows.
    pub fn next(&mut self, disk: &dyn Disk) -> io::Result<Option<Entry>> {
        // `min_by` returns the first of equals, which is the newest.
        let Some((key, value)) = self
            .sources
            .iter()
            .map(|(entry, _)| entry)
            .min_by(|a, b| a.0.cmp(&b.0))
            .cloned()
        else {
            return Ok(None);
        };
        // Step every source past this key, the ones it hides included.
        let mut i = 0;
        while i < self.sources.len() {
            let (entry, source) = &mut self.sources[i];
            if entry.0 != key {
                i += 1;
                continue;
            }
            match source.next(disk) {
                Ok(Some(next)) => {
                    *entry = next;
                    i += 1;
                }
                Ok(None) => {
                    self.sources.remove(i);
                }
                Err(e) => {
                    self.sources.clear();
                    return Err(e);
                }
            }
        }
        Ok(Some((key, value)))
    }
}
