//! Merges sorted sources into one sorted stream, where a newer source's
//! entry hides the older ones for the same key.

use crate::sstable::{Cursor, Value};
use fl_env::Disk;
use std::io;

type Entry = (Vec<u8>, Value);

/// Holds one block per table, however big the tables are.
pub struct Merge<'a> {
    /// Newest first, each with its next entry. A source leaves when it ends.
    sources: Vec<(Entry, Cursor<'a>)>,
}

impl<'a> Merge<'a> {
    /// `cursors` must be newest first.
    pub fn new(
        disk: &dyn Disk,
        cursors: impl IntoIterator<Item = Cursor<'a>>,
    ) -> io::Result<Merge<'a>> {
        let mut sources = Vec::new();
        for mut c in cursors {
            if let Some(first) = c.next(disk)? {
                sources.push((first, c));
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
            let (entry, cursor) = &mut self.sources[i];
            if entry.0 != key {
                i += 1;
                continue;
            }
            match cursor.next(disk) {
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
