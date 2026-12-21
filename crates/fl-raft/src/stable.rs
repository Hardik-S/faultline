//! The two fields Raft must never forget (Figure 2's persistent state, minus
//! the log, which gets its own file): `current_term` and `voted_for`.
//!
//! If a node voted, crashed before the vote was durable, and came back, it
//! could vote again in the same term for someone else, and two candidates
//! could each win a majority. So every change is synced before `set` returns,
//! and callers send nothing that depends on it until then.
//!
//! Stored as an append-only log in WAL framing; the last intact record is the
//! state. Overwriting in place isn't crash-safe with this `Disk`: a crash
//! between the truncate and the append would forget both fields. Past
//! `LIMIT` the log switches to its other file (`latest`), so it stays small.
//! Record: `term: u64 LE | has_vote: u8 | voted_for: u32 LE`.

use crate::latest::Latest;
use fl_env::{Disk, NodeId};
use std::io;

pub const FILE: &str = "raft-state";
pub const FILES: [&str; 2] = [FILE, "raft-state.1"];
/// About 110 records of 37 bytes (record, frame and sync marker) per file.
pub const LIMIT: u64 = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: u64,
    pub voted_for: Option<NodeId>,
}

impl HardState {
    /// Raft never lets the term go back, and never changes a vote within a term.
    fn may_become(self, next: HardState) -> bool {
        next.term > self.term
            || (next.term == self.term
                && (self.voted_for.is_none() || self.voted_for == next.voted_for))
    }
}

pub struct Stable {
    log: Latest,
    state: HardState,
}

impl Stable {
    pub fn open(disk: &mut dyn Disk) -> io::Result<Stable> {
        let (log, records) = Latest::open(disk, FILES, LIMIT)?;
        let mut state = HardState::default();
        for r in records {
            let next = decode(&r)
                .filter(|&next| state.may_become(next))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "raft-state record passed its checksum but isn't a valid next state",
                    )
                })?;
            state = next;
        }
        Ok(Stable { log, state })
    }

    pub fn state(&self) -> HardState {
        self.state
    }

    /// Makes `next` durable, then current. Refuses a step back in term or a
    /// second vote in one term: either is a bug in the caller.
    pub fn set(&mut self, disk: &mut dyn Disk, next: HardState) -> io::Result<()> {
        if next == self.state {
            return Ok(());
        }
        if !self.state.may_become(next) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("raft state may not go from {:?} to {next:?}", self.state),
            ));
        }
        let mut record = next.term.to_le_bytes().to_vec();
        record.push(u8::from(next.voted_for.is_some()));
        record.extend_from_slice(&next.voted_for.unwrap_or(0).to_le_bytes());
        self.log.put(disk, &record)?;
        self.state = next;
        Ok(())
    }
}

fn decode(r: &[u8]) -> Option<HardState> {
    let r: &[u8; 13] = r.try_into().ok()?;
    let term = u64::from_le_bytes(r[0..8].try_into().ok()?);
    let id = u32::from_le_bytes(r[9..13].try_into().ok()?);
    let voted_for = match r[8] {
        0 => None,
        1 => Some(id),
        _ => return None,
    };
    Some(HardState { term, voted_for })
}
