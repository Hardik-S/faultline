//! The determinism boundary (DECISIONS.md D3). Time, randomness, the network and
//! the disk are reached only through these traits, so the simulator can own all of
//! them and a seed reproduces a run exactly.

use std::io;

pub use rand_core::RngCore;

pub type NodeId = u32;

/// Nanoseconds since the run started. Simulated time in fl-sim, monotonic time in fl-server.
pub type Nanos = u64;

/// One node's disk. Appends are volatile until `sync`; a crash may keep any
/// prefix of the unsynced bytes, possibly with the last of them torn.
pub trait Disk {
    fn append(&mut self, file: &str, data: &[u8]) -> io::Result<()>;
    /// Makes every byte appended so far durable, and the file with them if
    /// it is new.
    fn sync(&mut self, file: &str) -> io::Result<()>;
    /// The whole file, unsynced bytes included. A missing file reads as empty.
    fn read(&self, file: &str) -> io::Result<Vec<u8>>;
    /// The file's length in bytes, unsynced ones included; 0 if it is missing.
    fn size(&self, file: &str) -> io::Result<u64>;
    /// Exactly `len` bytes starting at `offset`. If the file ends before
    /// that, the error is `UnexpectedEof`.
    fn read_at(&self, file: &str, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    fn truncate(&mut self, file: &str, len: u64) -> io::Result<()>;
}

/// Everything a node may observe or do that isn't pure computation.
/// Messages arrive by the driver calling into the node, so there is no `recv`.
pub trait Env {
    /// This node's clock. It never runs backwards, but it can jump ahead,
    /// and nodes don't agree on it.
    fn now(&self) -> Nanos;
    fn rng(&mut self) -> &mut dyn RngCore;
    fn disk(&mut self) -> &mut dyn Disk;
    fn send(&mut self, to: NodeId, msg: Vec<u8>);
}
