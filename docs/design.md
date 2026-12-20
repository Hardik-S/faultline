# faultline: design

How the pieces fit together and why each one is shaped the way it is.
The decisions themselves (D1–D10) are in [DECISIONS.md](../DECISIONS.md);
this document points back at them, and at the code that implements them.

## 1. One core, two drivers

Raft (`fl-raft`), the state machine (`fl-kv`) and the storage engine
(`fl-storage`) are **synchronous state machines**. Nothing in them blocks,
spawns, sleeps or reads a clock. A *driver* calls into them:

- `Node::tick(env)` once the node's `deadline()` has passed;
- `Node::step(env, from, bytes)` for each message that arrives;
- `Node::propose`, `propose_batch` and `read_index` for client requests;
- `Replica::apply(&node)` to apply what has committed.

Two drivers exist, and they share every line of that core (D2):

| | `fl-sim` | `fl-server` |
|---|---|---|
| Time | simulated, per node clock with drift | `Instant` |
| Network | one event queue, faults drawn from the seed | loopback TCP |
| Disk | `SimDisk`, in memory, with crash and rot | `FileDisk`, real files and fsync |
| Randomness | one seeded ChaCha8 stream | ChaCha8 seeded from the wall clock |

That is the FoundationDB/TigerBeetle approach. The code that runs in the
benchmark is the code the simulator broke 2,000 different ways per CI run,
not a model of it.

### The `Env` boundary (D3)

Everything nondeterministic a node can touch goes through one trait
(`crates/fl-env/src/lib.rs`): `now()`, `rng()`, `disk()` and `send()`.
There is no `recv`: messages arrive because the driver calls `step`. CI
greps for `std::time`, `std::net`, `thread_rng` and `rand::rng(` outside
`fl-server` and fails the build if it finds them.

With every input owned by the simulator, a seed fixes the whole run: which
messages drop, every delay, every crash point, which bit rots, each
node's clock rate. `same_seed_same_trace` runs a seed twice and compares
hashes of the event traces, and a failing seed printed by CI replays
exactly on a laptop. Collections that are iterated use `BTreeMap`, never
`HashMap`, so iteration order can't depend on the process.

### The `Disk` contract

`Disk` (`append`, `sync`, `read`, `truncate`) is deliberately weaker than
a POSIX filesystem: **there is no rename and no delete.** Appended bytes
are volatile until `sync`. On a crash, `SimDisk` keeps the synced bytes
plus a random prefix of the unsynced ones, and half the time flips a bit
in that kept tail (a torn write). Every crash-safety argument below is
made against that contract. That is why log compaction and snapshot
switching use a commit-point record instead of the usual write-then-rename.

## 2. Storage engine (D4)

### WAL framing, and telling rot from a torn tail

Every log in the system (the KV WAL, the MANIFEST, the Raft log, the Raft
term/vote file and the snapshot file) uses one framing
(`crates/fl-storage/src/wal.rs`):

```
len: u32 LE | crc32c(len ++ payload): u32 LE | payload
```

The CRC covers the length, so a flipped length bit can't frame garbage as
a record. Replay stops at the **first** bad frame and never skips over it
to a valid-looking record further on (D4).

A bad frame on its own doesn't say whether it is a **torn tail** (never
acknowledged, safe to truncate) or **bit rot** in data that was synced and
acknowledged (truncating would silently lose committed writes). The
simulator showed this matters: with rot at rest turned on, 133 of 2,000
seeds lost committed Raft entries or elected two leaders in one term
([BUGS.md](../BUGS.md) #2). The fix is a **sync marker**: after each sync,
the WAL appends and syncs a small frame (`len = u32::MAX`) holding the
file length that sync made durable. On open, a bad frame with a valid
marker after it claiming more bytes than the bad frame's offset is rot,
and `open` fails with `InvalidData`. Otherwise it is a torn tail and is
truncated. A marker is written only after its sync returned, so it never
claims bytes that weren't durable. This costs a second fsync per sync,
which shows up in the benchmarks ([bench.md](bench.md)).

### Memtable, SSTables, bloom filters

Writes go to the WAL, then into a `BTreeMap` memtable, where `None` is a
tombstone. At 4 MiB the memtable is flushed to an SSTable
(`sstable.rs`): 4 KiB data blocks, then a sparse index with one entry per
block (its last key, offset, length and CRC32C), then a bloom filter at
10 bits per key with 7 hashes (under 1% false positives; tombstones are
in it too). The footer checksums the index and filter and ends in a magic
number. Tables are immutable. A flipped bit anywhere in a
table is reported as an error, never read back as data.

### MANIFEST: what is live

The MANIFEST (`manifest.rs`) is an append-only log of edits, each
`log | added | removed...`. A table becomes visible only once the record
naming it is synced. Until then, a crash leaves the file as an orphan
that no reader opens. Table numbers are never reused, so a stale file
can't be mistaken for a live one.

The order in `flush` is the crash-safety argument:

1. Write and sync the new table.
2. Append and sync the MANIFEST record that adds it and moves `log` to a
   new WAL.
3. Only then empty the old WAL (no delete, so truncate it).

A crash before step 2 leaves the old WAL live, still holding everything
that was in the memtable.

### Compaction

Size-tiered (D4): once 4 adjacent tables are within 2x of each other in
size, they merge into one. The merged table is synced first. Then one
MANIFEST record adds it *and* removes its inputs, so after a crash either
the inputs or the merged table are live, never both and never neither.
Tombstones are dropped only when the merge starts at the oldest table;
otherwise an older table might still hold the key, and dropping the
tombstone would bring a deleted value back.

### How storage is tested

`run_storage` writes random batches and crashes the engine between writes
*and in the middle of them*: `SimDisk::die_after` makes the k-th disk
call of a write, a flush or a compaction fail, as if power went out
mid-call. After each recovery, the contents must equal the first `k`
batches, for some `k` at least the number acknowledged as synced: nothing
acknowledged is lost, no batch is half applied, nothing is reordered.
2,000 seeds × 500 steps pass in CI. With `--lying-fsync`, every seed in
0..20 fails, which shows the check isn't vacuous.

*Part 2 covers Raft, reads, snapshots, client sessions, the fault model
and the checker.*
