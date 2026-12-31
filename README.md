# faultline

A Raft-replicated key-value store, and the LSM storage engine it is meant to sit on. A deterministic simulator breaks it on purpose with partitions, crashes, clock skew and disk faults, and a linearizability checker verifies every history.

> 2,000 seeds × 20 simulated seconds (about 170 linearizability-checked client ops each) pass at 3 and 5 nodes under drops, duplicates, reordering, partitions, power loss, process kills, failed disk calls, bit rot, clock drift and jumps, GC pauses and lossy client links, and every request still pending when the faults stop is answered within 5 s. Each of the 5 bugs the simulator found is in [BUGS.md](BUGS.md) with its replay seed. A 3-node localhost cluster on a laptop, with 32 clients, does 3,793 ops/s at 50/50 reads/writes (p99 15 ms) and 5,836 ops/s at 95/5 (p99 12 ms): see [docs/bench.md](docs/bench.md).

**What isn't joined yet:** the replicated store keeps its data in memory, durable through the Raft log (which uses the storage engine's WAL) and snapshots. The LSM engine is complete and crash-tested on its own, but the store doesn't run on it ([#38](https://github.com/Hardik-S/faultline/issues/38)).

**Status:** storage engine, Raft (with PreVote, CheckQuorum, ReadIndex and snapshots), the KV state machine and the linearizability checker are in. The decisions are in [DECISIONS.md](DECISIONS.md), and how it all fits together is in [docs/design.md](docs/design.md). Each bug the simulator finds is logged in [BUGS.md](BUGS.md) with the seed that reproduces it.

| Crate | State |
|---|---|
| `fl-env` | `Env` and `Disk` traits: the only way to reach time, randomness, network and disk |
| `fl-storage` | WAL (CRC32C framing, atomic batches, torn-tail truncation, and sync markers that tell bit rot in synced data from a torn tail, so rot is an error instead of silent loss), memtable flushed to SSTables (checksummed blocks, sparse index, bloom filter; any flipped bit is reported, never read back as data), a MANIFEST that makes a table live only once its record is synced, and size-tiered compaction whose "add the merged table, drop the inputs" commits as one MANIFEST record |
| `fl-raft` | Leader election and log replication (Figure 2): term and vote synced to their own file, the log in its own WAL-framed file, AppendEntries with the consistency check, per-follower next/match, commit only through an entry of the leader's own term (§5.4.2), and votes only for up-to-date logs. PreVote (a cut-off node can't bump everyone's term), CheckQuorum (a leader without a majority steps down) and a leader lease on votes. ReadIndex reads: a leader serves a read only after a majority acks a heartbeat sent after it arrived, so a deposed leader can't serve a stale value. A follower can serve one too, at an index the leader confirms for it. A test shows why there are no lease reads: with the leader's clock slow, its lease outlives the followers' and a new leader commits inside it. Snapshots (§7): a durable latest snapshot (at most two on disk, through a two-file switch that term and vote share), log compaction that switches between two files crash-safely (`Disk` has no rename), restart from the snapshot, and InstallSnapshot for followers that need compacted entries |
| `fl-kv` | The state machine: get, put, delete and cas, each tagged `(client, seq)`. A session table answers a retry with its first reply instead of applying it twice (D6). A `Replica` applies each node's committed entries in order, and loads the node's snapshot first when it is ahead (after a restart or an InstallSnapshot). Snapshots carry the session table |
| `fl-check` | Linearizability checker: Wing & Gong's search with Lowe's memoisation, run per key (P-compositionality). Pending operations may take effect or not. A failure names the key and lists its operations |
| `fl-server` | Real TCP mode, the second driver (D2): one thread owns the node and decides, reader and writer threads only move frames, and a slow or dead peer costs dropped messages, never a stalled loop. A file-backed `Disk`, a client protocol (writes answered once applied, gets at any node through ReadIndex, `NOT_LEADER` naming the leader) and a blocking client that retries under the same `(client, seq)` |
| `fl-sim` | Seeded simulator: a crashing disk, including power loss at any single disk call mid-write, mid-flush or mid-compaction (recovery must never lose an acknowledged write), bit rot at rest in synced data, a network whose messages go on one event queue with drop, delay, duplicate and one-way partition faults, and a Raft campaign that crashes, restarts and partitions nodes rots one bit of a crashed node's synced data (which it must refuse to open), runs every node on its own clock (0.8x to 1.25x real speed, with jumps ahead) and pauses nodes for up to 500 ms like a GC (messages that arrive meanwhile are queued for the resume), while three clients run KV operations with timeouts and retries over links that lose requests and lose or delay answers (gets through ReadIndex, writes through the log). Every node snapshots every 5 to 40 applied entries, so lagging nodes catch up through InstallSnapshot. It fails any seed that breaks election safety, state machine safety or leader completeness, commits nothing, or whose client history is not linearizable. After 20 s the faults stop, and it fails any seed with a request still unanswered 5 s later (liveness, D8) |

Benchmarks are in [docs/bench.md](docs/bench.md).

## Run it

```
cargo test
cargo run --release -p fl-sim -- --seeds 0..2000
cargo run --release -p fl-sim -- --seeds 0..20 --lying-fsync   # a disk that lies about fsync: every seed should fail
cargo run --release -p fl-sim -- --raft 5 --seeds 0..2000       # Raft safety on a 5-node cluster
cargo run --release -p fl-sim -- --raft 3 --seeds 0..200 --lying-fsync   # forgotten votes and log entries: nearly every seed fails
cargo run --release -p fl-sim -- --raft 3 --seeds 0..300 --retry-new-seq # retries the session table can't see: most seeds fail linearizability
cargo run --release -p fl-sim -- --raft 3 --seeds 0..300 --stale-reads   # any node answers gets from its own state: about half the seeds fail
cargo run --release -p fl-sim -- --raft 3 --seeds 0..300 --torn-reads    # a read of many keys at two moments: 105 seeds fail
cargo run --release -p fl-sim -- --raft 3 --seeds 0..300 --unapplied-reads # followers don't wait for their replica: 5 seeds fail
cargo run --release -p fl-sim -- --raft 5 --seeds 0..2000 --snapshot-without-sessions # snapshots forget the session table: most seeds fail linearizability
cargo run --release -p fl-sim -- --raft 3 --seeds 0..300 --no-client-timeout # clients never give up on a node: nearly every seed fails liveness
```

A 3-node cluster on localhost:

```
cargo build --release -p fl-server
P=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
./target/release/fl-server --id 0 --peers $P --dir data/0 &
./target/release/fl-server --id 1 --peers $P --dir data/1 &
./target/release/fl-server --id 2 --peers $P --dir data/2 &
```

See which node leads and how far each one is:

```
./target/release/fl-server --status $P
```

Before stopping a node on purpose, have it hand leadership over, so writes don't wait for an election:

```
./target/release/fl-server --hand-over 127.0.0.1:7001
```

To restart all of them, for an upgrade say, do it one at a time: hand over, stop, start, and go on to the next once `--status` shows that the node's `applied` has reached the leader's `commit`. Then no write fails (`crates/fl-server/tests/rolling_restart.rs`).

A failing seed prints as `seed 18 step 26: ...`, and rerunning that seed replays the same run exactly. In the Raft campaign the first three failing seeds are also shrunk to the fewest faults that still fail, and printed with those faults and the flag that replays them (`--max-faults K`).
