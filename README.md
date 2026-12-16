# faultline

A Raft-replicated key-value store on its own LSM storage engine. A deterministic simulator breaks it on purpose with partitions, crashes, clock skew and disk faults, and a linearizability checker verifies every history.

**Status:** storage engine started. The design is in [DECISIONS.md](DECISIONS.md). Each bug the simulator finds will be logged in `BUGS.md` with the seed that reproduces it.

| Crate | State |
|---|---|
| `fl-env` | `Env` and `Disk` traits: the only way to reach time, randomness, network and disk |
| `fl-storage` | WAL (CRC32C framing, atomic batches, torn-tail truncation), memtable flushed to SSTables (checksummed blocks, sparse index, bloom filter; any flipped bit is reported, never read back as data), a MANIFEST that makes a table live only once its record is synced, and size-tiered compaction whose "add the merged table, drop the inputs" commits as one MANIFEST record |
| `fl-sim` | Seeded simulator: a crashing disk, including power loss at any single disk call mid-write, mid-flush or mid-compaction (recovery must never lose an acknowledged write) and a network whose messages go on one event queue with drop, delay and duplicate faults |

Raft, the linearizability checker and the TCP server come next.

## Run it

```
cargo test
cargo run --release -p fl-sim -- --seeds 0..2000
cargo run --release -p fl-sim -- --seeds 0..20 --lying-fsync   # a disk that lies about fsync: every seed should fail
```

A failing seed prints as `seed 18 step 26: ...`, and rerunning that seed replays the same run exactly.
