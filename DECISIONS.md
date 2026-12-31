# faultline: decisions

Numbered. A decision changes only through a new entry that names the one it replaces.

## D1. Goal
A replicated key-value store whose correctness claim is backed by evidence, not just asserted:
- **Linearizable** `get` / `put` / `delete` / `cas` across a 3- or 5-node Raft cluster.
- The store must survive partitions, crashes, clock skew and disk faults that a deterministic simulator injects.
- An independent linearizability checker verifies every simulated history.

**Out of scope:**
- Membership changes.
- Multi-key transactions.
- Range scans across the cluster.
- Being production-ready.

## D2. Language and layout
- Rust, stable toolchain.
- **One Cargo workspace with these crates:**

| Crate | Contents |
|---|---|
| `fl-env` | The `Env` trait: time, randomness, network, disk |
| `fl-storage` | Log-structured merge-tree (LSM) engine: write-ahead log (WAL), memtable, SSTables, compaction |
| `fl-raft` | Consensus |
| `fl-kv` | State machine and client protocol |
| `fl-sim` | Deterministic simulator and fault injectors |
| `fl-check` | Linearizability checker |
| `fl-server` | Real TCP mode |

- **Async is kept out of the core.** Raft and storage are synchronous state machines that a driver steps forward. The simulator and the TCP server are two separate drivers.
  - This is what makes determinism possible. It is the design FoundationDB and TigerBeetle use.

## D3. Determinism contract
- Everything nondeterministic goes through `Env`:
  - `now()`
  - `rng()`
  - `send(to, msg)`
  - `recv()`
  - disk `write` / `fsync` / `read`
- **Enforcement:** CI greps for `std::time`, `rand::thread_rng` and `std::net` outside `fl-server` and fails the build if it finds them.
- The simulator owns one seeded `ChaCha8Rng`. The same seed reproduces the exact same run, byte for byte.
- **Tested directly:** run a seed twice and assert the two event traces hash the same.

## D4. Storage engine

**Write-ahead log (WAL):**
- Each record is length-prefixed with a CRC32C checksum. Batches are appended, then `fsync`ed.
- On recovery, replay stops at the **first** bad checksum. A torn tail is truncated, never skipped over.

**Memtable:** a `BTreeMap`, flushed to an SSTable once it passes 4 MiB.

**SSTable:**
- 4 KiB data blocks, a sparse index, and a bloom filter at 10 bits per key.
- A footer with a magic number and a checksum.
- Files are immutable.

**Compaction:** size-tiered at first. Leveled compaction is a later decision if read amplification shows up in benchmarks.

**MANIFEST:** an append-only log of which files are live. A new file becomes visible only after the MANIFEST record for it has been `fsync`ed.

## D5. Raft
- Follows the Raft paper (Figure 2), with PreVote and CheckQuorum to stop disruptive elections when the network partitions.
- The Raft log is stored in its own WAL, separate from the KV LSM.
- **Snapshots:** the KV state at the applied index, sent to followers that fall behind with `InstallSnapshot`.

**Reads use ReadIndex:**
1. The leader records its commit index.
2. It confirms it is still leader with one round of heartbeats.
3. It waits until that index has been applied, then serves the read.

**No lease-based reads.** They depend on bounded clock drift, and the simulator deliberately breaks that assumption.

## D6. Client semantics
- Every client request carries a `(client_id, seq)` pair. The state machine keeps a session table so a retried write is applied only once.
- Without this, a write that is retried after a timeout can be applied twice, and the history checker will (correctly) reject the run.

## D7. Simulator faults

**Network:**
- Drop messages at probability p.
- Delay messages, with a heavy-tailed distribution.
- Duplicate messages.
- Reorder messages.
- Partition the cluster, including asymmetric partitions where A reaches B but B can't reach A.

**Node:**
- Crash and restart, losing unsynced writes.
- Pause for GC-like stalls.
- Clock skew and clock jumps.

**Disk:**
- A torn write on the last sector.
- Lying `fsync`: under a flag, data that was "synced" is lost.
- Read corruption. This one must be **detected**, never silently returned.

**Running campaigns:**
- `fl-sim --seeds 0..N --faults <profile>` prints any failing seeds along with a minimized trace.

## D8. Checking
- Every client operation is recorded as `(invoke_t, complete_t, op, result)`.
- `fl-check` runs the Wing & Gong algorithm with P-compositionality: histories are checked per key, which keeps the search tractable.
- **Liveness:** once all faults heal, every pending operation must finish within T simulated seconds.
- **Durability:** a write that was acknowledged must still be there after any number of crash and restart cycles, as long as a majority of nodes survives.

## D9. Evidence
- **`BUGS.md`** gets one entry per bug the simulator finds: the seed, the fault profile, the symptom, the root cause, and the commit that fixed it.
- **Benchmarks** (real TCP mode, 3 nodes on localhost):
  - Throughput and p50/p99 latency for a 50/50 read/write mix and a 95/5 mix.
  - The hardware is stated in the results.

## D10. Repo hygiene
- **No squash merges.** Use rebase or merge commits.
- One logical change per commit, together with its test.
- Every feature starts as an issue, and the PR links it.

## D11. Sessions are opened through the log and expire (extends D6)
- **A session's id is the log index of the entry that opened it**, not a number the client picks. Two clients can't share one, and an expired id never comes back.
- **Expiry counts log entries, not time.** Replicas apply an entry at different times and have no common clock, so a time limit would drop a session on one replica and keep it on another.
- **A command from an unknown session is refused.** Applying it as a new client's first would apply a late retry twice, which is what D6 exists to prevent.
- **The cost:** a write retried after its session expired has an unknown outcome, and the client reports that instead of guessing.

## D12. A WAL sync takes two fsyncs (extends D4)
- **The first makes the records durable, the second the marker that says so.** The marker is what tells rot in synced data, an error, from a torn tail, which is cut off (BUGS.md #2).
- **One fsync for both can't tell them apart.** If power fails during it, the disk may keep the marker and tear a record before it. That batch was never acknowledged, but it looks exactly like an acknowledged one that rotted. Refusing to open would lose a healthy node; cutting it off would lose real writes when it was rot.
- **A synced length in a header block costs the same.** It may only be written once the data is durable, so it needs its own fsync too.
- **Rejected: put each marker in the next batch.** That takes one fsync, but rot in the last batch would pass for a torn tail, and the last batch can hold the only entry that makes a commit.

## D13. A failed disk call ends the process's use of its files (extends D4, D5)
- **Nothing retries a failed fsync.** On Linux it can drop the bytes it was writing, mark them clean, and let the next fsync succeed without them (Rebello et al., *Can Applications Recover from fsync Failures?*, ATC '20). So a `Db`, a `Wal` or a Raft node that got an error is dropped and reopened.
- **Reopening writes the unvouched tail again.** What the last marker doesn't cover reads back fine from the OS's cache, but may not be on the disk and may never get there. Syncing it isn't enough, so `Wal::open` cuts it off and appends it again (BUGS.md #5).
- **The cost:** each open rewrites at least the last marker. If power fails before the new one is synced, the last batch has no marker until the next sync, so rot in it during that time would pass for a torn tail (D12). That takes two faults in one short window. Closing it needs a second copy of the tail.

## D14. One read can name many keys (extends D5)
- **It takes one ReadIndex round**, the one all gets of that loop turn share, and isn't in the log. A client that needs 24 keys waits for one round, not 24.
- **Its values are from one moment.** The replica reads them all between two applied entries, so no write shows without the writes that finished before it began.
- **This isn't the multi-key transaction D1 leaves out.** It only reads, and it needs no locks or versions, because one thread applies all writes to a single group. Split over several groups, it would need both.
- **Too much is refused, not cut short.** Over 4 MiB of values the client gets an error. Part of an answer plus a second request would be two moments.
- **The checker sees one get per key.** It checks each key on its own (D8), so it can't tell one moment from several. A test over TCP checks that directly, with two keys that one client writes in turn.

## D15. The simulator checks that a read of many keys is of one moment (replaces the last point of D14)
- **Replaying the log gives every state the keys were ever in.** All nodes agree on that log, and the simulator keeps it. The values of each read of all keys must be one of those states.
- **It adds to the linearizability check, and doesn't replace it.** An old state passes here, and the check per key finds it. Two current values that never met pass there, and this one finds them.
- **The planted fault:** `--torn-reads` takes the first key's value 100 ms before the others. It fails 105 of 300 seeds, all of them through this check alone.

## D16. A follower may serve a read (extends D5)
- **It asks the leader for the index.** The leader runs the ReadIndex round it would run for a get of its own, and answers with its commit index. The follower serves the get once its replica is there. So the value never passes through the leader.
- **A late answer is still right.** Its round began after the get arrived, so a leader that has been deposed since led at that moment, and its index covers every write finished before.
- **The read's id is random, not a counter.** A restarted node would count from the start again, and an answer to a read from before could pass for the answer to a new one. 6,000 seeds with a counter never hit this. A scripted test does.
- **The cost is one more trip,** so a lone client's gets take about twice as long at a follower. The client therefore doesn't spread gets by itself. A caller that wants that gives a second client the follower's address first.
- **The planted fault:** `--unapplied-reads` serves at once, without waiting for the replica. It fails 5 of 300 seeds.

## D17. Simulated clocks jump ahead, never back (extends D7)
- **Ahead is what a real monotonic clock does,** for example when a virtual machine is moved to another host. Back it can't go: `Env::now` promises that, and `Instant` keeps it in `fl-server`.
- **It isn't a pause.** After a pause the messages that arrived meanwhile are waiting, and the node hears from its leader first. After a jump every timer has run out with nothing waiting.
- **Lease reads still fail only 1 of 12,000 seeds.** `--lease-reads` serves a leader's gets from its lease, with jumps and handovers going on. A campaign of 2,000 seeds would most likely have passed them, so a clean campaign isn't an argument for them. The argument against is D5's, and a scripted test shows it.
