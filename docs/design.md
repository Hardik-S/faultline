# faultline: design

How the pieces fit together and why each one is shaped the way it is.
The decisions themselves (D1–D12) are in [DECISIONS.md](../DECISIONS.md);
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

`Disk` (`append`, `sync`, `truncate`, and reads of a file or part of one) is deliberately weaker than
a POSIX filesystem: **there is no rename and no delete.** Appended bytes
are volatile until `sync`. On a crash, `SimDisk` keeps the synced bytes
plus a random prefix of the unsynced ones, and half the time flips a bit
in that kept tail (a torn write). A truncate that wasn't synced may come
undone. If only the process is killed, everything written is still there,
but what wasn't synced can go in a later power loss. A call can also
fail while the process lives: a failed append leaves part of its bytes,
and what a failed sync was writing still reads back but never reaches the
disk, not even by a later sync that succeeds. Every crash-safety argument below is
made against that contract. That is why log compaction and snapshot
switching use a commit-point record instead of the usual write-then-rename.

## 2. Storage engine (D4)

Raft keeps its log, term, vote and snapshots in this engine's WAL. The
rest of it, from the memtable down, stands alone for now: the replicated
state machine holds its data in a `BTreeMap` and is durable through the
log and snapshots, not through `Db` ([#38](https://github.com/Hardik-S/faultline/issues/38)).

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
truncated. Whatever `open` returns, it first syncs: a killed process may
have left records it never synced, and a caller would take them for
durable (BUGS.md #3). It also writes everything past the last marker's
claim again, because after a failed fsync the OS serves those bytes but
no longer means to write them (BUGS.md #5, D13). A marker is written only after its sync returned, so it never
claims bytes that weren't durable. This costs a second fsync per sync,
which shows up in the benchmarks ([bench.md](bench.md)); D12 says why
one can't do it.

### Memtable, SSTables, bloom filters

Writes go to the WAL, then into a `BTreeMap` memtable, where `None` is a
tombstone. At 4 MiB the memtable is flushed to an SSTable
(`sstable.rs`): 4 KiB data blocks, then a sparse index with one entry per
block (its last key, offset, length and CRC32C), then a bloom filter at
10 bits per key with 7 hashes (under 1% false positives; tombstones are
in it too). An open table keeps only the index and filter in memory; a
lookup reads the one block that can hold the key, or none if the filter
says it isn't there. The footer checksums the index and filter and ends in a magic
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

The merge (`merge.rs`) holds one block per input, and the writer appends
each output block as it fills, so tables can outgrow memory; the index and
a hash per key can't. A bad block ends the merge with an error, since
carrying on would write a table that lacks keys under valid checksums.
`Db::scan` is the same merge with the memtable as its newest input. It
walks live keys in order from any start and reads blocks only as it goes.

### How storage is tested

`run_storage` writes random batches and crashes the engine between writes
*and in the middle of them*: `SimDisk::die_after` makes the k-th disk
call of a write, a flush or a compaction fail, as if power went out
mid-call. `SimDisk::fail_after` makes just the k-th call fail, and the
engine is then asked for one more write: if it says that worked, it must
have. After each recovery, the contents must equal the first `k`
batches, for some `k` at least the number acknowledged as synced: nothing
acknowledged is lost, no batch is half applied, nothing is reordered.
Between crashes, one lookup and one short scan per step must agree with
the batches so far.
In a fifth of the runs one synced bit rots: from then on the engine may
refuse with an error, but an answer it gives must still be right. With
the block checksum check removed, 7 of 2,000 seeds fail (at 100687f).
2,000 seeds × 500 steps pass in CI. With `--lying-fsync`, every seed in
0..20 fails, which shows the check isn't vacuous.

## 3. Raft (D5)

`crates/fl-raft/src/node.rs` follows the paper's Figure 2, plus the
additions from Ongaro's thesis that a partition-heavy simulator needs
anyway. The term and vote live in their own append-only file
(`stable.rs`), and each change is synced before any message that depends
on it is sent. Otherwise a node could vote, crash before the vote was
durable, and vote again in the same term for someone else.

**Elections.** A follower waits a random time in `[T, 2T)` (T = 150 ms in
the simulator, 300 ms over TCP), then runs **PreVote**: it asks whether
it *would* win term + 1, without changing anyone's term. A node cut off
from the cluster never collects a majority, so it never bumps its term,
and when it reconnects it can't force a needless election. Votes go only
to candidates whose log is at least as up to date (§5.4.1), so every
leader holds every committed entry.

**Staying leader, and stepping down.** While a follower hears from a live
leader, it ignores vote requests (the thesis's leader lease on votes,
§6.2): such a request comes from a node that can't hear the leader, and
granting it would depose a working leader. **CheckQuorum** is the other
half: a leader that hasn't heard from a majority within an election
timeout steps down, so the lease never outlives a leader that is really
gone.

**Handing over** (thesis §3.10). A leader about to be stopped on purpose
shouldn't cost an election timeout. `Node::hand_over` picks the follower
that has the most of the log and, once it has all of it, sends
`TimeoutNow`. That follower campaigns at once, without PreVote, and its
vote requests are marked, so the voters' lease on the old leader doesn't
count. The log check on votes still does, so a late or duplicated
`TimeoutNow` can cost an election but never a committed entry. The Raft
campaign hands over at random, and with that check skipped for marked
requests, 14 of 1,000 seeds fail at 3 nodes. Over TCP the node holds new
writes until the handover ends. A put then takes 20 ms at worst in the
median run instead of 514 ms ([bench.md](bench.md)).

**Committing.** A leader commits the highest index a majority holds,
*only if that entry is from its own term* (§5.4.2). Entries from earlier
terms commit indirectly, through the no-op each new leader appends. The
simulator draws the AppendEntries batch size from 1 to 64 per seed,
because only small batches split a new leader's inherited entries from
its no-op, the one way an old-term entry gets acked on its own. With the
own-term check removed, that catches the Figure 8 bug on 4 of 2,000
seeds at 3 nodes and 19 of 2,000 at 5 (measured at 593abe4). A scripted
Figure 8 (c) test pins it down deterministically.

**Appending.** An entry already present with the same term is the same
entry (Log Matching), so `Log::append` skips it, and only the first
entry whose term differs cuts the log. Cutting on mere presence would
let a delayed, shorter AppendEntries erase entries a newer one had added
and the leader had already counted toward a commit.

**Overlapping the syncs** (thesis §10.2.1). The leader writes new entries,
sends them, and only then syncs, so its fsync and the followers' run side
by side. An append claims nothing about the leader's own disk, so this is
safe as long as the leader counts itself toward the majority only after
its sync. If it loses power in between, the followers hold entries it
doesn't, and they can commit them without it.

**Pipelining.** `send_append` moves the follower's `next` past what it
sends, so the next append carries only new entries. A lost append shows
up as a failed consistency check on a later append or heartbeat, and the
failure ack moves `next` back. Before this, every ack that found a
follower behind started a fresh append from a stale `next`: a message
storm that only showed up under load. Finding it is described in
[bench.md](bench.md).

**Telling followers of a commit.** The commit index travels on every
append. A follower that has the whole log is owed no append, so the leader
sends it an empty one as soon as the commit index moves. Otherwise it would
wait for the next heartbeat, and so would whoever follows the log there. A
follower with entries in flight hears of the commit from the next entries,
or once it has acked the last.

### Reads: ReadIndex, and why there are no lease reads

A get skips the log (thesis §6.4). The leader records its commit index
and starts a new *round*. Every AppendEntries carries the current round,
and every ack echoes it. The read is confirmed once a majority has acked
a round sent after the read arrived: no newer leader existed at that
moment, or that majority would have refused us. The leader serves the
read from its replica once that has applied through the recorded index.
A leader serves no reads until an entry of its own term has committed,
since until then its commit index may be behind what an earlier leader
committed. Over TCP, the gets that arrive in one turn of the node loop
share a round, since one round proves the same thing for all of them.
For the same reason one get can name many keys (D14): the leader reads
them all between two applied entries, so they are from one moment.

**Reads at a follower (D16).** A follower asks the leader for all that: it
sends a `ReadRequest`, the leader starts a round for it, and once a majority
has acked, a `ReadReply` carries the index back. The follower serves the read
once its own replica has applied that far, so the value doesn't pass through
the leader. The answer stays right however late it comes, since the round
started after the read did. What must not happen is that it passes for the
answer to another read, so the read's id is random. If the leader refuses,
changes, or hasn't answered within an election timeout, the follower drops
the read, and its client asks elsewhere. In 2,000 seeds at 3 nodes, followers
answer 17,792 reads. `--unapplied-reads` serves them without waiting for the
replica, which 5 of 300 seeds notice.

The teeth: `--stale-reads` lets any node answer gets from its own
replica, and 176 of 300 seeds then fail linearizability.

**Lease reads** skip the heartbeat round: they trust that no other leader
can exist for one election timeout after a majority last acked. D5
rejects them because that depends on bounded clock drift, and the
simulator runs every node at 0.8x to 1.25x real speed. `Node::lease_read`
exists only to show the problem. A handover breaks the lease too, on any
clock. With the leader's clock at quarter speed, a scripted test gets a
stale read, and the same test passes with clocks in step. With
`--lease-reads` the random campaign serves the leader's gets this way, and
1 of 12,000 seeds fails (1972), even with handovers and clock jumps: the
window is real but narrow. That is the honest argument for
ReadIndex: the failure is rare enough to escape random testing, and bad
enough to matter.

### Snapshots and log compaction (§7)

- **What a snapshot holds:** the KV data *and* the session table
  (`Kv::snapshot`). A node that loads a snapshot without the sessions
  refuses, as expired, writes that the other replicas apply (§4), so its
  data falls behind theirs. Once it leads, gets return old values:
  `--snapshot-without-sessions` fails on 260 of 300 seeds at 3 nodes.
- **Durability:** a snapshot is alone in one of two WAL-framed files. A
  save writes the new one to the other file in pieces, each synced, and then
  empties the old file. The last piece is marked. A crash before it is
  synced leaves the old snapshot, and one after it leaves both, of which the
  higher index is the newer.
  Term and vote have no such order (`fl_raft::latest`). They are appended
  to one file until it passes 4 KiB. Then the current value is copied to
  the other file first, so that both end with the same record during the
  switch, and a crash anywhere leaves one value. The
  snapshot is saved *before* the log is compacted behind it. A node that
  opens to find its log starting before its snapshot finishes the
  compaction, and one whose log starts after its snapshot is corrupt.
- **When:** at least `--snap-every` entries after the last snapshot, and once
  the log is as large as that snapshot (`Node::snapshot_due`). So however
  large the state, snapshots write a constant factor of what the log does.
  It also lets a transfer to a follower end. A newer snapshot starts it
  over, and by count alone one could be due before the last chunk was
  through, every time. The price is a log of up to about the state's size
  on top of the state, on disk and in memory.
- **Saving goes on in between:** writing 50 MB takes a quarter of a second
  or more, which would hold up every write, and an election timeout is 300
  ms. So the node loop writes a piece (1 MiB) per turn and handles what
  arrived in between. There is no thread for it: the simulator drives the
  same code and crashes nodes between pieces. A newer snapshot from the
  leader takes the place of a save under way. Encoding the state is still
  one step, because the state must not change under it: about 100 ms for 50
  MB. Avoiding that takes a state machine that can be read as of an index,
  which the LSM engine could offer (#38).
- **Compaction without rename:** the log alternates between two files.
  Compaction writes the surviving suffix to the other file under a
  header (base index, base term, generation), syncs it, then empties the
  old file. Emptying the old file is the commit point: if both files
  hold records on open, the compaction never finished, and the older
  generation (untouched, still whole) wins. Power loss at each of
  compaction's 10 disk calls, for both files as the target, always
  leaves the old log or the new one.
- **InstallSnapshot:** when a follower's `next - 1` is below the leader's
  base, the leader sends its snapshot instead of entries, in chunks
  (Figure 13; 1 MiB in fl-server). Each ack names the offset the follower
  has reached, which calls for the next chunk; a heartbeat sends the
  current one again, in case it was lost. The follower writes each chunk to
  the snapshot file as a piece of a save, so the last one costs it no more
  than the others. It doesn't resume a transfer: one starts over when the
  follower restarts, the leader changes, or the leader takes a newer
  snapshot. After the last chunk the follower compacts its log, keeping any
  suffix that matches at the snapshot's index. Its `Replica` loads the new
  state on its next `apply`, the same path a restart takes. A follower
  begins no snapshot of its own meanwhile: both go to the same file, and
  each would push the other out. In CI's campaigns every node
  snapshots every 5 to 40 entries, and followers install snapshots about
  4,900 times per 2,000 seeds at 3 nodes and about 12,200 at 5, in chunks
  of 16 to 512 bytes. Without the follower's check that a chunk starts
  where the last one ended, 96 of 300 seeds fail at 5 nodes.

## 4. Clients and sessions (D6)

A client opens a session through the log before its first write, and the
index of that entry is the session's id: unique, and never used again.
Every command then carries `(client, seq)`, the session and a number. A
client has one request in flight and retries it, under the same seq, on
another node after a timeout. The session table keeps each client's last
seq and reply. A retry of an
applied request gets the saved reply, and an older seq is a late
duplicate that changes nothing. This is what makes retries safe when a
leader dies after committing but before answering. The teeth:
`--retry-new-seq` gives each retry a fresh seq, and 222 of 300 seeds then
fail linearizability.

**Expiry (D11).** A session unused for more log entries than its limit is
dropped the next time any session is opened. That bounds the table, and
since the log decides, every replica drops the same sessions at the same
entry. A command from a session the store doesn't know is refused, never
applied as if from a new client: it may be a late retry of a write that
was applied while the session existed. A client told so knows that *this*
attempt changed nothing. If it was the only attempt, fl-server's client
sends the write again in a new session. If an earlier one went
unanswered, the outcome is unknown and the caller gets an error.

In the campaign clients come and go and limits are 5 to 40 entries, so
sessions expire while retries are in flight: over 2,000 seeds at 3 nodes,
2,114 requests were given up that way. The history keeps them as pending,
free to have happened or not.

Over TCP (`fl-server`) the same protocol runs as frames: a node that
doesn't lead answers writes with `NOT_LEADER` at once, the leader answers
them when applied, and any node answers gets through ReadIndex. The blocking client drops a
connection that timed out, so a late answer can never be read as the
answer to a later request.

### Following the log

A cache in front of the store has to learn which keys changed. `Tail`
(fl-server) polls a node for the keys written after a log index, as
mcsqueal follows MySQL's commit log in *Scaling Memcache at Facebook*.
Three rules keep it honest:
- **Only committed entries are reported.** Any node can then answer, a
  follower too, since a committed entry is the same everywhere.
- **"Compacted" is a different answer from "nothing".** A tail that asks
  from before the log's start has missed changes and is told so. A cache
  must then drop everything.
- **A node that hears from no leader refuses.** Cut off from the majority,
  it would report "nothing new" for as long as the partition lasts. A
  follower notices after an election timeout, and a leader through
  CheckQuorum.

Keys can be listed although their value didn't change: a retry, or a cas
that didn't match, is in the log like any other write. The simulator
doesn't cover the TCP side of this; tests on real sockets do.

## 5. The simulator's fault model (D7)

Each Raft campaign run is 20 simulated seconds of an n-node cluster with:

- **Network:** 5% of messages dropped, 5% duplicated, and delays from 0.1
  to 100 ms (heavy-tailed), which also reorders. On 0.5% of events the
  partition changes: it heals, or one link is cut one way, or one node is
  cut off both ways, or the cluster splits in two.
- **Crashes:** a random node crashes on 1% of events and restarts up to a
  second later. Half the crashes are power losses, which keep only what it
  synced (plus torn tails). The other half kill the process, and the OS
  keeps the rest for now. Half of them strike between two calls into the node. The other half strike
  inside one, at any of the node's next 16 disk calls, and what it had
  sent by then stays sent. In half of those the call returns an error
  instead of the power going out, and the node stops.
- **Bit rot:** on a fifth of the first kind, if no disk has rotted yet
  this run,
  one bit of the victim's synced data flips. The node must refuse to
  open it, and it stays down, as an operator would take it out.
- **Clocks:** each node runs from a random offset at 0.8x to 1.25x real
  speed, so timeouts differ by up to 1.56x between nodes. On 0.5% of
  events a node pauses for up to 500 ms, like a stop-the-world GC. What
  arrives during a pause is queued and handled in one burst on resume,
  much of it stale. On another 0.5% a node's clock jumps up to 2 s ahead,
  as when a virtual machine is moved: all its timers have run out, and
  nothing is waiting. Clocks never run backwards, which `Env::now` promises.
- **Load:** three clients run gets, puts, deletes and cas on three keys,
  with a 300 ms timeout and retries elsewhere. A client stays with the node
  that last answered it. That makes about 170 ops per run at 3 nodes.
  Before one request in ten, a client leaves and a new one takes its
  place, with a session that may go only 5 to 40 log entries unused.

Client links share the network's faults. Requests cross the same `Net` as
the nodes' messages, so they are lost, late, duplicated, and queued for a
paused node. Answers, "not the leader" included, are lost at the same rate
and arrive after one of its delays. So a node may be handed a request twice,
or long after the client got its answer elsewhere and moved on, and a lost
answer to a write that committed makes the client retry it. These are the
cases D6's session table exists for. Partitions cut nodes off from each
other, not clients from nodes.

### Shrinking a failing seed (D7)

Every crash, rot, pause and partition change goes on a log as one line
(`t=812ms crash node 2, back at t=1310ms`), and a run can take a budget
of at most K faults. Once the budget is spent the decision to inject is
still drawn and only the fault is skipped, so a limited run is the full
run exactly up to the first fault it skips. `shrink` tries budgets 0, 1,
2, ... and keeps the first that still fails. Linear rather than
bisection, because failing isn't monotone in the budget: one more fault
can heal the partition that caused the failure.

`fl-sim` shrinks the first three failing seeds and prints what is left:

```
seed 1 shrunk to 1 fault(s); replay with --seeds 1..2 --max-faults 1:
  t=10ms pause node 2 for 190ms
  then: seed 1 t=25000ms: not live: client 0's Get([97]) ...
```

The shrinker keeps a prefix of the faults only. Dropping faults from the
middle too (delta debugging) could cut further, but a skipped fault
changes every later random draw, so the runs it would try are no longer
the original one.

## 6. What is checked (D8)

After every event the simulator checks the Raft paper's safety
properties (Figure 3):

- **Election safety:** at most one leader per term.
- **State machine safety:** no two nodes commit different entries at one
  index (above each node's snapshot base).
- **Leader completeness:** a new leader holds every entry committed in
  an earlier term. Only *earlier* terms count: the first bug in BUGS.md
  was the checker wrongly demanding all of them.

It also checks progress: someone is elected and something commits. At the
end, the clients' history goes to `fl-check`.

### Liveness

Safety alone passes a cluster that stops answering: an unanswered request
is pending, and the checker accepts a pending operation as one that may
never have happened. So after the 20 s fault phase the faults stop. The
network heals and stops dropping and duplicating, nothing more crashes or
pauses, and clients send nothing new. Every request still pending must be
answered within 5 s, or the run fails as "not live". 5 s covers the
slowest recovery the faults allow: a crashed node is back within 1 s, a
pause ends within 0.5 s, and then an election takes a few timeouts and a
client retries every 0.3 s. A rotted node stays down, and the majority
left must still answer. Over 2,000 seeds at 3 nodes, 5,865 requests were
in flight when the faults stopped, and all of them were answered.

### The linearizability checker

`crates/fl-check` is Wing & Gong's search with Lowe's memoisation, the
algorithm Porcupine implements. A history is linearizable if its
operations can be put in one order that keeps real-time precedence (an
operation that finished before another started comes first) and gives
every completed operation the result it actually got. A pending
operation, one that never got an answer, may take effect at any point
after its invocation, or never. Keys are independent objects, so the
history is checked one key at a time (P-compositionality). Lowe's memo of
`(linearized set, state)` pairs already explored is what makes it
practical: 14 concurrent writes on one key took over 60 s without it, and
0.8 s with it. A failure names the key and prints its operations as text,
with client, interval, op and result.

**One moment.** Checking each key alone can't show that the values of a
`GetMany` were ever there together. So the simulator replays the log that
all nodes agree on, collects every state the keys were in, and looks each
such read up in them (D15).

### Every check has teeth

A check that never fails proves nothing, so each one has a planted fault
that it must catch. Each is a flag on `fl-sim` and a test in the suite:

| Planted fault | What breaks | Caught (3 nodes) |
|---|---|---|
| `--lying-fsync` | forgotten votes and log entries | 289 / 300 seeds |
| `--stale-reads` | reads without ReadIndex | 176 / 300 |
| `--torn-reads` | a read of all keys at two moments | 105 / 300 |
| `--unapplied-reads` | a follower's reads before its replica is ready | 5 / 300 |
| `--retry-new-seq` | retries the session table can't see | 238 / 300 |
| `--snapshot-without-sessions` | snapshots that forget sessions | 260 / 300 |
| `--lease-reads` | reads at a leader another node has replaced | 1 / 12,000, so a scripted test covers it (§3) |
| `--no-client-timeout` | requests stuck on a dead or deposed node (liveness) | 300 / 300 |
| own-term commit check removed | Figure 8 | 4 / 2,000 (at 593abe4) |

**The TCP server** drives the same state machines with its own event loop,
threads and client, which the simulator never runs. So
`fl-server/tests/tcp_history.rs` runs five clients on three keys against
three nodes on localhost while the leader stops and restarts from its
files, every other time with a second node, and gives what the clients saw
to the same checker. Each client sends its gets to a node of its own,
often a follower, until that one stops. A run takes about 6 s.
Of 20 runs, all passed. With gets answered from any node's own state all
20 failed, and with retries applied again 12 did. The simulator covers far
more, and a failure here has no seed to replay. A stop also isn't a power
failure: what was written but not synced survives.

Random crashes don't find everything. A vote sent just before it is
synced only does harm if power fails in that gap, the node restarts, and
a second candidate asks in the same term: 0 of 12,000 seeds failed with
that bug planted. So `fl-sim/tests/raft_power.rs` cuts the power at every
disk call of a vote and of an append in turn, and checks that whatever
was sent is still true after the restart. It catches the bug every time.

Planted faults are not bugs, so they aren't in BUGS.md. BUGS.md lists
only what was really wrong: a checker bug (#1), and four durability bugs:
bit rot truncated as a torn tail (#2), records trusted after a restart
though they were never synced (#3) or their sync had failed (#5), and a
`Db` that kept writing after a disk call failed (#4).
