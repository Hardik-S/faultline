# Changelog

## Unreleased

- The leader sends new entries before it syncs them, so its fsync and the
  followers' overlap (#24). With one client, a put's p50 went from 3.7 ms
  to 2.4 ms.
- The Raft campaign cuts a node's power in the middle of a call into it,
  at any disk operation, and keeps what it had already sent.
- Simulated client requests cross the lossy network too, so nodes get them
  late and twice (#26).
- Clients open sessions through the log, and idle ones expire, so the
  session table no longer grows with every client that ever wrote (#28).
  This changes the format of log entries and snapshots: a node refuses a
  0.1.0 data directory.
- Snapshots cross the network in chunks of 1 MiB (#30). One over 64 MiB,
  the frame limit, could never reach a follower before.
- An AppendEntries is bounded by bytes as well as by entry count, and a
  request over 1 MiB is refused (#32). An append over the frame limit
  could never be sent, so its entry never replicated.
- The gets of one loop turn share one ReadIndex round (#33). With 32
  clients and only reads, 4,400 ops/s became 7,400.
- `NOT_LEADER` names the leader, and clients go there next. A leader that
  steps down answers the gets it was confirming instead of dropping them
  (#34).
- A node locks its data directory, and on Unix syncs the directory when it
  creates a file in it, so a new file survives power loss (#36).
- The committed log can be followed over TCP: `Tail` asks any node which
  keys changed since an index (#42). leasecache's invalidations use it.
- A node that was killed and restarted syncs the log records it reads back
  before relying on them (#44, BUGS.md #3). The campaigns now kill
  processes as well as cutting the power.
- An open SSTable keeps only its index and filter in memory, and a lookup
  reads one block (#46). The storage campaign checks lookups and rots bits.
- Compaction merges its inputs a block at a time instead of in memory, and
  `Db::scan` walks live keys in order from any start (#48).
- A `Db` takes no more writes once a disk call has failed (#50, BUGS.md
  #4). It could acknowledge a write that was already lost.
- After a failed fsync, a restarted node writes the unsynced end of its log
  again instead of trusting the OS's cache (#51, BUGS.md #5). Both campaigns
  now fail disk calls.
- A leader can hand over before it is stopped (#54), and
  `fl-server --hand-over` asks it to. The longest put while the leader
  stops went from 514 ms to 20 ms (median of 15 runs). `RequestVote` has a
  new field, so all nodes of a cluster must run the same version.
- Followers hear of a commit at once, not with the next heartbeat up to
  50 ms later (#56).
- A snapshot also waits until the log is as large as the last snapshot
  (#58). With 50 MB of state and a snapshot due every 1,000 entries, 359
  writes per second became 631. A follower that needs a snapshot can no
  longer be sent a new one forever before it has the last one whole.
- A save writes the snapshot once, not twice (#60). Saving 50 MB went from
  about 460 ms to 250 ms.
- A node goes on serving while it saves a snapshot, which it now writes 1 MiB
  at a time (#68). With 50 MB of state the longest put of a run went from 535
  ms to 155 ms. The format of the snapshot file changed.
- A follower writes a snapshot from the leader to disk chunk by chunk, not all
  of it after the last one (#70).
- `Client::get_many` reads many keys in one request and at one moment (#75).
  24 keys take one client as long as one key does.
- Any node answers gets, a follower at an index it asks the leader for (#79).
  With 32 clients that read at followers, the cluster does 11 to 18% more
  operations. A lone client's gets take almost twice as long there.
- `fl-server --status` prints a node's role, term and leader, and how far it
  is (#81).
- Clocks in the simulator jump ahead (#83), and `--lease-reads` plants the
  lease reads that D5 rejects.
- `Handle::stop` closes the node's connections, as it always said (#85). A
  client that waited for an answer used to wait until its timeout. Only
  nodes inside another process were affected: a process that ends closes
  its sockets.

## 0.1.0 (2026-12-22)

The first release: everything DECISIONS.md D1–D9 asks for, on a
deterministic simulator that breaks it on purpose.

**Storage (`fl-storage`):** WAL with CRC32C framing and sync markers, so a
torn tail is truncated and bit rot in synced data is an error. Memtable,
SSTables with checksummed blocks, a sparse index and a bloom filter, a
MANIFEST that makes a table live only once its record is synced, and
size-tiered compaction that commits as one MANIFEST record.

**Raft (`fl-raft`):** election and replication per Figure 2, with PreVote,
CheckQuorum, commit only through an entry of the leader's own term,
ReadIndex reads, and snapshots with log compaction and InstallSnapshot.
`Disk` has no rename, so the log, the snapshot and the term-and-vote
state each switch between two files crash-safely, and none grows without
bound.

**KV (`fl-kv`):** get, put, delete and cas with a `(client, seq)` session
table, carried in snapshots, so a retry is applied once.

**Checks (`fl-check`, `fl-sim`):** election safety, state machine safety
and leader completeness after every event; linearizability of the client
history (Wing & Gong with Lowe's memo, per key); and liveness: once the
faults stop, every pending request is answered within 5 s. Every check
has a planted fault it must catch. A failing seed is shrunk to the
fewest faults that still fail it and printed with a replay flag.

**Faults simulated:** message drops, duplicates, heavy-tailed delays and
reordering; one-way and split partitions; crashes with torn writes; power
loss at any single disk call; bit rot at rest; per-node clock drift;
GC-like pauses whose messages queue for the resume; lossy client links.

**Real mode (`fl-server`):** a 3-node cluster over TCP on localhost:
2,426 ops/s at 50/50 reads/writes (p99 24 ms) and 3,151 ops/s at 95/5
(p99 18 ms) on an i7-1355U. See docs/bench.md.

**Known gaps** (each a `ponytail:` comment in the code):
- requests that reach a node arrive at once; only answers are delayed;
- shrinking keeps a prefix of the faults rather than searching subsets;
- the WAL takes two fsyncs per sync;
- InstallSnapshot sends the whole state in one message, resent each
  heartbeat until acked;
- the session table keeps one entry per client forever;
- SSTables are read whole into memory, since `Disk` only reads whole
  files.

Membership changes, multi-key transactions and cluster-wide range scans
are out of scope (D1).
