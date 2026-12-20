# Benchmarks (D9)

A 3-node cluster on localhost in real TCP mode (`fl-server`): real
loopback sockets, real fsync, and every write committed by a majority.

```
cargo run --release -p fl-server --bin fl-bench -- --clients 8 --secs 10 --reads 50
```

`fl-bench` starts the three nodes in one process, waits for one write to
get through (so the election isn't timed), then runs closed-loop clients
for 10 s. Each request is a get with probability R%, otherwise a 100-byte
put, on one of 1,000 keys. Gets go through ReadIndex (D5); puts through
the log. Latency is measured at the client, from send to answer.

**Machine:** Intel Core i7-1355U (10 cores, 12 threads), 16 GB RAM, WD
SN560 NVMe SSD, Windows 11 Home. A 100-byte write plus fsync takes about
1 ms on this disk. It is a laptop, not a server: treat the numbers as
relative.

## Results (at a38ddb8)

| Reads | Clients | ops/s | p50 | p99 | get p50 | put p50 |
|---|---|---|---|---|---|---|
| 50% | 1 | 237 | 4.6 ms | 12.0 ms | 1.2 ms | 6.8 ms |
| 50% | 8 | 908 | 8.6 ms | 17.3 ms | 7.3 ms | 9.8 ms |
| 50% | 32 | 2,426 | 12.7 ms | 24.4 ms | 10.8 ms | 14.1 ms |
| 95% | 1 | 749 | 1.0 ms | 6.9 ms | 1.0 ms | 5.8 ms |
| 95% | 8 | 2,282 | 3.1 ms | 9.0 ms | 3.0 ms | 6.9 ms |
| 95% | 32 | 3,151 | 9.7 ms | 18.0 ms | 9.6 ms | 12.8 ms |

## What bounds it

- **A put** costs four fsyncs on its path: the leader's log append and a
  follower's, and each WAL sync is two fsyncs (the records, then a sync
  marker that tells bit rot from a torn tail; see BUGS.md #2). Add two
  loopback round trips. Group commit (16b9676) lets every write queued in
  one loop turn share those fsyncs, which is why throughput keeps rising
  with clients while p50 grows slowly.
- **A get** costs no fsync: one heartbeat round to a majority to confirm
  leadership, then a read from the leader's replica. With one client that
  is about 1 ms. Under load, gets wait behind puts on the same
  single-threaded node loop.
- **The node loop is one thread** by design (D2: the same state machine
  the simulator drives). Every fsync blocks it. The obvious next step is
  to sync the follower's log while the leader is already sending, as etcd
  does, or to drop the second fsync per sync with a header block (the
  `wal.rs` ponytail).

## Found by measuring: a replication storm

The first run (324d13c) was slower with 8 clients than with 1: 106 ops/s,
p50 74 ms. Group commit alone barely helped. Counting messages showed
why: the leader sent 68,753 messages for 738 client ops, about 93 per op
against about 2 with one client. `next` advanced only when an ack
arrived, and every ack that found the follower still behind started a
new append from that stale `next`, overlapping the appends already in
flight. Pipelining (a38ddb8) moves `next` when an append is sent, and
resends only for unsent entries or a failed consistency check. That took
8 clients from 106 to 908 ops/s and 32 clients from 230 to 2,426. The
simulator campaigns still pass, and `appends_in_flight_do_not_multiply`
holds the message count per entry down.

The simulator couldn't find this: it checks safety, and the storm was
safe, only slow.
