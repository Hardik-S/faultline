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

## Results (at c11f285)

| Reads | Clients | ops/s | p50 | p99 | get p50 | put p50 | ops/s at 0.1.0 | put p50 at 0.1.0 |
|---|---|---|---|---|---|---|---|---|
| 50% | 1 | 642 | 1.1 ms | 4.1 ms | 0.7 ms | 2.4 ms | 436 | 3.7 ms |
| 50% | 8 | 1,588 | 4.8 ms | 10.4 ms | 4.4 ms | 5.3 ms | 1,073 | 8.2 ms |
| 50% | 32 | 3,944 | 8.2 ms | 14.1 ms | 8.4 ms | 8.1 ms | 3,597 | 9.7 ms |
| 95% | 1 | 1,373 | 0.6 ms | 3.5 ms | 0.6 ms | 2.6 ms | 1,230 | 4.1 ms |
| 95% | 8 | 4,188 | 1.3 ms | 6.2 ms | 1.2 ms | 3.3 ms | 3,514 | 4.4 ms |
| 95% | 32 | 6,604 | 4.7 ms | 8.8 ms | 4.6 ms | 5.5 ms | 5,720 | 7.0 ms |

Each number is the median of five 2 s runs, the two versions taking turns
so that a slow spell of the disk hits both. Compare within this table only:
the laptop itself varies by day. When 0.1.0 was released the same code
measured 237 ops/s with one client and 2,426 with 32 (50% reads, one 10 s
run each), against 436 and 3,597 here.

## What bounds it

- **A put** waits for two fsyncs, one WAL sync: the records, then a sync
  marker that tells bit rot from a torn tail (see BUGS.md #2). The leader's
  and the followers' run at the same time, since the leader sends before it
  syncs (Ongaro's thesis, §10.2.1). In 0.1.0 it synced first, so a put
  waited for four, and with one client its p50 was half as long again.
  Group commit (16b9676) lets every write queued in
  one loop turn share those fsyncs, which is why throughput keeps rising
  with clients while p50 grows slowly.
- **A get** costs no fsync: one heartbeat round to a majority to confirm
  leadership, then a read from the leader's replica. With one client that
  is about 1 ms. Under load, gets wait behind puts on the same
  single-threaded node loop.
- **The node loop is one thread** by design (D2: the same state machine
  the simulator drives). Every fsync blocks it, so while a node syncs, the
  gets and acks that arrive wait. The next step would be a log writer on
  its own thread, as etcd's async storage writes do.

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
