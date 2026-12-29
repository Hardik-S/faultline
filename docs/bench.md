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

## Results (at 6ffd906)

| Reads | Clients | ops/s | p50 | p99 | get p50 | put p50 | ops/s at 7b65763 | p50 at 7b65763 |
|---|---|---|---|---|---|---|---|---|
| 50% | 1 | 511 | 1.2 ms | 4.5 ms | 0.8 ms | 3.0 ms | 509 | 1.3 ms |
| 50% | 8 | 1,202 | 6.6 ms | 12.3 ms | 5.4 ms | 7.3 ms | 1,185 | 6.7 ms |
| 50% | 32 | 3,173 | 9.1 ms | 22.6 ms | 9.4 ms | 8.6 ms | 2,824 | 10.3 ms |
| 95% | 1 | 1,037 | 0.7 ms | 4.2 ms | 0.7 ms | 3.5 ms | 1,066 | 0.7 ms |
| 95% | 8 | 3,329 | 1.5 ms | 7.7 ms | 1.5 ms | 4.2 ms | 3,027 | 1.9 ms |
| 95% | 32 | 4,483 | 6.8 ms | 15.0 ms | 6.8 ms | 7.7 ms | 3,549 | 8.7 ms |

7b65763 is the last commit before gets that arrive together shared one
ReadIndex round (#33). That helps when many gets wait at once, and does
nothing for one client.

Each number is the median of five 2 s runs, the two versions taking turns
so that a slow spell of the disk hits both. **Compare within this table
only: the laptop varies by day.** An earlier version of this page had
c11f285 at 3,944 ops/s (50% reads, 32 clients) and 6,604 (95%). Run again
on the day of this table, the same commit did 2,867 and 3,534.

Sending entries before syncing them (#24) was measured the same way, on
another day, with one client and 50% reads: a put's p50 went from 3.7 ms
at 0.1.0 to 2.4 ms.

Telling followers of a commit at once (#56) sends one more append and ack
per follower and batch of writes. It costs nothing that shows here: with 32
clients and 50% reads, 3,694 ops/s before and 3,710 after, with a p99 of 15.6
and 15.8 ms (medians of twelve 2 s runs, taking turns, on another day than the
table).

## Writing with a large state

```
cargo run --release -p fl-server --bin fl-bench -- --reads 0 --secs 6 --fill 50 --snap-every 1000
```

Eight clients write 100-byte values into a store that already holds 50 MB.
A snapshot writes all of that, twice at the time of this table, and the node
does nothing else meanwhile. Median of five runs, taking turns, with the range in brackets:

| Snapshot due | ops/s |
|---|---|
| every 1,000 entries | 359 (288 to 528) |
| and once the log is as large as the last one (#58) | 631 (454 to 1,151) |

`--snap-every 1000` rather than the default 10,000 puts several snapshots
into a run this short. The longest put still took 0.4 to 2.6 s in the second
row: snapshots are fewer now, not shorter.

Since #60 a save writes the snapshot once. Saving 50 MB took 480 and 439 ms
before (medians of two runs of ten saves), and 227 and 272 ms after. In the
benchmark above, that is lost in the noise: with the rule from #58, a run has
at most a snapshot or two.

Since #68 a node writes its snapshot 1 MiB at a time and serves clients in
between. Seven runs each way, taking turns, medians with the range in
brackets:

| | ops/s | p99 | longest put |
|---|---|---|---|
| Saved in one step (f4a8992) | 1,067 (666 to 1,177) | 13.8 ms | 535 ms (357 to 1,304) |
| Saved in pieces (#68) | 1,104 (544 to 1,178) | 24.0 ms | 155 ms (78 to 208) |

The same work is spread over more puts, so the p99 went up as the longest
put came down. What is left of that one is mostly encoding the 50 MB in one
step, 80 to 120 ms in a run that timed it.

## A follower that fell behind

```
cargo run --release -p fl-server --bin fl-bench -- --rejoin 50
```

A follower is down while 50 MB are written, so the leader's log no longer
reaches back to it. Then it starts again and gets the leader's snapshot in
chunks of 1 MiB. Meanwhile one client writes in a closed loop, and the
follower is asked after each put how far it is. Nine runs each way, taking
turns, medians with the range in brackets:

| Follower writes the snapshot | caught up in | longest put | follower's longest silence |
|---|---|---|---|
| after the last chunk (7867ae7) | 0.90 s (0.73 to 1.14) | 15.8 ms (13.7 to 19.2) | 178 ms (127 to 252) |
| chunk by chunk (#70) | 0.90 s (0.88 to 1.13) | 13.1 ms (11.2 to 15.0) | 58 ms (31 to 67) |

Two fsyncs per chunk cost nothing that shows in the time to catch up. The
puts don't depend on this follower, as the other two nodes are a majority.
Its silence matters when one of those fails.

## Stopping the leader (at 3cd4c53)

```
cargo run --release -p fl-server --bin fl-bench -- --stops 15
```

One client writes in a closed loop while the leader is stopped, and the
run records the longest any put took. Fifteen runs each way, taking turns:

| | median | worst |
|---|---|---|
| Stopped without warning | 514 ms | 1,053 ms |
| After `--hand-over` (#54) | 20 ms | 42 ms |

Without warning, the followers first wait out an election timeout of 300
to 600 ms. A stopped process closes its connections, so the client notices
at once. A machine that loses power wouldn't, and the client's 500 ms
timeout would come on top.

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
  is about 1 ms. Gets that reach the loop in the same turn share one round
  (#33). Under load, gets wait behind puts on the same single-threaded
  node loop.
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
