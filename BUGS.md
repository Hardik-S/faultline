# Bugs the simulator found

One entry per bug (D9): the seed that replays it, the fault profile, what
failed, why, and the commit that fixed it. Planted mutations used to check
that the checks have teeth are not listed; only bugs that were really there.

## 1. Leader completeness check rejected a legal late election (checker bug)

- **Replay:** `fl-sim --raft 3 --seeds 1887..1888`, with the partitions
  campaign (5ffc687 and later), before c133adb.
- **Profile:** 3 nodes, 5% drops, 5% duplicates, 0.1–100 ms heavy-tailed
  delays, crash/restart, partitions changing on 0.5% of events.
- **Symptom:** `t=958ms: node 0 leads term 3 without committed entry 20`.
- **Root cause:** the checker, not Raft. It required every new leader to hold
  every entry committed so far. Figure 3 only requires entries committed in
  *earlier* terms. Node 0 was a term-3 candidate; one of its RequestVote
  replies sat in the network while the other two nodes moved to term 4 and
  committed entries 20 and 21 there. When the old vote arrived, node 0 won
  term 3 without those entries. That is safe: nobody else is still in
  term 3, so nothing node 0 proposes can commit, and its first message to a
  newer node demotes it.
- **Fix:** c133adb. The check records the term each entry was committed in
  and compares only entries from terms before the new leader's.
  `late_vote_for_an_older_term_is_not_a_violation` replays the seed.

## 2. Bit rot in synced WAL data was truncated as a torn tail

- **Replay:** `fl-sim --raft 3 --seeds 0..2000 --rot` at 4b4803e: 133 seeds
  fail (20 of 2,000 at 5 nodes). Two of them:
  - seed 31: `t=8142ms: node 1 leads term 10 without entry 110, committed
    in term 8`, after node 0's `raft-log` rotted at byte 928;
  - seed 151: `t=1056ms: nodes 1 and 2 both led term 1`, after node 2's
    `raft-state` rotted at byte 9.
- **Profile:** the Raft campaign (drops, duplicates, delays, crash/restart,
  partitions) plus one bit flipped at rest in the synced part of a crashed
  node's disk, at most one node per run.
- **Root cause:** WAL replay stopped at the first bad checksum and truncated
  the file there. That is right for a torn tail, which was never
  acknowledged, but the WAL could not tell a torn tail from rot in data it
  had synced. So a node silently dropped log entries it had acked (seed 31:
  the entry was on a majority only through node 0) or the vote it had
  cast, and voted again in the same term (seed 151). The ponytail in
  `wal.rs` had flagged the gap; the simulator showed what it costs.
- **Fix:** 5440cca. After each sync the WAL appends and syncs a
  marker frame recording the length that sync made durable. On replay, a
  bad frame with a valid marker after it claiming more than the frame's
  offset is rot: `open` fails with `InvalidData` and leaves the file alone,
  and the campaign takes that node out. A torn tail has no such marker
  after it, so it is still truncated. 2,000 seeds pass with `--rot` at 3
  and 5 nodes.

## 3. A restarted node relied on records that were never synced

- **Replay:** at c6a566e, `fl-sim --kills --seeds 0..2000`: 824 seeds fail.
  With `--raft 3`, 12 of 2,000 fail, and with `--raft 5`, 21. Two of them:
  - storage seed 3: `step 42: recovered state is no prefix of batches
    41..=41`;
  - `--raft 3` seed 124: `t=5906ms: node 2: raft log starts after 27, past
    the snapshot at 0`.
- **Profile:** the usual campaigns, but half the crashes kill only the
  process: the restarted one reads back everything written, synced or not,
  and a later power loss can still take what wasn't synced.
- **Root cause:** `Wal::open` returned every intact record without asking
  whether it was durable. A node killed between writing and syncing came
  back with the record and carried on as if it had synced it. In seed 124
  that record was a snapshot: the node compacted its log behind it, and the
  power loss took the snapshot but not the compaction. An entry the leader
  sends again, or a vote asked for again, goes the same way: it is already
  there, so nothing is written or synced, and the node acks it.
- **Why it hid:** the simulator's only crash was power loss, after which
  whatever is left on the disk is durable.
- **Fix:** 60255f7. `Wal::open` syncs what it replays before returning it.
  `an_entry_read_back_after_a_kill_survives_power_loss` and
  `a_vote_read_back_after_a_kill_survives_power_loss` pin down the two cases
  the campaign has to be lucky to hit.
