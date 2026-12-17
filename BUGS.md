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
