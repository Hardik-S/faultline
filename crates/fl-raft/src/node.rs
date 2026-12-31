//! Leader election and log replication (Raft paper, Figure 2, §5.2–§5.4),
//! with PreVote, CheckQuorum and the leader lease on votes (Ongaro's thesis
//! §6.2, §9.6), ReadIndex reads (§6.4), and leadership transfer (§3.10).
//!
//! The driver calls `tick` when `deadline()` has passed and `step` for each
//! message that arrives. The node sends through `Env::send`, and syncs its
//! term, vote (see `stable`) and log (see `log`) before sending anything that
//! depends on them. If a disk call fails, the node is dead: drop it, and
//! reopen it from its disk.

use crate::log::{Entry, Log};
use crate::snapshot::{Snapshot, Snapshots};
use crate::stable::{HardState, Stable};
use fl_env::{Env, Nanos, NodeId};
use std::collections::{BTreeMap, BTreeSet};
use std::io;

pub struct Config {
    pub id: NodeId,
    /// Every other node in the cluster.
    pub peers: Vec<NodeId>,
    /// A follower or candidate waits a random time in
    /// `[election_timeout, 2 * election_timeout)` before starting an election.
    pub election_timeout: Nanos,
    /// How often a leader sends heartbeats. Must be well under `election_timeout`.
    pub heartbeat: Nanos,
    /// Most entries one AppendEntries carries. A follower far behind catches
    /// up over several round trips instead of in one huge message.
    pub max_batch: usize,
    /// Most bytes of entries one AppendEntries carries, or of a snapshot one
    /// InstallSnapshot does. An entry bigger than this travels alone: the
    /// driver must keep entries within what its transport can send.
    pub max_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    /// Asking whether it could win an election, before bumping its term.
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Msg {
    /// "Would you vote for me in `term`?" Changes nobody's term or vote.
    PreVote {
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    /// Granted: `term` is the term asked about. Refused: the sender's term.
    PreVoteAck {
        term: u64,
        granted: bool,
    },
    RequestVote {
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
        /// The leader asked for this election (see `TimeoutNow`), so its
        /// lease on votes doesn't count.
        handed_over: bool,
    },
    Vote {
        term: u64,
        granted: bool,
    },
    /// AppendEntries. With no entries it is a heartbeat.
    Append {
        term: u64,
        prev_index: u64,
        prev_term: u64,
        /// The leader's commit index.
        commit: u64,
        /// The leader's ReadIndex round when it sent this; echoed in the ack.
        round: u64,
        entries: Vec<Entry>,
    },
    /// A chunk of the leader's latest snapshot, for a follower that needs
    /// entries the leader has compacted away (§7). Answered with a
    /// `SnapshotAck` until the follower has all of it, then an `AppendAck`.
    InstallSnapshot {
        term: u64,
        /// The last index the snapshot covers, and the term there.
        index: u64,
        snap_term: u64,
        round: u64,
        /// Where in the snapshot `data` starts.
        offset: u64,
        /// Whether `data` is the end of it.
        done: bool,
        data: Vec<u8>,
    },
    /// The follower holds the first `offset` bytes of the snapshot at
    /// `index`: send it the chunk that starts there.
    SnapshotAck {
        term: u64,
        index: u64,
        offset: u64,
        round: u64,
    },
    /// On success, `index` is the last entry the follower now matches. On
    /// failure, it is the highest index the leader should try as `prev` next.
    AppendAck {
        term: u64,
        success: bool,
        index: u64,
        /// The `round` of the Append this answers.
        round: u64,
    },
    /// The leader wants the receiver to take over: campaign at once.
    TimeoutNow {
        term: u64,
    },
    /// A follower has a read to serve and asks for its ReadIndex. `id` is
    /// the follower's, echoed in the answer.
    ReadRequest {
        term: u64,
        id: u64,
    },
    /// The index to serve read `id` at, confirmed as for a read of the
    /// leader's own. `None`: the sender can't confirm reads now.
    ReadReply {
        term: u64,
        id: u64,
        index: Option<u64>,
    },
}

/// A read this node must confirm as leader.
struct Read {
    term: u64,
    round: u64,
    index: u64,
    /// The follower that serves it and its id there, or `None` if this node
    /// serves it.
    asker: Option<(NodeId, u64)>,
}

/// A read this follower serves, once the leader it asked has confirmed it.
struct Forwarded {
    id: u64,
    /// The term it was asked in. A term has one leader, so this says whom.
    term: u64,
    sent: Nanos,
    index: Option<u64>,
}

/// What a leader knows about one follower's log (Figure 2's `nextIndex` and
/// `matchIndex`).
#[derive(Clone, Copy)]
struct Progress {
    next: u64,
    matched: u64,
    /// The snapshot being sent, by index, and how much of it the follower
    /// has. Not used once `next` is in the log again.
    snapshot: (u64, u64),
    /// The highest commit index sent to it.
    told: u64,
}

/// A snapshot arriving in chunks from the leader of `leader_term`, the first
/// `held` bytes of it so far. A node that restarts midway is sent it from
/// the start.
struct Incoming {
    leader_term: u64,
    index: u64,
    held: u64,
}

pub struct Node {
    cfg: Config,
    stable: Stable,
    log: Log,
    snapshots: Snapshots,
    /// The snapshot `snapshots` is receiving. `take_snapshot` ends that.
    incoming: Option<Incoming>,
    role: Role,
    /// Highest index known committed. Volatile: a restarted node starts from
    /// its snapshot's index and relearns the rest from the leader.
    commit: u64,
    /// Votes (or pre-votes) received, while a (pre-)candidate.
    votes: BTreeSet<NodeId>,
    /// Per follower, while leader.
    progress: BTreeMap<NodeId, Progress>,
    /// When to start an election, or for a leader, to send the next heartbeat.
    deadline: Nanos,
    /// Peers that acked us since the last quorum check, while leader.
    heard: BTreeSet<NodeId>,
    /// When a leader next checks that it heard from a majority.
    quorum_check_at: Nanos,
    /// When we last heard from a leader of our term (or were one).
    leader_seen_at: Option<Nanos>,
    /// Who leads our term, as far as we know. A hint for clients only: no
    /// decision here rests on it.
    leader: Option<NodeId>,
    /// ReadIndex: bumped for each read, and carried by every Append sent
    /// after it, so an ack of round `r` answers a message sent after read `r`
    /// arrived.
    round: u64,
    /// Per peer, the highest round it acked in our current term, while leader.
    acked: BTreeMap<NodeId, u64>,
    /// Reads waiting for a majority to ack their round.
    reads: Vec<Read>,
    /// Reads waiting for the leader to confirm them, while a follower.
    forwarded: Vec<Forwarded>,
    /// For `lease_read` only: when each round not yet confirmed was sent,
    /// and the lease the latest confirmed round grants.
    round_sent: BTreeMap<u64, Nanos>,
    lease_until: Nanos,
}

impl Node {
    /// Starts (or restarts after a crash) as a follower, with the term, vote,
    /// snapshot and log it had synced.
    pub fn open(cfg: Config, env: &mut dyn Env) -> io::Result<Node> {
        let stable = Stable::open(env.disk())?;
        let snapshots = Snapshots::open(env.disk())?;
        let mut log = Log::open(env.disk())?;
        let snap = snapshots.latest();
        // A snapshot is saved before the log is compacted behind it, so the
        // log never starts past the snapshot. If it starts before, a crash
        // came between the two: finish the compaction.
        if log.base() > snap.index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "raft log starts after {}, past the snapshot at {}",
                    log.base(),
                    snap.index
                ),
            ));
        }
        log.compact(env.disk(), snap.index, snap.term)?;
        let commit = snap.index;
        let mut node = Node {
            cfg,
            stable,
            log,
            snapshots,
            incoming: None,
            role: Role::Follower,
            commit,
            votes: BTreeSet::new(),
            progress: BTreeMap::new(),
            deadline: 0,
            heard: BTreeSet::new(),
            quorum_check_at: 0,
            leader_seen_at: None,
            leader: None,
            round: 0,
            acked: BTreeMap::new(),
            reads: Vec::new(),
            forwarded: Vec::new(),
            round_sent: BTreeMap::new(),
            lease_until: 0,
        };
        node.reset_election_timer(env);
        Ok(node)
    }

    pub fn role(&self) -> Role {
        self.role
    }

    /// Who leads, as far as this node knows. It may be out of date.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn term(&self) -> u64 {
        self.stable.state().term
    }

    pub fn log(&self) -> &Log {
        &self.log
    }

    pub fn commit_index(&self) -> u64 {
        self.commit
    }

    /// The latest snapshot: a state machine whose applied index is below its
    /// `index` must load it, as the log no longer holds those entries.
    pub fn snapshot(&self) -> &Snapshot {
        self.snapshots.latest()
    }

    /// Whether a node that has applied through `applied` should snapshot: at
    /// least `every` entries after the last one, once the log is as large as
    /// that one, and not while it still saves or receives one. So over time snapshots write about as much as the log
    /// does, however large the state is. It also gives a transfer time to
    /// end, as a newer snapshot starts it over: a follower that receives
    /// faster than clients write has the whole of this one by then.
    pub fn snapshot_due(&self, applied: u64, every: u64) -> bool {
        let last = self.snapshots.latest();
        // Our own would take the place of the leader's in the file, and the
        // next chunk would take it back, for ever. A transfer that the leader
        // has given up doesn't count: a new one leads, or it sent entries.
        let receiving = |i: &Incoming| i.leader_term == self.term() && i.index > self.commit;
        !self.saving_snapshot()
            && !self.incoming.as_ref().is_some_and(receiving)
            && applied >= last.index + every
            && self.log.bytes() >= last.data.len()
    }

    /// Begins to save `data`, the state machine as of `index`, as a snapshot.
    /// `save_snapshot_piece` does the rest. `index` must be committed (only
    /// committed entries are applied). One at or below the latest snapshot
    /// is ignored.
    pub fn take_snapshot(
        &mut self,
        env: &mut dyn Env,
        index: u64,
        data: Vec<u8>,
    ) -> io::Result<()> {
        assert!(
            index <= self.commit,
            "snapshot at {index} is past the commit index"
        );
        if index <= self.snapshots.latest().index {
            return Ok(());
        }
        let term = self
            .log
            .term_at(index)
            .expect("base <= snapshot < index <= commit <= last");
        self.incoming = None;
        self.snapshots
            .begin(env.disk(), Snapshot { index, term, data })
    }

    /// Whether a snapshot is being saved, so that `save_snapshot_piece` has
    /// more to write.
    pub fn saving_snapshot(&self) -> bool {
        self.snapshots.saving()
    }

    /// Writes the next `max_bytes` of the snapshot being saved, if any. A
    /// large state takes many calls, and between them the node goes on
    /// voting, replicating and committing. Once all of it is durable it is
    /// the latest snapshot, and the log is compacted behind it.
    pub fn save_snapshot_piece(&mut self, env: &mut dyn Env) -> io::Result<()> {
        if self.snapshots.write_piece(env.disk(), self.cfg.max_bytes)? {
            let (index, term) = (self.snapshot().index, self.snapshot().term);
            self.log.compact(env.disk(), index, term)?;
        }
        Ok(())
    }

    pub fn deadline(&self) -> Nanos {
        self.deadline
    }

    /// Appends `data` to the log if this node leads, and returns its index.
    /// The entry is committed once `commit_index()` reaches that index, here
    /// or on any later leader; it may also be lost if leadership changes first.
    pub fn propose(&mut self, env: &mut dyn Env, data: Vec<u8>) -> io::Result<Option<u64>> {
        self.propose_batch(env, vec![data])
    }

    /// Group commit: appends every item in `batch`, in order, with one log
    /// sync and one round of AppendEntries, and returns the last one's
    /// index (the others precede it). A server that proposes everything
    /// that arrived during one loop turn pays one fsync for all of it,
    /// instead of one per request.
    pub fn propose_batch(
        &mut self,
        env: &mut dyn Env,
        batch: Vec<Vec<u8>>,
    ) -> io::Result<Option<u64>> {
        if self.role != Role::Leader || batch.is_empty() {
            return Ok(None);
        }
        let term = self.term();
        let entries: Vec<Entry> = batch.into_iter().map(|data| Entry { term, data }).collect();
        self.log
            .write(env.disk(), self.log.last_index(), &entries)?;
        for p in self.cfg.peers.clone() {
            self.send_append(env, p);
        }
        // Only now, so the followers sync while we do (thesis §10.2.1). An
        // append claims nothing about our own disk: if we lose power here,
        // the followers hold entries we don't, as after any short log. We
        // count ourselves (`advance_commit`) only once the sync returned.
        self.log.sync(env.disk())?;
        // A one-node cluster commits on its own write.
        self.advance_commit();
        Ok(Some(self.log.last_index()))
    }

    /// Starts a ReadIndex read (thesis §6.4) and returns its id, or `None`
    /// if this node can't serve reads now: it knows of no leader, or it leads
    /// but nothing from its own term is committed yet, so its commit index
    /// may be behind what an earlier leader committed.
    ///
    /// The read's index is the leader's current commit index. It becomes
    /// ready (see `ready_reads`) once a majority has acked a heartbeat sent
    /// after now, which proves no newer leader existed when the read arrived.
    /// Serve it from the state machine once that has applied through the
    /// index. A follower asks the leader for all that, and then serves the
    /// read itself.
    pub fn read_index(&mut self, env: &mut dyn Env) -> Option<u64> {
        if self.role == Role::Leader {
            return self.start_read(env, None);
        }
        let leader = self.leader?;
        // Random, not counted: a node that restarts counts from the start
        // again, and an answer to a read from before could then pass for the
        // answer to a new one, with an index from before that one arrived.
        let id = env.rng().next_u64();
        self.forwarded.push(Forwarded {
            id,
            term: self.term(),
            sent: env.now(),
            index: None,
        });
        let term = self.term();
        send(env, leader, &Msg::ReadRequest { term, id });
        Some(id)
    }

    /// The leader's part of a read: a new round, which it returns.
    fn start_read(&mut self, env: &mut dyn Env, asker: Option<(NodeId, u64)>) -> Option<u64> {
        if self.role != Role::Leader || self.log.term_at(self.commit) != Some(self.term()) {
            return None;
        }
        self.new_round(env.now());
        self.reads.push(Read {
            term: self.term(),
            round: self.round,
            index: self.commit,
            asker,
        });
        for p in self.cfg.peers.clone() {
            self.send_append(env, p);
        }
        Some(self.round)
    }

    /// Takes the reads that are confirmed, as `(id, index)`. A read is
    /// dropped if the term it started in is over, and a follower's also if
    /// the leader's answer is overdue: see `reading`.
    pub fn ready_reads(&mut self) -> Vec<(u64, u64)> {
        let (term, leading) = (self.term(), self.role == Role::Leader);
        self.reads.retain(|r| leading && r.term == term);
        let confirmed = self.confirmed_round();
        let mut ready = Vec::new();
        self.reads.retain(|r| {
            let take = r.asker.is_none() && r.round <= confirmed;
            if take {
                ready.push((r.round, r.index));
            }
            !take
        });
        let led = self.role == Role::Follower && self.leader.is_some();
        self.forwarded.retain(|f| {
            if let Some(index) = f.index {
                ready.push((f.id, index));
            }
            f.index.is_none() && led && f.term == term
        });
        ready
    }

    /// Whether read `id` can still become ready. If not, and `ready_reads`
    /// didn't return it, its client has to ask again.
    pub fn reading(&self, id: u64) -> bool {
        let own = |r: &Read| r.asker.is_none() && r.round == id;
        self.reads.iter().any(own) || self.forwarded.iter().any(|f| f.id == id)
    }

    /// Tells followers the index of each of their reads that is confirmed.
    fn answer_askers(&mut self, env: &mut dyn Env) {
        let (term, confirmed) = (self.term(), self.confirmed_round());
        self.reads.retain(|r| {
            let Some((asker, id)) = r.asker else {
                return true;
            };
            if r.term == term && r.round <= confirmed {
                let index = Some(r.index);
                send(env, asker, &Msg::ReadReply { term, id, index });
            }
            r.term == term && r.round > confirmed
        });
    }

    /// The round a majority has acked, counting our own (every round).
    fn confirmed_round(&self) -> u64 {
        let mut rounds: Vec<u64> = self
            .cfg
            .peers
            .iter()
            .map(|p| self.acked.get(p).copied().unwrap_or(0))
            .collect();
        rounds.push(self.round);
        rounds.sort_unstable_by(|a, b| b.cmp(a));
        rounds[rounds.len() / 2]
    }

    /// Starts a round: every Append from now on carries it.
    fn new_round(&mut self, now: Nanos) {
        self.round += 1;
        self.round_sent.insert(self.round, now);
    }

    /// A lease read, the shortcut D5 rejects, kept so the simulator can show
    /// why. Returns the commit index to serve a read at, with no round of its
    /// own, while one election timeout hasn't passed since the latest round
    /// a majority acked was sent. Those followers heard from us after that,
    /// so they ignore vote requests until then by their own clocks: with
    /// clocks that agree and nodes that never forget, no other leader can
    /// exist yet. Drift breaks the first, a restart (which forgets when it
    /// last heard from a leader) the second. `hand_over` breaks it by design.
    pub fn lease_read(&self, env: &mut dyn Env) -> Option<u64> {
        let own_term = self.log.term_at(self.commit) == Some(self.term());
        (self.role == Role::Leader && own_term && env.now() < self.lease_until)
            .then_some(self.commit)
    }

    /// Leadership transfer (thesis §3.10): asks the follower with the most
    /// of our log to campaign now, if it has all of it, or else sends it
    /// what it lacks. Does nothing on a node that doesn't lead.
    ///
    /// Stop proposing first, or the follower may never catch up, and call
    /// this again until `role()` says another node took over: messages get
    /// lost. It may never happen, so give up after a while and go on as
    /// before. This node keeps leading until it hears from the next term.
    pub fn hand_over(&mut self, env: &mut dyn Env) {
        if self.role != Role::Leader {
            return;
        }
        let best = self.progress.iter().max_by_key(|(_, p)| p.matched);
        let Some((&to, p)) = best else {
            return; // a one-node cluster
        };
        // Short of our last entry, it might lose the election to a node
        // that has it, or win and cut the entry off.
        if p.matched == self.log.last_index() {
            send(env, to, &Msg::TimeoutNow { term: self.term() });
        } else {
            self.send_append(env, to);
        }
    }

    /// Call once `env.now() >= deadline()`.
    pub fn tick(&mut self, env: &mut dyn Env) -> io::Result<()> {
        if env.now() < self.deadline {
            return Ok(());
        }
        if self.role == Role::Leader {
            if env.now() >= self.quorum_check_at {
                // CheckQuorum: a leader cut off from a majority can't commit,
                // and a newer leader may already exist on the other side.
                // Stepping down stops it from serving anything as leader.
                // We count ourselves, so `heard` needs half the cluster.
                let cluster = self.cfg.peers.len() + 1;
                if self.heard.len() < cluster / 2 {
                    self.role = Role::Follower;
                    self.leader = None;
                    self.reset_election_timer(env);
                    return Ok(());
                }
                self.heard.clear();
                self.quorum_check_at = env.now() + self.cfg.election_timeout;
            }
            self.leader_seen_at = Some(env.now());
            self.new_round(env.now());
            for p in self.cfg.peers.clone() {
                self.send_append(env, p);
            }
            self.deadline = env.now() + self.cfg.heartbeat;
            return Ok(());
        }
        // PreVote: ask first whether we could win the next term. A node cut
        // off from the cluster never gets a majority, so it never bumps its
        // term, and when it comes back it can't force a needless election.
        self.role = Role::PreCandidate;
        self.leader = None; // it went quiet
        self.votes = BTreeSet::from([self.cfg.id]);
        self.reset_election_timer(env);
        self.broadcast(
            env,
            &Msg::PreVote {
                term: self.term() + 1,
                last_log_index: self.log.last_index(),
                last_log_term: self.log.last_term(),
            },
        );
        self.campaign_if_prevoted(env)
    }

    /// With pre-votes from a majority: start a real election.
    fn campaign_if_prevoted(&mut self, env: &mut dyn Env) -> io::Result<()> {
        if self.role != Role::PreCandidate || !self.has_majority() {
            return Ok(());
        }
        self.campaign(env, false)
    }

    /// Starts an election in a new term, voting for ourselves durably before
    /// asking anyone else.
    fn campaign(&mut self, env: &mut dyn Env, handed_over: bool) -> io::Result<()> {
        let term = self.term() + 1;
        self.stable.set(
            env.disk(),
            HardState {
                term,
                voted_for: Some(self.cfg.id),
            },
        )?;
        self.role = Role::Candidate;
        self.votes = BTreeSet::from([self.cfg.id]);
        self.reset_election_timer(env);
        self.broadcast(
            env,
            &Msg::RequestVote {
                term,
                last_log_index: self.log.last_index(),
                last_log_term: self.log.last_term(),
                handed_over,
            },
        );
        self.become_leader_if_won(env)
    }

    pub fn step(&mut self, env: &mut dyn Env, from: NodeId, msg: &[u8]) -> io::Result<()> {
        let msg = Msg::decode(msg)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed raft message"))?;
        // Leader lease (thesis §6.2): while we hear from a live leader, a vote
        // request is from a node that can't hear it, and it must not take our
        // term (that would depose the leader). With CheckQuorum, a leader
        // that lost its majority steps down within the same timeout, so the
        // lease never outlives a leader that really is gone. An election
        // the leader asked for is the exception: deposing it is the point.
        let needs_no_leader = matches!(
            msg,
            Msg::PreVote { .. }
                | Msg::RequestVote {
                    handed_over: false,
                    ..
                }
        );
        if needs_no_leader
            && self
                .leader_seen_at
                .is_some_and(|t| env.now() < t + self.cfg.election_timeout)
        {
            return Ok(());
        }
        // Any message from a newer term: that term is now ours, with no vote
        // cast in it yet, and whatever we were, we are a follower in it.
        // Except pre-votes: a PreVote, or a granted PreVoteAck, names a term
        // that nobody has entered yet. A refused PreVoteAck carries the
        // refuser's real term, and taking it is how a node that fell behind
        // catches up instead of pre-voting for a term that is already over.
        let hypothetical = matches!(
            msg,
            Msg::PreVote { .. } | Msg::PreVoteAck { granted: true, .. }
        );
        if !hypothetical && msg.term() > self.term() {
            self.stable.set(
                env.disk(),
                HardState {
                    term: msg.term(),
                    voted_for: None,
                },
            )?;
            self.role = Role::Follower;
            self.leader = None;
        }
        let term = self.term();
        match msg {
            Msg::PreVote {
                term: t,
                last_log_index,
                last_log_term,
            } => {
                // As for a real vote, but nothing is recorded: we may grant
                // several pre-votes, and a real vote later.
                let up_to_date = (last_log_term, last_log_index)
                    >= (self.log.last_term(), self.log.last_index());
                let granted = t > term && up_to_date;
                let reply = Msg::PreVoteAck {
                    term: if granted { t } else { term },
                    granted,
                };
                send(env, from, &reply);
            }
            Msg::PreVoteAck { term: t, granted } => {
                if self.role == Role::PreCandidate && granted && t == term + 1 {
                    self.votes.insert(from);
                    self.campaign_if_prevoted(env)?;
                }
            }
            Msg::RequestVote {
                term: t,
                last_log_index,
                last_log_term,
                handed_over: _,
            } => {
                let voted_for = self.stable.state().voted_for;
                // §5.4.1: only a candidate whose log is at least as up to date
                // as ours can win, so every leader holds every committed
                // entry (a majority has each, and it needs a majority's votes).
                let up_to_date = (last_log_term, last_log_index)
                    >= (self.log.last_term(), self.log.last_index());
                let granted = t == term && up_to_date && voted_for.is_none_or(|v| v == from);
                if granted {
                    // Durable before the reply leaves, or a crash could let
                    // us vote again in this term.
                    self.stable.set(
                        env.disk(),
                        HardState {
                            term,
                            voted_for: Some(from),
                        },
                    )?;
                    self.reset_election_timer(env);
                }
                send(env, from, &Msg::Vote { term, granted });
            }
            Msg::Vote { term: t, granted } => {
                if self.role == Role::Candidate && t == term && granted {
                    self.votes.insert(from);
                    self.become_leader_if_won(env)?;
                }
            }
            Msg::Append {
                term: t,
                prev_index,
                prev_term,
                commit,
                round,
                entries,
            } => {
                if t < term {
                    // A stale leader learns the newer term from this reply and steps down.
                    let ack = Msg::AppendAck {
                        term,
                        success: false,
                        index: 0,
                        round,
                    };
                    send(env, from, &ack);
                    return Ok(());
                }
                // A leader exists for our term, so it isn't us (the simulator
                // checks that, so no assert here hides it).
                self.role = Role::Follower;
                self.leader_seen_at = Some(env.now());
                self.leader = Some(from);
                self.reset_election_timer(env);
                // A read or its answer got lost: its client asks again.
                let overdue = env.now().saturating_sub(self.cfg.election_timeout);
                self.forwarded.retain(|f| f.sent >= overdue);
                // Consistency check: we must hold the leader's entry at `prev`.
                // Below our base, we did: it is committed, in our snapshot.
                let holds =
                    prev_index < self.log.base() || self.log.term_at(prev_index) == Some(prev_term);
                let ack = if holds {
                    self.log.append(env.disk(), prev_index, &entries)?;
                    let last_new = prev_index + entries.len() as u64;
                    // Only as far as we know our log matches the leader's.
                    self.commit = self.commit.max(commit.min(last_new));
                    Msg::AppendAck {
                        term,
                        success: true,
                        index: last_new,
                        round,
                    }
                } else {
                    // Either we're short, or `prev` conflicts: in both cases
                    // the leader should back up to something we hold.
                    let hint = prev_index.saturating_sub(1).min(self.log.last_index());
                    Msg::AppendAck {
                        term,
                        success: false,
                        index: hint,
                        round,
                    }
                };
                send(env, from, &ack);
            }
            Msg::InstallSnapshot {
                term: t,
                index,
                snap_term,
                round,
                offset,
                done,
                data,
            } => {
                if t < term {
                    let ack = Msg::AppendAck {
                        term,
                        success: false,
                        index: 0,
                        round,
                    };
                    send(env, from, &ack);
                    return Ok(());
                }
                self.role = Role::Follower;
                self.leader_seen_at = Some(env.now());
                self.leader = Some(from);
                self.reset_election_timer(env);
                // A snapshot at or below our commit index tells us nothing
                // (a duplicate, or one sent before our acks arrived). Past
                // it, the snapshot replaces what we applied: save it, drop
                // the log it covers (keeping any matching suffix), and the
                // state machine loads it (see `snapshot`). A snapshot of our
                // own still being saved is behind it, and is dropped.
                if index > self.commit
                    && let Some(offset) =
                        self.receive_chunk(env, (index, snap_term), offset, done, &data)?
                {
                    let ack = Msg::SnapshotAck {
                        term,
                        index,
                        offset,
                        round,
                    };
                    send(env, from, &ack);
                    return Ok(());
                }
                // Either way, we now match the leader through `index`.
                let ack = Msg::AppendAck {
                    term,
                    success: true,
                    index,
                    round,
                };
                send(env, from, &ack);
            }
            Msg::AppendAck {
                term: t,
                success,
                index,
                round,
            } => {
                if self.role != Role::Leader || t != term {
                    return Ok(());
                }
                self.heard_from(from, round);
                self.answer_askers(env);
                let Some(p) = self.progress.get_mut(&from) else {
                    return Ok(());
                };
                // Acks can arrive late, twice, or out of order: never let one
                // move `matched` back, or `next` below what is known to match.
                if success {
                    p.matched = p.matched.max(index);
                    p.next = p.next.max(p.matched + 1);
                } else {
                    p.next = (index + 1).max(p.matched + 1);
                }
                // `next` already runs ahead of what is in flight (see
                // `send_append`), so only entries never sent, or a failed
                // check, call for another append. Resending on every ack
                // while behind made each ack of a pipelined append trigger
                // a fresh, overlapping one: a storm that grew with load.
                let unsent = p.next <= self.log.last_index();
                self.advance_commit();
                if unsent || !success {
                    self.send_append(env, from);
                }
                self.tell_commit(env);
            }
            Msg::SnapshotAck {
                term: t,
                index,
                offset,
                round,
            } => {
                if self.role != Role::Leader || t != term {
                    return Ok(());
                }
                self.heard_from(from, round);
                self.answer_askers(env);
                let latest = self.snapshots.latest();
                // Only an ack that moves the transfer, on or back (the
                // follower restarted), calls for a chunk. Answering a
                // duplicate too would double the stream each time the
                // network duplicates an ack; a lost chunk is sent again on
                // the next heartbeat.
                if let Some(p) = self.progress.get_mut(&from)
                    && p.next <= self.log.base()
                    && p.snapshot != (index, offset)
                    && index == latest.index
                    && offset <= latest.data.len() as u64
                {
                    p.snapshot = (index, offset);
                    self.send_append(env, from);
                }
            }
            Msg::TimeoutNow { term: t } => {
                // No PreVote: it asks whether the leader is gone, and here
                // the leader itself wants to be. Late, duplicated or from
                // an old term, this costs an election, never safety: the
                // voters still check our log.
                if self.role == Role::Follower && t == term {
                    self.leader = None;
                    self.campaign(env, true)?;
                }
            }
            Msg::ReadRequest { term: _, id } => {
                if self.start_read(env, Some((from, id))).is_none() {
                    let index = None;
                    send(env, from, &Msg::ReadReply { term, id, index });
                }
            }
            // One that comes late, or from a leader since deposed, is still
            // right: it led after this read began, and `index` is committed.
            Msg::ReadReply { term: _, id, index } => match index {
                Some(_) => {
                    if let Some(f) = self.forwarded.iter_mut().find(|f| f.id == id) {
                        f.index = index;
                    }
                }
                None => self.forwarded.retain(|f| f.id != id),
            },
        }
        Ok(())
    }

    /// Writes a chunk of the leader's snapshot to disk, and installs the
    /// snapshot after the last one. Returns how much of it we have, or `None`
    /// once that is all. A chunk that doesn't start where the data so far
    /// ends (lost, late or duplicated ones) changes nothing.
    fn receive_chunk(
        &mut self,
        env: &mut dyn Env,
        (index, snap_term): (u64, u64),
        offset: u64,
        done: bool,
        chunk: &[u8],
    ) -> io::Result<Option<u64>> {
        let leader_term = self.term();
        let same = |i: &Incoming| (i.leader_term, i.index) == (leader_term, index);
        if !self.incoming.as_ref().is_some_and(same) {
            self.snapshots
                .begin_receiving(env.disk(), index, snap_term)?;
            self.incoming = Some(Incoming {
                leader_term,
                index,
                held: 0,
            });
        }
        let incoming = self.incoming.as_mut().expect("set above");
        if incoming.held != offset {
            return Ok(Some(incoming.held));
        }
        incoming.held += chunk.len() as u64;
        let held = incoming.held;
        if !self.snapshots.write_chunk(env.disk(), chunk, done)? {
            return Ok(Some(held));
        }
        self.incoming = None;
        self.log.compact(env.disk(), index, snap_term)?;
        self.commit = index;
        Ok(None)
    }

    /// Any ack in our term, a failed one too, means `from` still takes us as
    /// leader, which is all CheckQuorum and a ReadIndex round ask.
    fn heard_from(&mut self, from: NodeId, round: u64) {
        self.heard.insert(from);
        let acked = self.acked.entry(from).or_default();
        *acked = (*acked).max(round);
        let confirmed = self.confirmed_round();
        if let Some(&sent) = self.round_sent.get(&confirmed) {
            let until = sent + self.cfg.election_timeout;
            self.lease_until = self.lease_until.max(until);
        }
        self.round_sent = self.round_sent.split_off(&confirmed);
    }

    fn has_majority(&self) -> bool {
        let cluster = self.cfg.peers.len() + 1;
        self.votes.len() > cluster / 2
    }

    fn become_leader_if_won(&mut self, env: &mut dyn Env) -> io::Result<()> {
        if self.role != Role::Candidate || !self.has_majority() {
            return Ok(());
        }
        self.role = Role::Leader;
        self.leader = Some(self.cfg.id);
        self.heard.clear();
        self.acked.clear();
        self.round_sent.clear();
        self.lease_until = 0;
        self.quorum_check_at = env.now() + self.cfg.election_timeout;
        let next = self.log.last_index() + 1;
        self.progress = self
            .cfg
            .peers
            .iter()
            .map(|&p| {
                let progress = Progress {
                    next,
                    matched: 0,
                    snapshot: (0, 0),
                    told: 0,
                };
                (p, progress)
            })
            .collect();
        // A no-op in our own term. Entries from earlier terms can't be
        // committed by counting replicas (§5.4.2), so without one, a leader
        // with no new writes would never learn what is committed.
        self.log.append(
            env.disk(),
            self.log.last_index(),
            &[Entry {
                term: self.term(),
                data: Vec::new(),
            }],
        )?;
        // Assert leadership at once, before any follower times out.
        self.deadline = env.now();
        Ok(())
    }

    /// Commits the highest index a majority holds, if it is from our term.
    fn advance_commit(&mut self) {
        let mut matched: Vec<u64> = self.progress.values().map(|p| p.matched).collect();
        matched.push(self.log.last_index()); // synced: every caller did so first
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let majority = matched[matched.len() / 2];
        // §5.4.2 (Figure 8): an old-term entry on a majority can still be
        // overwritten by a leader that never had it. Only an entry of our own
        // term is safe to count, and it commits everything before it.
        if majority > self.commit && self.log.term_at(majority) == Some(self.term()) {
            self.commit = majority;
        }
    }

    /// Sends the commit index to each follower that would otherwise hear of
    /// it only with the next heartbeat: one that holds the whole log, so
    /// nothing is on its way to it. The others hear of it with their next
    /// entries, or here, once they have acked the last ones.
    fn tell_commit(&mut self, env: &mut dyn Env) {
        let last = self.log.last_index();
        let waiting: Vec<NodeId> = self
            .progress
            .iter()
            .filter(|(_, p)| p.matched == last && p.told < self.commit)
            .map(|(&id, _)| id)
            .collect();
        for id in waiting {
            self.send_append(env, id);
        }
    }

    /// Sends `to` the entries from its `next` on, and moves `next` past
    /// them: the next append carries only what follows (pipelining, as in
    /// etcd's replicate state). If one is lost, the follower fails the
    /// consistency check on a later append or heartbeat, and its ack moves
    /// `next` back.
    fn send_append(&mut self, env: &mut dyn Env, to: NodeId) {
        let Some(&p) = self.progress.get(&to) else {
            return;
        };
        let prev_index = p.next - 1;
        if prev_index < self.log.base() {
            // The follower needs entries we compacted away.
            // A snapshot taken during a transfer restarts it. `snapshot_due`
            // keeps them far enough apart for one to end.
            let snap = self.snapshots.latest();
            let offset = match p.snapshot {
                (index, offset) if index == snap.index => offset as usize,
                _ => 0,
            };
            let rest = &snap.data[offset..];
            let chunk = &rest[..rest.len().min(self.cfg.max_bytes)];
            let msg = Msg::InstallSnapshot {
                term: self.term(),
                index: snap.index,
                snap_term: snap.term,
                round: self.round,
                offset: offset as u64,
                done: chunk.len() == rest.len(),
                data: chunk.to_vec(),
            };
            send(env, to, &msg);
            return;
        }
        let unsent = self.log.entries_from(p.next, self.cfg.max_batch);
        let mut bytes = 0;
        let fit = unsent.iter().take_while(|e| {
            bytes += e.data.len();
            bytes <= self.cfg.max_bytes
        });
        // At least one, or a big entry would block the ones behind it forever.
        let count = fit.count().max(1).min(unsent.len());
        let entries = unsent[..count].to_vec();
        if let Some(p) = self.progress.get_mut(&to) {
            p.next += entries.len() as u64;
            p.told = self.commit;
        }
        let msg = Msg::Append {
            term: self.term(),
            prev_index,
            prev_term: self.log.term_at(prev_index).expect("next <= last + 1"),
            commit: self.commit,
            round: self.round,
            entries,
        };
        send(env, to, &msg);
    }

    fn reset_election_timer(&mut self, env: &mut dyn Env) {
        let t = self.cfg.election_timeout;
        self.deadline = env.now() + t + env.rng().next_u64() % t;
    }

    fn broadcast(&self, env: &mut dyn Env, msg: &Msg) {
        for &p in &self.cfg.peers {
            send(env, p, msg);
        }
    }
}

fn send(env: &mut dyn Env, to: NodeId, msg: &Msg) {
    env.send(to, msg.encode());
}

// Wire format: `tag: u8`, then each field as `u64 LE` (a bool as 0 or 1).
// Append then carries an entry count, and per entry `term`, `len` and `len`
// bytes of data. InstallSnapshot ends with `len` and the snapshot's bytes.
impl Msg {
    fn term(&self) -> u64 {
        match *self {
            Msg::PreVote { term, .. }
            | Msg::PreVoteAck { term, .. }
            | Msg::RequestVote { term, .. }
            | Msg::Vote { term, .. }
            | Msg::Append { term, .. }
            | Msg::InstallSnapshot { term, .. }
            | Msg::SnapshotAck { term, .. }
            | Msg::AppendAck { term, .. }
            | Msg::TimeoutNow { term }
            | Msg::ReadRequest { term, .. }
            | Msg::ReadReply { term, .. } => term,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut tail: &[u8] = &[];
        let (tag, fields, entries): (u8, Vec<u64>, &[Entry]) = match self {
            Msg::RequestVote {
                term,
                last_log_index,
                last_log_term,
                handed_over,
            } => {
                let handed_over = u64::from(*handed_over);
                let fields = vec![*term, *last_log_index, *last_log_term, handed_over];
                (0, fields, &[])
            }
            Msg::Vote { term, granted } => (1, vec![*term, u64::from(*granted)], &[]),
            Msg::Append {
                term,
                prev_index,
                prev_term,
                commit,
                round,
                entries,
            } => {
                let n = entries.len() as u64;
                let fields = vec![*term, *prev_index, *prev_term, *commit, *round, n];
                (2, fields, entries)
            }
            Msg::AppendAck {
                term,
                success,
                index,
                round,
            } => (3, vec![*term, u64::from(*success), *index, *round], &[]),
            Msg::PreVote {
                term,
                last_log_index,
                last_log_term,
            } => (4, vec![*term, *last_log_index, *last_log_term], &[]),
            Msg::PreVoteAck { term, granted } => (5, vec![*term, u64::from(*granted)], &[]),
            Msg::InstallSnapshot {
                term,
                index,
                snap_term,
                round,
                offset,
                done,
                data,
            } => {
                tail = data;
                let (done, len) = (u64::from(*done), data.len() as u64);
                let fields = vec![*term, *index, *snap_term, *round, *offset, done, len];
                (6, fields, &[])
            }
            Msg::SnapshotAck {
                term,
                index,
                offset,
                round,
            } => (7, vec![*term, *index, *offset, *round], &[]),
            Msg::TimeoutNow { term } => (8, vec![*term], &[]),
            Msg::ReadRequest { term, id } => (9, vec![*term, *id], &[]),
            // A committed index is never 0.
            Msg::ReadReply { term, id, index } => (10, vec![*term, *id, index.unwrap_or(0)], &[]),
        };
        let mut out = vec![tag];
        for f in fields {
            out.extend_from_slice(&f.to_le_bytes());
        }
        for e in entries {
            out.extend_from_slice(&e.term.to_le_bytes());
            out.extend_from_slice(&(e.data.len() as u64).to_le_bytes());
            out.extend_from_slice(&e.data);
        }
        out.extend_from_slice(tail);
        out
    }

    pub fn decode(buf: &[u8]) -> Option<Msg> {
        let (&tag, rest) = buf.split_first()?;
        let mut r = Reader(rest);
        let msg = match tag {
            0 => Msg::RequestVote {
                term: r.word()?,
                last_log_index: r.word()?,
                last_log_term: r.word()?,
                handed_over: r.bool()?,
            },
            1 => Msg::Vote {
                term: r.word()?,
                granted: r.bool()?,
            },
            2 => {
                let (term, prev_index, prev_term, commit, round) =
                    (r.word()?, r.word()?, r.word()?, r.word()?, r.word()?);
                let mut entries = Vec::new();
                for _ in 0..r.word()? {
                    let term = r.word()?;
                    let len = usize::try_from(r.word()?).ok()?;
                    entries.push(Entry {
                        term,
                        data: r.take(len)?.to_vec(),
                    });
                }
                Msg::Append {
                    term,
                    prev_index,
                    prev_term,
                    commit,
                    round,
                    entries,
                }
            }
            3 => Msg::AppendAck {
                term: r.word()?,
                success: r.bool()?,
                index: r.word()?,
                round: r.word()?,
            },
            4 => Msg::PreVote {
                term: r.word()?,
                last_log_index: r.word()?,
                last_log_term: r.word()?,
            },
            5 => Msg::PreVoteAck {
                term: r.word()?,
                granted: r.bool()?,
            },
            6 => {
                let (term, index, snap_term, round) = (r.word()?, r.word()?, r.word()?, r.word()?);
                let (offset, done) = (r.word()?, r.bool()?);
                let len = usize::try_from(r.word()?).ok()?;
                Msg::InstallSnapshot {
                    term,
                    index,
                    snap_term,
                    round,
                    offset,
                    done,
                    data: r.take(len)?.to_vec(),
                }
            }
            7 => Msg::SnapshotAck {
                term: r.word()?,
                index: r.word()?,
                offset: r.word()?,
                round: r.word()?,
            },
            8 => Msg::TimeoutNow { term: r.word()? },
            9 => Msg::ReadRequest {
                term: r.word()?,
                id: r.word()?,
            },
            10 => Msg::ReadReply {
                term: r.word()?,
                id: r.word()?,
                index: Some(r.word()?).filter(|&i| i > 0),
            },
            _ => return None,
        };
        r.0.is_empty().then_some(msg)
    }
}

/// The unread rest of a message. Every read fails on a short buffer.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }

    fn word(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn bool(&mut self) -> Option<bool> {
        match self.word()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }
}
