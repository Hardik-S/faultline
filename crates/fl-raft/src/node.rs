//! Leader election (Raft paper, Figure 2 and §5.2).
//!
//! The driver calls `tick` when `deadline()` has passed and `step` for each
//! message that arrives. The node sends through `Env::send`, and syncs its
//! term and vote (see `stable`) before sending anything that depends on them.

use crate::log::Log;
use crate::stable::{HardState, Stable};
use fl_env::{Env, Nanos, NodeId};
use std::collections::BTreeSet;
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Msg {
    RequestVote {
        term: u64,
        last_log_index: u64,
        last_log_term: u64,
    },
    Vote {
        term: u64,
        granted: bool,
    },
    /// Empty AppendEntries: a heartbeat.
    Append {
        term: u64,
    },
    AppendAck {
        term: u64,
    },
}

pub struct Node {
    cfg: Config,
    stable: Stable,
    log: Log,
    role: Role,
    /// Votes received in the current term, while a candidate.
    votes: BTreeSet<NodeId>,
    /// When to start an election, or for a leader, to send the next heartbeat.
    deadline: Nanos,
}

impl Node {
    /// Starts (or restarts after a crash) as a follower, with the term and
    /// vote it had synced.
    pub fn open(cfg: Config, env: &mut dyn Env) -> io::Result<Node> {
        let stable = Stable::open(env.disk())?;
        let log = Log::open(env.disk())?;
        let mut node = Node {
            cfg,
            stable,
            log,
            role: Role::Follower,
            votes: BTreeSet::new(),
            deadline: 0,
        };
        node.reset_election_timer(env);
        Ok(node)
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> u64 {
        self.stable.state().term
    }

    pub fn deadline(&self) -> Nanos {
        self.deadline
    }

    /// Call once `env.now() >= deadline()`.
    pub fn tick(&mut self, env: &mut dyn Env) -> io::Result<()> {
        if env.now() < self.deadline {
            return Ok(());
        }
        if self.role == Role::Leader {
            self.broadcast(env, &Msg::Append { term: self.term() });
            self.deadline = env.now() + self.cfg.heartbeat;
            return Ok(());
        }
        // Start an election: new term, vote for ourselves, durably, then ask.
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
            },
        );
        self.become_leader_if_won(env);
        Ok(())
    }

    pub fn step(&mut self, env: &mut dyn Env, from: NodeId, msg: &[u8]) -> io::Result<()> {
        let msg = Msg::decode(msg)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed raft message"))?;
        // Any message from a newer term: that term is now ours, with no vote
        // cast in it yet, and whatever we were, we are a follower in it.
        if msg.term() > self.term() {
            self.stable.set(
                env.disk(),
                HardState {
                    term: msg.term(),
                    voted_for: None,
                },
            )?;
            self.role = Role::Follower;
        }
        let term = self.term();
        match msg {
            Msg::RequestVote {
                term: t,
                last_log_index,
                last_log_term,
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
                    self.become_leader_if_won(env);
                }
            }
            Msg::Append { term: t } => {
                if t == term {
                    // A leader exists for our term, so it isn't us (the
                    // simulator checks that, so no assert here hides it).
                    self.role = Role::Follower;
                    self.reset_election_timer(env);
                }
                // A stale leader learns the newer term from this reply and steps down.
                send(env, from, &Msg::AppendAck { term });
            }
            Msg::AppendAck { .. } => {}
        }
        Ok(())
    }

    fn become_leader_if_won(&mut self, env: &mut dyn Env) {
        let cluster = self.cfg.peers.len() + 1;
        if self.role == Role::Candidate && self.votes.len() > cluster / 2 {
            self.role = Role::Leader;
            // Assert leadership at once, before any follower times out.
            self.deadline = env.now();
        }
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
impl Msg {
    fn term(&self) -> u64 {
        match *self {
            Msg::RequestVote { term, .. }
            | Msg::Vote { term, .. }
            | Msg::Append { term }
            | Msg::AppendAck { term } => term,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let (tag, fields): (u8, &[u64]) = match *self {
            Msg::RequestVote {
                term,
                last_log_index,
                last_log_term,
            } => (0, &[term, last_log_index, last_log_term]),
            Msg::Vote { term, granted } => (1, &[term, u64::from(granted)]),
            Msg::Append { term } => (2, &[term]),
            Msg::AppendAck { term } => (3, &[term]),
        };
        let mut out = vec![tag];
        for f in fields {
            out.extend_from_slice(&f.to_le_bytes());
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Option<Msg> {
        let (&tag, rest) = buf.split_first()?;
        let (words, tail) = rest.as_chunks::<8>();
        if !tail.is_empty() {
            return None;
        }
        let f: Vec<u64> = words.iter().map(|&w| u64::from_le_bytes(w)).collect();
        Some(match (tag, f.as_slice()) {
            (0, &[term, last_log_index, last_log_term]) => Msg::RequestVote {
                term,
                last_log_index,
                last_log_term,
            },
            (1, &[term, granted @ (0 | 1)]) => Msg::Vote {
                term,
                granted: granted == 1,
            },
            (2, &[term]) => Msg::Append { term },
            (3, &[term]) => Msg::AppendAck { term },
            _ => return None,
        })
    }
}
