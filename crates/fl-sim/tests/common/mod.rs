#![allow(dead_code)] // each test binary uses part of the helper

//! A hand-driven cluster for the Raft tests: every message arrives 1 ms after
//! it is sent, in order, unless its link is cut. The campaign in
//! `fl_sim::raft` covers the lossy network; these pin down the mechanics.

use fl_raft::log::{Entry, Log};
use fl_raft::node::{Config, Msg, Node, Role};
use fl_raft::stable::{HardState, Stable};
use fl_sim::SimEnv;
use std::collections::BTreeSet;
use std::io;

pub const MS: u64 = 1_000_000;

pub struct Cluster {
    pub envs: Vec<SimEnv>,
    pub nodes: Vec<Node>,
    /// `(from, to)` links that drop everything.
    pub cut: BTreeSet<(u32, u32)>,
    /// How far each node's clock moves per real millisecond: `MS` keeps it
    /// in step, `MS / 4` makes it run at a quarter speed.
    pub clock_step: Vec<u64>,
    /// Messages delivered so far.
    pub delivered: u64,
    /// The entry sizes in each AppendEntries delivered so far.
    pub appends: Vec<Vec<usize>>,
}

impl Cluster {
    /// `logs[i]` is written to node `i`'s disk before it starts.
    pub fn new(logs: &[&[u64]]) -> Cluster {
        Cluster::with_terms(&vec![0; logs.len()], logs)
    }

    /// As `new`, and node `i` also starts in term `terms[i]`.
    pub fn with_terms(terms: &[u64], logs: &[&[u64]]) -> Cluster {
        let n = logs.len() as u32;
        let mut envs: Vec<SimEnv> = (0..n).map(|i| SimEnv::new(u64::from(i))).collect();
        let nodes = envs
            .iter_mut()
            .enumerate()
            .map(|(i, env)| {
                let entries: Vec<Entry> = logs[i]
                    .iter()
                    .map(|&term| Entry { term, data: vec![] })
                    .collect();
                let mut log = Log::open(&mut env.disk).unwrap();
                log.append(&mut env.disk, 0, &entries).unwrap();
                let mut stable = Stable::open(&mut env.disk).unwrap();
                let hard = HardState {
                    term: terms[i],
                    voted_for: None,
                };
                stable.set(&mut env.disk, hard).unwrap();
                let cfg = Config {
                    id: i as u32,
                    peers: (0..n).filter(|&p| p != i as u32).collect(),
                    election_timeout: 150 * MS,
                    heartbeat: 30 * MS,
                    max_batch: 64,
                    max_bytes: 16,
                };
                Node::open(cfg, env).unwrap()
            })
            .collect();
        Cluster {
            envs,
            nodes,
            cut: BTreeSet::new(),
            clock_step: vec![MS; n as usize],
            delivered: 0,
            appends: Vec::new(),
        }
    }

    /// Node `i` loses power (unsynced writes may be lost or torn) and
    /// restarts from its disk.
    pub fn restart(&mut self, i: usize) {
        let n = self.nodes.len() as u32;
        let env = &mut self.envs[i];
        env.crash();
        let cfg = Config {
            id: i as u32,
            peers: (0..n).filter(|&p| p != i as u32).collect(),
            election_timeout: 150 * MS,
            heartbeat: 30 * MS,
            max_batch: 64,
            max_bytes: 16,
        };
        self.nodes[i] = Node::open(cfg, env).unwrap();
    }

    /// Runs for `ms` simulated milliseconds, a millisecond at a time.
    pub fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            let mut mail = Vec::new();
            for (i, (env, node)) in self.envs.iter_mut().zip(&mut self.nodes).enumerate() {
                env.now += self.clock_step[i];
                node.tick(env).unwrap();
                mail.extend(env.outbox.drain(..).map(|(to, m)| (i as u32, to, m)));
            }
            while !mail.is_empty() {
                for (from, to, m) in std::mem::take(&mut mail) {
                    if self.cut.contains(&(from, to)) {
                        continue;
                    }
                    let env = &mut self.envs[to as usize];
                    self.delivered += 1;
                    if let Some(Msg::Append { entries, .. }) = Msg::decode(&m) {
                        self.appends
                            .push(entries.iter().map(|e| e.data.len()).collect());
                    }
                    self.nodes[to as usize].step(env, from, &m).unwrap();
                    mail.extend(env.outbox.drain(..).map(|(t, m)| (to, t, m)));
                }
            }
        }
    }

    /// Node `i` saves `data`, the state as of `index`, as a snapshot. Every
    /// piece of it, unless a disk call fails.
    pub fn snapshot(&mut self, i: usize, index: u64, data: Vec<u8>) -> io::Result<()> {
        let (node, env) = (&mut self.nodes[i], &mut self.envs[i]);
        node.take_snapshot(env, index, data)?;
        while node.saving_snapshot() {
            node.save_snapshot_piece(env)?;
        }
        Ok(())
    }

    /// Cuts node `i` off from everyone, both ways.
    pub fn isolate(&mut self, i: u32) {
        for p in 0..self.nodes.len() as u32 {
            self.cut.insert((i, p));
            self.cut.insert((p, i));
        }
    }

    pub fn leaders(&self) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|&i| self.nodes[i].role() == Role::Leader)
            .collect()
    }

    pub fn leader(&self) -> usize {
        let leaders = self.leaders();
        assert_eq!(leaders.len(), 1, "one leader on a perfect network");
        leaders[0]
    }

    pub fn terms(&self, i: usize) -> Vec<u64> {
        let log = self.nodes[i].log();
        (1..=log.last_index())
            .map(|j| log.term_at(j).unwrap())
            .collect()
    }
}
