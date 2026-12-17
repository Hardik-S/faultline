//! Replication on a perfect network, driven by hand: every message arrives
//! 1 ms after it is sent, in order. The campaign in `fl_sim::raft` covers the
//! lossy network; these pin down the mechanics.

use fl_raft::log::{Entry, Log};
use fl_raft::node::{Config, Node, Role};
use fl_sim::SimEnv;

const MS: u64 = 1_000_000;

struct Cluster {
    envs: Vec<SimEnv>,
    nodes: Vec<Node>,
}

impl Cluster {
    /// `logs[i]` is written to node `i`'s disk before it starts.
    fn new(logs: &[&[u64]]) -> Cluster {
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
                let cfg = Config {
                    id: i as u32,
                    peers: (0..n).filter(|&p| p != i as u32).collect(),
                    election_timeout: 150 * MS,
                    heartbeat: 30 * MS,
                };
                Node::open(cfg, env).unwrap()
            })
            .collect();
        Cluster { envs, nodes }
    }

    /// Runs for `ms` simulated milliseconds, a millisecond at a time.
    fn run(&mut self, ms: u64) {
        for _ in 0..ms {
            let mut mail = Vec::new();
            for (i, (env, node)) in self.envs.iter_mut().zip(&mut self.nodes).enumerate() {
                env.now += MS;
                node.tick(env).unwrap();
                mail.extend(env.outbox.drain(..).map(|(to, m)| (i as u32, to, m)));
            }
            while !mail.is_empty() {
                for (from, to, m) in std::mem::take(&mut mail) {
                    let env = &mut self.envs[to as usize];
                    self.nodes[to as usize].step(env, from, &m).unwrap();
                    mail.extend(env.outbox.drain(..).map(|(t, m)| (to, t, m)));
                }
            }
        }
    }

    fn leader(&self) -> usize {
        let leaders: Vec<usize> = (0..self.nodes.len())
            .filter(|&i| self.nodes[i].role() == Role::Leader)
            .collect();
        assert_eq!(leaders.len(), 1, "one leader on a perfect network");
        leaders[0]
    }

    fn terms(&self, i: usize) -> Vec<u64> {
        let log = self.nodes[i].log();
        (1..=log.last_index())
            .map(|j| log.term_at(j).unwrap())
            .collect()
    }
}

/// A leader's proposals reach every log and every node's commit index.
#[test]
fn proposals_commit_everywhere() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    for v in 0..100u32 {
        let env = &mut c.envs[l];
        let index = c.nodes[l].propose(env, v.to_le_bytes().to_vec()).unwrap();
        assert!(index.is_some());
    }
    c.run(100);
    for i in 0..3 {
        // The leader's no-op, then the 100 proposals.
        assert_eq!(c.nodes[i].log().last_index(), 101, "node {i}");
        assert_eq!(c.nodes[i].commit_index(), 101, "node {i}");
        assert_eq!(c.terms(i), c.terms(l));
    }
    let f = (l + 1) % 3;
    assert_eq!(c.nodes[f].propose(&mut c.envs[f], vec![]).unwrap(), None);
}

/// Node 0 holds an uncommitted suffix from term 2 that nobody else has. Nodes
/// 1 and 2 have a longer term-3 log, so one of them leads and node 0's suffix
/// is replaced by the leader's.
#[test]
fn leader_overwrites_a_conflicting_suffix() {
    let mut c = Cluster::new(&[&[1, 2, 2, 2, 2], &[1, 3, 3], &[1, 3, 3]]);
    c.run(600);
    let l = c.leader();
    assert_ne!(l, 0, "node 0's log is behind, so it can't win");
    assert_eq!(c.terms(0), c.terms(l));
    assert_eq!(&c.terms(0)[..3], [1, 3, 3]);
    assert_eq!(c.nodes[0].commit_index(), c.nodes[l].log().last_index());
}

/// A new leader with no client writes still commits the entries it inherited
/// from earlier terms, through the no-op it appends in its own term (§5.4.2:
/// it may not commit them by counting replicas alone).
#[test]
fn inherited_entries_commit_through_the_noop() {
    let mut c = Cluster::new(&[&[1, 2], &[1, 2], &[1]]);
    c.run(600);
    let l = c.leader();
    assert_ne!(l, 2);
    let log = c.nodes[l].log();
    assert_eq!(log.term_at(3), Some(c.nodes[l].term()), "no-op at 3");
    assert_eq!(c.nodes[l].commit_index(), 3);
}
