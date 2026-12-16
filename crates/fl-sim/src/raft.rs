//! Raft election campaign (D7, D8): a cluster on the simulated network, with
//! nodes crashing and restarting from their disks, checked for election
//! safety (at most one leader per term) and for electing anyone at all.

use crate::SimDisk;
use crate::net::{Message, Net, NetFaults};
use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use fl_raft::node::{Config, Node, Role};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

const MS: Nanos = 1_000_000;
/// Simulated time per run.
const RUN: Nanos = 20_000 * MS;

/// One node's view of the world during one call: shared clock and rng, its own
/// disk, and an outbox the driver moves onto the network afterwards.
struct NodeEnv<'a> {
    now: Nanos,
    rng: &'a mut ChaCha8Rng,
    disk: &'a mut SimDisk,
    outbox: Vec<(NodeId, Vec<u8>)>,
}

impl Env for NodeEnv<'_> {
    fn now(&self) -> Nanos {
        self.now
    }
    fn rng(&mut self) -> &mut dyn RngCore {
        self.rng
    }
    fn disk(&mut self) -> &mut dyn Disk {
        self.disk
    }
    fn send(&mut self, to: NodeId, msg: Vec<u8>) {
        self.outbox.push((to, msg));
    }
}

struct Slot {
    disk: SimDisk,
    /// `None` while crashed.
    node: Option<Node>,
    /// When a crashed node comes back.
    restart_at: Nanos,
}

fn config(id: NodeId, n: u32) -> Config {
    Config {
        id,
        peers: (0..n).filter(|&p| p != id).collect(),
        election_timeout: 150 * MS,
        heartbeat: 30 * MS,
    }
}

/// Runs an `n`-node cluster for 20 simulated seconds on a lossy network (5%
/// dropped, 5% duplicated, 0.1 ms to 100 ms heavy-tailed delays), crashing a
/// random node on 1% of events for up to a second. With `lying_fsync`, a crash
/// can roll back a node's term and vote.
///
/// Returns a hash of the event trace, or the first violation.
pub fn run_election(seed: u64, n: u32, lying_fsync: bool) -> Result<u64, String> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut net = Net::new(NetFaults {
        drop: 0.05,
        duplicate: 0.05,
        min_delay: MS / 10,
        max_delay: 100 * MS,
    });
    let mut trace = DefaultHasher::new();
    let fail = |now: Nanos, what: String| format!("seed {seed} t={}ms: {what}", now / MS);
    let mut slots: Vec<Slot> = (0..n)
        .map(|_| Slot {
            disk: SimDisk {
                lying_fsync,
                ..SimDisk::default()
            },
            node: None,
            restart_at: 0,
        })
        .collect();
    // Term -> the node that led it. Election safety: never two in one term.
    let mut leaders: BTreeMap<u64, NodeId> = BTreeMap::new();
    let mut now = 0;
    while now < RUN {
        // Next event: a restart, a message arriving, or a node's deadline.
        let (at, due) = slots
            .iter()
            .enumerate()
            .map(|(i, s)| (s.node.as_ref().map_or(s.restart_at, Node::deadline), i))
            .min()
            .expect("cluster is not empty");
        let msg = net.next_at().filter(|&m| m <= at);
        now = msg.unwrap_or(at);
        let (id, result, outbox) = if msg.is_some() {
            let (_, m) = net.deliver().expect("next_at said a message is in flight");
            let slot = &mut slots[m.to as usize];
            let Some(node) = slot.node.as_mut() else {
                continue; // sent to a crashed node: lost
            };
            let mut env = NodeEnv {
                now,
                rng: &mut rng,
                disk: &mut slot.disk,
                outbox: Vec::new(),
            };
            let r = node.step(&mut env, m.from, &m.payload);
            ("step", now, m.from, m.to).hash(&mut trace);
            (m.to, r, env.outbox)
        } else {
            let slot = &mut slots[due];
            let mut env = NodeEnv {
                now,
                rng: &mut rng,
                disk: &mut slot.disk,
                outbox: Vec::new(),
            };
            let r = match slot.node.as_mut() {
                Some(node) => node.tick(&mut env),
                None => Node::open(config(due as NodeId, n), &mut env).map(|node| {
                    slot.node = Some(node);
                }),
            };
            ("tick", now, due).hash(&mut trace);
            (due as NodeId, r, env.outbox)
        };
        result.map_err(|e| fail(now, format!("node {id}: {e}")))?;
        for (to, payload) in outbox {
            net.send(
                &mut rng,
                now,
                Message {
                    from: id,
                    to,
                    payload,
                },
            );
        }

        if let Some(node) = &slots[id as usize].node
            && node.role() == Role::Leader
        {
            let term = node.term();
            let first = *leaders.entry(term).or_insert(id);
            if first != id {
                return Err(fail(
                    now,
                    format!("nodes {first} and {id} both led term {term}"),
                ));
            }
        }

        // Crash a random node now and then; it restarts from its disk later.
        if rng.random_bool(0.01) {
            let victim = &mut slots[rng.random_range(0..n) as usize];
            if victim.node.take().is_some() {
                victim.disk.crash(&mut rng);
                victim.restart_at = now + rng.random_range(MS..1_000 * MS);
                ("crash", now).hash(&mut trace);
            }
        }
    }
    if leaders.is_empty() {
        return Err(fail(now, "no leader was ever elected".into()));
    }
    leaders.len().hash(&mut trace);
    Ok(trace.finish())
}
