//! Raft campaign (D7, D8): a cluster on the simulated network, with nodes
//! crashing and restarting from their disks and values proposed on whoever
//! leads. Checked for the Raft paper's safety properties (Figure 3):
//! - election safety: at most one leader per term;
//! - state machine safety: no two nodes commit different entries at one index;
//! - leader completeness: a new leader holds every entry committed so far;
//!
//! and for progress: someone is elected and something commits.

use crate::SimDisk;
use crate::net::{Message, Net, NetFaults};
use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use fl_raft::log::Entry;
use fl_raft::node::{Config, Node, Role};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, btree_map};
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
    /// Committed entries of this node already compared with `committed`.
    checked: u64,
}

fn config(id: NodeId, n: u32, max_batch: usize) -> Config {
    Config {
        id,
        peers: (0..n).filter(|&p| p != id).collect(),
        election_timeout: 150 * MS,
        heartbeat: 30 * MS,
        max_batch,
    }
}

/// Runs an `n`-node cluster for 20 simulated seconds on a lossy network (5%
/// dropped, 5% duplicated, 0.1 ms to 100 ms heavy-tailed delays), crashing a
/// random node on 1% of events for up to a second. Each seed draws an
/// AppendEntries batch size from 1 to 64. With `lying_fsync`, a crash
/// can roll back a node's term, vote and log. A leader proposes a fresh value
/// on 20% of the events it handles. On 0.5% of events the partition changes:
/// it heals, or one link is cut one way, or one node is cut off both ways,
/// or the cluster splits in two.
///
/// Returns a hash of the event trace, or the first violation.
pub fn run_raft(seed: u64, n: u32, lying_fsync: bool) -> Result<u64, String> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    // Small batches split a new leader's inherited entries from its no-op,
    // the only way an old-term entry gets acked on its own (Figure 8).
    let max_batch = rng.random_range(1..=64);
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
            checked: 0,
        })
        .collect();
    // Term -> the node that led it. Election safety: never two in one term.
    let mut leaders: BTreeMap<u64, NodeId> = BTreeMap::new();
    // Index -> the entry committed there and the term it was committed in, as
    // first seen. A leader commits before anyone learns it from it, and the
    // check below runs right after the leader's commit, so the first sighting
    // is the leader's and its term is the committing term.
    let mut committed: BTreeMap<u64, (Entry, u64)> = BTreeMap::new();
    let mut proposed: u64 = 0;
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
                None => Node::open(config(due as NodeId, n, max_batch), &mut env).map(|node| {
                    slot.node = Some(node);
                    slot.checked = 0; // the commit index restarts at 0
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

        let slot = &mut slots[id as usize];
        if let Some(node) = slot.node.as_mut()
            && node.role() == Role::Leader
        {
            let term = node.term();
            match leaders.entry(term) {
                btree_map::Entry::Occupied(first) if *first.get() != id => {
                    let first = *first.get();
                    return Err(fail(
                        now,
                        format!("nodes {first} and {id} both led term {term}"),
                    ));
                }
                btree_map::Entry::Occupied(_) => {}
                btree_map::Entry::Vacant(v) => {
                    v.insert(id);
                    // Only terms before this one count (Figure 3). A vote
                    // delayed in the network can still elect a leader of an
                    // older term after a newer term has committed entries.
                    let log = node.log();
                    if let Some((&i, (_, t))) = committed.iter().find(|&(&i, (e, t))| {
                        *t < term && log.entries_from(i, 1).first() != Some(e)
                    }) {
                        return Err(fail(
                            now,
                            format!(
                                "node {id} leads term {term} without entry {i}, committed in term {t}"
                            ),
                        ));
                    }
                }
            }
            if rng.random_bool(0.2) {
                proposed += 1;
                let mut env = NodeEnv {
                    now,
                    rng: &mut rng,
                    disk: &mut slot.disk,
                    outbox: Vec::new(),
                };
                node.propose(&mut env, proposed.to_le_bytes().to_vec())
                    .map_err(|e| fail(now, format!("node {id}: {e}")))?;
                ("propose", now, id, proposed).hash(&mut trace);
                for (to, payload) in env.outbox {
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
            }
        }
        if let Some(node) = &slot.node {
            for i in slot.checked + 1..=node.commit_index() {
                let e = &node.log().entries_from(i, 1)[0];
                let (first, _) = committed
                    .entry(i)
                    .or_insert_with(|| (e.clone(), node.term()));
                if first != e {
                    return Err(fail(
                        now,
                        format!("node {id} committed {e:?} at {i}, another node {first:?}"),
                    ));
                }
            }
            slot.checked = slot.checked.max(node.commit_index());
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

        if rng.random_bool(0.005) {
            net.heal();
            let kind = rng.random_range(0..4);
            match kind {
                0 => {} // stay healed
                1 => {
                    let (a, b) = (rng.random_range(0..n), rng.random_range(0..n));
                    if a != b {
                        net.cut(a, b);
                    }
                }
                2 => {
                    let a = rng.random_range(0..n);
                    for b in (0..n).filter(|&b| b != a) {
                        net.cut(a, b);
                        net.cut(b, a);
                    }
                }
                _ => {
                    let side: Vec<bool> = (0..n).map(|_| rng.random_bool(0.5)).collect();
                    for a in 0..n {
                        for b in (0..n).filter(|&b| side[a as usize] != side[b as usize]) {
                            net.cut(a, b);
                        }
                    }
                }
            }
            ("partition", now, kind).hash(&mut trace);
        }
    }
    if leaders.is_empty() {
        return Err(fail(now, "no leader was ever elected".into()));
    }
    if committed.is_empty() {
        return Err(fail(now, "nothing was ever committed".into()));
    }
    (leaders.len(), committed.len()).hash(&mut trace);
    Ok(trace.finish())
}
