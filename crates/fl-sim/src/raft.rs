//! Raft campaign (D7, D8): a cluster on the simulated network, with nodes
//! crashing and restarting from their disks and values proposed on whoever
//! leads. Checked for the Raft paper's safety properties (Figure 3):
//! - election safety: at most one leader per term;
//! - state machine safety: no two nodes commit different entries at one index;
//! - leader completeness: a new leader holds every entry committed so far;
//!
//! and for progress: someone is elected and something commits.
//!
//! Liveness (D8): after `RUN` the faults stop. The network heals and stops
//! dropping and duplicating, nothing crashes or pauses, and clients send
//! nothing new. Every request still pending must then be answered within
//! `SETTLE`.
//!
//! The values proposed are KV commands from simulated clients, applied by a
//! `fl_kv::Replica` on every node. Gets skip the log: the leader confirms
//! them with ReadIndex, and the node asked answers from its own replica,
//! leader or not (D5, D16). At the end, what
//! the clients saw is checked for linearizability with `fl_check` (D8).
//!
//! Every node snapshots its replica each few dozen applied entries and
//! compacts its log (D5), so a node that was down or cut off for long
//! catches up through InstallSnapshot.

use crate::SimDisk;
use crate::net::{Message, Net, NetFaults};
use fl_check::Event;
use fl_env::{Disk, Env, Nanos, NodeId, RngCore};
use fl_kv::{Command, Kv, Op, Outcome, Replica, Reply, Request};
use fl_raft::log::Entry;
use fl_raft::node::{Config, Node, Role};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, BTreeSet, btree_map};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;

const MS: Nanos = 1_000_000;
/// Simulated time per run.
const RUN: Nanos = 20_000 * MS;
/// How long the healed cluster gets to answer every pending request. A
/// crashed node is back within 1 s and a pause ends within 0.5 s, then an
/// election takes a few timeouts and a client retries every 0.3 s.
const SETTLE: Nanos = 5_000 * MS;
const CLIENTS: u64 = 3;
const KEYS: [&str; 3] = ["a", "b", "c"];
/// How long a client waits for an answer before retrying on another node.
const CLIENT_TIMEOUT: Nanos = 300 * MS;
/// Long enough for other clients to write in between.
const TEAR: Nanos = 100 * MS;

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

/// A node's own monotonic clock (D7): `offset + real * rate / 1000`. Nodes
/// disagree on the time and on how long a timeout lasts. It never runs
/// backwards, which `Env::now` promises, but it can jump ahead: the campaign
/// then raises `offset`.
#[derive(Clone, Copy)]
pub struct Clock {
    pub offset: Nanos,
    /// Ticks per 1,000 real ones.
    pub rate: u64,
}

impl Clock {
    /// What the node reads at real time `t`.
    pub fn local(self, t: Nanos) -> Nanos {
        self.offset + (u128::from(t) * u128::from(self.rate) / 1000) as Nanos
    }

    /// The first real time at which the node reads at least `local`.
    pub fn real(self, local: Nanos) -> Nanos {
        let d = u128::from(local.saturating_sub(self.offset));
        d.saturating_mul(1000).div_ceil(u128::from(self.rate)) as Nanos
    }
}

/// What a key holds, if anything.
type Value = Option<Vec<u8>>;

/// What `Request::id` returns.
type RequestId = (u64, u64);

struct Slot {
    disk: SimDisk,
    clock: Clock,
    /// A stop-the-world pause (D7) lasts until this real time: the node
    /// handles no timer, message or request before it.
    paused_until: Nanos,
    /// `None` while crashed.
    node: Option<Node>,
    /// When a crashed node comes back. `Nanos::MAX` for a node taken out
    /// because its disk rotted.
    restart_at: Nanos,
    /// Committed entries of this node already compared with `committed`.
    checked: u64,
    /// The node's snapshot index as of the last event, to count the
    /// snapshots it was sent (InstallSnapshot) apart from its own.
    snap_index: u64,
    replica: Replica,
    /// ReadIndex reads started on this node, by read id: the request's id,
    /// and the keys.
    reads: BTreeMap<u64, (RequestId, Vec<Vec<u8>>)>,
    /// Reads the node confirmed, as `(read id, index)`, waiting for the
    /// replica to apply through `index`.
    ready: Vec<(u64, u64)>,
    /// With `torn_reads`, what each read in `reads` got for its first key,
    /// and when it gets the rest.
    torn: BTreeMap<u64, (Value, Nanos)>,
}

impl Slot {
    /// The node is gone, and restarts within a second. After power loss its
    /// disk keeps what it synced plus a torn tail. Half the time only the
    /// process dies, and the OS keeps the rest too. Returns which it was, for
    /// the fault log.
    fn go_down(&mut self, now: Nanos, rng: &mut ChaCha8Rng) -> &'static str {
        self.node = None;
        let killed = rng.random_bool(0.5);
        if killed {
            self.disk.kill();
        } else {
            self.disk.crash(rng);
        }
        self.restart_at = now + rng.random_range(MS..1_000 * MS);
        if killed { "kill" } else { "crash" }
    }
}

/// A simulated client: one request at a time, retried with the same `seq`
/// until some node answers it. Its requests cross the same network as the
/// nodes' messages (client `c` sends as node `n + c`): lost, duplicated and
/// late, so a node may get one long after the client moved on. Partitions
/// don't cut clients off.
struct Client {
    id: u64,
    /// Its session's id; `None` before it has one. It then opens one, and
    /// only once that is answered sends the request it has in flight.
    session: Option<u64>,
    seq: u64,
    /// `Request::id` of what it last sent, or `(0, 0)`, which is no
    /// request's, once its session has just opened.
    sent: (u64, u64),
    /// Whether the request in flight reads every key at once. The history
    /// then has a get for each, from the index in `waiting` on.
    many: bool,
    /// When the client next acts: sends a new request, or retries.
    at: Nanos,
    /// The request in flight: its index in the history, and the node it was
    /// last sent to, the only node whose answer the client will take.
    waiting: Option<(usize, NodeId)>,
    /// The node it asks first: the last one that answered, as a real client
    /// (fl-server's) does. Asking at random would waste most of a run on
    /// nodes that don't lead.
    leader: NodeId,
}

impl Client {
    /// The history index of what the client is waiting for, if `request` is
    /// what it last sent, to node `id`.
    fn wants(&self, request: (u64, u64), id: NodeId) -> Option<usize> {
        let (index, to) = self.waiting?;
        (to == id && request == self.sent).then_some(index)
    }
}

/// Faults beyond the network and crashes every run has. Each one breaks a
/// guarantee, so with it on, seeds should fail: that is how the checks are
/// shown to have teeth.
#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    /// A crash can roll back what a node synced: its term, vote and log.
    pub lying_fsync: bool,
    /// A client retries under a new `seq`, so the session table can't tell
    /// the retry from a new request, and a write that had committed lands
    /// twice (what D6 prevents).
    pub retry_with_new_seq: bool,
    /// Any live node answers a get at once from its own replica, without
    /// ReadIndex: a follower behind the leader, or a deposed leader, serves
    /// a stale value (what D5's ReadIndex prevents).
    pub stale_reads: bool,
    /// A leader answers a get without a round, while its lease lasts by its
    /// own clock (`Node::lease_read`). Another node may lead by then: one it
    /// handed over to, or one elected while the clocks disagreed (why D5 has
    /// no lease reads).
    pub lease_reads: bool,
    /// A read of all keys takes the first one's value once it may, and the
    /// others' `TEAR` later. Each value was current while the read ran,
    /// so only the check for one moment can tell.
    pub torn_reads: bool,
    /// A node answers a read once the leader has confirmed it, without
    /// waiting for its replica to reach the read's index. A follower is
    /// often behind, so it serves a stale value (what D16 has it wait for).
    pub unapplied_reads: bool,
    /// Snapshots keep the data but not the session table, so a node that
    /// loads one refuses, as expired, writes the other replicas apply (what
    /// `Kv::snapshot` documents).
    pub snapshot_without_sessions: bool,
    /// A client never times out: it waits for the node it asked, however
    /// long, so a request sent to a node that then crashes, pauses past its
    /// leadership, or loses an election is never answered (what the
    /// liveness check catches).
    pub no_client_timeout: bool,
}

/// What a passing run reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    /// A hash of the event trace: equal for the same seed (D3).
    pub trace: u64,
    /// Snapshots installed from a leader, over all nodes.
    pub installs: u64,
    /// Requests the clients made, all checked for linearizability. A read
    /// of many keys counts once for each.
    pub ops: u64,
    /// Reads a node answered that wasn't leading. One of many keys counts
    /// once.
    pub follower_reads: u64,
    /// Requests given up because their session had expired.
    pub expired: u64,
    /// Requests still pending when the faults stopped, all answered since.
    pub settled: u64,
}

/// Every state the keys were in, from the log all nodes agree on: their
/// values before the first entry and after each. The history is checked
/// one key at a time, so it can't tell whether the values of a read of all
/// keys were ever there together (D15).
fn states(committed: &BTreeMap<u64, (Entry, u64)>) -> Result<BTreeSet<Vec<Value>>, String> {
    let mut kv = Kv::default();
    let mut states = BTreeSet::from([KEYS.map(|_| None).to_vec()]);
    for (at, (&i, (entry, _))) in (1..).zip(committed) {
        if i != at {
            return Err(format!("no node was seen to commit entry {at}"));
        }
        if let Some(request) = Request::decode(&entry.data) {
            kv.apply(i, &request);
        }
        states.insert(
            KEYS.map(|k| kv.get(k.as_bytes()).map(<[u8]>::to_vec))
                .to_vec(),
        );
    }
    Ok(states)
}

/// Sends a node's answer to a request back over the client's link:
/// lost at the network's drop rate, so the client times out and retries
/// (and the session table answers the retry), or delivered after one of
/// the network's delays, which is when the client sees it complete.
/// `events` starts with the request's own.
fn answer(
    client: &mut Client,
    events: &mut [Event],
    reply: Reply,
    now: Nanos,
    net: &Net,
    rng: &mut ChaCha8Rng,
) {
    if rng.random_bool(net.faults.drop) {
        return;
    }
    let at = now + net.delay(rng);
    let replies = match reply {
        Reply::Values(values) => values.into_iter().map(Reply::Value).collect(),
        one => vec![one],
    };
    for (e, reply) in events.iter_mut().zip(replies) {
        e.complete = Some(at);
        e.result = Some(reply);
    }
    client.waiting = None;
    client.at = at + rng.random_range(0..50 * MS);
}

fn config(id: NodeId, n: u32, max_batch: usize, max_bytes: usize) -> Config {
    Config {
        id,
        peers: (0..n).filter(|&p| p != id).collect(),
        election_timeout: 150 * MS,
        heartbeat: 30 * MS,
        max_batch,
        max_bytes,
    }
}

/// Runs an `n`-node cluster for 20 simulated seconds on a lossy network (5%
/// dropped, 5% duplicated, 0.1 ms to 100 ms heavy-tailed delays), crashing a
/// random node on 1% of events for up to a second: half the time at once,
/// between two calls into it, and half the time inside a later call, at one
/// of its next 16 disk operations. Half the crashes are power losses, and
/// half kill only the process. Each seed draws an
/// AppendEntries batch size from 1 to 64. On a fifth of crashes, if no disk
/// has rotted yet this run, one bit of the victim's synced data flips before
/// it restarts (D7): the node must refuse to open it, and it then stays down,
/// as an operator would take it out, while a majority keeps intact disks.
/// Each node runs on its own clock, from a random offset at 0.8x to 1.25x
/// real speed, so timeouts differ by up to 1.56x between nodes, and on 0.5%
/// of events a random node pauses for up to 500 ms, like a stop-the-world GC.
/// On another 0.5% a random node's clock jumps up to 2 s ahead.
/// Three clients run gets, puts, deletes and cas on three keys, and reads
/// of all three at once. On 0.5% of
/// events the partition changes: it heals, or one link is cut one way, or one
/// node is cut off both ways, or the cluster splits in two.
///
/// Each node snapshots its replica every 5 to 40 applied entries (drawn per
/// seed) and compacts its log behind it. A message carries at most 16
/// to 512 bytes (also drawn per seed) of entries or of a snapshot.
///
/// Then the faults stop, and every request still pending must be answered
/// within 5 simulated seconds.
///
/// Returns the trace hash and how often InstallSnapshot ran, or the first
/// violation. If a disk rotted, the violation says where: the likely cause.
pub fn run_raft(seed: u64, n: u32, faults: Faults) -> Result<Run, String> {
    run_raft_limited(seed, n, faults, None).map_err(|f| f.error)
}

/// A failed run: the violation, and every fault injected before it, in
/// order, one line each (`t=812ms crash node 2, back at t=1310ms`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub error: String,
    pub faults: Vec<String>,
}

/// `run_raft`, injecting at most `max_faults` crashes, rots, pauses, clock
/// jumps, handovers and partition changes. The decision to inject is still drawn after the
/// budget runs out, so the run is the unlimited one exactly up to the
/// first fault it skips. The network's own drops, duplicates and delays
/// are not counted: they are the weather, not events.
pub fn run_raft_limited(
    seed: u64,
    n: u32,
    faults: Faults,
    max_faults: Option<usize>,
) -> Result<Run, Failure> {
    let mut rotted = None;
    let mut log = Vec::new();
    run(seed, n, faults, max_faults, &mut log, &mut rotted).map_err(|e| Failure {
        error: match rotted {
            Some((node, file, at)) => {
                format!("{e}\n  (node {node}'s {file} rotted at byte {at})")
            }
            None => e,
        },
        faults: log,
    })
}

/// A failing seed cut down to the fewest faults that still make it fail:
/// the budget, and the failure under it. `None` if the seed passes.
///
/// Budgets are tried in order from 0, not by bisection: failing needn't be
/// monotone in the budget (one more fault can heal the partition that
/// caused the failure), so only the first failing budget is surely the
/// smallest. That is at most one run per fault of the full run.
// ponytail: keeps a prefix of the faults. Dropping faults from the middle
// too (delta debugging) could shrink further, but a skipped fault changes
// every later random draw, so the runs it tries are no longer the original.
pub fn shrink(seed: u64, n: u32, faults: Faults) -> Option<(usize, Failure)> {
    let full = run_raft_limited(seed, n, faults, None).err()?;
    let found = (0..full.faults.len()).find_map(|k| {
        run_raft_limited(seed, n, faults, Some(k))
            .err()
            .map(|f| (k, f))
    });
    Some(found.unwrap_or((full.faults.len(), full)))
}

/// `log`: each fault injected, as text. `rotted`: the one node whose disk
/// rotted, if any, and where.
fn run(
    seed: u64,
    n: u32,
    faults: Faults,
    max_faults: Option<usize>,
    log: &mut Vec<String>,
    rotted: &mut Option<(NodeId, String, usize)>,
) -> Result<Run, String> {
    let room = |log: &Vec<String>| max_faults.is_none_or(|m| log.len() < m);
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    // Small batches split a new leader's inherited entries from its no-op,
    // the only way an old-term entry gets acked on its own (Figure 8).
    let max_batch = rng.random_range(1..=64);
    let snap_every = rng.random_range(5..=40);
    // A few hundred bytes hold a whole snapshot here, so most take several
    // chunks, and the smallest bounds hold an append to an entry or two.
    let bytes = rng.random_range(16..=512);
    // Short, so that sessions expire while their clients still retry.
    let idle = rng.random_range(5..=40);
    let mut installs = 0;
    let mut expired = 0;
    let mut follower_reads = 0;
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
            clock: Clock {
                offset: rng.random_range(0..1_000 * MS),
                rate: rng.random_range(800..=1250),
            },
            paused_until: 0,
            disk: SimDisk {
                lying_fsync: faults.lying_fsync,
                ..SimDisk::default()
            },
            node: None,
            restart_at: 0,
            checked: 0,
            snap_index: 0,
            replica: Replica::default(),
            reads: BTreeMap::new(),
            ready: Vec::new(),
            torn: BTreeMap::new(),
        })
        .collect();
    let mut clients: Vec<Client> = (0..CLIENTS)
        .map(|id| Client {
            id,
            session: None,
            seq: 0,
            sent: (0, 0),
            many: false,
            at: 0,
            waiting: None,
            leader: 0,
        })
        .collect();
    let mut history: Vec<Event> = Vec::new();
    // The last value written to each key, so a cas sometimes expects the
    // right thing. Workload only: nothing checks against it.
    let mut latest: BTreeMap<&str, Option<Vec<u8>>> = BTreeMap::new();
    // Term -> the node that led it. Election safety: never two in one term.
    let mut leaders: BTreeMap<u64, NodeId> = BTreeMap::new();
    // Index -> the entry committed there and the term it was committed in, as
    // first seen. A leader commits before anyone learns it from it, and the
    // check below runs right after the leader's commit, so the first sighting
    // is the leader's and its term is the committing term.
    let mut committed: BTreeMap<u64, (Entry, u64)> = BTreeMap::new();
    // Where the history has the gets of each read of all keys.
    let mut views: Vec<usize> = Vec::new();
    let mut now = 0;
    let mut healed = false;
    let mut settled = 0;
    while now < RUN + SETTLE {
        if now >= RUN && !healed {
            healed = true;
            net.heal();
            net.faults.drop = 0.0;
            net.faults.duplicate = 0.0;
            for s in &mut slots {
                s.disk.die_after = None;
                s.disk.fail_after = None;
            }
            settled = clients.iter().filter(|c| c.waiting.is_some()).count() as u64;
            ("heal", now).hash(&mut trace);
        }
        if healed && clients.iter().all(|c| c.waiting.is_none()) {
            break; // every request answered: nothing left to wait for
        }
        // Next event: a restart, a node's deadline, a client acting, or a
        // message arriving.
        let (at, due) = slots
            .iter()
            .enumerate()
            .map(|(i, s)| {
                // A deadline of "now" (a new leader's first heartbeat) can
                // round to just before now; it is due at once, not earlier.
                let at = s
                    .node
                    .as_ref()
                    .map_or(s.restart_at, |nd| s.clock.real(nd.deadline()).max(now))
                    .max(s.paused_until);
                (at, i)
            })
            .min()
            .expect("cluster is not empty");
        let (client_at, c) = clients
            .iter()
            .enumerate()
            .map(|(c, cl)| (cl.at, c))
            .min()
            .expect("there are clients");
        let at = at.min(client_at);
        let msg = net.next_at().filter(|&m| m <= at);
        now = msg.unwrap_or(at);
        if msg.is_none() && client_at == at {
            let client = &mut clients[c];
            let index = match client.waiting {
                Some((index, _)) => {
                    if client.sent != (0, 0) {
                        // Timed out, or told "not the leader": try the next
                        // node, as fl-server's client does. A random one can
                        // miss a healthy leader for all of `SETTLE`.
                        client.leader = (client.leader + 1) % n;
                        if faults.retry_with_new_seq {
                            client.seq += 1;
                        }
                    }
                    index
                }
                None if healed => {
                    client.at = Nanos::MAX; // sends nothing new
                    continue;
                }
                None => {
                    client.seq += 1;
                    if rng.random_bool(0.1) {
                        client.session = None; // left; a new client came
                    }
                    let key = KEYS[rng.random_range(0..KEYS.len())];
                    let value = format!("{}.{}", client.id, client.seq).into_bytes();
                    let op = match rng.random_range(0..10) {
                        0..4 => Op::Get(key.into()),
                        4..7 => Op::Put(key.into(), value.clone()),
                        7 => Op::Delete(key.into()),
                        _ => Op::Cas {
                            key: key.into(),
                            expect: if rng.random_bool(0.3) {
                                None
                            } else {
                                latest.get(key).cloned().flatten()
                            },
                            new: Some(value.clone()),
                        },
                    };
                    client.many = matches!(op, Op::Get(_)) && rng.random_bool(0.3);
                    match &op {
                        Op::Delete(_) => latest.insert(key, None),
                        Op::Get(_) => None,
                        _ => latest.insert(key, Some(value)),
                    };
                    let ops = if client.many {
                        KEYS.map(|key| Op::Get(key.into())).to_vec()
                    } else {
                        vec![op]
                    };
                    let first = history.len();
                    if client.many {
                        views.push(first);
                    }
                    history.extend(ops.into_iter().map(|op| Event {
                        client: client.id,
                        invoke: now,
                        complete: None,
                        op,
                        result: None,
                    }));
                    first
                }
            };
            let to = client.leader;
            client.waiting = Some((index, to));
            client.at = if faults.no_client_timeout {
                Nanos::MAX
            } else {
                now + CLIENT_TIMEOUT
            };
            let request = match client.session {
                _ if client.many => Request::GetMany {
                    nonce: rng.random(),
                    keys: KEYS.map(Into::into).to_vec(),
                },
                Some(session) => Request::Command(Command {
                    client: session,
                    seq: client.seq,
                    op: history[index].op.clone(),
                }),
                None => Request::Open {
                    nonce: rng.random(),
                    idle,
                },
            };
            client.sent = request.id();
            ("client", now, client.id, to).hash(&mut trace);
            let request = Message {
                from: n + client.id as NodeId,
                to,
                payload: request.encode(),
            };
            net.send(&mut rng, now, request);
            continue;
        }
        let (id, result, outbox) = if msg.is_some() {
            let (_, m) = net.deliver().expect("next_at said a message is in flight");
            let slot = &mut slots[m.to as usize];
            // A paused node finds what arrived meanwhile queued when it
            // resumes, all at once and possibly stale, as a real one would.
            if slot.node.is_some() && now < slot.paused_until {
                net.hold(slot.paused_until, m);
                continue;
            }
            let Some(node) = slot.node.as_mut() else {
                continue; // sent to a crashed node: lost
            };
            let mut env = NodeEnv {
                now: slot.clock.local(now),
                rng: &mut rng,
                disk: &mut slot.disk,
                outbox: Vec::new(),
            };
            ("step", now, m.from, m.to).hash(&mut trace);
            let r = if m.from < n {
                node.step(&mut env, m.from, &m.payload)
            } else {
                let request = Request::decode(&m.payload).expect("the network keeps bytes intact");
                let client = &mut clients[(m.from - n) as usize];
                let wanted = client.wants(request.id(), m.to);
                let get = match &request {
                    Request::Command(Command {
                        op: Op::Get(key), ..
                    }) => Some(vec![key.clone()]),
                    Request::GetMany { keys, .. } => Some(keys.clone()),
                    _ => None,
                };
                let taken = match get {
                    None => node.propose(&mut env, m.payload).map(|i| i.is_some()),
                    Some(keys) if faults.stale_reads => {
                        if let Some(index) = wanted {
                            let reply = slot.replica.kv.get_many(&keys);
                            answer(client, &mut history[index..], reply, now, &net, env.rng);
                        }
                        Ok(true)
                    }
                    // A get needs no log entry: ReadIndex confirms that the
                    // leader still leads, and this node's replica answers.
                    Some(keys) => {
                        let read = if faults.lease_reads {
                            node.lease_read(&mut env).map(|index| {
                                let read = env.rng.random();
                                slot.ready.push((read, index));
                                read
                            })
                        } else {
                            node.read_index(&mut env)
                        };
                        if let Some(read) = read {
                            slot.reads.insert(read, (request.id(), keys));
                        }
                        Ok(read.is_some())
                    }
                };
                // Not the leader: once the client hears so, it tries another
                // node. If that answer is lost, it times out.
                if matches!(taken, Ok(false))
                    && wanted.is_some()
                    && !env.rng.random_bool(net.faults.drop)
                {
                    client.at = now + net.delay(env.rng) + 10 * MS;
                }
                taken.map(|_| ())
            };
            (m.to, r, env.outbox)
        } else {
            let slot = &mut slots[due];
            let mut env = NodeEnv {
                now: slot.clock.local(now),
                rng: &mut rng,
                disk: &mut slot.disk,
                outbox: Vec::new(),
            };
            let r = match slot.node.as_mut() {
                Some(node) => node.tick(&mut env),
                None => match Node::open(config(due as NodeId, n, max_batch, bytes), &mut env) {
                    // Detected: take the node out for good.
                    Err(e)
                        if e.kind() == io::ErrorKind::InvalidData
                            && rotted.as_ref().is_some_and(|r| r.0 == due as NodeId) =>
                    {
                        slot.restart_at = Nanos::MAX;
                        Ok(())
                    }
                    r => r.map(|node| {
                        // The commit index restarts at the snapshot's.
                        slot.checked = node.commit_index();
                        slot.snap_index = node.snapshot().index;
                        slot.node = Some(node);
                        // It loads the snapshot and replays the log after it.
                        slot.replica = Replica::default();
                        slot.reads.clear(); // reads in flight died with it
                        slot.ready.clear();
                        slot.torn.clear();
                    }),
                },
            };
            ("tick", now, due).hash(&mut trace);
            (due as NodeId, r, env.outbox)
        };
        match result {
            // Power went out inside this call. What it had sent by then is
            // on the network all the same.
            // Or a disk call failed, and the node stopped, as it must.
            Err(_) if slots[id as usize].disk.stops_node() => {
                slots[id as usize].go_down(now, &mut rng);
                ("power", now, id).hash(&mut trace);
            }
            r => r.map_err(|e| fail(now, format!("node {id}: {e}")))?,
        }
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
                    // Entries up to the log's base are in its snapshot.
                    let log = node.log();
                    if let Some((&i, (_, t))) = committed.iter().find(|&(&i, (e, t))| {
                        *t < term && i > log.base() && log.entries_from(i, 1).first() != Some(e)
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
        }
        if let Some(node) = slot.node.as_mut() {
            if node.snapshot().index > slot.snap_index {
                installs += 1; // our own snapshots update snap_index below
                slot.snap_index = node.snapshot().index;
            }
            // An installed snapshot skips the entries it covers: they are
            // checked through the state they produced, which the clients'
            // linearizability check sees.
            let from = slot.checked.max(node.log().base());
            for i in from + 1..=node.commit_index() {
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

            // Answer clients waiting on this node for what it just applied.
            let applied = slot
                .replica
                .apply(&*node)
                .map_err(|e| fail(now, format!("node {id}: {e}")))?;
            for a in applied {
                let request = a.request.id();
                let Some((client, index)) = clients
                    .iter_mut()
                    .find_map(|c| c.wants(request, id).map(|index| (c, index)))
                else {
                    continue;
                };
                match a.outcome {
                    Outcome::Reply(reply) => {
                        answer(client, &mut history[index..], reply, now, &net, &mut rng);
                    }
                    // It sends the request it opened the session for once it
                    // hears. If it doesn't, it times out and opens another.
                    Outcome::Opened(session) if !rng.random_bool(net.faults.drop) => {
                        client.session = Some(session);
                        client.sent = (0, 0);
                        client.at = now + net.delay(&mut rng);
                    }
                    // Refused, but an earlier attempt may have been applied,
                    // and the client can't tell. It gives the request up,
                    // which stays pending in the history, and opens a new
                    // session for its next one.
                    Outcome::Expired if !rng.random_bool(net.faults.drop) => {
                        expired += 1;
                        client.session = None;
                        client.waiting = None;
                        client.at = now + net.delay(&mut rng);
                    }
                    Outcome::Opened(_) | Outcome::Expired | Outcome::Stale => {}
                }
            }

            // Begin a snapshot if one is due, and write one piece of it for
            // each event here, so other events and crashes come in between.
            let applied = slot.replica.applied();
            let mut env = NodeEnv {
                now: slot.clock.local(now),
                rng: &mut rng,
                disk: &mut slot.disk,
                outbox: Vec::new(),
            };
            let mut saved = Ok(());
            if node.snapshot_due(applied, snap_every) {
                let data = if faults.snapshot_without_sessions {
                    slot.replica.kv.without_sessions().snapshot()
                } else {
                    slot.replica.kv.snapshot()
                };
                saved = node.take_snapshot(&mut env, applied, data);
            }
            match saved.and_then(|()| node.save_snapshot_piece(&mut env)) {
                Err(_) if slot.disk.stops_node() => {
                    slot.go_down(now, &mut rng);
                    ("power", now, id).hash(&mut trace);
                    continue;
                }
                r => r.map_err(|e| fail(now, format!("node {id}: {e}")))?,
            }
            if node.snapshot().index > slot.snap_index {
                slot.snap_index = node.snapshot().index;
                ("snapshot", now, id, slot.snap_index).hash(&mut trace);
            }

            // Answer confirmed reads once the replica has caught up to them.
            slot.ready.extend(node.ready_reads());
            let applied = slot.replica.applied();
            let leads = node.role() == Role::Leader;
            slot.ready.retain(|&(read, index)| {
                if index > applied && !faults.unapplied_reads {
                    return true;
                }
                if let (true, Some((_, keys))) = (faults.torn_reads, slot.reads.get(&read)) {
                    let first = || slot.replica.kv.get(&keys[0]).map(<[u8]>::to_vec);
                    let torn = slot.torn.entry(read);
                    if now < torn.or_insert_with(|| (first(), now + TEAR)).1 {
                        return true;
                    }
                }
                if let Some((request, keys)) = slot.reads.remove(&read) {
                    let client = clients
                        .iter_mut()
                        .find_map(|c| c.wants(request, id).map(|index| (c, index)));
                    if let Some((client, index)) = client {
                        let mut reply = slot.replica.kv.get_many(&keys);
                        if let (Some((first, _)), Reply::Values(values)) =
                            (slot.torn.remove(&read), &mut reply)
                        {
                            values[0] = first;
                        }
                        follower_reads += u64::from(!leads);
                        answer(client, &mut history[index..], reply, now, &net, &mut rng);
                    }
                }
                false
            });
        }

        // Crash a random node now and then; it restarts from its disk later.
        if !healed && rng.random_bool(0.01) && room(log) {
            let v = rng.random_range(0..n);
            let victim = &mut slots[v as usize];
            if victim.node.is_some() && rng.random_bool(0.5) {
                // Not now, but inside a later call: at one of its next disk
                // operations, with some of the call's work done and some of
                // its messages sent. A snapshot takes 14, an append 3.
                let calls = rng.random_range(0..16);
                let fails = rng.random_bool(0.5);
                let what = if fails {
                    victim.disk.fail_after = Some(calls);
                    "have a disk call fail"
                } else {
                    victim.disk.die_after = Some(calls);
                    "go down"
                };
                ("arm", now, v, calls, fails).hash(&mut trace);
                log.push(format!(
                    "t={}ms node {v} will {what} after {calls} more disk calls",
                    now / MS
                ));
            } else if victim.node.is_some() {
                let how = victim.go_down(now, &mut rng);
                ("crash", now).hash(&mut trace);
                let back = victim.restart_at / MS;
                log.push(format!(
                    "t={}ms {how} node {v}, back at t={back}ms",
                    now / MS
                ));
                if rotted.is_none() && rng.random_bool(0.2) && room(log) {
                    *rotted = victim.disk.rot(&mut rng).map(|(file, at)| (v, file, at));
                    ("rot", now, &*rotted).hash(&mut trace);
                    if let Some((_, file, at)) = rotted {
                        log.push(format!(
                            "t={}ms one bit of node {v}'s {file} rots at byte {at}",
                            now / MS
                        ));
                    }
                }
            }
        }

        // Ask a leader to hand over now and then, once, with clients still
        // writing to it. What it sends can be lost or late like the rest.
        if !healed && rng.random_bool(0.01) && room(log) {
            let v = rng.random_range(0..n);
            let slot = &mut slots[v as usize];
            if let Some(node) = slot.node.as_mut()
                && node.role() == Role::Leader
                && now >= slot.paused_until
            {
                let mut env = NodeEnv {
                    now: slot.clock.local(now),
                    rng: &mut rng,
                    disk: &mut slot.disk,
                    outbox: Vec::new(),
                };
                node.hand_over(&mut env);
                for (to, payload) in env.outbox {
                    let from = v;
                    net.send(&mut rng, now, Message { from, to, payload });
                }
                ("hand over", now, v).hash(&mut trace);
                log.push(format!("t={}ms node {v} hands over", now / MS));
            }
        }

        // Pause a random node now and then, as a long GC would. Its clock
        // keeps running, so on resume its timers see the time jump.
        if !healed && rng.random_bool(0.005) && room(log) {
            let v = rng.random_range(0..n) as usize;
            let d = rng.random_range(MS..500 * MS);
            slots[v].paused_until = now + d;
            ("pause", now, v).hash(&mut trace);
            log.push(format!("t={}ms pause node {v} for {}ms", now / MS, d / MS));
        }

        // A random node's clock jumps ahead now and then, as when a virtual
        // machine is moved to another host. Unlike after a pause, no messages
        // are waiting: every timer has just run out, for no reason.
        if !healed && rng.random_bool(0.005) && room(log) {
            let v = rng.random_range(0..n) as usize;
            let d = rng.random_range(MS..2_000 * MS);
            slots[v].clock.offset += d;
            ("jump", now, v, d).hash(&mut trace);
            log.push(format!(
                "t={}ms node {v}'s clock jumps {}ms ahead",
                now / MS,
                d / MS
            ));
        }

        if !healed && rng.random_bool(0.005) && room(log) {
            net.heal();
            let kind = rng.random_range(0..4);
            let what = match kind {
                1 => {
                    let (a, b) = (rng.random_range(0..n), rng.random_range(0..n));
                    if a != b {
                        net.cut(a, b);
                        format!("cut the link {a} -> {b}")
                    } else {
                        "heal the network".into()
                    }
                }
                2 => {
                    let a = rng.random_range(0..n);
                    for b in (0..n).filter(|&b| b != a) {
                        net.cut(a, b);
                        net.cut(b, a);
                    }
                    format!("cut node {a} off")
                }
                3 => {
                    let side: Vec<bool> = (0..n).map(|_| rng.random_bool(0.5)).collect();
                    for a in 0..n {
                        for b in (0..n).filter(|&b| side[a as usize] != side[b as usize]) {
                            net.cut(a, b);
                        }
                    }
                    let group = |s: bool| {
                        let ids: Vec<String> = (0..n)
                            .filter(|&i| side[i as usize] == s)
                            .map(|i| i.to_string())
                            .collect();
                        ids.join(",")
                    };
                    let (l, r) = (group(false), group(true));
                    if l.is_empty() || r.is_empty() {
                        "heal the network".into() // everyone on one side
                    } else {
                        format!("split into {{{l}}} and {{{r}}}")
                    }
                }
                _ => "heal the network".into(),
            };
            ("partition", now, kind).hash(&mut trace);
            log.push(format!("t={}ms {what}", now / MS));
        }
    }
    if leaders.is_empty() {
        return Err(fail(now, "no leader was ever elected".into()));
    }
    if committed.is_empty() {
        return Err(fail(now, "nothing was ever committed".into()));
    }
    fl_check::check(&history).map_err(|v| fail(now, v.to_string()))?;
    let states = states(&committed).map_err(|e| fail(now, e))?;
    for &first in &views {
        let gets = &history[first..first + KEYS.len()];
        let values = gets.iter().map(|e| match &e.result {
            Some(Reply::Value(value)) => Some(value.clone()),
            _ => None, // no answer
        });
        if let Some(values) = values.collect::<Option<Vec<_>>>()
            && !states.contains(&values)
        {
            let shown = values
                .iter()
                .map(|v| v.as_deref().map(String::from_utf8_lossy));
            let shown: Vec<_> = shown.collect();
            return Err(fail(
                now,
                format!(
                    "client {} read {KEYS:?} at t={}ms as {shown:?}, which they never were at \
                     one moment",
                    gets[0].client,
                    gets[0].invoke / MS
                ),
            ));
        }
    }
    if let Some(c) = clients.iter().find(|c| c.waiting.is_some()) {
        let (index, to) = c.waiting.expect("found above");
        let e = &history[index];
        return Err(fail(
            now,
            format!(
                "not live: client {}'s {:?} (sent at t={}ms, last to node {to}) is still \
                 unanswered {}ms after the faults stopped",
                c.id,
                e.op,
                e.invoke / MS,
                SETTLE / MS
            ),
        ));
    }
    (leaders.len(), committed.len(), history.len(), installs).hash(&mut trace);
    Ok(Run {
        trace: trace.finish(),
        installs,
        ops: history.len() as u64,
        follower_reads,
        expired,
        settled,
    })
}
