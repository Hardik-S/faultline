//! One node over TCP. A single thread owns the `Node` and its `Replica`
//! and does all the deciding, as the simulator does: everything else only
//! moves bytes. Reader threads (one per inbound connection) feed one
//! channel; writer threads (one per peer) own the outbound connections,
//! so a slow or dead peer can't stall the node loop, and a message to a
//! peer that is down is dropped, which Raft already tolerates.
//!
//! The first frame on a connection says who is calling: `0 | id: u32 LE`
//! for a peer, `1` for a client, `2` for a tail, `3` for an operator who is
//! about to stop this node, `4` for one who wants its status. A client then sends `fl_kv::Request`s,
//! one at a time, and gets back one frame per request:
//! - `0 | reply`: the command took effect (`fl_kv::Reply` encoding), or the
//!   session is open (`id: u64 LE`);
//! - `1`, or `1 | id: u32 LE`: this node doesn't lead, which a write needs,
//!   or a get couldn't be confirmed with the leader. The id is the node it takes for the leader, which may be out of
//!   date;
//! - `2`: the request didn't decode;
//! - `3`: the command's session doesn't exist, so it was not applied;
//! - `4`: the request is over `MAX_REQUEST` bytes, so it was not looked at;
//! - `6`: the values of a `GetMany` come to more than `MAX_VALUES` bytes.
//!
//! A tail follows the committed log. It sends `after: u64 LE` and gets back
//! `0 | fl_kv::Changes`: the keys written after that index, possibly none
//! yet, or that those entries are compacted away. Any node answers, except
//! one that hears from no leader: cut off, it would go on reporting that
//! nothing changed. That one says `1`, as above.
//!
//! To the operator the node says `0` once it knows that another node leads,
//! after handing over to one if it led itself, and `5` if that took too
//! long. Writes that arrive meanwhile wait for the outcome. The status is
//! `0` and a line of text, from any node, whether it hears from others or not.
//!
//! Writes are answered once applied. Gets go through ReadIndex (D5), and a
//! follower asks the leader for it, then answers them itself (D16). A
//! write that loses its leader midway gets no answer, and the client
//! times out and retries the same `(client, seq)` elsewhere: the session
//! table makes that safe (D6).

use crate::env::{FileDisk, OsEnv};
use crate::frame;
use fl_env::{Env, Nanos, NodeId};
use fl_kv::{Command, Kv, Op, Outcome, Replica, Reply, Request};
use fl_raft::node::{self, Node, Role};
use std::collections::HashMap;
use std::io;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MS: Nanos = 1_000_000;
const ELECTION_TIMEOUT: Nanos = 300 * MS;

pub struct Config {
    pub id: NodeId,
    /// Every node's address, this one's included, indexed by id.
    pub addrs: Vec<SocketAddr>,
    /// Where this node keeps its files.
    pub dir: PathBuf,
    /// Snapshot the replica after at least this many applied entries (see
    /// `Node::snapshot_due`).
    pub snap_every: u64,
}

enum Event {
    Peer(NodeId, Vec<u8>),
    /// A client connected: its id here, and the stream to answer on.
    Client(u64, TcpStream),
    Request(u64, Vec<u8>),
    /// A tail asks what was committed after an index.
    Tail(u64, u64),
    /// An operator wants another node to lead.
    HandOver(u64),
    /// An operator wants this node's status.
    Status(u64),
    Gone(u64),
}

pub const OK: u8 = 0;
pub const NOT_LEADER: u8 = 1;
pub const MALFORMED: u8 = 2;
pub const EXPIRED: u8 = 3;
pub const TOO_BIG: u8 = 4;
pub const NOT_HANDED_OVER: u8 = 5;
pub const TOO_MANY: u8 = 6;

/// The biggest client request a node takes. Each becomes one log entry, and
/// an entry has to fit in one frame, with room to spare, to be replicated.
pub const MAX_REQUEST: usize = 1 << 20;

/// The most bytes of values one `GetMany` gets. The node loop copies and
/// sends them itself, and does nothing else meanwhile.
pub const MAX_VALUES: usize = 4 << 20;

/// A running node. Dropping it doesn't stop it; `stop` does.
pub struct Handle {
    stop: Arc<AtomicBool>,
    leader: Arc<AtomicBool>,
    addr: SocketAddr,
    main: JoinHandle<io::Result<()>>,
    accept: JoinHandle<()>,
}

impl Handle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Whether the node leads right now (as of its last loop turn).
    pub fn is_leader(&self) -> bool {
        self.leader.load(Ordering::Relaxed)
    }

    /// Blocks until the node fails (it runs until stopped otherwise).
    pub fn wait(self) -> io::Result<()> {
        self.main.join().expect("node thread panicked")
    }

    /// Stops the node as a crash would, minus the disk: it stops answering,
    /// its listener closes, and its connections drop. What it synced stays.
    pub fn stop(self) -> io::Result<()> {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr); // wake the accept loop
        self.accept.join().expect("accept thread panicked");
        self.main.join().expect("node thread panicked")
    }
}

/// Starts node `cfg.id`, serving on `listener` (bound by the caller, so a
/// test can bind port 0 for every node before any of them starts).
pub fn spawn(cfg: Config, listener: TcpListener) -> io::Result<Handle> {
    let addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let leader = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    let accept = {
        let stop = stop.clone();
        thread::spawn(move || accept_loop(listener, tx, &stop))
    };
    let main = {
        let (stop, leader) = (stop.clone(), leader.clone());
        thread::spawn(move || node_loop(cfg, rx, &stop, &leader))
    };
    Ok(Handle {
        stop,
        leader,
        addr,
        main,
        accept,
    })
}

fn accept_loop(listener: TcpListener, tx: Sender<Event>, stop: &AtomicBool) {
    // A second handle on every open connection. Its thread sits in a read,
    // and would keep it open after the node has stopped.
    let open: Arc<Mutex<HashMap<u64, TcpStream>>> = Arc::default();
    for (conn, stream) in (0..).zip(listener.incoming()) {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let Ok(stream) = stream else { continue };
        let Ok(second) = stream.try_clone() else {
            continue;
        };
        open.lock().unwrap().insert(conn, second);
        let (tx, open) = (tx.clone(), open.clone());
        thread::spawn(move || {
            let _ = read_loop(conn, stream, &tx);
            open.lock().unwrap().remove(&conn);
            let _ = tx.send(Event::Gone(conn));
        });
    }
    for stream in open.lock().unwrap().values() {
        let _ = stream.shutdown(Shutdown::Both);
    }
}

/// Reads the hello, then forwards frames until the stream or the node ends.
fn read_loop(conn: u64, mut stream: TcpStream, tx: &Sender<Event>) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let hello = frame::read(&mut stream)?.unwrap_or_default();
    match hello.as_slice() {
        [0, id @ ..] if id.len() == 4 => {
            let from = NodeId::from_le_bytes(id.try_into().expect("4 bytes"));
            while let Some(msg) = frame::read(&mut stream)? {
                if tx.send(Event::Peer(from, msg)).is_err() {
                    break; // the node stopped
                }
            }
        }
        [1] => {
            stream.set_write_timeout(Some(Duration::from_millis(200)))?;
            if tx.send(Event::Client(conn, stream.try_clone()?)).is_err() {
                return Ok(());
            }
            while let Some(req) = frame::read(&mut stream)? {
                if tx.send(Event::Request(conn, req)).is_err() {
                    break;
                }
            }
        }
        [2] => {
            stream.set_write_timeout(Some(Duration::from_millis(200)))?;
            if tx.send(Event::Client(conn, stream.try_clone()?)).is_err() {
                return Ok(());
            }
            while let Some(req) = frame::read(&mut stream)? {
                let Ok(after) = req.try_into() else {
                    break; // not an index: hang up
                };
                let ev = Event::Tail(conn, u64::from_le_bytes(after));
                if tx.send(ev).is_err() {
                    break;
                }
            }
        }
        [ask @ (3 | 4)] => {
            stream.set_write_timeout(Some(Duration::from_millis(200)))?;
            let event = match ask {
                3 => Event::HandOver(conn),
                _ => Event::Status(conn),
            };
            if tx.send(Event::Client(conn, stream.try_clone()?)).is_ok() && tx.send(event).is_ok() {
                frame::read(&mut stream)?; // keep the answer's stream open
            }
        }
        _ => {} // not a hello we know: hang up
    }
    Ok(())
}

/// Owns the connection to one peer: connects when there is something to
/// send, at most once per `RETRY`, and drops what it can't send.
fn write_loop(me: NodeId, addr: SocketAddr, rx: Receiver<Vec<u8>>) {
    const RETRY: Duration = Duration::from_millis(100);
    let mut conn: Option<TcpStream> = None;
    let mut retry_at = Instant::now();
    for msg in rx {
        if conn.is_none() && Instant::now() >= retry_at {
            retry_at = Instant::now() + RETRY;
            conn = connect(me, addr).ok();
        }
        if let Some(c) = conn.as_mut()
            && frame::write(c, &msg).is_err()
        {
            conn = None;
        }
    }
}

fn connect(me: NodeId, addr: SocketAddr) -> io::Result<TcpStream> {
    let mut c = TcpStream::connect_timeout(&addr, Duration::from_millis(50))?;
    c.set_nodelay(true)?;
    c.set_write_timeout(Some(Duration::from_millis(200)))?;
    let mut hello = vec![0];
    hello.extend_from_slice(&me.to_le_bytes());
    frame::write(&mut c, &hello)?;
    Ok(c)
}

fn node_loop(
    cfg: Config,
    rx: Receiver<Event>,
    stop: &AtomicBool,
    leader: &AtomicBool,
) -> io::Result<()> {
    let n = cfg.addrs.len() as NodeId;
    let mut peers = HashMap::new();
    for (p, &addr) in (0..n).zip(&cfg.addrs).filter(|&(p, _)| p != cfg.id) {
        let (tx, rx) = mpsc::sync_channel(1024);
        let me = cfg.id;
        thread::spawn(move || write_loop(me, addr, rx));
        peers.insert(p, tx);
    }
    let raft = node::Config {
        id: cfg.id,
        peers: (0..n).filter(|&p| p != cfg.id).collect(),
        // Loopback TCP plus fsync per append: an order of magnitude slower
        // than the simulator's network, so the timeouts are longer.
        election_timeout: ELECTION_TIMEOUT,
        heartbeat: 50 * MS,
        max_batch: 64,
        max_bytes: MAX_REQUEST,
    };
    let mut env = OsEnv::new(cfg.id, FileDisk::new(&cfg.dir)?, peers);
    let mut node = Node::open(raft, &mut env)?;
    let mut replica = Replica::default();
    let mut clients: HashMap<u64, TcpStream> = HashMap::new();
    // Requests proposed here, by `Request::id`: the connection to answer.
    let mut writes: HashMap<(u64, u64), u64> = HashMap::new();
    // ReadIndex reads started here: read id -> each get it is for, with the
    // connection to answer.
    let mut reads: HashMap<u64, Vec<(u64, Request)>> = HashMap::new();
    // Confirmed reads `(id, index)` waiting for the replica to reach `index`.
    let mut ready: Vec<(u64, u64)> = Vec::new();
    // What to propose next: `(Request::id, connection, request)`.
    let mut batch: Vec<((u64, u64), u64, Vec<u8>)> = Vec::new();
    // Operators waiting for another node to lead, and until when.
    let mut hand_over: Vec<u64> = Vec::new();
    let mut hand_over_by = 0;

    while !stop.load(Ordering::Relaxed) {
        let wait = if node.saving_snapshot() {
            0 // only take what is queued: there is a piece to write
        } else {
            node.deadline().saturating_sub(env.now()).min(10 * MS)
        };
        // Wait for one event, then take whatever else is already queued,
        // so the writes among them share one proposal (group commit).
        let first = match rx.recv_timeout(Duration::from_nanos(wait)) {
            Ok(ev) => Some(ev),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        // The gets that arrived this turn, of one key or many.
        let mut gets: Vec<(u64, Request)> = Vec::new();
        for ev in first.into_iter().chain(rx.try_iter().take(1024)) {
            match ev {
                Event::Peer(from, msg) => {
                    if let Err(e) = node.step(&mut env, from, &msg) {
                        // A malformed message is the sender's bug, not ours.
                        if e.kind() != io::ErrorKind::InvalidData {
                            return Err(e);
                        }
                    }
                }
                Event::Client(conn, stream) => {
                    clients.insert(conn, stream);
                }
                Event::Gone(conn) => {
                    clients.remove(&conn);
                }
                Event::Tail(conn, after) => {
                    let answer = if node.leader().is_some() {
                        ok(&fl_kv::changes(&node, after, MAX_REQUEST).encode())
                    } else {
                        not_leader(&node)
                    };
                    answer_client(&mut clients, conn, &answer);
                }
                Event::HandOver(conn) => {
                    if hand_over.is_empty() {
                        // Longer than this and dying would have been quicker.
                        hand_over_by = env.now() + ELECTION_TIMEOUT;
                    }
                    hand_over.push(conn);
                }
                Event::Status(conn) => {
                    let line = status(&node, replica.applied());
                    answer_client(&mut clients, conn, &ok(line.as_bytes()));
                }
                Event::Request(conn, req) if req.len() > MAX_REQUEST => {
                    answer_client(&mut clients, conn, &[TOO_BIG]);
                }
                Event::Request(conn, req) => match Request::decode(&req) {
                    None => answer_client(&mut clients, conn, &[MALFORMED]),
                    Some(
                        get @ (Request::GetMany { .. }
                        | Request::Command(Command { op: Op::Get(_), .. })),
                    ) => gets.push((conn, get)),
                    Some(request) => batch.push((request.id(), conn, req)),
                },
            }
        }
        // One read for all of them: a round that starts now starts after
        // every one of them arrived, which is all ReadIndex asks. It goes
        // before the writes, whose fsync would hold it up.
        if !gets.is_empty() {
            match node.read_index(&mut env) {
                Some(id) => {
                    reads.insert(id, gets);
                }
                None => {
                    for (conn, _) in gets {
                        answer_client(&mut clients, conn, &not_leader(&node));
                    }
                }
            }
        }
        // While handing over, a new entry would be one more to catch up on,
        // so writes wait: to be sent on to the next leader, or proposed
        // here after all.
        let handing_over = !hand_over.is_empty() && node.role() == Role::Leader;
        if !batch.is_empty() && !handing_over {
            let data = batch.iter().map(|(_, _, req)| req.clone()).collect();
            let leading = node.propose_batch(&mut env, data)?.is_some();
            for (key, conn, _) in batch.drain(..) {
                if leading {
                    writes.insert(key, conn);
                } else {
                    answer_client(&mut clients, conn, &not_leader(&node));
                }
            }
        }
        node.tick(&mut env)?;
        if !hand_over.is_empty() {
            node.hand_over(&mut env); // again each turn: messages get lost
            let done = node.leader().is_some_and(|l| l != cfg.id);
            if done || env.now() >= hand_over_by {
                let answer = if done { OK } else { NOT_HANDED_OVER };
                for conn in hand_over.drain(..) {
                    answer_client(&mut clients, conn, &[answer]);
                }
            }
        }
        for a in replica.apply(&node)? {
            let Some(conn) = writes.remove(&a.request.id()) else {
                continue; // proposed elsewhere, or a retry already answered
            };
            match a.outcome {
                Outcome::Reply(reply) => answer_client(&mut clients, conn, &ok(&reply.encode())),
                Outcome::Opened(id) => answer_client(&mut clients, conn, &ok(&id.to_le_bytes())),
                Outcome::Expired => answer_client(&mut clients, conn, &[EXPIRED]),
                Outcome::Stale => {}
            }
        }
        let applied = replica.applied();
        ready.extend(node.ready_reads());
        ready.retain(|&(id, index)| {
            if index > applied {
                return true;
            }
            for (conn, get) in reads.remove(&id).unwrap_or_default() {
                answer_client(&mut clients, conn, &read(&replica.kv, &get));
            }
            false
        });
        // Reads the node dropped changed nothing, so those clients can go
        // elsewhere at once.
        reads.retain(|&id, gets| {
            let keep = node.reading(id) || ready.iter().any(|r| r.0 == id);
            if !keep {
                for (conn, _) in gets.drain(..) {
                    answer_client(&mut clients, conn, &not_leader(&node));
                }
            }
            keep
        });
        if node.role() != Role::Leader {
            // Its writes may still commit: their clients time out and retry.
            writes.clear();
        }
        if node.snapshot_due(applied, cfg.snap_every) {
            node.take_snapshot(&mut env, applied, replica.kv.snapshot())?;
        }
        node.save_snapshot_piece(&mut env)?;
        leader.store(node.role() == Role::Leader, Ordering::Relaxed);
    }
    Ok(())
}

/// The answer to a get. All of a `GetMany` is read here, between two applied
/// entries, so its values are from one moment.
fn read(kv: &Kv, get: &Request) -> Vec<u8> {
    let reply = match get {
        Request::GetMany { keys, .. } => {
            let bytes = |k: &Vec<u8>| kv.get(k).map_or(0, <[u8]>::len);
            if keys.iter().map(bytes).sum::<usize>() > MAX_VALUES {
                return vec![TOO_MANY];
            }
            kv.get_many(keys)
        }
        Request::Command(cmd) => Reply::Value(kv.get(cmd.op.key()).map(<[u8]>::to_vec)),
        Request::Open { .. } => unreachable!("not a get"),
    };
    ok(&reply.encode())
}

/// What an operator needs to tell who leads, and whether this node is behind
/// or cut off. `log` is the entries it still has.
fn status(node: &Node, applied: u64) -> String {
    let log = node.log();
    format!(
        "{:?} term={} leader={} commit={} applied={applied} log={}..={} snapshot={}",
        node.role(),
        node.term(),
        node.leader().map_or("none".into(), |id| id.to_string()),
        node.commit_index(),
        log.base() + 1,
        log.last_index(),
        node.snapshot().index,
    )
}

fn ok(answer: &[u8]) -> Vec<u8> {
    [&[OK], answer].concat()
}

fn not_leader(node: &Node) -> Vec<u8> {
    let mut answer = vec![NOT_LEADER];
    if let Some(id) = node.leader() {
        answer.extend_from_slice(&id.to_le_bytes());
    }
    answer
}

/// A client that can't take its answer is dropped; it will reconnect.
fn answer_client(clients: &mut HashMap<u64, TcpStream>, conn: u64, answer: &[u8]) {
    if let Some(c) = clients.get_mut(&conn)
        && frame::write(c, answer).is_err()
    {
        clients.remove(&conn);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::{temp_dir, temp_path};
    use fl_kv::Changes;

    pub(crate) fn cluster(name: &str, n: u32) -> Vec<Handle> {
        let listeners: Vec<TcpListener> = (0..n)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        listeners
            .into_iter()
            .enumerate()
            .map(|(i, l)| {
                let cfg = Config {
                    id: i as NodeId,
                    addrs: addrs.clone(),
                    dir: temp_dir(&format!("{name}-{i}")),
                    snap_every: 1000,
                };
                spawn(cfg, l).unwrap()
            })
            .collect()
    }

    fn wait_for_one_leader(nodes: &[Handle]) -> usize {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let leaders: Vec<usize> = (0..nodes.len()).filter(|&i| nodes[i].is_leader()).collect();
            if let [l] = leaders[..] {
                return l;
            }
            assert!(Instant::now() < deadline, "no single leader: {leaders:?}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Over real sockets the cluster elects one leader. With it stopped, the
    /// other two elect another.
    #[test]
    fn a_tcp_cluster_elects_a_leader_and_replaces_it() {
        let mut nodes = cluster("elect", 3);
        let l = wait_for_one_leader(&nodes);
        nodes.remove(l).stop().unwrap();
        wait_for_one_leader(&nodes);
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// Asked to, the leader hands over: by the time it answers, another node
    /// leads, sooner than an election timeout would allow, and the writes
    /// sent meanwhile all succeed. With no one to take over, it says so.
    #[test]
    fn a_leader_hands_over_when_asked() {
        let mut nodes = cluster("hand-over", 3);
        let old = wait_for_one_leader(&nodes);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let writer = thread::spawn({
            let mut c = crate::client::Client::new(addrs.clone());
            move || {
                for i in 0..100u32 {
                    c.put(b"k", &i.to_le_bytes()).unwrap();
                }
                c.get(b"k").unwrap()
            }
        });
        thread::sleep(Duration::from_millis(50));
        // A machine that stalls for longer than the server gives a handover
        // makes it say no, rightly. It can be asked again.
        let deadline = Instant::now() + Duration::from_secs(10);
        while let Err(e) = crate::client::hand_over(addrs[old]) {
            assert!(Instant::now() < deadline, "{e}");
        }
        assert_ne!(wait_for_one_leader(&nodes), old);
        assert_eq!(writer.join().unwrap(), Some(99u32.to_le_bytes().to_vec()));

        let l = wait_for_one_leader(&nodes);
        let alone = nodes.swap_remove(l);
        for node in nodes {
            node.stop().unwrap();
        }
        assert!(crate::client::hand_over(alone.addr).is_err());
        alone.stop().unwrap();
    }

    /// Sends `op` to `node` as a client would, and returns its answer.
    fn ask(node: &Handle, op: Op) -> Vec<u8> {
        let (client, seq) = (0, 1);
        request(node, &Request::Command(Command { client, seq, op }))
    }

    fn request(node: &Handle, request: &Request) -> Vec<u8> {
        let mut s = TcpStream::connect(node.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        frame::write(&mut s, &[1]).unwrap();
        frame::write(&mut s, &request.encode()).unwrap();
        frame::read(&mut s).unwrap().expect("an answer")
    }

    /// Asks node `i` what was committed after `after`, as a tail would.
    fn ask_tail(nodes: &[Handle], i: usize, after: u64) -> Vec<u8> {
        let mut s = TcpStream::connect(nodes[i].addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        frame::write(&mut s, &[2]).unwrap();
        frame::write(&mut s, &after.to_le_bytes()).unwrap();
        frame::read(&mut s).unwrap().expect("an answer")
    }

    /// Every node, followers too, names the key that was written. Once two
    /// of the three are gone, the last one hears from no leader and must
    /// refuse, as it can no longer tell whether anything changed.
    #[test]
    fn any_node_answers_a_tail_unless_it_is_cut_off() {
        let mut nodes = cluster("tail", 3);
        wait_for_one_leader(&nodes);
        let mut c = crate::client::Client::new(nodes.iter().map(|n| n.addr).collect());
        c.put(b"k", b"v").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        for i in 0..3 {
            loop {
                let answer = ask_tail(&nodes, i, 0);
                if let Some(Changes::Keys { keys, .. }) = Changes::decode(&answer[1..])
                    && answer[0] == OK
                    && keys == [b"k"]
                {
                    break;
                }
                assert!(Instant::now() < deadline, "node {i}: {answer:?}");
            }
        }
        for node in nodes.drain(1..) {
            node.stop().unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while ask_tail(&nodes, 0, 0) != [NOT_LEADER] {
            assert!(Instant::now() < deadline, "still answers alone");
        }
        nodes.remove(0).stop().unwrap();
    }

    /// A tail sees every write in order, though the node it asks is stopped
    /// halfway. Asking again from an old position gives the same keys.
    #[test]
    fn a_tail_follows_the_log_across_a_node_stop() {
        let mut nodes = cluster("follow", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(addrs.clone());
        let mut tail = crate::tail::Tail::new(addrs);
        let mut after = 0;
        let mut seen: Vec<Vec<u8>> = Vec::new();
        for i in 0..40u32 {
            if i == 20 {
                nodes.remove(0).stop().unwrap(); // the one the tail asks
            }
            c.put(&i.to_le_bytes(), b"v").unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while seen.len() <= i as usize {
                assert!(Instant::now() < deadline, "never saw write {i}");
                match tail.poll(after) {
                    Ok(Changes::Keys { upto, keys }) => {
                        seen.extend(keys);
                        // A write whose answer was late is retried, and can
                        // be in the log twice.
                        seen.dedup();
                        after = upto;
                    }
                    Ok(gone) => panic!("nothing was compacted: {gone:?}"),
                    Err(_) => {} // the stopped node, or no leader yet
                }
            }
        }
        let written: Vec<Vec<u8>> = (0..40u32).map(|i| i.to_le_bytes().to_vec()).collect();
        assert_eq!(seen, written);
        match tail.poll(0).unwrap() {
            Changes::Keys { mut keys, .. } => {
                keys.dedup();
                assert_eq!(keys, written);
            }
            gone => panic!("nothing was compacted: {gone:?}"),
        }
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// The cluster snapshots every 1,000 entries, so a tail starting from 0
    /// after 1,100 writes is told that it missed some, and can go on from
    /// the index it is given.
    #[test]
    fn a_tail_that_fell_behind_is_told_so() {
        let nodes = cluster("behind", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let writers: Vec<_> = (0..11u32)
            .map(|w| {
                let mut c = crate::client::Client::new(addrs.clone());
                thread::spawn(move || {
                    for _ in 0..100 {
                        c.put(&w.to_le_bytes(), b"v").unwrap();
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let mut tail = crate::tail::Tail::new(addrs.clone());
        let deadline = Instant::now() + Duration::from_secs(5);
        let upto = loop {
            if let Ok(Changes::Compacted { upto }) = tail.poll(0) {
                break upto;
            }
            assert!(Instant::now() < deadline, "never told");
        };
        assert!(upto >= 1000);
        crate::client::Client::new(addrs).put(b"new", b"v").unwrap();
        let mut after = upto;
        loop {
            match tail.poll(after) {
                Ok(Changes::Keys { upto, keys }) => {
                    if keys.contains(&b"new".to_vec()) {
                        break;
                    }
                    after = upto;
                }
                other => panic!("{other:?}"),
            }
            assert!(Instant::now() < deadline, "never saw the new write");
        }
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// All nodes name the same leader and get to the same applied index. A
    /// node left alone still answers, and says that it has no leader.
    #[test]
    fn a_node_reports_its_status() {
        let mut nodes = cluster("status", 3);
        let mut c = crate::client::Client::new(nodes.iter().map(|n| n.addr).collect());
        c.put(b"k", b"v").unwrap();
        let status = |node: &Handle| {
            let line = crate::client::status(node.addr).unwrap();
            let (role, rest) = line.split_once(' ').unwrap();
            (role.to_string(), rest.to_string())
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let lines: Vec<_> = nodes.iter().map(status).collect();
            let leads: Vec<_> = (0..3).filter(|&i| lines[i].0 == "Leader").collect();
            if let [l] = leads[..]
                && lines[l].1.contains(&format!(" leader={l} "))
                && lines.iter().all(|line| line.1 == lines[l].1)
            {
                break;
            }
            assert!(Instant::now() < deadline, "{lines:?}");
        }
        let left = nodes.remove(0);
        for node in nodes {
            node.stop().unwrap();
        }
        while !status(&left).1.contains(" leader=none ") {
            assert!(Instant::now() < deadline, "{:?}", status(&left));
        }
        left.stop().unwrap();
    }

    /// Whoever waits for an answer finds out at once that none will come.
    #[test]
    fn stopping_closes_the_connections() {
        let node = cluster("stop", 1).remove(0);
        let mut conns = [1, 2].map(|hello| {
            let timeout = Duration::from_secs(5);
            crate::client::connect(node.addr, timeout, hello).unwrap()
        });
        // Its thread is up, so it isn't the listener that closes these.
        crate::client::status(node.addr).unwrap();
        node.stop().unwrap();
        for conn in &mut conns {
            let end = frame::read(conn);
            assert!(
                !matches!(&end, Err(e) if matches!(e.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)),
                "still open"
            );
        }
    }

    #[test]
    fn a_follower_names_the_leader() {
        let nodes = cluster("hint", 3);
        let l = wait_for_one_leader(&nodes);
        let named = [&[NOT_LEADER][..], &(l as u32).to_le_bytes()].concat();
        let deadline = Instant::now() + Duration::from_secs(5);
        // It knows once the leader's first append has arrived.
        while ask(&nodes[(l + 1) % 3], Op::Delete(b"k".to_vec())) != named {
            assert!(Instant::now() < deadline);
        }
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// A get waiting for its round when the node loses its majority is told
    /// to go elsewhere, whether the node led or asked the leader.
    #[test]
    fn a_node_left_alone_answers_its_pending_gets() {
        for led in [true, false] {
            let mut nodes = cluster(&format!("alone-{led}"), 3);
            let l = wait_for_one_leader(&nodes);
            let left = nodes.remove(if led { l } else { (l + 1) % 3 });
            for node in nodes {
                node.stop().unwrap();
            }
            assert_eq!(ask(&left, Op::Get(b"k".to_vec())), [NOT_LEADER]);
            left.stop().unwrap();
        }
    }

    /// A client whose session the cluster doesn't know opens another and
    /// writes under that, if it knows the refused attempt was the only one.
    #[test]
    fn a_client_replaces_an_expired_session() {
        let nodes = cluster("expired", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(addrs);
        c.put(b"k", b"1").unwrap();
        c.session = u64::MAX;
        c.put(b"k", b"2").unwrap();
        assert_eq!(c.get(b"k").unwrap(), Some(b"2".to_vec()));
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// A request at the limit commits. One over it is refused before it
    /// reaches the log, by the client and, for a client that sends it
    /// anyway, by the node: an entry too big for a frame could never be
    /// replicated, and cost the leader its leadership.
    #[test]
    fn requests_over_the_limit_are_refused() {
        let nodes = cluster("big", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(addrs.clone());
        let put = |len| {
            Request::Command(Command {
                client: 0,
                seq: 0,
                op: Op::Put(b"k".to_vec(), vec![7; len]),
            })
            .encode()
        };
        let room = MAX_REQUEST - put(0).len();
        c.put(b"k", &vec![7; room]).unwrap();
        assert_eq!(c.get(b"k").unwrap(), Some(vec![7; room]));
        let e = c.put(b"k", &vec![7; room + 1]).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidInput);

        let mut s = TcpStream::connect(addrs[0]).unwrap();
        frame::write(&mut s, &[1]).unwrap();
        frame::write(&mut s, &put(room + 1)).unwrap();
        assert_eq!(frame::read(&mut s).unwrap().unwrap(), [TOO_BIG]);
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// A `GetMany` is answered through ReadIndex, by any node, and adds
    /// nothing to the log.
    #[test]
    fn many_keys_are_read_without_a_log_entry() {
        let nodes = cluster("many", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(addrs.clone());
        c.put(b"a", b"1").unwrap();
        c.put(b"b", b"2").unwrap();
        let l = wait_for_one_leader(&nodes);
        let upto = |after| match crate::tail::Tail::new(vec![addrs[l]]).poll(after) {
            Ok(Changes::Keys { upto, .. }) => upto,
            other => panic!("{other:?}"),
        };
        let before = upto(0);
        let many = Request::GetMany {
            nonce: 1,
            keys: [b"b", b"x", b"a"].map(|k| k.to_vec()).to_vec(),
        };
        let values = vec![Some(b"2".to_vec()), None, Some(b"1".to_vec())];
        let answer = ok(&Reply::Values(values).encode());
        for node in &nodes {
            assert_eq!(request(node, &many), answer);
        }
        assert_eq!(upto(0), before);
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// One client writes 1, 2, 3 and so on to `a`, each time then to `b`. At
    /// any moment `a` is level with `b` or one ahead, and every read of both
    /// has to show that, whichever it names first.
    #[test]
    fn many_keys_are_read_at_one_moment() {
        let nodes = cluster("moment", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let done = AtomicBool::new(false);
        thread::scope(|s| {
            let keys = [[b"a", b"b"], [b"b", b"a"]].map(|ks| ks.map(|k| k.to_vec()).to_vec());
            for (ahead, keys) in keys.into_iter().enumerate() {
                let mut c = crate::client::Client::new(addrs.clone());
                let done = &done;
                s.spawn(move || {
                    while !done.load(Ordering::Relaxed) {
                        let read = c.get_many(keys.clone()).unwrap();
                        let number = |v: &Option<Vec<u8>>| v.as_ref().map_or(0, |v| v[0]);
                        let (a, b) = (number(&read[ahead]), number(&read[1 - ahead]));
                        assert!(a == b || a == b + 1, "a is {a} and b is {b}");
                    }
                });
            }
            let mut c = crate::client::Client::new(addrs.clone());
            for i in 1..=100 {
                c.put(b"a", &[i]).unwrap();
                c.put(b"b", &[i]).unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        let mut c = crate::client::Client::new(addrs);
        let hundred = Some(vec![100]);
        let read = c.get_many(vec![b"a".to_vec(), b"b".to_vec()]).unwrap();
        assert_eq!(read, [hundred.clone(), hundred]);
        assert_eq!(c.get_many(vec![]).unwrap(), []);
        c.put(b"big", &vec![7; MAX_VALUES / 8]).unwrap();
        let e = c.get_many(vec![b"big".to_vec(); 9]).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// The same value many times over counts each time.
    #[test]
    fn a_get_of_too_much_is_refused() {
        let mut kv = Kv::default();
        kv.apply(1, &Request::Open { nonce: 0, idle: 9 });
        let op = Op::Put(b"k".to_vec(), vec![7; MAX_VALUES / 4]);
        let (client, seq) = (1, 1);
        kv.apply(2, &Request::Command(Command { client, seq, op }));
        let keys = |n| Request::GetMany {
            nonce: 0,
            keys: vec![b"k".to_vec(); n],
        };
        assert_eq!(read(&kv, &keys(4))[0], OK);
        assert_eq!(read(&kv, &keys(5)), [TOO_MANY]);
    }

    /// Gets that arrive together share one ReadIndex round, and each client
    /// still gets the value of its own key.
    #[test]
    fn concurrent_gets_each_read_their_own_key() {
        let nodes = cluster("gets", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let clients: Vec<_> = (0..16u32)
            .map(|id| {
                let mut c = crate::client::Client::new(addrs.clone());
                thread::spawn(move || {
                    let key = id.to_le_bytes();
                    for v in 0..20u32 {
                        c.put(&key, &v.to_le_bytes()).unwrap();
                        for _ in 0..5 {
                            assert_eq!(c.get(&key).unwrap(), Some(v.to_le_bytes().to_vec()));
                        }
                    }
                })
            })
            .collect();
        for c in clients {
            c.join().unwrap();
        }
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// Puts, gets and a cas go through whichever node leads, wherever the
    /// client starts. With the leader stopped, the cluster keeps serving, and everything written
    /// before the stop reads back.
    #[test]
    fn clients_read_their_writes_across_a_leader_stop() {
        let mut nodes = cluster("kv", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(addrs.clone());
        for i in 0..20u32 {
            c.put(format!("k{i}").as_bytes(), &i.to_le_bytes()).unwrap();
        }
        assert_eq!(c.get(b"k7").unwrap(), Some(7u32.to_le_bytes().to_vec()));
        assert_eq!(c.get(b"nope").unwrap(), None);
        let cas = Op::Cas {
            key: b"k1".to_vec(),
            expect: Some(1u32.to_le_bytes().to_vec()),
            new: Some(b"one".to_vec()),
        };
        assert_eq!(c.call(cas).unwrap(), Reply::Cas(true));

        let l = wait_for_one_leader(&nodes);
        nodes.remove(l).stop().unwrap();
        let mut c2 = crate::client::Client::new(addrs);
        c2.put(b"after", b"stop").unwrap();
        assert_eq!(c2.get(b"k1").unwrap(), Some(b"one".to_vec()));
        for i in 2..20u32 {
            let v = c2.get(format!("k{i}").as_bytes()).unwrap();
            assert_eq!(v, Some(i.to_le_bytes().to_vec()), "k{i}");
        }
        assert_eq!(c.get(b"after").unwrap(), Some(b"stop".to_vec()));
        for node in nodes {
            node.stop().unwrap();
        }
    }

    /// All three nodes stop, and start again on the same files: what was
    /// written reads back, and new writes go through. The second round
    /// starts from a snapshot, as 1,000 entries were applied by then.
    #[test]
    fn a_cluster_restarts_from_its_files() {
        let mut nodes = cluster("restart", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let restart = |nodes: Vec<Handle>| -> Vec<Handle> {
            for node in nodes {
                node.stop().unwrap();
            }
            (0..3)
                .map(|i| {
                    let cfg = Config {
                        id: i as NodeId,
                        addrs: addrs.clone(),
                        dir: temp_path(&format!("restart-{i}")),
                        snap_every: 1000,
                    };
                    spawn(cfg, TcpListener::bind(addrs[i]).unwrap()).unwrap()
                })
                .collect()
        };
        for (round, writes) in [(0u32, 20u32), (1, 1000)] {
            let mut c = crate::client::Client::new(addrs.clone());
            for w in 0..writes {
                let v = [round.to_le_bytes(), w.to_le_bytes()].concat();
                c.put(&round.to_le_bytes(), &v).unwrap();
            }
            nodes = restart(nodes);
            let mut c = crate::client::Client::new(addrs.clone());
            for (r, last) in [(0u32, 19u32), (1, 999)] {
                let v = [r.to_le_bytes(), last.to_le_bytes()].concat();
                let want = (r <= round).then_some(v);
                assert_eq!(c.get(&r.to_le_bytes()).unwrap(), want, "round {round}");
            }
        }
        for node in nodes {
            node.stop().unwrap();
        }
    }
}
