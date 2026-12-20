//! One node over TCP. A single thread owns the `Node` and its `Replica`
//! and does all the deciding, as the simulator does: everything else only
//! moves bytes. Reader threads (one per inbound connection) feed one
//! channel; writer threads (one per peer) own the outbound connections,
//! so a slow or dead peer can't stall the node loop, and a message to a
//! peer that is down is dropped, which Raft already tolerates.
//!
//! The first frame on a connection says who is calling: `0 | id: u32 LE`
//! for a peer, `1` for a client. A client then sends `fl_kv::Command`s,
//! one at a time, and gets back one frame per command:
//! - `0 | reply`: the command took effect (`fl_kv::Reply` encoding);
//! - `1`: this node doesn't lead (or can't serve reads yet): try another;
//! - `2`: the command didn't decode.
//!
//! Writes are answered once applied; gets go through ReadIndex (D5). A
//! request that loses its leader midway gets no answer, and the client
//! times out and retries the same `(client, seq)` elsewhere: the session
//! table makes that safe (D6).

use crate::env::{FileDisk, OsEnv};
use crate::frame;
use fl_env::{Env, Nanos, NodeId};
use fl_kv::{Command, Op, Replica, Reply};
use fl_raft::node::{self, Node, Role};
use std::collections::HashMap;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MS: Nanos = 1_000_000;

pub struct Config {
    pub id: NodeId,
    /// Every node's address, this one's included, indexed by id.
    pub addrs: Vec<SocketAddr>,
    /// Where this node keeps its files.
    pub dir: PathBuf,
    /// Snapshot the replica every this many applied entries.
    pub snap_every: u64,
}

enum Event {
    Peer(NodeId, Vec<u8>),
    /// A client connected: its id here, and the stream to answer on.
    Client(u64, TcpStream),
    Request(u64, Vec<u8>),
    Gone(u64),
}

pub const OK: u8 = 0;
pub const NOT_LEADER: u8 = 1;
pub const MALFORMED: u8 = 2;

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
    for (conn, stream) in (0..).zip(listener.incoming()) {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let Ok(stream) = stream else { continue };
        let tx = tx.clone();
        thread::spawn(move || {
            let _ = read_loop(conn, stream, &tx);
            let _ = tx.send(Event::Gone(conn));
        });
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
    let mut env = OsEnv::new(cfg.id, FileDisk::new(&cfg.dir)?);
    let raft = node::Config {
        id: cfg.id,
        peers: (0..n).filter(|&p| p != cfg.id).collect(),
        // Loopback TCP plus fsync per append: an order of magnitude slower
        // than the simulator's network, so the timeouts are longer.
        election_timeout: 300 * MS,
        heartbeat: 50 * MS,
        max_batch: 64,
    };
    let mut node = Node::open(raft, &mut env)?;
    let mut replica = Replica::default();
    let mut clients: HashMap<u64, TcpStream> = HashMap::new();
    // Writes proposed here, by `(client, seq)`: the connection to answer.
    let mut writes: HashMap<(u64, u64), u64> = HashMap::new();
    // ReadIndex reads started here: read id -> (connection, key).
    let mut reads: HashMap<u64, (u64, Vec<u8>)> = HashMap::new();
    // Confirmed reads `(id, index)` waiting for the replica to reach `index`.
    let mut ready: Vec<(u64, u64)> = Vec::new();
    // One bounded queue per peer: when a peer can't keep up, its messages
    // are dropped here instead of piling up.
    let peers: Vec<Option<SyncSender<Vec<u8>>>> = cfg
        .addrs
        .iter()
        .enumerate()
        .map(|(p, &addr)| {
            (p as NodeId != cfg.id).then(|| {
                let (tx, rx) = mpsc::sync_channel(1024);
                let me = cfg.id;
                thread::spawn(move || write_loop(me, addr, rx));
                tx
            })
        })
        .collect();

    while !stop.load(Ordering::Relaxed) {
        let wait = node.deadline().saturating_sub(env.now()).min(10 * MS);
        // Wait for one event, then take whatever else is already queued,
        // so the writes among them share one proposal (group commit).
        let first = match rx.recv_timeout(Duration::from_nanos(wait)) {
            Ok(ev) => Some(ev),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        // Writes to propose this turn: `((client, seq), connection, command)`.
        let mut batch: Vec<((u64, u64), u64, Vec<u8>)> = Vec::new();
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
                Event::Request(conn, req) => match Command::decode(&req) {
                    None => answer_client(&mut clients, conn, &[MALFORMED]),
                    Some(Command {
                        op: Op::Get(key), ..
                    }) => match node.read_index(&mut env) {
                        Some(id) => {
                            reads.insert(id, (conn, key));
                        }
                        None => answer_client(&mut clients, conn, &[NOT_LEADER]),
                    },
                    Some(cmd) => batch.push(((cmd.client, cmd.seq), conn, req)),
                },
            }
        }
        if !batch.is_empty() {
            let data = batch.iter().map(|(_, _, req)| req.clone()).collect();
            let leading = node.propose_batch(&mut env, data)?.is_some();
            for (key, conn, _) in batch {
                if leading {
                    writes.insert(key, conn);
                } else {
                    answer_client(&mut clients, conn, &[NOT_LEADER]);
                }
            }
        }
        node.tick(&mut env)?;
        for (to, msg) in env.outbox.drain(..) {
            if let Some(Some(tx)) = peers.get(to as usize)
                && let Err(TrySendError::Disconnected(_)) = tx.try_send(msg)
            {
                return Err(io::Error::other("peer writer died"));
            }
        }
        for a in replica.apply(&node)? {
            if let (Some(reply), Some(conn)) = (a.reply, writes.remove(&(a.cmd.client, a.cmd.seq)))
            {
                answer_client(&mut clients, conn, &ok(&reply));
            }
        }
        let applied = replica.applied();
        ready.extend(node.ready_reads());
        ready.retain(|&(id, index)| {
            if index > applied {
                return true;
            }
            if let Some((conn, key)) = reads.remove(&id) {
                let value = replica.kv.get(&key).map(<[u8]>::to_vec);
                answer_client(&mut clients, conn, &ok(&Reply::Value(value)));
            }
            false
        });
        if node.role() != Role::Leader {
            // Its reads were dropped (see `ready_reads`), and its writes
            // may never commit: those clients time out and retry.
            reads.clear();
            writes.clear();
        }
        if applied >= node.snapshot().index + cfg.snap_every {
            node.take_snapshot(&mut env, applied, replica.kv.snapshot())?;
        }
        leader.store(node.role() == Role::Leader, Ordering::Relaxed);
    }
    Ok(())
}

fn ok(reply: &Reply) -> Vec<u8> {
    let mut out = vec![OK];
    out.extend_from_slice(&reply.encode());
    out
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
    use crate::env::temp_dir;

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

    /// Puts, gets and a cas go through whichever node leads, wherever the
    /// client starts. With the leader stopped, the cluster keeps serving, and everything written
    /// before the stop reads back.
    #[test]
    fn clients_read_their_writes_across_a_leader_stop() {
        let mut nodes = cluster("kv", 3);
        let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.addr).collect();
        let mut c = crate::client::Client::new(1, addrs.clone());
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
        let mut c2 = crate::client::Client::new(2, addrs);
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
}
