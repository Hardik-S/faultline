//! One node over TCP. A single thread owns the `Node` and its `Replica`
//! and does all the deciding, as the simulator does: everything else only
//! moves bytes. Reader threads (one per inbound connection) feed one
//! channel; writer threads (one per peer) own the outbound connections,
//! so a slow or dead peer can't stall the node loop, and a message to a
//! peer that is down is dropped, which Raft already tolerates.
//!
//! The first frame on a connection says who is calling: `0 | id: u32 LE`
//! for a peer.

use crate::env::{FileDisk, OsEnv};
use crate::frame;
use fl_env::{Env, Nanos, NodeId};
use fl_kv::Replica;
use fl_raft::node::{self, Node, Role};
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
}

/// A running node. Dropping it doesn't stop it; `stop` does.
pub struct Handle {
    stop: Arc<AtomicBool>,
    leader: Arc<AtomicBool>,
    addr: SocketAddr,
    main: JoinHandle<io::Result<()>>,
    accept: JoinHandle<()>,
}

impl Handle {
    /// Whether the node leads right now (as of its last loop turn).
    pub fn is_leader(&self) -> bool {
        self.leader.load(Ordering::Relaxed)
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
    for stream in listener.incoming() {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let Ok(stream) = stream else { continue };
        let tx = tx.clone();
        thread::spawn(move || {
            let _ = read_loop(stream, tx);
        });
    }
}

/// Reads the hello, then forwards frames until the stream or the node ends.
fn read_loop(mut stream: TcpStream, tx: Sender<Event>) -> io::Result<()> {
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
        match rx.recv_timeout(Duration::from_nanos(wait)) {
            Ok(Event::Peer(from, msg)) => {
                if let Err(e) = node.step(&mut env, from, &msg) {
                    // A malformed message is the sender's bug, not ours.
                    if e.kind() != io::ErrorKind::InvalidData {
                        return Err(e);
                    }
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        node.tick(&mut env)?;
        for (to, msg) in env.outbox.drain(..) {
            if let Some(Some(tx)) = peers.get(to as usize)
                && let Err(TrySendError::Disconnected(_)) = tx.try_send(msg)
            {
                return Err(io::Error::other("peer writer died"));
            }
        }
        replica.apply(&node)?;
        let applied = replica.applied();
        if applied >= node.snapshot().index + cfg.snap_every {
            node.take_snapshot(&mut env, applied, replica.kv.snapshot())?;
        }
        leader.store(node.role() == Role::Leader, Ordering::Relaxed);
    }
    Ok(())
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
}
