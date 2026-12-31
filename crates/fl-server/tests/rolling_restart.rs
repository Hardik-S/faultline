//! An upgrade as an operator does it: one node at a time hands over, stops
//! and comes back, and the next one waits until it has caught up. A client
//! that writes all the while must not see an error.

use fl_server::client::{Client, hand_over, status};
use fl_server::server::{Config, Handle, spawn};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const NODES: usize = 3;
/// Clients stop by themselves after this, or a failed assertion would leave
/// them running and the test hanging.
const LONGEST: Duration = Duration::from_secs(60);

fn start(root: &Path, addrs: &[SocketAddr], id: usize, listener: TcpListener) -> Handle {
    let cfg = Config {
        id: id as u32,
        addrs: addrs.to_vec(),
        dir: root.join(id.to_string()),
        snap_every: 50,
    };
    spawn(cfg, listener).unwrap()
}

/// A number from a node's status line, or 0 if it doesn't answer.
fn field(addr: SocketAddr, name: &str) -> u64 {
    let line = status(addr).unwrap_or_default();
    line.split(' ')
        .find_map(|word| word.strip_prefix(name)?.strip_prefix('='))
        .map_or(0, |n| n.parse().unwrap())
}

/// Waits until `node` has applied all that any node knew was committed when
/// this began.
fn catch_up(addrs: &[SocketAddr], node: usize) {
    let commit = addrs.iter().map(|&a| field(a, "commit")).max().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while field(addrs[node], "applied") < commit {
        assert!(Instant::now() < deadline, "node {node} stays behind");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_rolling_restart_fails_no_write() {
    let root = std::env::temp_dir().join(format!("fl-rolling-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let listeners: Vec<TcpListener> = (0..NODES)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let mut nodes: Vec<Option<Handle>> = listeners
        .into_iter()
        .enumerate()
        .map(|(i, l)| Some(start(&root, &addrs, i, l)))
        .collect();
    let mut client = Client::new(addrs.clone());
    client.put(b"n", b"0").unwrap(); // someone leads

    let stop = AtomicBool::new(false);
    let (writes, longest) = thread::scope(|s| {
        let writer = s.spawn(|| {
            let mut client = Client::new(addrs.clone());
            let (began, mut n, mut longest) = (Instant::now(), 0u32, Duration::ZERO);
            while !stop.load(Ordering::Relaxed) && began.elapsed() < LONGEST {
                n += 1;
                let sent = Instant::now();
                client.put(b"n", n.to_string().as_bytes()).unwrap();
                longest = longest.max(sent.elapsed());
            }
            (n, longest)
        });
        for i in 0..NODES {
            // Fails if this node doesn't lead, and then there is no need.
            let _ = hand_over(addrs[i]);
            nodes[i].take().unwrap().stop().unwrap();
            let listener = TcpListener::bind(addrs[i]).unwrap();
            nodes[i] = Some(start(&root, &addrs, i, listener));
            catch_up(&addrs, i);
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap()
    });
    println!("{writes} writes, the longest took {longest:?}");
    let last = client.get(b"n").unwrap().unwrap();
    assert_eq!(last, writes.to_string().into_bytes());

    for node in nodes.into_iter().flatten() {
        node.stop().unwrap();
    }
    std::fs::remove_dir_all(&root).unwrap();
}
