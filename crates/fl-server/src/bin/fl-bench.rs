//! `fl-bench [--clients N] [--secs T] [--reads PCT] [--keys K]`: starts a
//! 3-node cluster in this process (real loopback TCP, real fsync, in a
//! temp directory), then runs N closed-loop clients for T seconds. Each
//! does a get with probability PCT%, otherwise a 100-byte put, on one of K
//! keys, and the run reports throughput and latency percentiles (D9).

use fl_kv::Op;
use fl_server::client::Client;
use fl_server::server::{self, Config, Handle};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str, default: u64| -> u64 {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .map_or(default, |v| v.parse().expect("flags take numbers"))
    };
    let (clients, secs, reads, keys) = (
        flag("--clients", 8),
        flag("--secs", 10),
        flag("--reads", 50),
        flag("--keys", 1000),
    );
    let dir = std::env::temp_dir().join(format!("fl-bench-{}", std::process::id()));
    let nodes = start_cluster(&dir);
    let addrs: Vec<SocketAddr> = nodes.iter().map(Handle::addr).collect();

    // One write through, so a leader is elected before the clock starts.
    Client::new(u64::MAX, addrs.clone())
        .put(b"warmup", b"")
        .expect("cluster never served a write");

    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    let threads: Vec<_> = (0..clients)
        .map(|id| {
            let addrs = addrs.clone();
            thread::spawn(move || {
                let mut rng = ChaCha8Rng::seed_from_u64(id);
                let mut c = Client::new(id + 1, addrs);
                let (mut gets, mut puts) = (Vec::new(), Vec::new());
                while Instant::now() < end {
                    let key = format!("key{}", rng.random_range(0..keys)).into_bytes();
                    let get = rng.random_range(0..100) < reads;
                    let op = if get {
                        Op::Get(key)
                    } else {
                        Op::Put(key, vec![b'v'; 100])
                    };
                    let t = Instant::now();
                    c.call(op).expect("request timed out");
                    let took = t.elapsed();
                    if get { &mut gets } else { &mut puts }.push(took);
                }
                (gets, puts)
            })
        })
        .collect();
    let (mut gets, mut puts) = (Vec::new(), Vec::new());
    for t in threads {
        let (g, p) = t.join().expect("client thread panicked");
        gets.extend(g);
        puts.extend(p);
    }
    let elapsed = start.elapsed().as_secs_f64();
    let total = gets.len() + puts.len();
    println!(
        "3 nodes, {clients} clients, {reads}% reads, {keys} keys, {elapsed:.1} s: {:.0} ops/s",
        total as f64 / elapsed
    );
    let mut all: Vec<Duration> = gets.iter().chain(&puts).copied().collect();
    report("get", &mut gets);
    report("put", &mut puts);
    report("all", &mut all);
    for n in nodes {
        n.stop().expect("node failed");
    }
    let _ = std::fs::remove_dir_all(dir);
}

fn start_cluster(dir: &std::path::Path) -> Vec<Handle> {
    let _ = std::fs::remove_dir_all(dir);
    let listeners: Vec<TcpListener> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind loopback"))
        .collect();
    let addrs: Vec<SocketAddr> = listeners
        .iter()
        .map(|l| l.local_addr().expect("bound"))
        .collect();
    (0..3)
        .zip(listeners)
        .map(|(id, l)| {
            let cfg = Config {
                id,
                addrs: addrs.clone(),
                dir: dir.join(id.to_string()),
                snap_every: 10_000,
            };
            server::spawn(cfg, l).expect("start node")
        })
        .collect()
}

/// `count  p50  p99  max`, in milliseconds.
fn report(name: &str, lat: &mut [Duration]) {
    if lat.is_empty() {
        return;
    }
    lat.sort_unstable();
    let at = |q: f64| lat[((lat.len() - 1) as f64 * q).round() as usize].as_secs_f64() * 1e3;
    println!(
        "  {name}: {:>7} ops  p50 {:>7.2} ms  p99 {:>7.2} ms  max {:>7.2} ms",
        lat.len(),
        at(0.50),
        at(0.99),
        at(1.0)
    );
}
