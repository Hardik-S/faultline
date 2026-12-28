//! `fl-bench [--clients N] [--secs T] [--reads PCT] [--keys K] [--value B]
//! [--snap-every E] [--fill MB]`: starts a
//! 3-node cluster in this process (real loopback TCP, real fsync, in a
//! temp directory), then runs N closed-loop clients for T seconds. Each
//! does a get with probability PCT%, otherwise a put of B bytes, on one of K
//! keys, and the run reports throughput and latency percentiles (D9).
//! `--fill` first writes that much under other keys, for a large state.
//!
//! `fl-bench --stops N`: how long writes stall when the leader is stopped,
//! N times without warning and N times after it handed over.

use fl_kv::Op;
use fl_server::client::{self, Client};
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
    let value = flag("--value", 100) as usize;
    let snap_every = flag("--snap-every", 10_000);
    let dir = std::env::temp_dir().join(format!("fl-bench-{}", std::process::id()));
    let stops = flag("--stops", 0);
    if stops > 0 {
        let (mut cold, mut handed) = (Vec::new(), Vec::new());
        // Taking turns, so a slow spell of the disk hits both.
        for _ in 0..stops {
            cold.push(longest_put(&dir, false));
            handed.push(longest_put(&dir, true));
        }
        println!("longest put of one client while the leader stops:");
        report("no warning", &mut cold);
        report("handed over", &mut handed);
        return;
    }
    let nodes = start_cluster(&dir, snap_every);
    let addrs: Vec<SocketAddr> = nodes.iter().map(Handle::addr).collect();

    // One write through, so a leader is elected before the clock starts.
    let mut c = Client::new(addrs.clone());
    c.put(b"warmup", b"").expect("cluster never served a write");
    for i in 0..flag("--fill", 0) * 2 {
        let key = format!("fill{i}").into_bytes();
        c.put(&key, &vec![b'f'; 1 << 19]).expect("fill");
    }

    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    let threads: Vec<_> = (0..clients)
        .map(|id| {
            let addrs = addrs.clone();
            thread::spawn(move || {
                let mut rng = ChaCha8Rng::seed_from_u64(id);
                let mut c = Client::new(addrs);
                let (mut gets, mut puts) = (Vec::new(), Vec::new());
                while Instant::now() < end {
                    let key = format!("key{}", rng.random_range(0..keys)).into_bytes();
                    let get = rng.random_range(0..100) < reads;
                    let op = if get {
                        Op::Get(key)
                    } else {
                        Op::Put(key, vec![b'v'; value])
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

/// The longest any put of one closed-loop client takes in a run where the
/// leader is stopped, after handing over or not.
fn longest_put(dir: &std::path::Path, hand_over: bool) -> Duration {
    let mut nodes = start_cluster(dir, 10_000);
    let mut c = Client::new(nodes.iter().map(Handle::addr).collect());
    c.put(b"warmup", b"").expect("a leader");
    let end = Instant::now() + Duration::from_millis(1500);
    let writer = thread::spawn(move || {
        let mut longest = Duration::ZERO;
        while Instant::now() < end {
            let t = Instant::now();
            c.put(b"key", &[b'v'; 100]).expect("request timed out");
            longest = longest.max(t.elapsed());
        }
        longest
    });
    thread::sleep(Duration::from_millis(300));
    let l = nodes.iter().position(Handle::is_leader).expect("a leader");
    if hand_over {
        client::hand_over(nodes[l].addr()).expect("no node took over");
    }
    nodes.swap_remove(l).stop().expect("node failed");
    let longest = writer.join().expect("client thread panicked");
    for n in nodes {
        n.stop().expect("node failed");
    }
    let _ = std::fs::remove_dir_all(dir);
    longest
}

fn start_cluster(dir: &std::path::Path, snap_every: u64) -> Vec<Handle> {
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
                snap_every,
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
