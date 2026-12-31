//! `fl-bench [--clients N] [--secs T] [--reads PCT] [--keys K] [--value B]
//! [--snap-every E] [--fill MB] [--page P] [--at-followers]`: starts a
//! 3-node cluster in this process (real loopback TCP, real fsync, in a
//! temp directory), then runs N closed-loop clients for T seconds. Each
//! does a get with probability PCT%, otherwise a put of B bytes, on one of K
//! keys, and the run reports throughput and latency percentiles (D9).
//! `--fill` first writes that much under other keys, for a large state.
//! `--page` makes each get read P random keys at once.
//! `--at-followers` sends each client's gets to one of the two followers.
//!
//! `fl-bench --stops N`: how long writes stall when the leader is stopped,
//! N times without warning and N times after it handed over.
//!
//! `fl-bench --rejoin MB`: a follower is down while MB are written, which
//! leaves it behind the leader's log. How long it takes to catch up once it is
//! back, through a snapshot, and how fast the cluster takes one client's puts
//! and the follower itself answers meanwhile.

use fl_kv::{Changes, Op};
use fl_server::client::{self, Client};
use fl_server::server::{self, Config, Handle};
use fl_server::tail::Tail;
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
    let page = flag("--page", 1);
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
    let rejoin_mb = flag("--rejoin", 0);
    if rejoin_mb > 0 {
        return rejoin(&dir, rejoin_mb);
    }
    let nodes = start_cluster(&dir, snap_every);
    let addrs: Vec<SocketAddr> = nodes.iter().map(Handle::addr).collect();

    // One write through, so a leader is elected before the clock starts.
    let mut c = Client::new(addrs.clone());
    c.put(b"warmup", b"").expect("cluster never served a write");
    fill(&mut c, flag("--fill", 0));
    let at_followers = args.iter().any(|a| a == "--at-followers");
    let l = nodes.iter().position(Handle::is_leader).expect("a leader");

    let start = Instant::now();
    let end = start + Duration::from_secs(secs);
    let threads: Vec<_> = (0..clients)
        .map(|id| {
            // Both clients of a thread ask the leader first, or a follower
            // for gets: the client sends them to the first address it has.
            let from = |node: usize| {
                let mut addrs = addrs.clone();
                addrs.rotate_left(node % 3);
                Client::new(addrs)
            };
            let mut writer = from(l);
            let follower = l + 1 + id as usize % 2;
            let mut reader = from(if at_followers { follower } else { l });
            thread::spawn(move || {
                let mut rng = ChaCha8Rng::seed_from_u64(id);
                let (mut gets, mut puts) = (Vec::new(), Vec::new());
                while Instant::now() < end {
                    let get = rng.random_range(0..100) < reads;
                    let c = if get { &mut reader } else { &mut writer };
                    let mut key = || format!("key{}", rng.random_range(0..keys)).into_bytes();
                    let took = if get && page > 1 {
                        let keys = (0..page).map(|_| key()).collect();
                        let t = Instant::now();
                        c.get_many(keys).expect("request timed out");
                        t.elapsed()
                    } else {
                        let op = if get {
                            Op::Get(key())
                        } else {
                            Op::Put(key(), vec![b'v'; value])
                        };
                        let t = Instant::now();
                        c.call(op).expect("request timed out");
                        t.elapsed()
                    };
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

/// Writes `mb` megabytes, each half of one under its own key.
fn fill(c: &mut Client, mb: u64) {
    for i in 0..mb * 2 {
        let key = format!("fill{i}").into_bytes();
        c.put(&key, &vec![b'f'; 1 << 19]).expect("fill");
    }
}

fn rejoin(dir: &std::path::Path, mb: u64) {
    let mut nodes = start_cluster(dir, 10);
    let addrs: Vec<SocketAddr> = nodes.iter().map(Handle::addr).collect();
    let mut c = Client::new(addrs.clone());
    c.put(b"warmup", b"").expect("a leader");
    let l = nodes.iter().position(Handle::is_leader).expect("a leader");
    let f = (l + 1) % 3;
    nodes.remove(f).stop().expect("node failed");
    fill(&mut c, mb);
    let committed = |i: usize, after| {
        let changes = Tail::new(vec![addrs[i]]).poll(after).ok()?;
        let (Changes::Keys { upto, .. } | Changes::Compacted { upto }) = changes;
        Some(upto)
    };
    let target = committed(l, 0).expect("the leader answers");

    let start = Instant::now();
    let listener = TcpListener::bind(addrs[f]).expect("bind the same port");
    nodes.push(start_node(dir, f, &addrs, listener, 10));
    let (mut puts, mut asks) = (Vec::new(), Vec::new());
    loop {
        let t = Instant::now();
        let upto = committed(f, target - 1);
        asks.push(t.elapsed());
        // Asked for what follows an index it hasn't reached, a node answers
        // with that index.
        if upto.is_some_and(|upto| upto >= target) {
            break;
        }
        let t = Instant::now();
        c.put(b"key", &[b'v'; 100]).expect("request timed out");
        puts.push(t.elapsed());
    }
    println!(
        "{mb} MB behind: caught up in {:.2} s",
        start.elapsed().as_secs_f64()
    );
    report("put", &mut puts);
    report("ask the follower", &mut asks);
    for n in nodes {
        n.stop().expect("node failed");
    }
    let _ = std::fs::remove_dir_all(dir);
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
        .map(|(id, l)| start_node(dir, id, &addrs, l, snap_every))
        .collect()
}

fn start_node(
    dir: &std::path::Path,
    id: usize,
    addrs: &[SocketAddr],
    listener: TcpListener,
    snap_every: u64,
) -> Handle {
    let cfg = Config {
        id: id as u32,
        addrs: addrs.to_vec(),
        dir: dir.join(id.to_string()),
        snap_every,
    };
    server::spawn(cfg, listener).expect("start node")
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
