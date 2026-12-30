//! The TCP cluster under the same check as the simulator: clients work on a
//! few shared keys while nodes stop and restart, and what they saw must be
//! linearizable. The simulator tests `fl-raft` and `fl-kv` far harder, but
//! never runs this crate's event loop, threads or client.
//!
//! Time is real here, so a failure can't be replayed from a seed. The
//! violation it prints has to be enough.

use fl_check::Event;
use fl_kv::{Op, Reply};
use fl_server::client::Client;
use fl_server::server::{Config, Handle, spawn};
use rand::{Rng, SeedableRng};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const NODES: usize = 3;
const CLIENTS: u64 = 5;
/// Clients stop by themselves after this, or a failed assertion would leave
/// them running and the test hanging.
const LONGEST: Duration = Duration::from_secs(120);
const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];

fn start(root: &Path, addrs: &[SocketAddr], id: usize, listener: TcpListener) -> Handle {
    let cfg = Config {
        id: id as u32,
        addrs: addrs.to_vec(),
        dir: root.join(id.to_string()),
        snap_every: 50, // often, so that restarts load snapshots too
    };
    spawn(cfg, listener).unwrap()
}

/// One client's operations, one at a time, until told to stop. Every value
/// written is unique, so a read says exactly which write it saw.
fn client(
    id: u64,
    addrs: Vec<SocketAddr>,
    start: Instant,
    answered: &AtomicU64,
    stop: &AtomicBool,
) -> Vec<Event> {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(id);
    // Gets start at a node of the client's own, often a follower. It must
    // send them on to the leader. If it answers itself, it answers them all.
    let mut own_node_first = addrs.clone();
    own_node_first.rotate_left(id as usize % NODES);
    let [mut writer, mut reader] = [addrs, own_node_first].map(|addrs| {
        let mut c = Client::new(addrs);
        c.attempt_timeout = Duration::from_millis(200);
        c.timeout = Duration::from_secs(1);
        c
    });
    let now = || start.elapsed().as_nanos() as u64;
    let mut seen = vec![None; KEYS.len()];
    let mut events = vec![];
    while !stop.load(Ordering::Relaxed) && start.elapsed() < LONGEST {
        let k = rng.random_range(0..KEYS.len());
        let key = KEYS[k].to_vec();
        let value = format!("{id}.{}", events.len()).into_bytes();
        let op = match rng.random_range(0..10) {
            0..5 => Op::Get(key),
            5..7 => Op::Put(key, value),
            7 => Op::Delete(key),
            _ => Op::Cas {
                key,
                expect: seen[k].clone(),
                new: Some(value),
            },
        };
        let invoke = now();
        // After an error the operation may have taken effect, or still may.
        let c = match op {
            Op::Get(_) => &mut reader,
            _ => &mut writer,
        };
        // Some reads take all the keys at once: a get of each, in one span.
        if matches!(op, Op::Get(_)) && rng.random_bool(0.3) {
            let values = c.get_many(KEYS.map(Vec::from).to_vec()).ok();
            answered.fetch_add(u64::from(values.is_some()), Ordering::Relaxed);
            let complete = values.is_some().then(now);
            for (k, key) in KEYS.into_iter().enumerate() {
                let value = values.as_ref().map(|values| values[k].clone());
                if let Some(v) = &value {
                    seen[k] = v.clone();
                }
                events.push(Event {
                    client: id,
                    invoke,
                    complete,
                    op: Op::Get(key.into()),
                    result: value.map(Reply::Value),
                });
            }
            continue;
        }
        let result = c.call(op.clone()).ok();
        answered.fetch_add(u64::from(result.is_some()), Ordering::Relaxed);
        if let Some(Reply::Value(v)) = &result {
            seen[k] = v.clone();
        }
        events.push(Event {
            client: id,
            invoke,
            complete: result.is_some().then(now),
            op,
            result,
        });
    }
    events
}

/// Lets the clients run for 400 ms, or longer on a slow machine: until they
/// have had `n` more answers. A cluster that no longer answers fails here.
fn wait_for_answers(answered: &AtomicU64, n: u64) {
    let want = answered.load(Ordering::Relaxed) + n;
    let deadline = Instant::now() + Duration::from_secs(30);
    thread::sleep(Duration::from_millis(400));
    while answered.load(Ordering::Relaxed) < want {
        assert!(Instant::now() < deadline, "the cluster stopped answering");
        thread::sleep(Duration::from_millis(5));
    }
}

/// Eight times, the leader stops and comes back from its files, every other
/// time along with a second node, which leaves no majority meanwhile.
#[test]
fn histories_stay_linearizable_while_nodes_restart() {
    let root: PathBuf = std::env::temp_dir().join(format!("fl-history-{}", std::process::id()));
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

    let (began, stop) = (Instant::now(), AtomicBool::new(false));
    let answered = AtomicU64::new(0);
    let events: Vec<Event> = thread::scope(|s| {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|id| {
                let (addrs, answered, stop) = (addrs.clone(), &answered, &stop);
                s.spawn(move || client(id, addrs, began, answered, stop))
            })
            .collect();
        for round in 0..8 {
            wait_for_answers(&answered, 50);
            let leads = |n: &Option<Handle>| n.as_ref().is_some_and(Handle::is_leader);
            let first = nodes.iter().position(leads).unwrap_or(0);
            let down: Vec<usize> = (0..1 + round % 2).map(|i| (first + i) % NODES).collect();
            for &i in &down {
                nodes[i].take().unwrap().stop().unwrap();
            }
            thread::sleep(Duration::from_millis(100));
            for &i in &down {
                let listener = TcpListener::bind(addrs[i]).unwrap();
                nodes[i] = Some(start(&root, &addrs, i, listener));
            }
        }
        wait_for_answers(&answered, 50);
        stop.store(true, Ordering::Relaxed);
        clients
            .into_iter()
            .flat_map(|c| c.join().unwrap())
            .collect()
    });
    for node in nodes.into_iter().flatten() {
        node.stop().unwrap();
    }
    std::fs::remove_dir_all(&root).unwrap();

    if let Err(v) = fl_check::check(&events) {
        panic!("{v}");
    }
}
