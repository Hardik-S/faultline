//! The KV state machine on the hand-driven cluster (see `common`).

mod common;

use common::Cluster;
use fl_env::Disk;
use fl_kv::{Applied, Command, Op, Outcome, Replica, Reply, Request};

fn cmd(client: u64, seq: u64, op: Op) -> Vec<u8> {
    Request::Command(Command { client, seq, op }).encode()
}

/// Opens a session through node `l`, which leads, and returns its id.
fn open(c: &mut Cluster, l: usize) -> u64 {
    let open = Request::Open {
        nonce: 0,
        idle: 100,
    }
    .encode();
    c.nodes[l].propose(&mut c.envs[l], open).unwrap().unwrap()
}

/// Every node applies the same commands in the same order, with the same
/// replies, and a retried command committed twice is applied once. A node
/// that crashes and restarts rebuilds the same state from its log.
#[test]
fn replicas_agree_and_rebuild_after_restart() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replicas: Vec<Replica> = (0..3).map(|_| Replica::default()).collect();
    c.run(400);
    let l = c.leader();
    let put = |k: &str, v: &str| Op::Put(k.into(), v.into());
    let (a, b) = (open(&mut c, l), open(&mut c, l));
    for data in [
        cmd(a, 1, put("x", "a")),
        cmd(b, 1, put("x", "b")),
        cmd(a, 1, put("x", "a")), // it timed out and retried
        cmd(b, 2, Op::Get("x".into())),
        cmd(
            a,
            2,
            Op::Cas {
                key: "x".into(),
                expect: Some("b".into()),
                new: Some("c".into()),
            },
        ),
    ] {
        c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    }
    c.run(100);

    let applied: Vec<Vec<Applied>> = (0..3)
        .map(|i| replicas[i].apply(&c.nodes[i]).unwrap())
        .collect();
    let outcomes: Vec<Outcome> = applied[l].iter().map(|a| a.outcome.clone()).collect();
    assert_eq!(outcomes[..2], [Outcome::Opened(a), Outcome::Opened(b)]);
    assert_eq!(
        outcomes[2..],
        [
            Reply::Done,
            Reply::Done,
            Reply::Done,
            Reply::Value(Some("b".into())),
            Reply::Cas(true),
        ]
        .map(Outcome::Reply)
    );
    for i in 0..3 {
        assert_eq!(applied[i], applied[l], "node {i}");
        assert_eq!(replicas[i].kv, replicas[l].kv, "node {i}");
    }
    assert_eq!(replicas[l].kv.get(b"x"), Some(&b"c"[..]));

    let f = (l + 1) % 3;
    c.restart(f);
    replicas[f] = Replica::default();
    c.run(100);
    replicas[f].apply(&c.nodes[f]).unwrap();
    assert_eq!(replicas[f].applied(), c.nodes[l].commit_index());
    assert_eq!(replicas[f].kv, replicas[l].kv);
}

/// Every node snapshots what it applied, and its log is compacted behind
/// the snapshot. Power fails at each disk call of a follower's snapshot in
/// turn: on restart a fresh replica, loading whatever snapshot survived and
/// applying the log after it, reaches the same state as the leader.
#[test]
fn restart_loads_the_snapshot_and_applies_the_rest() {
    let put = |k: &str, v: &str| Op::Put(k.into(), v.into());
    for calls in 0..=14 {
        let mut c = Cluster::new(&[&[], &[], &[]]);
        let mut replicas: Vec<Replica> = (0..3).map(|_| Replica::default()).collect();
        c.run(400);
        let l = c.leader();
        let a = open(&mut c, l);
        for seq in 1..=4 {
            let data = cmd(a, seq, put("x", &seq.to_string()));
            c.nodes[l].propose(&mut c.envs[l], data).unwrap();
        }
        c.run(100);
        let f = (l + 1) % 3;
        for i in 0..3 {
            replicas[i].apply(&c.nodes[i]).unwrap();
        }
        let (index, data) = (replicas[f].applied(), replicas[f].kv.snapshot());
        c.envs[f].disk.die_after = Some(calls);
        let took = c.nodes[f]
            .take_snapshot(&mut c.envs[f], index, data)
            .is_ok();
        if took {
            assert_eq!(c.nodes[f].log().base(), index, "log compacted");
        }
        c.nodes[l]
            .propose(&mut c.envs[l], cmd(a, 5, put("y", "5")))
            .unwrap();
        c.restart(f);
        replicas[f] = Replica::default();
        if took {
            assert_eq!(c.nodes[f].snapshot().index, index, "call {calls}");
            assert_eq!(c.nodes[f].log().base(), index);
        }
        c.run(100);
        replicas[l].apply(&c.nodes[l]).unwrap();
        replicas[f].apply(&c.nodes[f]).unwrap();
        assert_eq!(
            replicas[f].applied(),
            c.nodes[l].commit_index(),
            "call {calls}"
        );
        assert_eq!(replicas[f].kv, replicas[l].kv, "call {calls}");
    }
}

/// A follower cut off while the leader writes and compacts its log comes
/// back needing entries the leader no longer has. It gets the snapshot
/// instead, loads it, and catches up with the entries after it.
#[test]
fn a_follower_behind_the_snapshot_catches_up_through_it() {
    let put = |k: &str, v: &str| Op::Put(k.into(), v.into());
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replicas: Vec<Replica> = (0..3).map(|_| Replica::default()).collect();
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    c.isolate(f as u32);
    let a = open(&mut c, l);
    for seq in 1..=10 {
        let data = cmd(a, seq, put(&format!("k{}", seq % 3), &seq.to_string()));
        c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    }
    c.run(100);
    replicas[l].apply(&c.nodes[l]).unwrap();
    let (index, data) = (replicas[l].applied(), replicas[l].kv.snapshot());
    c.nodes[l]
        .take_snapshot(&mut c.envs[l], index, data)
        .unwrap();
    c.nodes[l]
        .propose(&mut c.envs[l], cmd(a, 11, put("y", "11")))
        .unwrap();
    c.run(50);
    assert_eq!(c.nodes[f].log().last_index(), 1, "only the first no-op");

    c.cut.clear();
    c.run(100);
    assert_eq!(c.leader(), l);
    assert_eq!(c.nodes[f].snapshot().index, index, "installed");
    assert_eq!(c.nodes[f].log().base(), index, "log replaced");
    replicas[l].apply(&c.nodes[l]).unwrap();
    replicas[f].apply(&c.nodes[f]).unwrap();
    assert_eq!(replicas[f].applied(), c.nodes[l].commit_index());
    assert_eq!(replicas[f].kv, replicas[l].kv);
    assert_eq!(replicas[f].kv.get(b"y"), Some(&b"11"[..]));
}

/// A batch proposed at once lands in order, in one log write, and every
/// replica applies it in that order. A follower can't take a batch.
#[test]
fn a_proposed_batch_commits_in_order() {
    let put = |k: &str, v: &str| Op::Put(k.into(), v.into());
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replicas: Vec<Replica> = (0..3).map(|_| Replica::default()).collect();
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let ids = [(); 3].map(|_| open(&mut c, l));
    let batch = vec![
        cmd(ids[0], 1, put("x", "a")),
        cmd(ids[1], 1, put("x", "b")),
        cmd(ids[2], 1, put("y", "c")),
    ];
    assert_eq!(
        c.nodes[f]
            .propose_batch(&mut c.envs[f], batch.clone())
            .unwrap(),
        None
    );
    let before = c.envs[l].disk.read(fl_raft::log::FILES[0]).unwrap().len();
    let last = c.nodes[l]
        .propose_batch(&mut c.envs[l], batch)
        .unwrap()
        .unwrap();
    let after = c.envs[l].disk.read(fl_raft::log::FILES[0]).unwrap();
    // One sync: three records then a single 16-byte sync marker.
    let marker = u32::MAX.to_le_bytes();
    let markers = after[before..].windows(4).filter(|w| *w == marker).count();
    assert_eq!(markers, 1, "one sync for the batch");
    c.run(100);
    for i in 0..3 {
        let applied = replicas[i].apply(&c.nodes[i]).unwrap();
        let order: Vec<u64> = applied.iter().map(|a| a.request.id().0).collect();
        assert_eq!(order[3..], ids, "node {i}");
        assert_eq!(applied.last().unwrap().index, last);
        assert_eq!(replicas[i].kv.get(b"x"), Some(&b"b"[..]));
    }
}
