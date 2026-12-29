//! The KV state machine on the hand-driven cluster (see `common`).

mod common;

use common::{Cluster, MS};
use fl_env::Disk;
use fl_kv::{Applied, Changes, Command, Op, Outcome, Replica, Reply, Request, changes};
use fl_raft::node::Msg;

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
    for calls in 0.. {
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
        let took = c.snapshot(f, index, data).is_ok();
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
        if took {
            break; // it needed no more disk calls than that
        }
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
    c.snapshot(l, index, data).unwrap();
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

/// A snapshot crosses in chunks, one per ack. The follower restarts after
/// two of them, which loses what it had, and is sent it from the start. Then
/// one chunk is lost, and the next heartbeat brings it again. A chunk that
/// arrives twice changes nothing.
#[test]
fn a_snapshot_transfer_survives_a_restart_and_a_lost_chunk() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replica = Replica::default();
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    c.isolate(f as u32);
    let a = open(&mut c, l);
    let data = cmd(a, 1, Op::Put("k".into(), vec![b'v'; 100]));
    c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    c.run(100);
    replica.apply(&c.nodes[l]).unwrap();
    let (index, data) = (replica.applied(), replica.kv.snapshot());
    c.snapshot(l, index, data).unwrap();

    // The link stays cut, and this carries what crosses it by hand. The
    // leader's first append after `now` moves finds the follower behind.
    let mut chunks = 0;
    let mut ms = 0;
    while c.nodes[f].snapshot().index < index {
        ms += 1;
        assert!(ms < 1000, "the transfer finishes");
        c.envs[l].now += MS;
        c.nodes[l].tick(&mut c.envs[l]).unwrap();
        for (to, m) in std::mem::take(&mut c.envs[l].outbox) {
            let is_chunk = matches!(Msg::decode(&m), Some(Msg::InstallSnapshot { .. }));
            if to != f as u32 {
                // The third node keeps the leader in office.
                c.nodes[to as usize]
                    .step(&mut c.envs[to as usize], l as u32, &m)
                    .unwrap();
                for (_, ack) in std::mem::take(&mut c.envs[to as usize].outbox) {
                    c.nodes[l].step(&mut c.envs[l], to, &ack).unwrap();
                }
                continue;
            }
            chunks += u32::from(is_chunk);
            if is_chunk && chunks == 3 {
                c.restart(f);
            }
            if is_chunk && chunks == 6 {
                continue; // lost
            }
            for _ in 0..2 {
                c.nodes[f].step(&mut c.envs[f], l as u32, &m).unwrap();
            }
            for (_, ack) in std::mem::take(&mut c.envs[f].outbox) {
                c.nodes[l].step(&mut c.envs[l], f as u32, &ack).unwrap();
            }
        }
    }
    assert!(chunks > 6, "{chunks} chunks");
    assert_eq!(c.nodes[f].snapshot(), c.nodes[l].snapshot());
}

/// A follower gets a snapshot while clients keep writing, with a snapshot
/// due after every entry. They write a third of what the link carries, so the
/// follower receives faster. If the leader snapshotted by count alone,
/// each chunk would belong to a newer snapshot than the one before, and the
/// transfer would never end.
#[test]
fn a_snapshot_transfer_ends_while_clients_write() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replica = Replica::default();
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    c.isolate(f as u32);
    let a = open(&mut c, l);
    let data = cmd(a, 1, Op::Put("big".into(), vec![b'v'; 400]));
    c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    c.run(100);
    replica.apply(&c.nodes[l]).unwrap();
    let (index, data) = (replica.applied(), replica.kv.snapshot());
    c.snapshot(l, index, data).unwrap();

    // From here on the leader's messages are carried by hand, one round trip
    // per millisecond, or one chunk of 16 bytes. A write is about 50.
    let mut taken = 0;
    for ms in 0..2_000 {
        if ms % 10 == 0 {
            let data = cmd(a, 2 + ms / 10, Op::Delete("x".into()));
            c.nodes[l].propose(&mut c.envs[l], data).unwrap();
        }
        c.envs[l].now += MS;
        c.nodes[l].tick(&mut c.envs[l]).unwrap();
        for (to, m) in std::mem::take(&mut c.envs[l].outbox) {
            let node = &mut c.nodes[to as usize];
            node.step(&mut c.envs[to as usize], l as u32, &m).unwrap();
            for (_, ack) in std::mem::take(&mut c.envs[to as usize].outbox) {
                c.nodes[l].step(&mut c.envs[l], to, &ack).unwrap();
            }
        }
        replica.apply(&c.nodes[l]).unwrap();
        if c.nodes[l].snapshot_due(replica.applied(), 1) {
            taken += 1;
            let (index, data) = (replica.applied(), replica.kv.snapshot());
            c.snapshot(l, index, data).unwrap();
        }
    }
    assert!(taken > 1, "it kept taking snapshots: {taken}");
    let (leader, follower) = (&c.nodes[l], &c.nodes[f]);
    assert!(follower.log().last_index() + 5 > leader.log().last_index());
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

/// The log names the keys that committed writes touched, and only those: not
/// gets, and not a write its leader couldn't commit. Once the log is
/// compacted, asking from before the cut says so instead of "nothing".
#[test]
fn changes_lists_committed_writes_until_they_are_compacted() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let a = open(&mut c, l);
    let put = |k: &str| Op::Put(k.into(), "v".into());
    for (seq, op) in [put("x"), Op::Get("y".into()), Op::Delete("z".into())]
        .into_iter()
        .enumerate()
    {
        let data = cmd(a, seq as u64 + 1, op);
        c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    }
    c.run(100);
    let commit = c.nodes[l].commit_index();
    c.isolate(l as u32);
    let lost = cmd(a, 4, put("lost"));
    c.nodes[l].propose(&mut c.envs[l], lost).unwrap();

    let keys = |upto, keys: &[&str]| Changes::Keys {
        upto,
        keys: keys.iter().map(|k| k.as_bytes().to_vec()).collect(),
    };
    for node in &c.nodes {
        assert_eq!(changes(node, 0, 1000), keys(commit, &["x", "z"]));
        // x's entry reaches the limit alone, and the next call goes on.
        assert_eq!(changes(node, 0, 1), keys(commit - 2, &["x"]));
        assert_eq!(changes(node, commit - 2, 1), keys(commit, &["z"]));
        for after in [commit, commit + 5, u64::MAX] {
            assert_eq!(changes(node, after, 1000), keys(after, &[]));
        }
    }

    let mut replica = Replica::default();
    replica.apply(&c.nodes[l]).unwrap();
    let data = replica.kv.snapshot();
    c.snapshot(l, commit, data).unwrap();
    let gone = Changes::Compacted { upto: commit };
    assert_eq!(changes(&c.nodes[l], commit - 1, 1000), gone);
    assert_eq!(changes(&c.nodes[l], commit, 1000), keys(commit, &[]));
}

/// A large state is saved a piece at a time, and the node commits writes in
/// between. The log keeps every entry until the last piece is on disk. A
/// restart before that finds none of the snapshot, and one after it all.
#[test]
fn writes_commit_while_a_snapshot_is_saved() {
    for finish in [false, true] {
        let mut c = Cluster::new(&[&[], &[], &[]]);
        let mut replica = Replica::default();
        c.run(400);
        let l = c.leader();
        let a = open(&mut c, l);
        let data = cmd(a, 1, Op::Put("big".into(), vec![b'v'; 200]));
        c.nodes[l].propose(&mut c.envs[l], data).unwrap();
        c.run(50);
        replica.apply(&c.nodes[l]).unwrap();
        let (index, data) = (replica.applied(), replica.kv.snapshot());
        let pieces = data.len().div_ceil(16) as u64;
        c.nodes[l]
            .take_snapshot(&mut c.envs[l], index, data)
            .unwrap();
        for i in 1..pieces {
            c.nodes[l].save_snapshot_piece(&mut c.envs[l]).unwrap();
            assert!(!c.nodes[l].snapshot_due(u64::MAX, 1), "one at a time");
            let data = cmd(a, 1 + i, Op::Put("n".into(), i.to_string().into()));
            let at = c.nodes[l].propose(&mut c.envs[l], data).unwrap().unwrap();
            c.run(5);
            assert_eq!(c.nodes[l].commit_index(), at);
            assert_eq!(c.nodes[l].log().base(), 0, "not compacted yet");
        }
        if finish {
            c.nodes[l].save_snapshot_piece(&mut c.envs[l]).unwrap();
        }
        assert_eq!(c.nodes[l].saving_snapshot(), !finish);
        c.restart(l);
        let base = if finish { index } else { 0 };
        assert_eq!(c.nodes[l].snapshot().index, base);
        assert_eq!(c.nodes[l].log().base(), base);

        c.run(1000);
        let mut replica = Replica::default();
        replica.apply(&c.nodes[l]).unwrap();
        let last = (pieces - 1).to_string();
        assert_eq!(replica.kv.get(b"n"), Some(last.as_bytes()));
        assert_eq!(replica.kv.get(b"big"), Some(&[b'v'; 200][..]));
    }
}

/// A follower that is still saving its own snapshot gets a later one from the
/// leader: that one is installed, and the rest of its own is never written.
#[test]
fn an_installed_snapshot_overtakes_one_being_saved() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    let mut replica = Replica::default();
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let a = open(&mut c, l);
    let put = |seq| cmd(a, seq, Op::Put("k".into(), vec![b'v'; 50]));
    c.run(50);
    replica.apply(&c.nodes[f]).unwrap();
    let (index, data) = (replica.applied(), replica.kv.snapshot());
    c.nodes[f]
        .take_snapshot(&mut c.envs[f], index, data)
        .unwrap();
    c.nodes[f].save_snapshot_piece(&mut c.envs[f]).unwrap();
    assert!(c.nodes[f].saving_snapshot());

    c.isolate(f as u32);
    c.nodes[l].propose(&mut c.envs[l], put(1)).unwrap();
    c.run(50);
    let mut replica = Replica::default();
    replica.apply(&c.nodes[l]).unwrap();
    let later = replica.applied();
    c.snapshot(l, later, replica.kv.snapshot()).unwrap();
    c.cut.clear();
    c.run(100);
    assert_eq!(c.nodes[f].snapshot().index, later, "installed");
    assert!(!c.nodes[f].saving_snapshot());
    c.nodes[f].save_snapshot_piece(&mut c.envs[f]).unwrap();
    c.restart(f);
    assert_eq!(c.nodes[f].snapshot(), c.nodes[l].snapshot());
}

/// A follower with a snapshot of its own due is sent one by the leader. It
/// doesn't begin its own meanwhile, or each would push the other out of the
/// file. Once that transfer is given up for entries, its own is due again.
#[test]
fn a_follower_receiving_a_snapshot_does_not_begin_its_own() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let a = open(&mut c, l);
    c.run(50);
    let (term, commit) = (c.nodes[l].term(), c.nodes[f].commit_index());
    let due = |c: &Cluster| c.nodes[f].snapshot_due(c.nodes[f].commit_index(), 1);
    assert!(due(&c));

    let chunk = Msg::InstallSnapshot {
        term,
        index: commit + 2,
        snap_term: term,
        round: 0,
        offset: 0,
        done: false,
        data: vec![1],
    };
    c.nodes[f]
        .step(&mut c.envs[f], l as u32, &chunk.encode())
        .unwrap();
    assert!(!due(&c), "while it receives one");
    assert!(!c.nodes[f].saving_snapshot());

    for seq in 1..=3 {
        let data = cmd(a, seq, Op::Delete("x".into()));
        c.nodes[l].propose(&mut c.envs[l], data).unwrap();
    }
    c.run(100);
    assert!(due(&c), "the entries made that transfer pointless");
}
