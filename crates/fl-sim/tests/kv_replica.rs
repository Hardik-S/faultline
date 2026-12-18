//! The KV state machine on the hand-driven cluster (see `common`).

mod common;

use common::Cluster;
use fl_kv::{Applied, Command, Op, Replica, Reply};

fn cmd(client: u64, seq: u64, op: Op) -> Vec<u8> {
    Command { client, seq, op }.encode()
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
    for data in [
        cmd(1, 1, put("x", "a")),
        cmd(2, 1, put("x", "b")),
        cmd(1, 1, put("x", "a")), // client 1 timed out and retried
        cmd(2, 2, Op::Get("x".into())),
        cmd(
            1,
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
    let replies: Vec<Option<Reply>> = applied[l].iter().map(|a| a.reply.clone()).collect();
    assert_eq!(
        replies,
        [
            Some(Reply::Done),
            Some(Reply::Done),
            Some(Reply::Done),
            Some(Reply::Value(Some("b".into()))),
            Some(Reply::Cas(true)),
        ]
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
