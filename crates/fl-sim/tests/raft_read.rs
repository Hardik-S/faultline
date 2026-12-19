//! ReadIndex reads (thesis §6.4) on the hand-driven cluster (see `common`).

mod common;

use common::Cluster;
use fl_raft::node::Role;

/// A leader confirms a read only after a majority acks a heartbeat sent
/// after it, and only at a commit index from its own term.
#[test]
fn leader_confirms_a_read_after_one_round() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    assert_eq!(c.nodes[f].read_index(&mut c.envs[f]), None, "a follower");

    let commit = c.nodes[l].commit_index();
    let id = c.nodes[l].read_index(&mut c.envs[l]).unwrap();
    assert_eq!(c.nodes[l].ready_reads(), [], "no ack has arrived yet");
    c.run(1);
    assert_eq!(c.nodes[l].ready_reads(), [(id, commit)]);
    assert_eq!(c.nodes[l].ready_reads(), [], "taken once");
}

/// The leader is cut off, takes a read, and the majority side elects a new
/// leader and commits a write. The old leader must never confirm the read:
/// the value it would serve is stale. The new leader's reads see the write.
#[test]
fn cut_off_leader_never_confirms_a_read() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    c.isolate(old as u32);
    let stale = c.nodes[old].read_index(&mut c.envs[old]).unwrap();
    let mut new = None;
    for _ in 0..1_000 {
        c.run(1);
        assert_eq!(
            c.nodes[old].ready_reads(),
            [],
            "stale read {stale} confirmed"
        );
        new = new.or_else(|| (0..3).find(|&i| i != old && c.nodes[i].role() == Role::Leader));
    }
    let new = new.expect("the majority side elects a leader");
    let write = c.nodes[new]
        .propose(&mut c.envs[new], b"put".to_vec())
        .unwrap()
        .unwrap();
    c.run(5);
    assert!(c.nodes[new].commit_index() >= write);
    let id = c.nodes[new].read_index(&mut c.envs[new]).unwrap();
    c.run(1);
    let ready = c.nodes[new].ready_reads();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].0, id);
    assert!(ready[0].1 >= write, "the read's index covers the write");
}
