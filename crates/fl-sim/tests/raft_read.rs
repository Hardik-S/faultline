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

/// Why D5 has no lease reads. A leader's clock runs at a quarter speed, and
/// it is cut off. Its followers' leases on their votes run out on time, they
/// elect a new leader, and it commits a write. By the old leader's slow
/// clock its lease still holds, so a lease read there would return the old
/// value: stale. A ReadIndex read on the same node never confirms.
#[test]
fn lease_read_goes_stale_when_the_leaders_clock_runs_slow() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    c.run(10); // a heartbeat round is acked, so the lease is fresh
    c.clock_step[old] = common::MS / 4;
    c.isolate(old as u32);
    let read = c.nodes[old].read_index(&mut c.envs[old]).unwrap();
    let mut write = None;
    for _ in 0..1_000 {
        c.run(1);
        assert_eq!(c.nodes[old].ready_reads(), [], "ReadIndex {read} confirmed");
        let new = (0..3).find(|&i| i != old && c.nodes[i].role() == Role::Leader);
        if let (Some(new), None) = (new, write) {
            write = c.nodes[new]
                .propose(&mut c.envs[new], b"put".to_vec())
                .unwrap();
        }
        let new = new.filter(|&i| write.is_some_and(|w| c.nodes[i].commit_index() >= w));
        if new.is_some() {
            let stale = c.nodes[old].lease_read(&mut c.envs[old]);
            assert!(
                stale.is_some_and(|i| i < write.unwrap()),
                "the old leader's lease ran out first: {stale:?}"
            );
            return;
        }
    }
    panic!("no new leader committed the write");
}
