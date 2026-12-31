//! ReadIndex reads (thesis §6.4) on the hand-driven cluster (see `common`).

mod common;

use common::Cluster;
use fl_raft::node::{Msg, Role};

/// A leader confirms a read only after a majority acks a heartbeat sent
/// after it, and only at a commit index from its own term.
#[test]
fn leader_confirms_a_read_after_one_round() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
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

/// A follower serves a read at the index the leader confirms for it, which
/// covers a write the follower hasn't heard is committed.
#[test]
fn follower_reads_at_the_leaders_index() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    c.cut.insert((l as u32, f as u32));
    let write = c.nodes[l]
        .propose(&mut c.envs[l], b"put".to_vec())
        .unwrap()
        .unwrap();
    c.run(1);
    assert_eq!(c.nodes[l].commit_index(), write);
    assert!(c.nodes[f].commit_index() < write);
    c.cut.clear();
    let id = c.nodes[f].read_index(&mut c.envs[f]).unwrap();
    assert_eq!(c.nodes[f].ready_reads(), [], "the leader hasn't answered");
    assert!(c.nodes[f].reading(id));
    c.run(1);
    assert_eq!(c.nodes[f].ready_reads(), [(id, write)]);
    assert!(!c.nodes[f].reading(id), "taken once");
    assert_eq!(c.nodes[l].ready_reads(), [], "it isn't the leader's read");
}

/// The leader a follower asks is cut off from everyone else, so it can't
/// tell whether it still leads. The follower gets no index from it, and
/// learns that the read is lost once a new leader shows up.
#[test]
fn follower_gets_no_index_from_a_cut_off_leader() {
    let mut c = Cluster::new(&[&[], &[], &[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    let f = (old + 1) % 5;
    for p in (0..5).filter(|&p| p != f as u32) {
        c.cut.insert((old as u32, p));
        c.cut.insert((p, old as u32));
    }
    let id = c.nodes[f].read_index(&mut c.envs[f]).unwrap();
    for _ in 0..2_000 {
        c.run(1);
        assert_eq!(c.nodes[f].ready_reads(), [], "one ack isn't a majority");
    }
    assert!(!c.nodes[f].reading(id));
}

/// The request is lost, but the follower still hears from the leader. The
/// read is given up after an election timeout, so its client can ask again.
#[test]
fn follower_gives_up_a_lost_read() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let id = c.nodes[f].read_index(&mut c.envs[f]).unwrap();
    c.envs[f].outbox.clear();
    c.run(100);
    assert_eq!(c.nodes[f].ready_reads(), []);
    assert!(c.nodes[f].reading(id), "it may still be answered");
    c.run(100);
    assert_eq!(c.nodes[f].ready_reads(), []);
    assert!(!c.nodes[f].reading(id));
    assert_eq!(c.leader(), l, "nothing else went wrong");
}

/// A node that can't confirm a read says so at once, so the asker's client
/// needn't wait. This one led, restarted, and is now a follower.
#[test]
fn a_node_that_no_longer_leads_refuses_a_followers_read() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let (term, id) = (c.nodes[l].term(), 7);
    let asker = (l + 1) % 3;
    c.restart(l);
    let ask = Msg::ReadRequest { term, id }.encode();
    c.nodes[l].step(&mut c.envs[l], asker as u32, &ask).unwrap();
    let (to, answer) = c.envs[l].outbox.pop().expect("an answer");
    assert_eq!(to, asker as u32);
    let index = None;
    assert_eq!(
        Msg::decode(&answer),
        Some(Msg::ReadReply { term, id, index })
    );
}

/// Why a read's id is random. A follower asks, restarts, and asks again
/// after a write. The answer to its first read arrives only now, with an
/// index from before the write, and mustn't pass for the second's. Ids
/// counted from 0 at each start would be the same.
#[test]
fn an_answer_from_before_a_restart_confirms_nothing() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let (term, before) = (c.nodes[l].term(), c.nodes[l].commit_index());
    let old = c.nodes[f].read_index(&mut c.envs[f]).unwrap();
    c.restart(f);
    c.envs[f].outbox.clear();
    let write = c.nodes[l]
        .propose(&mut c.envs[l], b"put".to_vec())
        .unwrap()
        .unwrap();
    c.run(50);
    let id = c.nodes[f].read_index(&mut c.envs[f]).unwrap();
    let late = Msg::ReadReply {
        term,
        id: old,
        index: Some(before),
    };
    c.nodes[f]
        .step(&mut c.envs[f], l as u32, &late.encode())
        .unwrap();
    assert_eq!(c.nodes[f].ready_reads(), []);
    c.run(1);
    assert_eq!(c.nodes[f].ready_reads(), [(id, write)]);
}
