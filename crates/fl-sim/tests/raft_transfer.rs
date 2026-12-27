//! Leadership transfer (thesis §3.10) on the hand-driven cluster.

mod common;

use common::Cluster;
use fl_raft::node::{Msg, Role};

/// The next leader is in place a few message delays after `hand_over`, with
/// no timeout (150 ms at least) in between, though every voter has just
/// heard from the old one.
#[test]
fn a_handed_over_leadership_skips_the_election_timeout() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    let term = c.nodes[old].term();
    c.nodes[old].hand_over(&mut c.envs[old]);
    c.run(5);
    let new = c.leader();
    assert_ne!(new, old);
    assert_eq!(c.nodes[new].term(), term + 1);
}

/// Neither follower has the leader's last entry. Whoever takes over must be
/// sent it first, so it is still there, and commits, under the new leader.
#[test]
fn the_next_leader_is_caught_up_first() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    c.isolate(old as u32);
    let index = c.nodes[old]
        .propose(&mut c.envs[old], b"last".to_vec())
        .unwrap()
        .unwrap();
    c.run(5); // the appends are lost
    c.cut.clear();
    for _ in 0..20 {
        c.nodes[old].hand_over(&mut c.envs[old]);
        c.run(1);
    }
    let new = c.leader();
    assert_ne!(new, old);
    assert_eq!(c.nodes[new].log().entries_from(index, 1)[0].data, b"last");
    c.run(100);
    assert!(c.nodes[new].commit_index() > index);
}

/// A `TimeoutNow` the network held back until its sender was deposed starts
/// nothing.
#[test]
fn an_old_request_to_take_over_is_ignored() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let f = (l + 1) % 3;
    let term = c.nodes[f].term();
    let late = Msg::TimeoutNow { term: term - 1 }.encode();
    c.nodes[f].step(&mut c.envs[f], l as u32, &late).unwrap();
    assert_eq!(
        (c.nodes[f].role(), c.nodes[f].term()),
        (Role::Follower, term)
    );
    c.run(400);
    assert_eq!(c.leader(), l);
}
