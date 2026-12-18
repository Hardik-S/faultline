//! Partitions on the hand-driven cluster: CheckQuorum and the leader lease.

mod common;

use common::{Cluster, MS};
use fl_raft::node::{Msg, Role};

/// A leader cut off from everyone steps down within about an election
/// timeout (150 ms), and the other two elect a new one. Without CheckQuorum
/// it would stay leader forever.
#[test]
fn isolated_leader_steps_down() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let old = c.leader();
    c.isolate(old as u32);
    c.run(2 * 150 + 30);
    assert_ne!(c.nodes[old].role(), Role::Leader);
    c.run(600);
    let leaders = c.leaders();
    assert_eq!(leaders.len(), 1);
    assert_ne!(leaders[0], old);
}

/// A follower that hears from its leader ignores a vote request from a newer
/// term: its term and vote stay put, and the leader keeps leading.
#[test]
fn follower_in_lease_ignores_vote_requests() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let (f, other) = ((l + 1) % 3, (l + 2) % 3);
    let term = c.nodes[f].term();
    let ask = Msg::RequestVote {
        term: term + 5,
        last_log_index: 100,
        last_log_term: term + 4,
    };
    c.envs[f].now += MS;
    c.nodes[f]
        .step(&mut c.envs[f], other as u32, &ask.encode())
        .unwrap();
    assert_eq!(c.nodes[f].term(), term);
    assert!(c.envs[f].outbox.is_empty(), "no reply, granted or not");
    c.run(400);
    assert_eq!(c.leader(), l);
}
