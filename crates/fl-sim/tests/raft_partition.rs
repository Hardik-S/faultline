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
        handed_over: false,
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

/// PreVote: a follower cut off for two seconds keeps timing out, but never
/// wins a pre-vote, so its term stays put. When it comes back the leader and
/// the term are unchanged. Without PreVote it would come back many terms
/// ahead, and its first reply would depose the leader.
#[test]
fn healed_node_does_not_disrupt_the_leader() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let term = c.nodes[l].term();
    let f = (l + 1) % 3;
    c.isolate(f as u32);
    c.run(2_000);
    assert_eq!(c.nodes[f].term(), term, "isolated node kept its term");
    c.cut.clear();
    c.run(400);
    assert_eq!(c.leader(), l);
    assert_eq!(c.nodes[l].term(), term);
}

/// PreVote must not cost liveness: a node whose log is ahead but whose term
/// is behind learns the newer term from a refused pre-vote and can then win.
#[test]
fn refused_prevote_teaches_the_newer_term() {
    // Two nodes, so a leader needs both votes. Node 0 has the longer log
    // but is still in term 1; node 1 reached term 9 without ever leading,
    // and can't win because node 0's log is ahead of its own.
    let mut c = Cluster::with_terms(&[1, 9], &[&[1, 1, 1], &[1]]);
    c.run(1_000);
    assert_eq!(c.leader(), 0);
    assert!(c.nodes[0].term() > 9);
}

/// Every node knows who leads once it has heard from it, forgets it when it
/// goes quiet, and learns the next one. So does the leader itself, which
/// steps down when it is cut off.
#[test]
fn nodes_know_who_leads() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    assert_eq!(c.nodes[0].leader(), None, "nobody yet");
    c.run(400);
    let old = c.leader();
    for node in &c.nodes {
        assert_eq!(node.leader(), Some(old as u32));
    }
    c.isolate(old as u32);
    c.run(1_000);
    assert_eq!(c.nodes[old].leader(), None, "cut off");
    let new = c.leader();
    assert_ne!(new, old);
    c.cut.clear();
    c.run(100);
    for node in &c.nodes {
        assert_eq!(node.leader(), Some(new as u32));
    }
}
