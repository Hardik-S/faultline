//! Replication on a perfect network, driven by hand (see `common`).

mod common;

use common::{Cluster, MS};
use fl_raft::log::{Entry, Log};
use fl_raft::node::{Config, Msg, Node, Role};
use fl_raft::stable::{HardState, Stable};
use fl_sim::SimEnv;

/// A leader's proposals reach every log and every node's commit index.
#[test]
fn proposals_commit_everywhere() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    for v in 0..100u32 {
        let env = &mut c.envs[l];
        let index = c.nodes[l].propose(env, v.to_le_bytes().to_vec()).unwrap();
        assert!(index.is_some());
    }
    c.run(100);
    for i in 0..3 {
        // The leader's no-op, then the 100 proposals.
        assert_eq!(c.nodes[i].log().last_index(), 101, "node {i}");
        assert_eq!(c.nodes[i].commit_index(), 101, "node {i}");
        assert_eq!(c.terms(i), c.terms(l));
    }
    let f = (l + 1) % 3;
    assert_eq!(c.nodes[f].propose(&mut c.envs[f], vec![]).unwrap(), None);
}

/// Node 0 holds an uncommitted suffix from term 2 that nobody else has. Nodes
/// 1 and 2 have a longer term-3 log, so one of them leads and node 0's suffix
/// is replaced by the leader's.
#[test]
fn leader_overwrites_a_conflicting_suffix() {
    let mut c = Cluster::new(&[&[1, 2, 2, 2, 2], &[1, 3, 3], &[1, 3, 3]]);
    c.run(600);
    let l = c.leader();
    assert_ne!(l, 0, "node 0's log is behind, so it can't win");
    assert_eq!(c.terms(0), c.terms(l));
    assert_eq!(&c.terms(0)[..3], [1, 3, 3]);
    assert_eq!(c.nodes[0].commit_index(), c.nodes[l].log().last_index());
}

/// A new leader with no client writes still commits the entries it inherited
/// from earlier terms, through the no-op it appends in its own term (§5.4.2:
/// it may not commit them by counting replicas alone).
#[test]
fn inherited_entries_commit_through_the_noop() {
    let mut c = Cluster::new(&[&[1, 2], &[1, 2], &[1]]);
    c.run(600);
    let l = c.leader();
    assert_ne!(l, 2);
    let log = c.nodes[l].log();
    assert_eq!(log.term_at(3), Some(c.nodes[l].term()), "no-op at 3");
    assert_eq!(c.nodes[l].commit_index(), 3);
}

/// Figure 8, step (c), on one node driven by hand. Node 0 holds entry 2 from
/// term 2 and wins term 4 with votes from nodes 2 and 3, which lack it. With
/// one entry per AppendEntries, both ack entry 2 before they see the no-op:
/// entry 2 is now on 3 of 5 nodes. It still must not commit, because node 4
/// may hold a term-3 entry at index 2 and win with votes from 1, 2 and 3,
/// whose last term is 2. Only once the no-op (term 4) is on a majority does
/// everything up to it commit.
#[test]
fn old_term_entry_on_a_majority_waits_for_the_noop() {
    let mut env = SimEnv::new(0);
    let entry = |term| Entry { term, data: vec![] };
    let mut log = Log::open(&mut env.disk).unwrap();
    log.append(&mut env.disk, 0, &[entry(1), entry(2)]).unwrap();
    let mut stable = Stable::open(&mut env.disk).unwrap();
    let hard = HardState {
        term: 3,
        voted_for: None,
    };
    stable.set(&mut env.disk, hard).unwrap();
    let cfg = Config {
        id: 0,
        peers: vec![1, 2, 3, 4],
        election_timeout: 150 * MS,
        heartbeat: 30 * MS,
        max_batch: 1,
        max_bytes: 16,
    };
    let mut node = Node::open(cfg, &mut env).unwrap();
    env.now = node.deadline();
    node.tick(&mut env).unwrap();
    let mut step = |node: &mut Node, from: u32, m: Msg| node.step(&mut env, from, &m.encode());
    for from in [2, 3] {
        let ack = Msg::PreVoteAck {
            term: 4,
            granted: true,
        };
        step(&mut node, from, ack).unwrap();
    }
    for from in [2, 3] {
        let vote = Msg::Vote {
            term: 4,
            granted: true,
        };
        step(&mut node, from, vote).unwrap();
    }
    assert_eq!((node.role(), node.term()), (Role::Leader, 4));
    assert_eq!(node.log().term_at(3), Some(4), "the no-op");

    let acked = |index| Msg::AppendAck {
        term: 4,
        success: true,
        index,
        round: 0,
    };
    for from in [2, 3] {
        step(&mut node, from, acked(2)).unwrap();
    }
    assert_eq!(node.commit_index(), 0, "entry 2 is from term 2");
    for from in [2, 3] {
        step(&mut node, from, acked(3)).unwrap();
    }
    assert_eq!(node.commit_index(), 3);
}

/// The followers hear of a commit as soon as the leader knows of it, not with
/// the next heartbeat, up to 30 ms later. It costs one more append and ack per
/// follower.
#[test]
fn followers_hear_of_a_commit_at_once() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    for i in 0..30u8 {
        let before = c.delivered;
        let index = c.nodes[l].propose(&mut c.envs[l], vec![i]).unwrap();
        c.run(1);
        let commits: Vec<u64> = c.nodes.iter().map(|n| n.commit_index()).collect();
        assert_eq!(commits, [index.unwrap(); 3], "proposal {i}");
        // 2 followers x (append + ack) for the entry, again for the commit,
        // and again if a heartbeat falls into this millisecond.
        assert!(c.delivered - before <= 12, "{}", c.delivered - before);
    }
}

/// Twenty proposals in flight at once cost about one append and one ack
/// per follower each. Before appends were pipelined, every ack that found
/// the follower still behind triggered a fresh append from its stale
/// `next`, overlapping the ones in flight; the messages per entry grew
/// with the load (93 per client op in fl-bench with 8 clients).
#[test]
fn appends_in_flight_do_not_multiply() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let before = c.delivered;
    for i in 0..20u8 {
        c.nodes[l].propose(&mut c.envs[l], vec![i]).unwrap();
    }
    c.run(1);
    let per_entry = (c.delivered - before) as f64 / 20.0;
    // 2 followers x (append + ack) = 4, plus one heartbeat round at most.
    assert!(per_entry <= 4.5, "{per_entry} messages per entry");
    assert_eq!(c.nodes[l].commit_index(), c.nodes[l].log().last_index());
}

/// A follower that was away gets the entries it missed in appends bounded
/// by bytes (16 here), not only by count. An entry over the bound goes
/// alone, and doesn't hold up the ones behind it.
#[test]
fn appends_are_bounded_by_bytes() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(400);
    let l = c.leader();
    let away = (l + 1) % 3;
    c.isolate(away as u32);
    for len in [6, 6, 6, 40, 6, 6] {
        c.nodes[l].propose(&mut c.envs[l], vec![7; len]).unwrap();
    }
    c.run(10);
    c.cut.clear();
    c.appends.clear();
    c.run(1_000);
    let mut sent: Vec<Vec<usize>> = c.appends.clone();
    sent.retain(|a| !a.is_empty());
    assert_eq!(sent, [vec![6, 6], vec![6], vec![40], vec![6, 6]]);
    assert_eq!(c.terms(away), c.terms(l));
}
