//! Power loss inside a call into the node (D7): whatever the node had sent by
//! then must already have been durable, because the message is out and can't
//! be taken back. The campaign draws such crashes at random; these go through
//! every disk call of the two messages others count on.

mod common;

use common::Cluster;
use fl_raft::log::Entry;
use fl_raft::node::Msg;

/// Hands `msg` to node 0 of a fresh cluster and cuts its power at the
/// `calls`-th disk call. Returns what it had sent, and the cluster with node
/// 0 restarted from its disk.
fn step_and_lose_power(msg: &Msg, calls: u32) -> (Vec<Msg>, Cluster) {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.envs[0].disk.die_after = Some(calls);
    let _ = c.nodes[0].step(&mut c.envs[0], 1, &msg.encode());
    let sent = c.envs[0].outbox.drain(..);
    let sent = sent.map(|(_, m)| Msg::decode(&m).unwrap()).collect();
    c.restart(0);
    (sent, c)
}

#[test]
fn a_vote_that_left_survives_power_loss() {
    let ask = Msg::RequestVote {
        term: 1,
        last_log_index: 0,
        last_log_term: 0,
        handed_over: false,
    };
    let mut left = 0;
    for calls in 0..12 {
        let (sent, mut c) = step_and_lose_power(&ask, calls);
        if !sent.contains(&Msg::Vote {
            term: 1,
            granted: true,
        }) {
            continue;
        }
        left += 1;
        // Node 2 asks for the same term: the vote is already given.
        c.nodes[0].step(&mut c.envs[0], 2, &ask.encode()).unwrap();
        let (_, reply) = c.envs[0].outbox.pop().unwrap();
        let refused = Msg::Vote {
            term: 1,
            granted: false,
        };
        assert_eq!(Msg::decode(&reply), Some(refused), "call {calls}");
    }
    assert!((1..12).contains(&left), "both outcomes seen: {left}");
}

#[test]
fn entries_acked_survive_power_loss() {
    let entry = Entry {
        term: 1,
        data: b"x".to_vec(),
    };
    let append = Msg::Append {
        term: 1,
        prev_index: 0,
        prev_term: 0,
        commit: 0,
        round: 0,
        entries: vec![entry.clone()],
    };
    let mut left = 0;
    for calls in 0..12 {
        let (sent, c) = step_and_lose_power(&append, calls);
        if sent.is_empty() {
            continue;
        }
        left += 1;
        let log = c.nodes[0].log();
        assert_eq!(
            log.entries_from(1, 9),
            std::slice::from_ref(&entry),
            "call {calls}"
        );
    }
    assert!((1..12).contains(&left), "both outcomes seen: {left}");
}

/// The leader sends new entries before its own sync (thesis §10.2.1), so
/// power can fail between the two. The entries are then on the followers
/// only, and must commit there without the old leader.
#[test]
fn entries_the_leader_lost_still_commit() {
    let mut c = Cluster::new(&[&[], &[], &[]]);
    c.run(1000);
    let l = c.leader();
    let before = c.nodes[l].commit_index();
    // The first disk call writes the entry; the second, the sync, fails.
    c.envs[l].disk.die_after = Some(1);
    let r = c.nodes[l].propose(&mut c.envs[l], b"x".to_vec());
    assert!(r.is_err(), "the sync failed, so the node is dead");
    assert_eq!(c.nodes[l].commit_index(), before, "not counted by itself");
    let mail = std::mem::take(&mut c.envs[l].outbox);
    assert_eq!(mail.len(), 2, "both appends left before the sync");
    for (to, m) in mail {
        let to = to as usize;
        c.nodes[to].step(&mut c.envs[to], l as u32, &m).unwrap();
    }
    c.isolate(l as u32);
    c.run(2000);
    let new = c.leaders().into_iter().find(|&i| i != l).unwrap();
    let log = c.nodes[new].log();
    assert_eq!(log.entries_from(before + 1, 1)[0].data, b"x");
    assert!(c.nodes[new].commit_index() > before, "committed without it");
}

/// A leader alone is its own majority, and commits only what it synced.
#[test]
fn a_lone_leader_commits_only_after_its_sync() {
    let mut c = Cluster::new(&[&[]]);
    c.run(1000);
    let before = c.nodes[0].commit_index();
    c.envs[0].disk.die_after = Some(1);
    assert!(c.nodes[0].propose(&mut c.envs[0], b"x".to_vec()).is_err());
    assert_eq!(c.nodes[0].commit_index(), before);
}
