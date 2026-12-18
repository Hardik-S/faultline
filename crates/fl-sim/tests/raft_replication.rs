//! Replication on a perfect network, driven by hand (see `common`).

mod common;

use common::Cluster;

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
