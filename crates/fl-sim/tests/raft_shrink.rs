//! Fault budgets and minimised failing runs (D7).

use fl_sim::raft::{Faults, run_raft, run_raft_limited};

const STALE: Faults = Faults {
    lying_fsync: false,
    retry_with_new_seq: false,
    stale_reads: true,
    snapshot_without_sessions: false,
    no_client_timeout: false,
};

/// A failure lists the faults injected before it, never more than the
/// budget allows, and an unlimited budget is the plain run.
#[test]
fn a_failure_lists_its_faults_within_the_budget() {
    let seed = (0..50)
        .find(|&s| run_raft(s, 3, STALE).is_err())
        .expect("stale reads fail some seed");
    let full = run_raft_limited(seed, 3, STALE, None).unwrap_err();
    assert_eq!(
        Err(full.error.clone()),
        run_raft(seed, 3, STALE).map(|_| ())
    );
    assert!(!full.faults.is_empty());
    assert!(full.faults.iter().all(|f| f.starts_with("t=")));
    for max in 0..3 {
        if let Err(f) = run_raft_limited(seed, 3, STALE, Some(max)) {
            assert!(f.faults.len() <= max, "{:?}", f.faults);
        }
    }
}

/// With no faults at all, a correct cluster passes every check.
#[test]
fn no_faults_no_failure() {
    for seed in 0..10 {
        run_raft_limited(seed, 3, Faults::default(), Some(0)).unwrap();
    }
}
