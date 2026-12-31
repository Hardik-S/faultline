//! Fault budgets and minimised failing runs (D7).

use fl_sim::raft::{Faults, run_raft, run_raft_limited, shrink};

const STALE: Faults = Faults {
    lying_fsync: false,
    retry_with_new_seq: false,
    stale_reads: true,
    lease_reads: false,
    torn_reads: false,
    unapplied_reads: false,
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

/// A shrunk failure needs fewer faults than the full run (stale reads
/// fail without any), no smaller budget fails, and replaying its budget
/// gives the same failure.
#[test]
fn shrinking_finds_the_smallest_failing_budget() {
    let seed = (0..50)
        .find(|&s| run_raft(s, 3, STALE).is_err())
        .expect("stale reads fail some seed");
    let full = run_raft_limited(seed, 3, STALE, None).unwrap_err();
    let (k, f) = shrink(seed, 3, STALE).unwrap();
    assert!(k < full.faults.len(), "{k} of {}", full.faults.len());
    assert!(f.faults.len() <= k);
    assert_eq!(run_raft_limited(seed, 3, STALE, Some(k)), Err(f));
    for smaller in 0..k {
        run_raft_limited(seed, 3, STALE, Some(smaller)).unwrap();
    }
}

#[test]
fn a_passing_seed_does_not_shrink() {
    assert_eq!(shrink(0, 3, Faults::default()), None);
}
