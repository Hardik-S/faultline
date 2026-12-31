use fl_raft::log::Entry;
use fl_raft::node::Msg;
use fl_sim::raft::{Clock, Faults, run_raft};

#[test]
fn same_seed_same_trace() {
    assert_eq!(
        run_raft(7, 3, Faults::default()),
        run_raft(7, 3, Faults::default())
    );
    assert_ne!(
        run_raft(7, 3, Faults::default()),
        run_raft(8, 3, Faults::default())
    );
}

/// Election safety, state machine safety, leader completeness and progress,
/// 3 and 5 nodes, lossy network, crashes. A smoke test: CI runs the full
/// 2,000-seed campaign in release mode.
#[test]
fn raft_safety_holds() {
    for seed in 0..30 {
        run_raft(seed, 3, Faults::default()).unwrap();
        run_raft(seed, 5, Faults::default()).unwrap();
    }
}

/// Snapshots are on in the campaign, and followers that fell behind do
/// catch up through InstallSnapshot, not only through AppendEntries.
#[test]
fn campaign_installs_snapshots() {
    let installs: u64 = (0..30)
        .map(|seed| run_raft(seed, 3, Faults::default()).unwrap().installs)
        .sum();
    assert!(installs > 0);
}

/// The checks have teeth: when a crash can roll back what a node synced,
/// seeds catch both a forgotten vote (two leaders in one term) and a
/// forgotten log entry (a leader missing a committed entry). The first is
/// rare, about 7 seeds in 1,000, so this scans until it finds one.
#[test]
fn lying_fsync_breaks_safety() {
    let lying = Faults {
        lying_fsync: true,
        ..Faults::default()
    };
    let finds = |what: &str| {
        (0..1000)
            .filter_map(|seed| run_raft(seed, 3, lying).err())
            .any(|e| e.contains(what))
    };
    assert!(finds("both led term"));
    assert!(finds("committed in term"));
}

/// The linearizability check has teeth: when retries get a fresh seq, the
/// session table can't recognise them, a write that already committed is
/// applied again, and the checker rejects the history.
#[test]
fn retries_without_sessions_are_not_linearizable() {
    let faults = Faults {
        retry_with_new_seq: true,
        ..Faults::default()
    };
    let failed = (0..50)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .filter(|e| e.contains("is not linearizable"))
        .count();
    assert!(failed > 0);
}

/// Followers serve reads too, so the campaign checks those as well.
#[test]
fn campaign_reads_at_followers() {
    let run = run_raft(0, 3, Faults::default()).unwrap();
    assert!(run.follower_reads > 0, "{run:?}");
}

/// And for reads: when any node answers a get from its own replica instead
/// of a confirmed ReadIndex, some history shows a stale read.
#[test]
fn reads_without_read_index_are_not_linearizable() {
    let faults = Faults {
        stale_reads: true,
        ..Faults::default()
    };
    let failed = (0..50)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .filter(|e| e.contains("is not linearizable"))
        .count();
    assert!(failed > 0);
}

/// A confirmed read still has to wait for the replica: a follower that is
/// behind the read's index serves a stale value.
#[test]
fn confirmed_reads_that_do_not_wait_are_not_linearizable() {
    let faults = Faults {
        unapplied_reads: true,
        ..Faults::default()
    };
    let failed = (0..50)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .filter(|e| e.contains("is not linearizable"))
        .count();
    assert!(failed > 0);
}

/// A read of all keys whose values are from two moments fails the run,
/// though each value on its own is linearizable.
#[test]
fn reads_at_two_moments_are_caught() {
    let faults = Faults {
        torn_reads: true,
        ..Faults::default()
    };
    let errors: Vec<String> = (0..50)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .collect();
    assert!(!errors.is_empty());
    for e in errors {
        assert!(e.contains("never were at one moment"), "{e}");
    }
}

/// And for snapshots: one that drops the session table makes a node that
/// loads it refuse writes the other replicas apply, so its data falls
/// behind theirs, and once it leads, gets return old values (219 of 300
/// seeds fail at 3 nodes).
#[test]
fn snapshots_without_sessions_are_not_linearizable() {
    let faults = Faults {
        snapshot_without_sessions: true,
        ..Faults::default()
    };
    let failed = (0..100)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .filter(|e| e.contains("is not linearizable"))
        .count();
    assert!(failed > 0);
}

/// The liveness check (D8) isn't vacuous: runs end with requests in
/// flight, and those get answered once the faults stop.
#[test]
fn requests_pending_when_faults_stop_are_answered() {
    let settled: u64 = (0..40)
        .map(|seed| run_raft(seed, 3, Faults::default()).unwrap().settled)
        .sum();
    assert!(settled > 0);
}

/// And the liveness check has teeth: a client that never gives up on the
/// node it asked hangs once that node crashes or stops leading, and the
/// run fails as not live, though everything answered is linearizable.
#[test]
fn clients_that_never_time_out_are_not_live() {
    let faults = Faults {
        no_client_timeout: true,
        ..Faults::default()
    };
    let failed = (0..20)
        .filter_map(|seed| run_raft(seed, 3, faults).err())
        .filter(|e| e.contains("not live"))
        .count();
    assert!(failed > 0);
}

#[test]
fn messages_round_trip_and_reject_garbage() {
    for m in [
        Msg::PreVote {
            term: 10,
            last_log_index: 4,
            last_log_term: 2,
        },
        Msg::PreVoteAck {
            term: 10,
            granted: false,
        },
        Msg::RequestVote {
            term: 9,
            last_log_index: 4,
            last_log_term: 2,
            handed_over: true,
        },
        Msg::TimeoutNow { term: 9 },
        Msg::ReadRequest { term: 9, id: 7 },
        Msg::ReadReply {
            term: 9,
            id: 7,
            index: Some(3),
        },
        Msg::ReadReply {
            term: 9,
            id: 7,
            index: None,
        },
        Msg::Vote {
            term: 9,
            granted: true,
        },
        Msg::Append {
            term: 1,
            prev_index: 0,
            prev_term: 0,
            commit: 0,
            round: 0,
            entries: vec![],
        },
        Msg::Append {
            term: 4,
            prev_index: 7,
            prev_term: 3,
            commit: 6,
            round: 12,
            entries: vec![
                Entry {
                    term: 4,
                    data: b"put x".to_vec(),
                },
                Entry {
                    term: 4,
                    data: vec![],
                },
            ],
        },
        Msg::AppendAck {
            term: u64::MAX,
            success: true,
            index: 9,
            round: 3,
        },
        Msg::InstallSnapshot {
            term: 5,
            index: 40,
            snap_term: 4,
            round: 2,
            offset: 1 << 20,
            done: true,
            data: b"state".to_vec(),
        },
        Msg::SnapshotAck {
            term: 5,
            index: 40,
            offset: 1 << 20,
            round: 2,
        },
    ] {
        assert_eq!(Msg::decode(&m.encode()), Some(m.clone()));
        let bytes = m.encode();
        assert_eq!(
            Msg::decode(&bytes[..bytes.len() - 1]),
            None,
            "{m:?} cut short"
        );
    }
    let mut vote = Msg::Vote {
        term: 1,
        granted: true,
    }
    .encode();
    vote[9] = 2; // `granted` must be 0 or 1
    assert_eq!(Msg::decode(&vote), None);
    assert_eq!(Msg::decode(&[11]), None);
    // An entry count that the bytes after it don't back up.
    let mut short = Msg::Append {
        term: 1,
        prev_index: 0,
        prev_term: 0,
        commit: 0,
        round: 0,
        entries: vec![],
    }
    .encode();
    short[41] = 1; // the count, after the tag and five u64 fields
    assert_eq!(Msg::decode(&short), None);
}

/// §5.4.1: a vote goes only to a candidate whose last (term, index) is at
/// least ours. Later term wins; same term, longer log wins.
#[test]
fn votes_only_for_an_up_to_date_log() {
    use fl_raft::log::Log;
    use fl_raft::node::{Config, Node};
    let entry = |term| Entry { term, data: vec![] };
    let cases = [
        ((1, 9), false), // older last term, however long
        ((2, 1), false), // same last term, shorter
        ((2, 2), true),  // same last term, same length
        ((3, 1), true),  // newer last term, however short
    ];
    for (i, ((last_log_term, last_log_index), want)) in cases.into_iter().enumerate() {
        let mut env = fl_sim::SimEnv::new(i as u64);
        let mut log = Log::open(&mut env.disk).unwrap();
        log.append(&mut env.disk, 0, &[entry(1), entry(2)]).unwrap();
        let cfg = Config {
            id: 0,
            peers: vec![1, 2],
            election_timeout: 150_000_000,
            heartbeat: 30_000_000,
            max_batch: 64,
            max_bytes: 16,
        };
        let mut node = Node::open(cfg, &mut env).unwrap();
        let ask = Msg::RequestVote {
            term: 5,
            last_log_index,
            last_log_term,
            handed_over: false,
        };
        node.step(&mut env, 1, &ask.encode()).unwrap();
        let (to, reply) = env.outbox.pop().unwrap();
        let granted = Msg::Vote {
            term: 5,
            granted: want,
        };
        assert_eq!((to, Msg::decode(&reply).unwrap()), (1, granted), "{ask:?}");
    }
}

/// BUGS.md #1: a vote delayed past a newer term's commits elects a leader of
/// an older term that lacks them. Raft allows it, so the check must too.
#[test]
fn late_vote_for_an_older_term_is_not_a_violation() {
    run_raft(1887, 3, Faults::default()).unwrap();
}

/// The simulator schedules a node's timer at `real(deadline)`: the first
/// real time its drifting clock reads the deadline. Too early and the node
/// would see its timer not yet due; too late and the run skips time.
#[test]
fn clock_real_is_the_first_time_the_node_reads_local() {
    for rate in [800, 999, 1000, 1250] {
        let c = Clock {
            offset: 7_777,
            rate,
        };
        for local in [0, 7_777, 7_778, 1_000_003, 123_456_789] {
            let t = c.real(local);
            assert!(c.local(t) >= local, "rate {rate} local {local}");
            assert!(
                t == 0 || c.local(t - 1) < local,
                "rate {rate} local {local}"
            );
        }
    }
}
