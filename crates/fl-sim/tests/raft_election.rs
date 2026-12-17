use fl_raft::log::Entry;
use fl_raft::node::Msg;
use fl_sim::raft::run_election;

#[test]
fn same_seed_same_trace() {
    assert_eq!(run_election(7, 3, false), run_election(7, 3, false));
    assert_ne!(run_election(7, 3, false), run_election(8, 3, false));
}

/// Election safety and progress, 3 and 5 nodes, lossy network, crashes.
#[test]
fn one_leader_per_term() {
    for seed in 0..100 {
        run_election(seed, 3, false).unwrap();
        run_election(seed, 5, false).unwrap();
    }
}

/// The checker has teeth: if a crash can roll back a node's vote, some seed
/// elects two leaders in one term.
#[test]
fn forgotten_votes_elect_two_leaders() {
    let two = (0..200).find_map(|seed| run_election(seed, 3, true).err());
    let two = two.expect("no seed caught a forgotten vote");
    assert!(two.contains("both led term"), "{two}");
}

#[test]
fn messages_round_trip_and_reject_garbage() {
    for m in [
        Msg::RequestVote {
            term: 9,
            last_log_index: 4,
            last_log_term: 2,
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
            entries: vec![],
        },
        Msg::Append {
            term: 4,
            prev_index: 7,
            prev_term: 3,
            commit: 6,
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
    assert_eq!(Msg::decode(&[9]), None);
    // An entry count that the bytes after it don't back up.
    let mut short = Msg::Append {
        term: 1,
        prev_index: 0,
        prev_term: 0,
        commit: 0,
        entries: vec![],
    }
    .encode();
    short[33] = 1; // the count, after the tag and four u64 fields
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
        };
        let mut node = Node::open(cfg, &mut env).unwrap();
        let ask = Msg::RequestVote {
            term: 5,
            last_log_index,
            last_log_term,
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
