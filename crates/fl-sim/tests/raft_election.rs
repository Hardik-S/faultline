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
        Msg::Append { term: 1 },
        Msg::AppendAck { term: u64::MAX },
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
}
