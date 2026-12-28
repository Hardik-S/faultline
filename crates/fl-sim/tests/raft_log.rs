use fl_env::Disk;
use fl_raft::log::{Entry, FILES, Log};
use fl_sim::SimDisk;
use rand::SeedableRng;

const FILE: &str = FILES[0];

fn e(term: u64, data: &str) -> Entry {
    Entry {
        term,
        data: data.into(),
    }
}

fn terms(log: &Log) -> Vec<u64> {
    (log.base() + 1..=log.last_index())
        .map(|i| log.term_at(i).unwrap())
        .collect()
}

#[test]
fn survives_a_crash_once_append_returns() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    assert_eq!((log.last_index(), log.last_term()), (0, 0));
    assert_eq!(log.term_at(0), Some(0));
    assert_eq!(log.term_at(1), None);
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b"), e(2, "c")])
        .unwrap();
    for _ in 0..20 {
        disk.crash(&mut rng);
        let log = Log::open(&mut disk).unwrap();
        assert_eq!(terms(&log), [1, 1, 2]);
        assert_eq!(log.entries_from(2, 10), [e(1, "b"), e(2, "c")]);
        assert_eq!(log.entries_from(1, 1), [e(1, "a")]);
        assert!(log.entries_from(4, 10).is_empty());
    }
}

/// A conflicting entry replaces the suffix from its index, and replay after
/// a restart reaches the same log.
#[test]
fn conflict_replaces_the_suffix() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b"), e(1, "c")])
        .unwrap();
    log.append(&mut disk, 1, &[e(2, "x")]).unwrap();
    assert_eq!(terms(&log), [1, 2]);
    assert_eq!(terms(&Log::open(&mut disk).unwrap()), [1, 2]);
}

/// The log's size follows appends, a cut and a compaction, and is the same
/// after a restart. An entry's record takes 16 bytes more than its data.
#[test]
fn the_log_knows_its_size() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    assert_eq!(log.bytes(), 0);
    log.append(&mut disk, 0, &[e(1, "aa"), e(1, "bbb"), e(1, "c")])
        .unwrap();
    assert_eq!(log.bytes(), 3 * 16 + 6);
    log.append(&mut disk, 1, &[e(2, "xxxx"), e(2, "y")])
        .unwrap();
    assert_eq!(log.bytes(), 3 * 16 + 7, "bbb and c are cut");
    assert_eq!(Log::open(&mut disk).unwrap().bytes(), 3 * 16 + 7);
    log.compact(&mut disk, 2, 2).unwrap();
    assert_eq!(log.bytes(), 16 + 1, "only y is left");
    assert_eq!(Log::open(&mut disk).unwrap().bytes(), 16 + 1);
}

/// A delayed AppendEntries that matches what the log already holds must not
/// cut off the entries a newer one added after it.
#[test]
fn a_stale_matching_append_cuts_nothing() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b"), e(1, "c")])
        .unwrap();
    let len = disk.read(FILE).unwrap().len();
    log.append(&mut disk, 0, &[e(1, "a")]).unwrap();
    assert_eq!(terms(&log), [1, 1, 1]);
    assert_eq!(disk.read(FILE).unwrap().len(), len, "nothing was written");
}

/// Tearing the record that would cut the log leaves the log as it was before.
#[test]
fn torn_cut_falls_back_to_the_old_log() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b")]).unwrap();
    log.append(&mut disk, 1, &[e(3, "x")]).unwrap();
    // Power fails before the last sync: its 16-byte sync marker never
    // lands, and the record is cut short.
    let len = disk.read(FILE).unwrap().len() as u64;
    disk.truncate(FILE, len - 16 - 1).unwrap();
    assert_eq!(terms(&Log::open(&mut disk).unwrap()), [1, 1]);
}

/// A well-framed record that would leave a hole in the log is corruption.
#[test]
fn well_framed_gap_is_an_error() {
    let mut disk = SimDisk::default();
    let (mut wal, _) = fl_storage::wal::Wal::open(&mut disk, FILE).unwrap();
    let mut r = 2u64.to_le_bytes().to_vec();
    r.extend_from_slice(&1u64.to_le_bytes());
    wal.append(&mut disk, &r).unwrap();
    assert!(Log::open(&mut disk).is_err());
}

/// Compaction keeps the entries after the snapshot's index, and the term at
/// it for the consistency check, across a reopen. Appends go on after it,
/// and an AppendEntries reaching back into the compacted prefix only adds
/// what is new.
#[test]
fn compaction_keeps_the_suffix_and_the_base_term() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b"), e(2, "c"), e(2, "d")])
        .unwrap();
    log.compact(&mut disk, 2, 1).unwrap();
    for log in [&log, &Log::open(&mut disk).unwrap()] {
        assert_eq!((log.base(), log.last_index(), log.last_term()), (2, 4, 2));
        assert_eq!(log.term_at(1), None, "compacted away");
        assert_eq!(log.term_at(2), Some(1), "kept for the consistency check");
        assert_eq!(log.entries_from(3, 10), [e(2, "c"), e(2, "d")]);
    }
    log.append(&mut disk, 1, &[e(1, "b"), e(2, "c"), e(2, "d"), e(3, "e")])
        .unwrap();
    log.compact(&mut disk, 1, 1).unwrap(); // already compacted: no-op
    let log = Log::open(&mut disk).unwrap();
    assert_eq!(terms(&log), [2, 2, 3]);
    assert!(disk.read(FILES[0]).unwrap().is_empty(), "old file emptied");
}

/// A snapshot past the end of the log, or one that disagrees with it at its
/// index, replaces the whole log.
#[test]
fn compaction_past_the_end_or_on_a_conflict_empties_the_log() {
    let mut disk = SimDisk::default();
    let mut log = Log::open(&mut disk).unwrap();
    log.append(&mut disk, 0, &[e(1, "a"), e(1, "b")]).unwrap();
    log.compact(&mut disk, 5, 3).unwrap();
    assert_eq!((log.base(), log.last_index(), log.last_term()), (5, 5, 3));
    log.append(&mut disk, 5, &[e(3, "f"), e(3, "g")]).unwrap();
    log.compact(&mut disk, 6, 4).unwrap(); // we have term 3 at 6
    let log = Log::open(&mut disk).unwrap();
    assert_eq!(
        (log.base(), log.last_index(), log.term_at(6)),
        (6, 6, Some(4))
    );
}

/// Killed between writing an entry and syncing it, a node comes back with
/// the entry. When the leader sends it again there is nothing to write, and
/// the node acks it. So it must be durable by then.
#[test]
fn an_entry_read_back_after_a_kill_survives_power_loss() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(10);
    for _ in 0..50 {
        let mut disk = SimDisk::default();
        let mut log = Log::open(&mut disk).unwrap();
        disk.die_after = Some(1); // the append, then no sync
        assert!(log.append(&mut disk, 0, &[e(1, "a")]).is_err());
        disk.kill();
        let mut log = Log::open(&mut disk).unwrap();
        log.append(&mut disk, 0, &[e(1, "a")]).unwrap();
        disk.crash(&mut rng);
        assert_eq!(Log::open(&mut disk).unwrap().last_index(), 1);
    }
}

/// The same, but the node stopped because the sync failed. The entry reads
/// back from the OS's cache, though the OS has given up on writing it and
/// the next sync would skip it.
#[test]
fn an_entry_read_back_after_a_failed_sync_survives_power_loss() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(11);
    // The sync of the entry, and the sync of the marker after it.
    for calls in [1, 3] {
        let mut disk = SimDisk::default();
        let mut log = Log::open(&mut disk).unwrap();
        disk.fail_after = Some(calls);
        assert!(log.append(&mut disk, 0, &[e(1, "a")]).is_err());
        disk.kill();
        let mut log = Log::open(&mut disk).unwrap();
        log.append(&mut disk, 0, &[e(1, "a"), e(1, "b")]).unwrap();
        disk.crash(&mut rng);
        assert_eq!(Log::open(&mut disk).unwrap().last_index(), 2);
    }
}

/// Power fails at each disk call of a compaction in turn, twice over (so
/// both files take a turn as the new one). Afterwards the log is the old
/// one or the compacted one, never a mix or a loss, and the compacted one
/// if `compact` returned.
#[test]
fn power_loss_during_compaction_keeps_one_whole_log() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(9);
    let entries = [e(1, "a"), e(1, "b"), e(2, "c"), e(2, "d"), e(2, "e")];
    for calls in 0..12 {
        for _ in 0..20 {
            let mut disk = SimDisk::default();
            let mut log = Log::open(&mut disk).unwrap();
            log.append(&mut disk, 0, &entries).unwrap();
            log.compact(&mut disk, 1, 1).unwrap();
            disk.die_after = Some(calls);
            let done = log.compact(&mut disk, 3, 2).is_ok();
            disk.crash(&mut rng);
            let log = Log::open(&mut disk).unwrap();
            assert_eq!(log.last_index(), 5, "call {calls}: entries lost");
            assert_eq!(log.entries_from(4, 10), &entries[3..]);
            match log.base() {
                3 => assert_eq!(log.term_at(3), Some(2)),
                1 => assert!(!done, "call {calls}: compaction returned, then undone"),
                b => panic!("call {calls}: base {b}"),
            }
        }
    }
}
