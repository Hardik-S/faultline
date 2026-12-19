use fl_env::Disk;
use fl_raft::log::{Entry, FILE, Log};
use fl_sim::SimDisk;
use rand::SeedableRng;

fn e(term: u64, data: &str) -> Entry {
    Entry {
        term,
        data: data.into(),
    }
}

fn terms(log: &Log) -> Vec<u64> {
    (1..=log.last_index())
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
