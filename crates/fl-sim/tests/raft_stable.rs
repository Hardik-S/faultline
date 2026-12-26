use fl_env::Disk;
use fl_raft::stable::{FILE, FILES, HardState, LIMIT, Stable};
use fl_sim::SimDisk;
use rand::SeedableRng;

fn hs(term: u64, voted_for: Option<u32>) -> HardState {
    HardState { term, voted_for }
}

#[test]
fn survives_a_crash_once_set_returns() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(3);
    let mut disk = SimDisk::default();
    let mut s = Stable::open(&mut disk).unwrap();
    assert_eq!(s.state(), hs(0, None));
    s.set(&mut disk, hs(1, None)).unwrap();
    s.set(&mut disk, hs(1, Some(2))).unwrap();
    s.set(&mut disk, hs(3, Some(0))).unwrap();
    for _ in 0..20 {
        disk.crash(&mut rng);
        assert_eq!(Stable::open(&mut disk).unwrap().state(), hs(3, Some(0)));
    }
}

/// Killed between writing a vote and syncing it, a node comes back with the
/// vote. Asked again, it grants it at once, as nothing changes. So the vote
/// must be durable by then, or a power loss lets the node vote twice.
#[test]
fn a_vote_read_back_after_a_kill_survives_power_loss() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(4);
    for _ in 0..50 {
        let mut disk = SimDisk::default();
        let mut s = Stable::open(&mut disk).unwrap();
        disk.die_after = Some(1); // the append, then no sync
        assert!(s.set(&mut disk, hs(1, Some(2))).is_err());
        disk.kill();
        let mut s = Stable::open(&mut disk).unwrap();
        s.set(&mut disk, hs(1, Some(2))).unwrap();
        disk.crash(&mut rng);
        assert_eq!(Stable::open(&mut disk).unwrap().state(), hs(1, Some(2)));
    }
}

/// The two moves that would let a node elect two leaders in one term.
#[test]
fn refuses_to_go_back_or_vote_twice() {
    let mut disk = SimDisk::default();
    let mut s = Stable::open(&mut disk).unwrap();
    s.set(&mut disk, hs(5, Some(1))).unwrap();
    assert!(s.set(&mut disk, hs(5, Some(2))).is_err(), "second vote");
    assert!(s.set(&mut disk, hs(5, None)).is_err(), "vote forgotten");
    assert!(s.set(&mut disk, hs(4, None)).is_err(), "term went back");
    s.set(&mut disk, hs(5, Some(1))).unwrap(); // no change is fine
    s.set(&mut disk, hs(6, None)).unwrap();
    assert_eq!(Stable::open(&mut disk).unwrap().state(), hs(6, None));
}

/// A torn last record falls back to the state before it, which is what the
/// node had promised so far.
#[test]
fn torn_last_record_falls_back() {
    let mut disk = SimDisk::default();
    let mut s = Stable::open(&mut disk).unwrap();
    s.set(&mut disk, hs(2, Some(1))).unwrap();
    s.set(&mut disk, hs(3, None)).unwrap();
    // Power fails before the last sync: its 16-byte sync marker never
    // lands, and the record is cut short.
    let len = disk.read(FILE).unwrap().len() as u64;
    disk.truncate(FILE, len - 16 - 1).unwrap();
    assert_eq!(Stable::open(&mut disk).unwrap().state(), hs(2, Some(1)));
}

/// A well-framed record that changes the vote within a term is corruption.
#[test]
fn well_framed_second_vote_is_an_error() {
    let mut disk = SimDisk::default();
    let (mut log, _) = fl_storage::wal::Wal::open(&mut disk, FILE).unwrap();
    for voted in [1u32, 2] {
        let mut r = 7u64.to_le_bytes().to_vec();
        r.push(1);
        r.extend_from_slice(&voted.to_le_bytes());
        log.append(&mut disk, &r).unwrap();
    }
    assert!(Stable::open(&mut disk).is_err());
}

/// A long-lived node changes term thousands of times; the state stays a
/// few KiB on disk and survives a crash.
#[test]
fn stays_small_over_many_terms() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(9);
    let mut disk = SimDisk::default();
    let mut s = Stable::open(&mut disk).unwrap();
    for term in 1..=10_000 {
        s.set(&mut disk, hs(term, None)).unwrap();
        s.set(&mut disk, hs(term, Some(1))).unwrap();
    }
    let bytes: usize = FILES.iter().map(|f| disk.read(f).unwrap().len()).sum();
    assert!(bytes as u64 <= LIMIT + 37, "{bytes} bytes");
    disk.crash(&mut rng);
    assert_eq!(
        Stable::open(&mut disk).unwrap().state(),
        hs(10_000, Some(1))
    );
}
