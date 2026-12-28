use fl_env::Disk;
use fl_raft::snapshot::{FILES, Snapshot, Snapshots};
use fl_sim::SimDisk;
use fl_storage::wal::Wal;
use rand::SeedableRng;

fn snap(index: u64, term: u64, data: &str) -> Snapshot {
    Snapshot {
        index,
        term,
        data: data.into(),
    }
}

#[test]
fn latest_snapshot_survives_reopen() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), Snapshot::default(), "none yet");
    s.save(&mut disk, snap(10, 2, "state at 10")).unwrap();
    s.save(&mut disk, snap(25, 3, "state at 25")).unwrap();
    assert!(s.save(&mut disk, snap(24, 3, "older")).is_err());
    let s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), snap(25, 3, "state at 25"));
}

/// Power fails at each disk call of a save in turn. After the crash the
/// latest snapshot is the old one or the new one, never anything else, and
/// the new one if the save had returned.
#[test]
fn power_loss_during_a_save_keeps_one_whole_snapshot() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(5);
    let (old, new) = (snap(10, 2, "old state"), snap(25, 3, "new state"));
    // A save is 9 disk calls; 11 includes saves that finish.
    for calls in 0..11 {
        for _ in 0..20 {
            let mut disk = SimDisk::default();
            let mut s = Snapshots::open(&mut disk).unwrap();
            s.save(&mut disk, old.clone()).unwrap();
            disk.die_after = Some(calls);
            let saved = s.save(&mut disk, new.clone()).is_ok();
            disk.crash(&mut rng);
            let latest = Snapshots::open(&mut disk).unwrap().latest().clone();
            if saved {
                assert_eq!(latest, new, "acknowledged save lost at call {calls}");
            } else {
                assert!(latest == old || latest == new, "call {calls}: {latest:?}");
            }
        }
    }
}

/// Rot in a synced snapshot is an error, not a fall back to an older one.
#[test]
fn rot_in_the_latest_snapshot_is_an_error() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    s.save(&mut disk, snap(10, 2, "old state")).unwrap();
    s.save(&mut disk, snap(25, 3, "new state")).unwrap();
    let file = *FILES
        .iter()
        .find(|f| !disk.read(f).unwrap().is_empty())
        .expect("the live file");
    let mut bytes = disk.read(file).unwrap();
    let at = bytes.len() - 16 - 2; // inside the new data, before its marker
    bytes[at] ^= 4;
    disk.truncate(file, 0).unwrap();
    disk.append(file, &bytes).unwrap();
    disk.sync(file).unwrap();
    assert!(Snapshots::open(&mut disk).is_err());
}

/// Power fails after the new snapshot is synced and before the old one is
/// gone, so both are on disk. The new one wins, whichever file it is in. Nodes
/// from before #60 may also have left both in one file.
#[test]
fn of_two_snapshots_the_later_index_wins() {
    for (first, second) in [(0, 1), (1, 0), (0, 0)] {
        let mut disk = SimDisk::default();
        for (file, index) in [(first, 10u64), (second, 25)] {
            let mut record = index.to_le_bytes().to_vec();
            record.extend_from_slice(&2u64.to_le_bytes());
            let (mut wal, _) = Wal::open(&mut disk, FILES[file]).unwrap();
            wal.append(&mut disk, &record).unwrap();
            wal.sync(&mut disk).unwrap();
        }
        let mut s = Snapshots::open(&mut disk).unwrap();
        assert_eq!(*s.latest(), snap(25, 2, ""));
        s.save(&mut disk, snap(30, 2, "next")).unwrap();
        let s = Snapshots::open(&mut disk).unwrap();
        assert_eq!(*s.latest(), snap(30, 2, "next"));
    }
}

/// A node snapshots for as long as it runs; only the latest snapshot stays
/// on disk.
#[test]
fn only_the_latest_snapshot_stays_on_disk() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    let data = "x".repeat(1000);
    for i in 1..=100 {
        s.save(&mut disk, snap(i * 10, i, &data)).unwrap();
    }
    let bytes: usize = FILES.iter().map(|f| disk.read(f).unwrap().len()).sum();
    // A record of 1,016 bytes with its 8-byte frame and a sync marker.
    assert_eq!(bytes, 1016 + 8 + 16);
    let s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), snap(1000, 100, &data));
}
