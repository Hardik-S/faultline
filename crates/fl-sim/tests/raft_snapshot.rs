use fl_env::Disk;
use fl_raft::snapshot::{FILE, Snapshot, Snapshots};
use fl_sim::SimDisk;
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
    for calls in 0..5 {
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
    let at = disk.read(FILE).unwrap().len() + 8 + 16; // inside the new data
    s.save(&mut disk, snap(25, 3, "new state")).unwrap();
    let mut bytes = disk.read(FILE).unwrap();
    bytes[at] ^= 4;
    disk.truncate(FILE, 0).unwrap();
    disk.append(FILE, &bytes).unwrap();
    disk.sync(FILE).unwrap();
    assert!(Snapshots::open(&mut disk).is_err());
}
