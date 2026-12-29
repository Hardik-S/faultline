use fl_env::Disk;
use fl_raft::snapshot::{FILES, Snapshot, Snapshots};
use fl_sim::SimDisk;
use fl_storage::wal::Wal;
use rand::SeedableRng;
use std::io;

fn snap(index: u64, term: u64, data: &str) -> Snapshot {
    Snapshot {
        index,
        term,
        data: data.into(),
    }
}

/// Saves `snap` in one piece.
fn save(s: &mut Snapshots, disk: &mut SimDisk, snap: Snapshot) -> io::Result<()> {
    s.begin(disk, snap)?;
    s.write_piece(disk, usize::MAX).map(|_| ())
}

#[test]
fn latest_snapshot_survives_reopen() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), Snapshot::default(), "none yet");
    save(&mut s, &mut disk, snap(10, 2, "state at 10")).unwrap();
    save(&mut s, &mut disk, snap(25, 3, "state at 25")).unwrap();
    assert!(save(&mut s, &mut disk, snap(24, 3, "older")).is_err());
    let s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), snap(25, 3, "state at 25"));
}

/// Power fails at each disk call of a save in turn, the save being in one
/// piece or in several. After the crash the latest snapshot is the old one or
/// the new one, never part of one, and the new one if the save had finished.
/// Either way the next save works.
#[test]
fn power_loss_during_a_save_keeps_one_whole_snapshot() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(5);
    let (old, new) = (snap(10, 2, "old state"), snap(25, 3, "new state"));
    for (piece, pieces) in [(100, 1), (4, 3), (1, 9)] {
        // Beginning takes 3 disk calls, a piece 4, and the end 2.
        let all = 3 + 4 * pieces + 2;
        for calls in 0..=all {
            for _ in 0..20 {
                let mut disk = SimDisk::default();
                let mut s = Snapshots::open(&mut disk).unwrap();
                save(&mut s, &mut disk, old.clone()).unwrap();
                disk.die_after = Some(calls);
                let mut saved = s.begin(&mut disk, new.clone());
                while saved.is_ok() && s.saving() {
                    assert_eq!(*s.latest(), old, "until the last piece");
                    saved = s.write_piece(&mut disk, piece).map(|_| ());
                }
                assert_eq!(saved.is_ok(), calls == all, "{piece}: call {calls}");
                disk.crash(&mut rng);
                let mut s = Snapshots::open(&mut disk).unwrap();
                let latest = s.latest().clone();
                if saved.is_ok() {
                    assert_eq!(latest, new, "acknowledged save lost");
                } else {
                    assert!(latest == old || latest == new, "call {calls}: {latest:?}");
                }
                let next = snap(30, 3, "next");
                save(&mut s, &mut disk, next.clone()).unwrap();
                assert_eq!(*Snapshots::open(&mut disk).unwrap().latest(), next);
            }
        }
    }
}

/// A newer snapshot can take the place of one that is still being saved.
#[test]
fn a_save_can_overtake_another() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    s.begin(&mut disk, snap(10, 2, "overtaken")).unwrap();
    assert!(!s.write_piece(&mut disk, 4).unwrap());
    save(&mut s, &mut disk, snap(25, 3, "new state")).unwrap();
    assert!(!s.saving());
    assert_eq!(*s.latest(), snap(25, 3, "new state"));
    let s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), snap(25, 3, "new state"));
}

/// A snapshot received in chunks survives like one saved in pieces, and
/// before the last chunk it counts for nothing.
#[test]
fn a_snapshot_received_in_chunks_is_whole_after_the_last() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    save(&mut s, &mut disk, snap(10, 2, "old state")).unwrap();
    s.begin_receiving(&mut disk, 25, 3).unwrap();
    assert!(!s.write_chunk(&mut disk, b"new ", false).unwrap());
    assert!(!s.saving(), "nothing to write until the next chunk");
    assert!(!s.write_piece(&mut disk, 100).unwrap());
    let reopened = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*reopened.latest(), snap(10, 2, "old state"));
    assert!(s.write_chunk(&mut disk, b"state", true).unwrap());
    let reopened = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*reopened.latest(), snap(25, 3, "new state"));
}

/// Rot in a synced snapshot is an error, not a fall back to an older one.
#[test]
fn rot_in_the_latest_snapshot_is_an_error() {
    let mut disk = SimDisk::default();
    let mut s = Snapshots::open(&mut disk).unwrap();
    save(&mut s, &mut disk, snap(10, 2, "old state")).unwrap();
    save(&mut s, &mut disk, snap(25, 3, "new state")).unwrap();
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
/// gone, so both are on disk. The new one wins, whichever file it is in.
#[test]
fn of_two_snapshots_the_later_index_wins() {
    for (first, second) in [(0, 1), (1, 0)] {
        let mut disk = SimDisk::default();
        for (file, index) in [(first, 10u64), (second, 25)] {
            let mut record = index.to_le_bytes().to_vec();
            record.extend_from_slice(&2u64.to_le_bytes());
            record.push(1); // the last piece
            let (mut wal, _) = Wal::open(&mut disk, FILES[file]).unwrap();
            wal.append(&mut disk, &record).unwrap();
            wal.sync(&mut disk).unwrap();
        }
        let mut s = Snapshots::open(&mut disk).unwrap();
        assert_eq!(*s.latest(), snap(25, 2, ""));
        save(&mut s, &mut disk, snap(30, 2, "next")).unwrap();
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
        save(&mut s, &mut disk, snap(i * 10, i, &data)).unwrap();
    }
    let bytes: usize = FILES.iter().map(|f| disk.read(f).unwrap().len()).sum();
    // A record of 1,017 bytes with its 8-byte frame and a sync marker.
    assert_eq!(bytes, 1017 + 8 + 16);
    let s = Snapshots::open(&mut disk).unwrap();
    assert_eq!(*s.latest(), snap(1000, 100, &data));
}

/// Checksums that pass don't make it a snapshot.
#[test]
fn records_that_are_not_one_snapshot_are_refused() {
    let piece = |index: u64, last: u8| {
        let mut r = index.to_le_bytes().to_vec();
        r.extend_from_slice(&2u64.to_le_bytes());
        r.push(last);
        r
    };
    for records in [
        // Before pieces, the state came here, and its first byte was 2.
        vec![piece(10, 2)],
        vec![piece(10, 1)[..16].to_vec()],
        vec![piece(10, 0), piece(25, 1)],
        vec![piece(10, 1), piece(10, 1)],
    ] {
        let mut disk = SimDisk::default();
        let (mut wal, _) = Wal::open(&mut disk, FILES[0]).unwrap();
        for r in &records {
            wal.append(&mut disk, r).unwrap();
        }
        wal.sync(&mut disk).unwrap();
        assert!(Snapshots::open(&mut disk).is_err(), "{records:?}");
    }
}
