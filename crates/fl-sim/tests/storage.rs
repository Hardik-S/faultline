use fl_env::Disk;
use fl_sim::{SimDisk, run_storage};
use fl_storage::{Db, Op, wal::Wal};

#[test]
fn same_seed_same_trace() {
    assert_eq!(run_storage(7, false), run_storage(7, false));
    assert_ne!(run_storage(7, false), run_storage(8, false));
}

#[test]
fn crashes_never_lose_acknowledged_writes() {
    for seed in 0..100 {
        run_storage(seed, false).unwrap();
    }
}

/// The checker has teeth: with fsync lying, some seed must lose an acknowledged write.
#[test]
fn lying_fsync_is_caught() {
    assert!((0..50).any(|seed| run_storage(seed, true).is_err()));
}

#[test]
fn replay_stops_at_first_bad_record_and_truncates() {
    let mut disk = SimDisk::default();
    let (wal, _) = Wal::open(&mut disk, "w").unwrap();
    for r in [b"one".as_slice(), b"two", b"three"] {
        wal.append(&mut disk, r).unwrap();
    }
    let mut bytes = disk.read("w").unwrap();
    let second = 8 + 3; // header + "one"
    bytes[second + 8] ^= 1; // flip a bit in "two"; "three" stays intact
    disk.truncate("w", 0).unwrap();
    disk.append("w", &bytes).unwrap();

    let (_, records) = Wal::open(&mut disk, "w").unwrap();
    assert_eq!(
        records,
        vec![b"one".to_vec()],
        "must not skip past the bad record to \"three\""
    );
    assert_eq!(
        disk.read("w").unwrap().len(),
        second,
        "torn tail is truncated"
    );
}

#[test]
fn db_round_trip_and_delete() {
    let mut disk = SimDisk::default();
    let mut db = Db::open(&mut disk).unwrap();
    db.write(
        &mut disk,
        &[
            Op::Put(b"a".into(), b"1".into()),
            Op::Put(b"b".into(), b"2".into()),
        ],
        true,
    )
    .unwrap();
    db.write(&mut disk, &[Op::Delete(b"a".into())], true)
        .unwrap();
    let db = Db::open(&mut disk).unwrap();
    assert_eq!(db.get(b"a"), None);
    assert_eq!(db.get(b"b"), Some(b"2".as_slice()));
}
