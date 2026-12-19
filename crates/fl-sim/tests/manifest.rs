use fl_env::Disk;
use fl_sim::SimDisk;
use fl_storage::manifest::{FILE, Manifest};

#[test]
fn records_survive_reopen() {
    let mut disk = SimDisk::default();
    let mut m = Manifest::open(&mut disk).unwrap();
    assert_eq!(m.log_number(), 0);
    m.add(&mut disk, 1).unwrap();
    m.add(&mut disk, 4).unwrap();
    let m = Manifest::open(&mut disk).unwrap();
    assert_eq!(m.tables(), [1, 4]);
    assert_eq!(m.log_number(), 4);
}

#[test]
fn table_numbers_must_increase() {
    let mut disk = SimDisk::default();
    let mut m = Manifest::open(&mut disk).unwrap();
    m.add(&mut disk, 2).unwrap();
    assert!(m.add(&mut disk, 2).is_err());
    assert!(m.add(&mut disk, 1).is_err());
    assert_eq!(Manifest::open(&mut disk).unwrap().tables(), [2]);
}

/// A crash that tears the last record loses that table, never the ones before it.
#[test]
fn torn_last_record_is_dropped() {
    let mut disk = SimDisk::default();
    let mut m = Manifest::open(&mut disk).unwrap();
    m.add(&mut disk, 1).unwrap();
    m.add(&mut disk, 2).unwrap();
    // Power fails before the second add's sync: its sync marker (16 bytes)
    // never lands, and the record itself is cut short.
    let len = disk.read(FILE).unwrap().len() as u64;
    disk.truncate(FILE, len - 16 - 3).unwrap();
    assert_eq!(Manifest::open(&mut disk).unwrap().tables(), [1]);
}

/// A record with a valid checksum but the wrong shape is corruption, not a torn tail.
#[test]
fn well_framed_garbage_is_an_error() {
    let mut disk = SimDisk::default();
    let (mut log, _) = fl_storage::wal::Wal::open(&mut disk, FILE).unwrap();
    log.append(&mut disk, b"not two u64s").unwrap();
    assert!(Manifest::open(&mut disk).is_err());
}

/// A compaction's edit puts the merged table where its inputs were (the list
/// is ordered by data age, not number) and leaves the WAL number alone.
#[test]
fn replace_keeps_position_and_wal() {
    let mut disk = SimDisk::default();
    let mut m = Manifest::open(&mut disk).unwrap();
    for n in 1..=4 {
        m.add(&mut disk, n).unwrap();
    }
    m.replace(&mut disk, 5, &[2, 3]).unwrap();
    for m in [m, Manifest::open(&mut disk).unwrap()] {
        assert_eq!(m.tables(), [1, 5, 4]);
        assert_eq!(m.log_number(), 4);
        assert_eq!(m.next_number(), 6);
    }
}

/// Removing tables that aren't a live, adjacent run would lose or resurrect
/// data, so it is refused and nothing is written.
#[test]
fn replace_rejects_bad_runs() {
    let mut disk = SimDisk::default();
    let mut m = Manifest::open(&mut disk).unwrap();
    for n in 1..=3 {
        m.add(&mut disk, n).unwrap();
    }
    assert!(m.replace(&mut disk, 4, &[1, 3]).is_err(), "not adjacent");
    assert!(m.replace(&mut disk, 4, &[3, 2]).is_err(), "wrong order");
    assert!(m.replace(&mut disk, 4, &[9]).is_err(), "not live");
    assert!(m.replace(&mut disk, 3, &[1]).is_err(), "number reused");
    assert_eq!(Manifest::open(&mut disk).unwrap().tables(), [1, 2, 3]);
}
