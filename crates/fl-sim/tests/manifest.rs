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
    let len = disk.read(FILE).unwrap().len() as u64;
    disk.truncate(FILE, len - 3).unwrap();
    assert_eq!(Manifest::open(&mut disk).unwrap().tables(), [1]);
}

/// A record with a valid checksum but the wrong shape is corruption, not a torn tail.
#[test]
fn well_framed_garbage_is_an_error() {
    let mut disk = SimDisk::default();
    let (log, _) = fl_storage::wal::Wal::open(&mut disk, FILE).unwrap();
    log.append(&mut disk, b"not eight").unwrap();
    assert!(Manifest::open(&mut disk).is_err());
}
