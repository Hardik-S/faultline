use fl_env::Disk;
use fl_sim::SimDisk;
use fl_storage::merge::{Merge, Source};
use fl_storage::sstable::{self, Table, Value};
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

fn table(disk: &mut SimDisk, file: &str, entries: &BTreeMap<Vec<u8>, Value>) -> Table {
    let refs = entries.iter().map(|(k, v)| (k.as_slice(), v.as_deref()));
    sstable::write_with_block_size(disk, file, refs, 64).unwrap();
    Table::open(disk, file).unwrap()
}

/// Random overlapping tables, some of them empty, must merge to what
/// overwriting a map with each in turn gives, from any start key.
#[test]
fn merging_tables_equals_overwriting_a_map() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
    for _ in 0..200 {
        let mut disk = SimDisk::default();
        let mut model = BTreeMap::new();
        let mut tables = Vec::new();
        for n in 0..rng.random_range(0..6) {
            let entries: BTreeMap<Vec<u8>, Value> = (0..rng.random_range(0..40))
                .map(|_| {
                    let value = rng.random_bool(0.7).then(|| vec![n; 5]);
                    (vec![rng.random_range(0..60)], value)
                })
                .collect();
            tables.push(table(&mut disk, &format!("t{n}"), &entries));
            model.extend(entries);
        }
        let start = vec![rng.random_range(0..62)];
        let newest_first = tables.iter().rev().map(|t| Source::Table(t.cursor(&start)));
        let mut m = Merge::new(&disk, newest_first).unwrap();
        let got: Vec<_> = std::iter::from_fn(|| m.next(&disk).unwrap()).collect();
        let want: Vec<_> = model.into_iter().filter(|(k, _)| *k >= start).collect();
        assert_eq!(got, want);
    }
}

/// A merge reads a block of a table when it gets to it, not before.
#[test]
fn a_merge_reads_as_it_goes() {
    let mut disk = SimDisk::default();
    let entries: BTreeMap<_, _> = (0..1000u32)
        .map(|i| (i.to_be_bytes().to_vec(), Some(vec![0; 20])))
        .collect();
    let tables = ["a", "b"].map(|f| table(&mut disk, f, &entries));
    let opened = disk.bytes_read.get();
    let mut m = Merge::new(&disk, tables.iter().map(|t| Source::Table(t.cursor(b"")))).unwrap();
    for i in 1..=1000u64 {
        assert!(m.next(&disk).unwrap().is_some());
        // 33 bytes an entry in each table, and two blocks of 66 ahead.
        assert!(disk.bytes_read.get() - opened <= 2 * (33 * i + 132));
    }
    assert_eq!(m.next(&disk).unwrap(), None);
}

/// Once a block fails its checksum, the merge must not carry on without it.
#[test]
fn a_bad_block_ends_the_merge() {
    let mut disk = SimDisk::default();
    let entries: BTreeMap<_, _> = (0..100u8).map(|i| (vec![i], None)).collect();
    let t = table(&mut disk, "t", &entries);
    let mut bytes = disk.read("t").unwrap();
    bytes[300] ^= 1;
    disk.truncate("t", 0).unwrap();
    disk.append("t", &bytes).unwrap();
    let mut m = Merge::new(&disk, [Source::Table(t.cursor(b""))]).unwrap();
    let mut read = 0;
    let e = loop {
        match m.next(&disk) {
            Ok(entry) => assert!(entry.is_some(), "ended without an error"),
            Err(e) => break e,
        }
        read += 1;
    };
    assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
    assert!(read > 0 && read < 60, "{read} entries before the bad block");
    assert_eq!(m.next(&disk).unwrap(), None);
}
