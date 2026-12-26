use fl_env::Disk;
use fl_sim::SimDisk;
use fl_storage::sstable::{self, Table};

/// 40 keys `k00`..`k78` (even numbers only, so odd ones fall between), every fifth a tombstone.
fn entries() -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    (0..40)
        .map(|i| {
            let key = format!("k{:02}", i * 2).into_bytes();
            let value = (i % 5 != 0).then(|| format!("value-{i}").into_bytes());
            (key, value)
        })
        .collect()
}

fn build(disk: &mut SimDisk, block_size: usize) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let e = entries();
    let refs = e.iter().map(|(k, v)| (k.as_slice(), v.as_deref()));
    sstable::write_with_block_size(disk, "t", refs, block_size).unwrap();
    e
}

#[test]
fn every_key_found_and_gaps_missing() {
    for block_size in [1, 64, sstable::BLOCK_SIZE] {
        let mut disk = SimDisk::default();
        let e = build(&mut disk, block_size);
        let t = Table::open(&disk, "t").unwrap();
        for (k, v) in &e {
            assert_eq!(
                t.get(&disk, k).unwrap(),
                Some(v.clone()),
                "block size {block_size}"
            );
        }
        for missing in [b"a".as_slice(), b"k01", b"k77", b"k79", b"z"] {
            assert_eq!(
                t.get(&disk, missing).unwrap(),
                None,
                "block size {block_size}"
            );
        }
    }
}

#[test]
fn empty_table() {
    let mut disk = SimDisk::default();
    sstable::write(&mut disk, "t", []).unwrap();
    assert_eq!(
        Table::open(&disk, "t").unwrap().get(&disk, b"k").unwrap(),
        None
    );
}

#[test]
fn rejects_unsorted_keys() {
    let mut disk = SimDisk::default();
    let unsorted = [(b"b".as_slice(), None), (b"a".as_slice(), None)];
    assert!(sstable::write(&mut disk, "t", unsorted).is_err());
    let duplicate = [(b"a".as_slice(), None), (b"a".as_slice(), None)];
    assert!(sstable::write(&mut disk, "u", duplicate).is_err());
}

/// D7: read corruption must be detected, never silently returned. Flip each bit
/// of the file in turn: either `open` fails, or every lookup errors or answers
/// exactly as the clean table would.
#[test]
fn any_bit_flip_is_detected() {
    let mut disk = SimDisk::default();
    let e = build(&mut disk, 64);
    let clean = disk.read("t").unwrap();
    let probes: Vec<&[u8]> = e
        .iter()
        .map(|(k, _)| k.as_slice())
        .chain([b"k01".as_slice(), b"z"])
        .collect();
    let want: Vec<_> = {
        let t = Table::open(&disk, "t").unwrap();
        probes.iter().map(|k| t.get(&disk, k).unwrap()).collect()
    };
    for bit in 0..clean.len() * 8 {
        let mut bytes = clean.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        disk.truncate("t", 0).unwrap();
        disk.append("t", &bytes).unwrap();
        let Ok(t) = Table::open(&disk, "t") else {
            continue;
        };
        for (k, w) in probes.iter().zip(&want) {
            if let Ok(got) = t.get(&disk, k) {
                assert_eq!(&got, w, "bit {bit} flipped, key {k:?} read wrong");
            }
        }
    }
}

#[test]
fn truncated_file_is_rejected() {
    let mut disk = SimDisk::default();
    build(&mut disk, 64);
    let len = disk.read("t").unwrap().len() as u64;
    for keep in [0, 10, len / 2, len - 1] {
        let mut d = SimDisk::default();
        d.append("t", &disk.read("t").unwrap()[..keep as usize])
            .unwrap();
        assert!(Table::open(&d, "t").is_err(), "kept {keep} of {len} bytes");
    }
}

/// The filter answers most absent keys before any block is read. To see that,
/// wreck every data block: a lookup that reaches a block now errors, so each
/// clean `None` was the filter's doing.
#[test]
fn filter_answers_absent_keys_without_reading_blocks() {
    let mut disk = SimDisk::default();
    let e = build(&mut disk, 64);
    let mut bytes = disk.read("t").unwrap();
    let footer = bytes.len() - 28;
    let data_end = u64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    bytes[..data_end].iter_mut().for_each(|b| *b ^= 0xff);
    disk.truncate("t", 0).unwrap();
    disk.append("t", &bytes).unwrap();
    let t = Table::open(&disk, "t").unwrap();

    for (k, _) in &e {
        assert!(
            t.get(&disk, k).is_err(),
            "present key {k:?} must reach its block"
        );
    }
    let absent = (0..1000).map(|i| format!("absent-{i}").into_bytes());
    let skipped = absent
        .filter(|k| matches!(t.get(&disk, k), Ok(None)))
        .count();
    assert!(
        skipped >= 970,
        "filter skipped only {skipped} of 1000 block reads"
    );
}

/// A lookup costs one block, however big the table is, and a key past the
/// last block costs nothing.
#[test]
fn a_lookup_reads_one_block() {
    let mut disk = SimDisk::default();
    let keys: Vec<_> = (0..20_000)
        .map(|i| format!("key{i:06}").into_bytes())
        .collect();
    let refs = keys.iter().map(|k| (k.as_slice(), Some(&[7u8; 50][..])));
    sstable::write(&mut disk, "t", refs).unwrap();
    let t = Table::open(&disk, "t").unwrap();
    let opened = disk.bytes_read.get();
    assert!(
        opened < t.size() / 20,
        "open read {opened} of {} bytes",
        t.size()
    );
    for k in keys.iter().step_by(997) {
        let before = disk.bytes_read.get();
        assert_eq!(t.get(&disk, k).unwrap(), Some(Some(vec![7; 50])));
        let read = disk.bytes_read.get() - before;
        assert!(read < 2 * sstable::BLOCK_SIZE as u64, "read {read} bytes");
    }
    let before = disk.bytes_read.get();
    assert_eq!(t.get(&disk, b"z").unwrap(), None);
    assert_eq!(disk.bytes_read.get(), before);
}

/// Blocks reach the disk as they fill, so the writer never holds the table.
#[test]
fn the_writer_appends_each_full_block() {
    let mut disk = SimDisk::default();
    let mut w = sstable::Writer::new("t", 64);
    for i in 0..1000u32 {
        w.add(&mut disk, &i.to_be_bytes(), Some(&[7; 20])).unwrap();
        let given = u64::from(i + 1) * 33; // two lengths, a tag, 4 + 20 bytes
        assert!(given - disk.size("t").unwrap() < 64);
    }
    assert!(Table::open(&disk, "t").is_err(), "no footer yet");
    w.finish(&mut disk).unwrap();
    assert!(Table::open(&disk, "t").is_ok());
}
