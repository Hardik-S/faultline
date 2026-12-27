use fl_env::Disk;
use fl_sim::{SimDisk, run_storage};
use fl_storage::{Db, Op, wal::Wal};
use rand::SeedableRng;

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
    let (mut wal, _) = Wal::open(&mut disk, "w").unwrap();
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
        second + 16,
        "torn tail is truncated, and what is left gets a sync marker"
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
    assert_eq!(db.get(&disk, b"a").unwrap(), None);
    assert_eq!(db.get(&disk, b"b").unwrap(), Some(b"2".to_vec()));
}

fn put(k: &str, v: &str) -> Op {
    Op::Put(k.into(), v.into())
}

/// A tombstone flushed into a newer table must hide the value in an older one,
/// and the memtable must win over both.
#[test]
fn flushed_tables_newest_first() {
    let mut disk = SimDisk::default();
    let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
    db.write(
        &mut disk,
        &[put("a", "1"), put("b", "1"), put("c", "1")],
        false,
    )
    .unwrap();
    db.flush(&mut disk).unwrap();
    db.write(&mut disk, &[Op::Delete("a".into()), put("b", "2")], false)
        .unwrap();
    db.flush(&mut disk).unwrap();
    db.write(&mut disk, &[put("c", "3")], true).unwrap();
    assert_eq!(db.table_count(), 2);

    for db in [db, Db::open(&mut disk).unwrap()] {
        assert_eq!(db.get(&disk, b"a").unwrap(), None);
        assert_eq!(db.get(&disk, b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(db.get(&disk, b"c").unwrap(), Some(b"3".to_vec()));
        let all: Vec<_> = db.contents(&disk).unwrap().into_iter().collect();
        assert_eq!(
            all,
            [
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3".to_vec())
            ]
        );
    }
    // The flushed WALs were emptied; only the live one has data.
    assert!(disk.read("wal-0").unwrap().is_empty());
    assert!(!disk.read("wal-2").unwrap().is_empty());
}

/// A flush that crashed before its MANIFEST record leaves junk in the next
/// table's file. Recovery must ignore it and the next flush must replace it.
#[test]
fn orphan_table_from_crashed_flush_is_replaced() {
    let mut disk = SimDisk::default();
    let mut db = Db::open(&mut disk).unwrap();
    db.write(&mut disk, &[put("a", "1")], true).unwrap();
    disk.append("sst-1", b"half a table").unwrap();

    let mut db = Db::open(&mut disk).unwrap();
    assert_eq!(db.table_count(), 0);
    assert_eq!(db.get(&disk, b"a").unwrap(), Some(b"1".to_vec()));
    db.flush(&mut disk).unwrap();
    let db = Db::open(&mut disk).unwrap();
    assert_eq!(db.table_count(), 1);
    assert_eq!(db.get(&disk, b"a").unwrap(), Some(b"1".to_vec()));
}

/// The 4 MiB default flushes on its own once crossed.
#[test]
fn write_flushes_past_threshold() {
    let mut disk = SimDisk::default();
    let mut db = Db::open(&mut disk).unwrap();
    let big = vec![7u8; fl_storage::FLUSH_BYTES / 4];
    for i in 0..4 {
        assert_eq!(db.table_count(), 0);
        db.write(&mut disk, &[Op::Put(vec![i], big.clone())], false)
            .unwrap();
    }
    assert_eq!(db.table_count(), 1);
}

/// Power loss at each disk call of a flush in turn, including just before and
/// just after the MANIFEST commit: every synced write survives each time.
#[test]
fn power_loss_at_every_step_of_a_flush() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
    let mut died = 0;
    // One more than a flush's 10 calls, so the last round completes.
    for k in 0..=10 {
        let mut disk = SimDisk::default();
        let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
        db.write(&mut disk, &[put("a", "1"), put("b", "1")], false)
            .unwrap();
        db.flush(&mut disk).unwrap();
        db.write(&mut disk, &[Op::Delete("a".into()), put("c", "2")], true)
            .unwrap();
        disk.die_after = Some(k);
        let flushed = db.flush(&mut disk).is_ok();
        died += usize::from(!flushed);
        disk.crash(&mut rng);
        let db = Db::open(&mut disk).unwrap();
        let all: Vec<_> = db.contents(&disk).unwrap().into_iter().collect();
        assert_eq!(
            all,
            [
                (b"b".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"2".to_vec())
            ],
            "power lost after {k} disk calls"
        );
        if flushed {
            assert_eq!(db.table_count(), 2);
        }
    }
    assert_eq!(died, 10);
}

fn table_keys(disk: &SimDisk, n: u64) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let t = fl_storage::sstable::Table::open(disk, &format!("sst-{n}")).unwrap();
    let mut c = t.cursor(b"");
    std::iter::from_fn(|| c.next(disk).unwrap()).collect()
}

/// A tombstone must survive a compaction that leaves an older table out, or the
/// deleted value in that table comes back. Once the oldest table is merged in,
/// nothing older can hold the key and the tombstone is dropped.
#[test]
fn compaction_keeps_tombstones_until_the_oldest_table() {
    let mut disk = SimDisk::default();
    let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
    for batch in [
        vec![put("a", "1"), put("b", "1")],
        vec![Op::Delete("a".into()), put("b", "2")],
        vec![put("c", "3")],
    ] {
        db.write(&mut disk, &batch, true).unwrap();
        db.flush(&mut disk).unwrap();
    }
    let expect = [
        (b"b".to_vec(), b"2".to_vec()),
        (b"c".to_vec(), b"3".to_vec()),
    ];

    db.compact(&mut disk, 1..3).unwrap(); // tables 2 and 3 become table 4
    assert_eq!(db.table_count(), 2);
    assert!(table_keys(&disk, 4).contains(&(b"a".to_vec(), None)));
    assert!(disk.read("sst-2").unwrap().is_empty(), "inputs are emptied");
    let mut db = Db::open(&mut disk).unwrap();
    assert_eq!(db.get(&disk, b"a").unwrap(), None);
    assert_eq!(
        db.contents(&disk).unwrap().into_iter().collect::<Vec<_>>(),
        expect
    );

    db.compact(&mut disk, 0..2).unwrap(); // tables 1 and 4 become table 5
    assert_eq!(db.table_count(), 1);
    assert!(table_keys(&disk, 5).iter().all(|(k, _)| k != b"a"));
    let db = Db::open(&mut disk).unwrap();
    assert_eq!(
        db.contents(&disk).unwrap().into_iter().collect::<Vec<_>>(),
        expect
    );
}

/// Writes after a compaction still go to the same WAL and survive a reopen.
#[test]
fn compaction_keeps_the_live_wal() {
    let mut disk = SimDisk::default();
    let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
    for v in ["1", "2"] {
        db.write(&mut disk, &[put("a", v)], true).unwrap();
        db.flush(&mut disk).unwrap();
    }
    db.write(&mut disk, &[put("b", "unflushed")], true).unwrap();
    db.compact(&mut disk, 0..2).unwrap();
    let db = Db::open(&mut disk).unwrap();
    assert_eq!(db.get(&disk, b"a").unwrap(), Some(b"2".to_vec()));
    assert_eq!(db.get(&disk, b"b").unwrap(), Some(b"unflushed".to_vec()));
}

/// Without compaction every flush adds a table for good. With size tiers the
/// count stays near `3 * log4(flushes)`, and nothing written is lost.
#[test]
fn tiered_compaction_bounds_the_table_count() {
    let mut disk = SimDisk::default();
    let mut db = Db::open_with_flush_bytes(&mut disk, 256).unwrap();
    let mut model = std::collections::BTreeMap::new();
    let mut most = 0;
    for i in 0..3000u32 {
        let op = if i % 7 == 6 {
            Op::Delete(format!("key{:05}", i / 2).into())
        } else {
            put(&format!("key{i:05}"), &format!("value{i}"))
        };
        fl_storage::apply(&mut model, [op.clone()]);
        db.write(&mut disk, &[op], false).unwrap();
        most = most.max(db.table_count());
    }
    // Every flush and every compaction takes one table number: about 170
    // flushes and 55 compactions here, so ~170 tables without compaction.
    let numbers = fl_storage::manifest::Manifest::open(&mut disk)
        .unwrap()
        .next_number()
        - 1;
    assert!(numbers > 200, "only {numbers} flushes and compactions");
    assert!(most <= 12, "{most} tables live at once");
    assert_eq!(db.contents(&disk).unwrap(), model);
    assert_eq!(Db::open(&mut disk).unwrap().contents(&disk).unwrap(), model);
}

/// Power loss at each disk call of a compaction in turn. Either the inputs or
/// the merged table are live afterwards, never neither, so the contents never
/// change, and a tombstone is never dropped while an older table could hold the key.
#[test]
fn power_loss_at_every_step_of_a_compaction() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(2);
    let mut died = 0;
    for k in 0..12 {
        let mut disk = SimDisk::default();
        let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
        for batch in [
            vec![put("a", "1"), put("b", "1")],
            vec![Op::Delete("a".into()), put("c", "2")],
            vec![put("b", "3")],
        ] {
            db.write(&mut disk, &batch, true).unwrap();
            db.flush(&mut disk).unwrap();
        }
        disk.die_after = Some(k);
        let compacted = db.compact(&mut disk, 1..3).is_ok();
        died += usize::from(!compacted);
        disk.crash(&mut rng);
        let mut db = Db::open(&mut disk).unwrap();
        let expect = [
            (b"b".to_vec(), b"3".to_vec()),
            (b"c".to_vec(), b"2".to_vec()),
        ];
        let all: Vec<_> = db.contents(&disk).unwrap().into_iter().collect();
        assert_eq!(all, expect, "power lost after {k} disk calls");
        // A compaction retried after the crash must work too.
        if db.table_count() == 3 {
            db.compact(&mut disk, 1..3).unwrap();
        }
        let db = Db::open(&mut disk).unwrap();
        assert_eq!(db.table_count(), 2);
        let all: Vec<_> = db.contents(&disk).unwrap().into_iter().collect();
        assert_eq!(all, expect, "after retrying, power lost after {k} calls");
    }
    assert!(died >= 5, "power was lost in only {died} of the runs");
}

/// Writes `records`, syncing after the first `synced` of them, and returns
/// the disk and each record's offset.
fn wal_with(records: &[&[u8]], synced: usize) -> (SimDisk, Vec<usize>) {
    let mut disk = SimDisk::default();
    let (mut wal, _) = Wal::open(&mut disk, "w").unwrap();
    let mut at = Vec::new();
    for (i, r) in records.iter().enumerate() {
        at.push(disk.read("w").unwrap().len());
        wal.append(&mut disk, r).unwrap();
        if i + 1 == synced {
            wal.sync(&mut disk).unwrap();
        }
    }
    (disk, at)
}

fn flip(disk: &mut SimDisk, at: usize) {
    let mut bytes = disk.read("w").unwrap();
    bytes[at] ^= 1;
    disk.truncate("w", 0).unwrap();
    disk.append("w", &bytes).unwrap();
}

/// A flipped bit in a record that was synced is rot, not a torn tail: open
/// fails and the file is left as it was, instead of dropping acknowledged
/// records.
#[test]
fn rot_in_synced_data_is_an_error() {
    let (mut disk, at) = wal_with(&[b"one", b"two", b"three"], 3);
    flip(&mut disk, at[1] + 8);
    let before = disk.read("w").unwrap();
    let err = Wal::open(&mut disk, "w").err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(disk.read("w").unwrap(), before, "nothing truncated");
}

/// A crash can keep unsynced records after a torn one. With no sync marker
/// after the bad record, it is still a torn tail: truncated, and the intact
/// records after it are not replayed.
#[test]
fn torn_unsynced_tail_is_truncated() {
    let (mut disk, at) = wal_with(&[b"one", b"two", b"three"], 1);
    flip(&mut disk, at[1] + 8);
    let (_, records) = Wal::open(&mut disk, "w").unwrap();
    assert_eq!(records, [b"one".to_vec()]);
    assert_eq!(disk.read("w").unwrap().len(), at[1]);
}

/// Rot in the last sync marker loses only the marker: every record before
/// it is intact, and nothing after it was synced.
#[test]
fn rot_in_the_last_marker_loses_nothing() {
    let (mut disk, _) = wal_with(&[b"one", b"two"], 2);
    let len = disk.read("w").unwrap().len();
    flip(&mut disk, len - 1);
    let (_, records) = Wal::open(&mut disk, "w").unwrap();
    assert_eq!(records, [b"one".to_vec(), b"two".to_vec()]);
}

/// Rot changes exactly one bit, and only in bytes already synced.
#[test]
fn rot_flips_one_synced_bit() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
    let mut disk = SimDisk::default();
    assert_eq!(disk.rot(&mut rng), None, "nothing synced yet");
    disk.append("f", &[0; 16]).unwrap();
    disk.sync("f").unwrap();
    disk.append("f", &[0; 16]).unwrap(); // unsynced: never rots
    for _ in 0..100 {
        let before = disk.read("f").unwrap();
        let (file, at) = disk.rot(&mut rng).unwrap();
        let after = disk.read("f").unwrap();
        assert_eq!((file.as_str(), at < 16), ("f", true));
        let flipped: u32 = before
            .iter()
            .zip(&after)
            .map(|(a, b)| (a ^ b).count_ones())
            .sum();
        assert_eq!(flipped, 1);
    }
}

/// Power loss may undo a truncate that wasn't synced, and never one that was.
#[test]
fn an_unsynced_truncate_can_come_undone() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(3);
    let mut after = |sync: bool| {
        let mut disk = SimDisk::default();
        disk.append("f", b"old").unwrap();
        disk.sync("f").unwrap();
        disk.truncate("f", 0).unwrap();
        if sync {
            disk.sync("f").unwrap();
        }
        disk.crash(&mut rng);
        disk.read("f").unwrap()
    };
    let unsynced: std::collections::BTreeSet<_> = (0..50).map(|_| after(false)).collect();
    assert_eq!(Vec::from_iter(unsynced), [b"".to_vec(), b"old".to_vec()]);
    assert!((0..50).all(|_| after(true).is_empty()));
}

/// A killed process leaves records it wrote but never synced. Once `open`
/// has returned them, no power loss may take them back.
#[test]
fn replayed_records_are_durable() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(5);
    for _ in 0..50 {
        let (mut disk, _) = wal_with(&[b"one", b"two", b"three"], 1);
        disk.kill();
        let (_, before) = Wal::open(&mut disk, "w").unwrap();
        assert_eq!(before.len(), 3);
        disk.crash(&mut rng);
        assert_eq!(Wal::open(&mut disk, "w").unwrap().1, before);
    }
}

/// Killing the process loses nothing by itself, but makes nothing durable.
#[test]
fn a_kill_keeps_unsynced_bytes_until_power_is_lost() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(4);
    let lost = (0..50).filter(|_| {
        let mut disk = SimDisk::default();
        disk.append("f", b"unsynced").unwrap();
        disk.kill();
        assert_eq!(disk.read("f").unwrap(), b"unsynced");
        disk.crash(&mut rng);
        disk.read("f").unwrap() != b"unsynced"
    });
    assert!(lost.count() > 0);
}

/// `FileDisk` has the same checks in fl-server.
#[test]
fn a_ranged_read_returns_all_of_the_range_or_fails() {
    let mut disk = SimDisk::default();
    let eof =
        |r: std::io::Result<Vec<u8>>| r.unwrap_err().kind() == std::io::ErrorKind::UnexpectedEof;
    assert_eq!(disk.size("f").unwrap(), 0);
    assert!(eof(disk.read_at("f", 0, 1)), "missing file");
    disk.append("f", b"hello!").unwrap();
    assert_eq!(disk.size("f").unwrap(), 6, "unsynced bytes count");
    assert_eq!(disk.read_at("f", 4, 2).unwrap(), b"o!");
    assert!(eof(disk.read_at("f", 4, 3)), "past the end");
    assert!(eof(disk.read_at("f", u64::MAX, 1)), "offset overflows");
}

/// A scan sees the memtable over the tables, skips deleted keys, starts at
/// the first key at or after `start`, and reads only as far as it is taken.
#[test]
fn a_scan_merges_the_memtable_and_tables() {
    let mut disk = SimDisk::default();
    let mut db = Db::open_with_flush_bytes(&mut disk, usize::MAX).unwrap();
    let old: Vec<Op> = (0..5000).map(|i| put(&format!("k{i:04}"), "old")).collect();
    db.write(&mut disk, &old, false).unwrap();
    db.flush(&mut disk).unwrap();
    db.write(
        &mut disk,
        &[put("k0002", "new"), Op::Delete("k0003".into())],
        false,
    )
    .unwrap();
    db.flush(&mut disk).unwrap();
    db.write(
        &mut disk,
        &[put("k0003x", "mem"), Op::Delete("k0005".into())],
        false,
    )
    .unwrap();

    let before = disk.bytes_read.get();
    let got: Vec<_> = db
        .scan(&disk, b"k0001x")
        .unwrap()
        .take(4)
        .map(|r| r.unwrap())
        .collect();
    let want = [
        ("k0002", "new"),
        ("k0003x", "mem"),
        ("k0004", "old"),
        ("k0006", "old"),
    ];
    assert_eq!(got, want.map(|(k, v)| (k.into(), v.into())));
    let read = disk.bytes_read.get() - before;
    assert!(read < 5000, "read {read} bytes for 4 keys");
    assert!(db.scan(&disk, b"k9").unwrap().next().is_none());
}

/// What a failed sync does: the bytes still read back, the next sync says
/// they are safe, and a power loss proves it wrong. Cutting them off and
/// writing them again does make them durable.
#[test]
fn a_failed_sync_loses_bytes_that_still_read_back() {
    for rewrite in [false, true] {
        let mut disk = SimDisk::default();
        disk.append("f", b"old").unwrap();
        disk.sync("f").unwrap();
        disk.append("f", b"new").unwrap();
        disk.fail_after = Some(0);
        assert!(disk.sync("f").is_err());
        assert!(disk.failed);
        assert_eq!(disk.read("f").unwrap(), b"oldnew");
        if rewrite {
            disk.truncate("f", 3).unwrap();
            disk.append("f", b"new").unwrap();
        }
        disk.sync("f").unwrap();
        disk.crash(&mut rand_chacha::ChaCha8Rng::seed_from_u64(0));
        let left: &[u8] = if rewrite { b"oldnew" } else { b"old\0\0\0" };
        assert_eq!(disk.read("f").unwrap(), left);
    }
}

/// Each disk call of a write that flushes fails in turn, and the process
/// carries on. Whatever the next write is told is true: here, that it was
/// refused, because the files are in no known state.
#[test]
fn a_db_takes_no_writes_after_one_failed() {
    let mut failed = 0;
    // One more than the write's 4 calls and its flush's 10.
    for k in 0..=14 {
        let mut disk = SimDisk::default();
        let mut db = Db::open_with_flush_bytes(&mut disk, 4).unwrap();
        db.write(&mut disk, &[put("a", "1")], true).unwrap();
        disk.fail_after = Some(k);
        if db.write(&mut disk, &[put("b", "2")], true).is_ok() {
            continue;
        }
        failed += 1;
        assert!(db.write(&mut disk, &[put("c", "3")], true).is_err());
        assert!(db.flush(&mut disk).is_err());
        assert!(db.compact(&mut disk, 0..2).is_err());
        assert_eq!(db.get(&disk, b"a").unwrap(), Some(b"1".to_vec()));
    }
    assert_eq!(failed, 14);
}
