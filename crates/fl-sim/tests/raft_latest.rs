//! `fl_raft::latest`: a value kept as the last record of one of two files.

use fl_env::Disk;
use fl_raft::latest::Latest;
use fl_sim::SimDisk;
use fl_storage::wal::Wal;
use rand::SeedableRng;

const FILES: [&str; 2] = ["v", "v.1"];

fn value(disk: &mut SimDisk, limit: u64) -> Option<Vec<u8>> {
    Latest::open(disk, FILES, limit).unwrap().1.pop()
}

/// Many writes keep the files small, and the value survives a reopen.
#[test]
fn files_stay_bounded() {
    let mut disk = SimDisk::default();
    let (mut l, _) = Latest::open(&mut disk, FILES, 256).unwrap();
    for i in 0..10_000u32 {
        l.put(&mut disk, &i.to_le_bytes()).unwrap();
    }
    let bytes = disk.read(FILES[0]).unwrap().len() + disk.read(FILES[1]).unwrap().len();
    // At most the limit, plus one 28-byte record-and-marker on top of it.
    assert!(bytes <= 256 + 28, "{bytes} bytes");
    assert_eq!(value(&mut disk, 256), Some(9_999u32.to_le_bytes().to_vec()));
}

/// Limit 0 switches files before every write.
#[test]
fn limit_zero_keeps_two_values_at_most() {
    let mut disk = SimDisk::default();
    let (mut l, _) = Latest::open(&mut disk, FILES, 0).unwrap();
    for i in 0..5u8 {
        l.put(&mut disk, &[i; 100]).unwrap();
    }
    let (_, records) = Latest::open(&mut disk, FILES, 0).unwrap();
    assert_eq!(records, vec![vec![3; 100], vec![4; 100]]);
}

/// Power fails at each disk call of a write that switches files. After the
/// crash the value is the old one or the new one, the new one if the write
/// had returned, and a second crash right after reopening changes nothing.
#[test]
fn power_loss_during_a_switch_keeps_one_value() {
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(11);
    let (old, new) = (b"old".to_vec(), b"new".to_vec());
    for calls in 0..14 {
        for _ in 0..20 {
            let mut disk = SimDisk::default();
            let (mut l, _) = Latest::open(&mut disk, FILES, 1).unwrap();
            l.put(&mut disk, &old).unwrap();
            disk.die_after = Some(calls);
            let done = l.put(&mut disk, &new).is_ok();
            disk.crash(&mut rng);
            let got = value(&mut disk, 1).expect("a value");
            if done {
                assert_eq!(got, new, "acknowledged write lost at call {calls}");
            } else {
                assert!(got == old || got == new, "call {calls}: {got:?}");
            }
            disk.crash(&mut rng);
            assert_eq!(value(&mut disk, 1), Some(got), "call {calls}");
        }
    }
}

/// Two files that end in different values can't come from a switch.
#[test]
fn two_files_disagreeing_is_an_error() {
    let mut disk = SimDisk::default();
    for (file, v) in FILES.iter().zip([b"a", b"b"]) {
        let (mut wal, _) = Wal::open(&mut disk, file).unwrap();
        wal.append(&mut disk, v).unwrap();
        wal.sync(&mut disk).unwrap();
    }
    let err = Latest::open(&mut disk, FILES, 0).err().expect("an error");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}
