//! `fl-sim --seeds A..B [--lying-fsync] [--raft NODES [--retry-new-seq]
//! [--stale-reads] [--lease-reads] [--torn-reads]
//! [--unapplied-reads] [--snapshot-without-sessions] [--no-client-timeout] [--max-faults K]]`:
//! runs each seed of the storage crash campaign, or with `--raft` the Raft
//! and KV campaign on a cluster of that many nodes, prints the failing
//! seeds, and exits 1 if any failed.
//!
//! In the Raft campaign the first few failing seeds are also shrunk to the
//! fewest faults that still fail (D7), and printed with those faults and
//! the flag that replays them. `--max-faults K` runs every seed with at
//! most K faults.

/// Shrinking reruns a seed once per fault, so only this many are shrunk.
const SHRINK: usize = 3;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
    };
    let seeds = flag("--seeds").map_or("0..100", String::as_str);
    let (a, b) = seeds.split_once("..").expect("--seeds takes A..B");
    let (a, b): (u64, u64) = (
        a.parse().expect("seed range start"),
        b.parse().expect("seed range end"),
    );
    let has = |name: &str| args.iter().any(|a| a == name);
    let lying = has("--lying-fsync");
    let faults = fl_sim::raft::Faults {
        lying_fsync: lying,
        retry_with_new_seq: has("--retry-new-seq"),
        stale_reads: has("--stale-reads"),
        lease_reads: has("--lease-reads"),
        torn_reads: has("--torn-reads"),
        unapplied_reads: has("--unapplied-reads"),
        snapshot_without_sessions: has("--snapshot-without-sessions"),
        no_client_timeout: has("--no-client-timeout"),
    };
    let max_faults: Option<usize> =
        flag("--max-faults").map(|k| k.parse().expect("--max-faults takes a count"));

    let raft: Option<u32> = flag("--raft").map(|n| n.parse().expect("--raft takes a node count"));

    let (mut ops, mut follower_reads) = (0, 0);
    let (mut expired, mut installs, mut settled) = (0, 0, 0);
    let failed: Vec<(u64, String)> = (a..b)
        .filter_map(|s| match raft {
            Some(n) => match fl_sim::raft::run_raft_limited(s, n, faults, max_faults) {
                Ok(run) => {
                    ops += run.ops;
                    follower_reads += run.follower_reads;
                    expired += run.expired;
                    installs += run.installs;
                    settled += run.settled;
                    None
                }
                Err(f) => Some((s, f.error)),
            },
            None => fl_sim::run_storage(s, lying).err().map(|e| (s, e)),
        })
        .collect();
    for (_, f) in &failed {
        println!("{f}");
    }
    if let (Some(n), None) = (raft, max_faults) {
        for &(seed, _) in failed.iter().take(SHRINK) {
            let (k, f) = fl_sim::raft::shrink(seed, n, faults).expect("the seed failed above");
            println!(
                "\nseed {seed} shrunk to {k} fault(s); replay with --seeds {seed}..{} --max-faults {k}:",
                seed + 1
            );
            for line in &f.faults {
                println!("  {line}");
            }
            println!("  then: {}", f.error);
        }
    }
    print!("{} seeds, {} failed", b.saturating_sub(a), failed.len());
    if raft.is_some() {
        print!(
            ", {ops} client ops, {follower_reads} reads answered by a follower, \
             {expired} given up as expired, {installs} snapshots installed, \
             {settled} requests answered after the faults stopped"
        );
    }
    println!();
    std::process::exit(if failed.is_empty() { 0 } else { 1 });
}
