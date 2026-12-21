//! `fl-sim --seeds A..B [--lying-fsync] [--raft NODES [--retry-new-seq]
//! [--stale-reads] [--snapshot-without-sessions] [--no-client-timeout]]`:
//! runs each seed of the storage crash campaign, or with `--raft` the Raft
//! and KV campaign on a cluster of that many nodes, prints the failing
//! seeds, and exits 1 if any failed.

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
        snapshot_without_sessions: has("--snapshot-without-sessions"),
        no_client_timeout: has("--no-client-timeout"),
    };

    let raft: Option<u32> = flag("--raft").map(|n| n.parse().expect("--raft takes a node count"));

    let (mut installs, mut settled) = (0, 0);
    let failed: Vec<String> = (a..b)
        .filter_map(|s| match raft {
            Some(n) => match fl_sim::raft::run_raft(s, n, faults) {
                Ok(run) => {
                    installs += run.installs;
                    settled += run.settled;
                    None
                }
                Err(e) => Some(e),
            },
            None => fl_sim::run_storage(s, lying).err(),
        })
        .collect();
    for f in &failed {
        println!("{f}");
    }
    print!("{} seeds, {} failed", b.saturating_sub(a), failed.len());
    if raft.is_some() {
        print!(
            ", {installs} snapshots installed, {settled} requests answered after the faults stopped"
        );
    }
    println!();
    std::process::exit(if failed.is_empty() { 0 } else { 1 });
}
