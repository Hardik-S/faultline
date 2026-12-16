//! `fl-sim --seeds A..B [--lying-fsync] [--raft NODES]`: runs each seed of the
//! storage crash campaign, or with `--raft` the election campaign on a cluster
//! of that many nodes, prints the failing seeds, and exits 1 if any failed.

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
    let lying = args.iter().any(|a| a == "--lying-fsync");

    let raft: Option<u32> = flag("--raft").map(|n| n.parse().expect("--raft takes a node count"));

    let failed: Vec<String> = (a..b)
        .filter_map(|s| match raft {
            Some(n) => fl_sim::raft::run_election(s, n, lying).err(),
            None => fl_sim::run_storage(s, lying).err(),
        })
        .collect();
    for f in &failed {
        println!("{f}");
    }
    println!("{} seeds, {} failed", b.saturating_sub(a), failed.len());
    std::process::exit(if failed.is_empty() { 0 } else { 1 });
}
