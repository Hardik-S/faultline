//! `fl-server --id N --peers HOST:PORT,HOST:PORT,... --dir DIR
//! [--snap-every ENTRIES]`: runs node N of the cluster whose addresses
//! `--peers` lists in id order (N's own included), keeping its files in
//! DIR. Runs until killed; a restart with the same DIR resumes from what
//! the node synced.
//!
//! `fl-server --hand-over HOST:PORT`: before stopping the node at that
//! address, makes sure another one leads, so writes don't wait for an
//! election. Exits with 1 if none took over.
//!
//! `fl-server --status HOST:PORT,HOST:PORT,...`: prints a line for each of
//! those nodes: its role, term and leader, and how far it is.

use fl_server::client;
use fl_server::server::{self, Config};
use std::net::{SocketAddr, TcpListener};

fn main() {
    if let Err(e) = run() {
        eprintln!("fl-server: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .ok_or(format!("missing {name}"))
    };
    if let Ok(node) = flag("--hand-over") {
        let node = node
            .parse()
            .map_err(|e| format!("--hand-over {node}: {e}"))?;
        return client::hand_over(node).map_err(|e| e.to_string());
    }
    let parse = |name: &str| -> Result<Vec<SocketAddr>, String> {
        flag(name)?
            .split(',')
            .map(|a| a.parse().map_err(|e| format!("{name} {a}: {e}")))
            .collect()
    };
    if args.iter().any(|a| a == "--status") {
        for node in parse("--status")? {
            match client::status(node) {
                Ok(line) => println!("{node} {line}"),
                Err(e) => println!("{node} no answer: {e}"),
            }
        }
        return Ok(());
    }
    let id: u32 = flag("--id")?.parse().map_err(|e| format!("--id: {e}"))?;
    let addrs = parse("--peers")?;
    let me = *addrs
        .get(id as usize)
        .ok_or(format!("--id {id} but only {} peers", addrs.len()))?;
    let snap_every = match flag("--snap-every") {
        Ok(n) => n.parse().map_err(|e| format!("--snap-every: {e}"))?,
        Err(_) => 10_000,
    };
    let cfg = Config {
        id,
        addrs,
        dir: flag("--dir")?.into(),
        snap_every,
    };
    let listener = TcpListener::bind(me).map_err(|e| format!("bind {me}: {e}"))?;
    eprintln!("fl-server: node {id} on {me}");
    server::spawn(cfg, listener)
        .and_then(server::Handle::wait)
        .map_err(|e| e.to_string())
}
