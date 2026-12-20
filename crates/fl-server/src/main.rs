//! `fl-server --id N --peers HOST:PORT,HOST:PORT,... --dir DIR
//! [--snap-every ENTRIES]`: runs node N of the cluster whose addresses
//! `--peers` lists in id order (N's own included), keeping its files in
//! DIR. Runs until killed; a restart with the same DIR resumes from what
//! the node synced.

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
    let id: u32 = flag("--id")?.parse().map_err(|e| format!("--id: {e}"))?;
    let addrs: Vec<SocketAddr> = flag("--peers")?
        .split(',')
        .map(|a| a.parse().map_err(|e| format!("--peers {a}: {e}")))
        .collect::<Result<_, _>>()?;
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
