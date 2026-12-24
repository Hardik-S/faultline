//! Follows a cluster's committed log: which keys changed since a log index.
//! This is what an invalidation daemon for a cache runs on (mcsqueal, in
//! "Scaling Memcache at Facebook", §4.1).

use crate::client::{bad, connect};
use crate::frame;
use crate::server::OK;
use fl_kv::Changes;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub struct Tail {
    addrs: Vec<SocketAddr>,
    /// The node being asked, and the connection to it if there is one.
    node: usize,
    conn: Option<TcpStream>,
    /// How long to wait for a node's answer.
    pub timeout: Duration,
}

impl Tail {
    pub fn new(addrs: Vec<SocketAddr>) -> Tail {
        Tail {
            addrs,
            node: 0,
            conn: None,
            timeout: Duration::from_millis(500),
        }
    }

    /// Asks one node what was committed after `after`. It answers at once,
    /// even if that is nothing, so the caller sets the pace.
    ///
    /// The caller also keeps the position: it passes the `upto` of the last
    /// answer it has fully dealt with, so one it fails to deal with comes
    /// again.
    ///
    /// On an error the next call asks the next node. Until a call succeeds,
    /// the caller knows nothing about what changed.
    pub fn poll(&mut self, after: u64) -> io::Result<Changes> {
        let r = self.ask(after);
        if r.is_err() {
            self.conn = None;
            self.node = (self.node + 1) % self.addrs.len();
        }
        r
    }

    fn ask(&mut self, after: u64) -> io::Result<Changes> {
        if self.conn.is_none() {
            self.conn = Some(connect(self.addrs[self.node], self.timeout, 2)?);
        }
        let c = self.conn.as_mut().expect("connected above");
        frame::write(c, &after.to_le_bytes())?;
        let answer = frame::read(c)?.ok_or(io::ErrorKind::UnexpectedEof)?;
        match answer.split_first() {
            Some((&OK, changes)) => Changes::decode(changes).ok_or_else(|| bad("bad changes")),
            _ => Err(io::Error::other("the node hears from no leader")),
        }
    }
}
