//! A blocking client for a faultline cluster: one request at a time,
//! retried under the same `(client, seq)` until some node answers, so the
//! session table applies a write once however often it is resent (D6). It
//! opens its session before its first write; gets don't need one.

use crate::frame;
use crate::server::{MALFORMED, NOT_LEADER, OK};
use fl_kv::{Command, Op, Reply, Request};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

pub struct Client {
    /// The session's id. 0, which no log entry has, before it is open.
    session: u64,
    seq: u64,
    addrs: Vec<SocketAddr>,
    conns: Vec<Option<TcpStream>>,
    /// The node to try first: the last one that answered.
    leader: usize,
    /// How long to wait for one node's answer before trying the next.
    pub attempt_timeout: Duration,
    /// How long to keep trying before giving up on a request.
    pub timeout: Duration,
}

impl Client {
    pub fn new(addrs: Vec<SocketAddr>) -> Client {
        Client {
            session: 0,
            seq: 0,
            conns: addrs.iter().map(|_| None).collect(),
            addrs,
            leader: 0,
            attempt_timeout: Duration::from_millis(500),
            timeout: Duration::from_secs(10),
        }
    }

    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        match self.call(Op::Get(key.to_vec()))? {
            Reply::Value(v) => Ok(v),
            r => Err(unexpected(&r)),
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.call(Op::Put(key.to_vec(), value.to_vec())).map(drop)
    }

    /// Runs `op` to completion, through whichever node leads.
    pub fn call(&mut self, op: Op) -> io::Result<Reply> {
        if self.session == 0 && !matches!(op, Op::Get(_)) {
            self.open()?;
        }
        self.seq += 1;
        let answer = self.send(&Request::Command(Command {
            client: self.session,
            seq: self.seq,
            op,
        }))?;
        Reply::decode(&answer).ok_or_else(|| bad("bad reply"))
    }

    fn open(&mut self) -> io::Result<()> {
        // The standard library's only source of randomness.
        let nonce = RandomState::new().hash_one(0);
        let answer = self.send(&Request::Open { nonce })?;
        let id = answer.try_into().map_err(|_| bad("bad session id"))?;
        self.session = u64::from_le_bytes(id);
        Ok(())
    }

    /// Sends `request` to one node after another until one takes it, and
    /// returns what came of it.
    fn send(&mut self, request: &Request) -> io::Result<Vec<u8>> {
        let req = request.encode();
        let give_up = Instant::now() + self.timeout;
        while Instant::now() < give_up {
            match self.try_node(self.leader, &req) {
                Ok(Some(answer)) => return Ok(answer),
                // Not the leader, down, or slow: next node. A short pause
                // once round the cluster lets an election finish.
                Ok(None) | Err(_) => {
                    self.leader = (self.leader + 1) % self.addrs.len();
                    if self.leader == 0 {
                        thread::sleep(Duration::from_millis(20));
                    }
                }
            }
        }
        Err(io::ErrorKind::TimedOut.into())
    }

    /// `Ok(None)`: that node doesn't lead. A connection that failed or timed
    /// out is dropped, so a late answer to this request can't be read as
    /// the answer to a later one.
    fn try_node(&mut self, i: usize, req: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let r = self.exchange(i, req);
        if r.is_err() {
            self.conns[i] = None;
        }
        let answer = r?;
        match answer.split_first() {
            Some((&OK, answer)) => Ok(Some(answer.to_vec())),
            Some((&NOT_LEADER, [])) => Ok(None),
            Some((&MALFORMED, [])) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "server could not decode the request",
            )),
            _ => Err(bad("bad answer")),
        }
    }

    fn exchange(&mut self, i: usize, req: &[u8]) -> io::Result<Vec<u8>> {
        if self.conns[i].is_none() {
            let mut c = TcpStream::connect_timeout(&self.addrs[i], self.attempt_timeout)?;
            c.set_nodelay(true)?;
            c.set_read_timeout(Some(self.attempt_timeout))?;
            frame::write(&mut c, &[1])?;
            self.conns[i] = Some(c);
        }
        let c = self.conns[i].as_mut().expect("connected above");
        frame::write(c, req)?;
        frame::read(c)?.ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }
}

fn unexpected(r: &Reply) -> io::Error {
    bad(&format!("unexpected reply {r:?}"))
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}
