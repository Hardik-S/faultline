//! A blocking client for a faultline cluster: one request at a time,
//! retried under the same `(client, seq)` until some node answers, so the
//! session table applies a write once however often it is resent (D6). It
//! opens its session before its first write; gets don't need one.
//!
//! Any node answers gets, only the leader takes writes. A client that writes
//! ends up asking the leader for both. To read at a follower, use a second
//! client for the gets, with that node's address first.

use crate::frame;
use crate::server::{EXPIRED, MALFORMED, MAX_REQUEST, NOT_LEADER, OK, TOO_BIG, TOO_MANY};
use fl_kv::{Command, MAX_IDLE, Op, Reply, Request};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

const REQUEST_TOO_BIG: &str = "the request is over 1 MiB";

/// What one node said to a request.
enum Answer {
    Took(Vec<u8>),
    /// It names the node it takes for the leader, if it knows one.
    NotLeader(Option<usize>),
    Expired,
    /// Sending it again, there or elsewhere, would get the same answer.
    Refused(&'static str),
}

pub struct Client {
    /// The session's id. 0, which no log entry has, before it is open.
    pub(crate) session: u64,
    seq: u64,
    addrs: Vec<SocketAddr>,
    conns: Vec<Option<TcpStream>>,
    /// The node to try next: the last one that answered, or the one it named.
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

    /// The values of `keys`, in their order and all from one moment: if a
    /// write shows, so does every write that finished before it began. The
    /// keys must fit in `MAX_REQUEST` and the values in `MAX_VALUES`, or it
    /// fails with `InvalidInput`.
    pub fn get_many(&mut self, keys: Vec<Vec<u8>>) -> io::Result<Vec<Option<Vec<u8>>>> {
        let n = keys.len();
        // No nonce: the connection says which answer is whose.
        let answer = self.send(&Request::GetMany { nonce: 0, keys })?;
        match answer.and_then(|a| Reply::decode(&a)) {
            Some(Reply::Values(values)) if values.len() == n => Ok(values),
            r => Err(bad(&format!("unexpected reply {r:?}"))),
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.call(Op::Put(key.to_vec(), value.to_vec())).map(drop)
    }

    /// Runs `op` to completion, a write through whichever node leads. After an
    /// error a write may or may not have taken effect.
    pub fn call(&mut self, op: Op) -> io::Result<Reply> {
        loop {
            if self.session == 0 && !matches!(op, Op::Get(_)) {
                self.open()?;
            }
            self.seq += 1;
            let request = Request::Command(Command {
                client: self.session,
                seq: self.seq,
                op: op.clone(),
            });
            match self.send(&request)? {
                Some(answer) => return Reply::decode(&answer).ok_or_else(|| bad("bad reply")),
                None => self.session = 0, // not applied: again, in a new session
            }
        }
    }

    fn open(&mut self) -> io::Result<()> {
        // The standard library's only source of randomness.
        let nonce = RandomState::new().hash_one(0);
        let answer = self.send(&Request::Open {
            nonce,
            idle: MAX_IDLE,
        })?;
        let id = answer
            .and_then(|a| a.try_into().ok())
            .ok_or_else(|| bad("bad session id"))?;
        self.session = u64::from_le_bytes(id);
        Ok(())
    }

    /// Sends `request` to one node after another until one takes it, and
    /// returns what came of it: `None` if its session has expired and it was
    /// surely never applied. That takes knowing what became of every earlier
    /// attempt. One that got no answer may have been applied before the
    /// session expired, and sending the write again could apply it twice.
    fn send(&mut self, request: &Request) -> io::Result<Option<Vec<u8>>> {
        let mut unsure = false;
        let req = request.encode();
        if req.len() > MAX_REQUEST {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, REQUEST_TOO_BIG));
        }
        let give_up = Instant::now() + self.timeout;
        let mut tried = Vec::new();
        let mut remaining = self.addrs.len();
        while Instant::now() < give_up {
            let mut next = (self.leader + 1) % self.addrs.len();
            match self.try_node(self.leader, &req) {
                Ok(Answer::Took(answer)) => return Ok(Some(answer)),
                Ok(Answer::Expired) if unsure => {
                    self.session = 0;
                    return Err(io::Error::other(
                        "session expired: the write may or may not have taken effect",
                    ));
                }
                Ok(Answer::Expired) => return Ok(None),
                Ok(Answer::Refused(why)) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, why));
                }
                Ok(Answer::NotLeader(leader)) => next = leader.unwrap_or(next),
                Err(_) => unsure = true, // down or slow
            }
            // Follow hints only to nodes we haven't tried this round. Stale
            // hints can point in a circle and hide the actual leader.
            tried.resize(self.addrs.len(), false);
            tried[self.leader] = true;
            remaining -= 1;
            if remaining == 0 {
                // Give an election time to finish before another round.
                thread::sleep(Duration::from_millis(20));
                tried.fill(false);
                remaining = self.addrs.len();
            }
            while tried[next] {
                next = (next + 1) % self.addrs.len();
            }
            self.leader = next;
        }
        Err(io::ErrorKind::TimedOut.into())
    }

    /// A connection that failed or timed out is dropped, so a late answer to this request can't be read as
    /// the answer to a later one.
    fn try_node(&mut self, i: usize, req: &[u8]) -> io::Result<Answer> {
        let r = self.exchange(i, req);
        if r.is_err() {
            self.conns[i] = None;
        }
        let answer = r?;
        match answer.split_first() {
            Some((&OK, answer)) => Ok(Answer::Took(answer.to_vec())),
            Some((&NOT_LEADER, hint)) => {
                let id = hint.try_into().map(u32::from_le_bytes).ok();
                let known = id.map(|id| id as usize).filter(|&i| i < self.addrs.len());
                Ok(Answer::NotLeader(known))
            }
            Some((&EXPIRED, [])) => Ok(Answer::Expired),
            Some((&TOO_BIG, [])) => Ok(Answer::Refused(REQUEST_TOO_BIG)),
            Some((&TOO_MANY, [])) => Ok(Answer::Refused("the values are over 4 MiB together")),
            Some((&MALFORMED, [])) => {
                Ok(Answer::Refused("the server could not decode the request"))
            }
            _ => Err(bad("bad answer")),
        }
    }

    fn exchange(&mut self, i: usize, req: &[u8]) -> io::Result<Vec<u8>> {
        if self.conns[i].is_none() {
            self.conns[i] = Some(connect(self.addrs[i], self.attempt_timeout, 1)?);
        }
        let c = self.conns[i].as_mut().expect("connected above");
        frame::write(c, req)?;
        frame::read(c)?.ok_or_else(|| io::ErrorKind::UnexpectedEof.into())
    }
}

/// Asks a node that is about to be stopped to make sure another one leads.
/// After an error it may still lead, and stopping it costs an election.
pub fn hand_over(addr: SocketAddr) -> io::Result<()> {
    let mut c = connect(addr, Duration::from_secs(2), 3)?;
    match frame::read(&mut c)?.as_deref() {
        Some([OK]) => Ok(()),
        _ => Err(io::Error::other("no other node took over")),
    }
}

/// One line on how a node is doing (see `server::status`). It says what the
/// node itself knows: one that is cut off can name a leader since deposed.
pub fn status(addr: SocketAddr) -> io::Result<String> {
    let mut c = connect(addr, Duration::from_secs(2), 4)?;
    match frame::read(&mut c)?.as_deref() {
        Some([OK, line @ ..]) => Ok(String::from_utf8_lossy(line).into_owned()),
        _ => Err(bad("bad answer")),
    }
}

/// Connects and says what kind of caller this is (see `server`). Reads on
/// the connection give up after `timeout`.
pub(crate) fn connect(addr: SocketAddr, timeout: Duration, hello: u8) -> io::Result<TcpStream> {
    let mut c = TcpStream::connect_timeout(&addr, timeout)?;
    c.set_nodelay(true)?;
    c.set_read_timeout(Some(timeout))?;
    frame::write(&mut c, &[hello])?;
    Ok(c)
}

fn unexpected(r: &Reply) -> io::Error {
    bad(&format!("unexpected reply {r:?}"))
}

pub(crate) fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    /// A node that can't decode a request won't on the next try either, and
    /// nor will the others: the client says so at once.
    #[test]
    fn a_refused_request_is_not_retried() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut c = Client::new(vec![listener.local_addr().unwrap()]);
        let node = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            assert_eq!(frame::read(&mut s).unwrap().unwrap(), [1], "the hello");
            let mut requests = 0;
            while let Ok(Some(_)) = frame::read(&mut s) {
                requests += 1;
                frame::write(&mut s, &[MALFORMED]).unwrap();
            }
            requests
        });
        let e = c.get(b"k").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
        drop(c);
        assert_eq!(node.join().unwrap(), 1);
    }

    #[test]
    fn stale_hints_in_a_circle_do_not_hide_the_leader() {
        let nodes: Vec<_> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut c = Client::new(nodes.iter().map(|l| l.local_addr().unwrap()).collect());
        c.timeout = Duration::from_secs(1);
        let mut servers = Vec::new();
        for (i, listener) in nodes.into_iter().enumerate() {
            // Connect up front so even a node that never hears a request can exit.
            c.conns[i] = Some(connect(c.addrs[i], c.attempt_timeout, 1).unwrap());
            let (mut s, _) = listener.accept().unwrap();
            servers.push(thread::spawn(move || {
                assert_eq!(frame::read(&mut s).unwrap().unwrap(), [1]);
                let answer = match i {
                    0 => [&[NOT_LEADER][..], &1u32.to_le_bytes()].concat(),
                    1 => [&[NOT_LEADER][..], &0u32.to_le_bytes()].concat(),
                    _ => [&[OK][..], &Reply::Value(None).encode()].concat(),
                };
                let mut requests = Vec::new();
                while let Some(req) = frame::read(&mut s).unwrap() {
                    requests.push(req);
                    frame::write(&mut s, &answer).unwrap();
                }
                requests
            }));
        }
        let result = c.get(b"k");
        drop(c);
        let requests: Vec<_> = servers.into_iter().map(|s| s.join().unwrap()).collect();
        assert_eq!(result.unwrap(), None);
        assert_eq!(requests[0].len(), 1);
        assert_eq!(requests[1], requests[0]);
        assert_eq!(requests[2], requests[0]);
    }

    /// A node that names the leader saves the client the nodes in between:
    /// the second of these three never hears from it.
    #[test]
    fn the_client_goes_to_the_leader_it_is_told_of() {
        let nodes: Vec<TcpListener> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs = nodes.iter().map(|l| l.local_addr().unwrap()).collect();
        let serve = |l: &TcpListener, answer: Vec<u8>| {
            let (mut s, _) = l.accept().unwrap();
            frame::read(&mut s).unwrap(); // the hello
            frame::read(&mut s).unwrap();
            frame::write(&mut s, &answer).unwrap();
        };
        let client = thread::spawn(move || Client::new(addrs).get(b"k").unwrap());
        serve(&nodes[0], [&[NOT_LEADER][..], &2u32.to_le_bytes()].concat());
        serve(
            &nodes[2],
            [&[OK][..], &Reply::Value(None).encode()].concat(),
        );
        assert_eq!(client.join().unwrap(), None);
        nodes[1].set_nonblocking(true).unwrap();
        assert!(nodes[1].accept().is_err(), "node 1 was asked");
    }
}
