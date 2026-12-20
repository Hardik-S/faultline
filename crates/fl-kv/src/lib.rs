//! The key-value state machine (D1, D6): what a committed Raft entry means.
//!
//! Every command carries `(client, seq)`. A client has one request in flight
//! and numbers them 1, 2, 3, and so on, retrying the same `seq` until it gets
//! an answer. The session table keeps each client's last `seq` and reply, so
//! a retry that finds its first attempt already applied gets that reply back
//! instead of being applied twice (D6).

use fl_raft::node::Node;
use std::collections::BTreeMap;
use std::io;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Get(Vec<u8>),
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    /// Sets `key` to `new` if it currently holds `expect`. `None` means
    /// absent, on either side: `expect: None` creates, `new: None` deletes.
    Cas {
        key: Vec<u8>,
        expect: Option<Vec<u8>>,
        new: Option<Vec<u8>>,
    },
}

impl Op {
    pub fn key(&self) -> &[u8] {
        match self {
            Op::Get(k) | Op::Put(k, _) | Op::Delete(k) | Op::Cas { key: k, .. } => k,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Command {
    pub client: u64,
    pub seq: u64,
    pub op: Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// The value a `get` read.
    Value(Option<Vec<u8>>),
    /// A `put` or `delete` was applied.
    Done,
    /// Whether a `cas` matched and wrote.
    Cas(bool),
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Kv {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    // ponytail: one entry per client, kept forever. Fine for a bounded set of
    // clients; expire idle sessions (by log index, so every replica agrees)
    // once clients come and go.
    sessions: BTreeMap<u64, (u64, Reply)>,
}

impl Kv {
    /// Applies `cmd` once. A retry of the client's latest `seq` returns the
    /// saved reply; an older `seq` is a late duplicate nobody waits for, and
    /// gets `None`.
    pub fn apply(&mut self, cmd: &Command) -> Option<Reply> {
        if let Some((last, reply)) = self.sessions.get(&cmd.client) {
            if cmd.seq == *last {
                return Some(reply.clone());
            }
            if cmd.seq < *last {
                return None;
            }
        }
        let reply = match &cmd.op {
            Op::Get(k) => Reply::Value(self.data.get(k).cloned()),
            Op::Put(k, v) => {
                self.data.insert(k.clone(), v.clone());
                Reply::Done
            }
            Op::Delete(k) => {
                self.data.remove(k);
                Reply::Done
            }
            Op::Cas { key, expect, new } => {
                let matched = self.data.get(key) == expect.as_ref();
                if matched {
                    match new {
                        Some(v) => self.data.insert(key.clone(), v.clone()),
                        None => self.data.remove(key),
                    };
                }
                Reply::Cas(matched)
            }
        };
        self.sessions.insert(cmd.client, (cmd.seq, reply.clone()));
        Some(reply)
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.data.get(key).map(Vec::as_slice)
    }

    /// The whole state, for a Raft snapshot (D5): the data *and* the session
    /// table. A snapshot without the sessions would forget which requests
    /// were applied, and a retry arriving after it would be applied twice.
    ///
    /// Format: `version: u8 = 1 | count: u32 LE | (key, value)*` then
    /// `count: u32 LE | (client: u64 LE, seq: u64 LE, reply)*`, with byte
    /// strings as in commands and a reply as `0` + optional value, `1`, or
    /// `2` + `0 | 1`.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        out.extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        for (k, v) in &self.data {
            put_bytes(&mut out, k);
            put_bytes(&mut out, v);
        }
        out.extend_from_slice(&(self.sessions.len() as u32).to_le_bytes());
        for (client, (seq, reply)) in &self.sessions {
            out.extend_from_slice(&client.to_le_bytes());
            out.extend_from_slice(&seq.to_le_bytes());
            reply.put(&mut out);
        }
        out
    }

    /// The data without the session table: the snapshot D6 forbids. Only
    /// the simulator uses it, to show that the checks catch it.
    #[doc(hidden)]
    pub fn without_sessions(&self) -> Kv {
        Kv {
            data: self.data.clone(),
            sessions: BTreeMap::new(),
        }
    }

    /// `None` for anything that isn't exactly one well-formed snapshot.
    pub fn restore(buf: &[u8]) -> Option<Kv> {
        let mut r = Reader(buf);
        if r.take(1)? != [VERSION] {
            return None;
        }
        let mut kv = Kv::default();
        for _ in 0..r.u32()? {
            let (k, v) = (r.bytes()?, r.bytes()?);
            kv.data.insert(k, v);
        }
        for _ in 0..r.u32()? {
            let client = r.u64()?;
            let seq = r.u64()?;
            let reply = Reply::read(&mut r)?;
            kv.sessions.insert(client, (seq, reply));
        }
        r.0.is_empty().then_some(kv)
    }
}

// A reply as `0` + optional value, `1`, or `2` + `0 | 1`: the same bytes
// inside a snapshot's session table and, on their own, on the wire to a
// client (fl-server).
impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.put(&mut out);
        out
    }

    /// `None` for anything that isn't exactly one well-formed reply.
    pub fn decode(buf: &[u8]) -> Option<Reply> {
        let mut r = Reader(buf);
        let reply = Reply::read(&mut r)?;
        r.0.is_empty().then_some(reply)
    }

    fn put(&self, out: &mut Vec<u8>) {
        match self {
            Reply::Value(v) => {
                out.push(0);
                put_opt(out, v);
            }
            Reply::Done => out.push(1),
            Reply::Cas(matched) => out.extend_from_slice(&[2, u8::from(*matched)]),
        }
    }

    fn read(r: &mut Reader) -> Option<Reply> {
        Some(match r.take(1)?[0] {
            0 => Reply::Value(r.opt()?),
            1 => Reply::Done,
            2 => match r.take(1)?[0] {
                0 => Reply::Cas(false),
                1 => Reply::Cas(true),
                _ => return None,
            },
            _ => return None,
        })
    }
}

/// One command applied, at its log index. `reply` is `None` for a late
/// duplicate (see `Kv::apply`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub index: u64,
    pub cmd: Command,
    pub reply: Option<Reply>,
}

/// A node's state machine: applies its committed entries in log order,
/// each exactly once. A restarted node starts a fresh `Replica`, which
/// loads the node's snapshot and applies the log after it as the node
/// relearns the commit index.
#[derive(Default)]
pub struct Replica {
    pub kv: Kv,
    applied: u64,
}

impl Replica {
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// Applies everything `node` has committed since the last call. If the
    /// node's snapshot is ahead (a restart, or one sent by the leader), the
    /// state is replaced by it first: those entries are gone from the log.
    pub fn apply(&mut self, node: &Node) -> io::Result<Vec<Applied>> {
        let snap = node.snapshot();
        if snap.index > self.applied {
            self.kv = Kv::restore(&snap.data).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("snapshot at {} is not a KV state", snap.index),
                )
            })?;
            self.applied = snap.index;
        }
        let mut out = Vec::new();
        while self.applied < node.commit_index() {
            let index = self.applied + 1;
            let entry = &node.log().entries_from(index, 1)[0];
            self.applied = index;
            if entry.data.is_empty() {
                continue; // a leader's no-op
            }
            // Only a Replica proposes, so a committed entry that doesn't
            // decode was corrupted, and guessing would fork the replicas.
            let cmd = Command::decode(&entry.data).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("committed entry {index} is not a command"),
                )
            })?;
            let reply = self.kv.apply(&cmd);
            out.push(Applied { index, cmd, reply });
        }
        Ok(out)
    }
}

// Wire format, in a Raft entry's data: `version: u8 = 1 | client: u64 LE |
// seq: u64 LE | tag: u8`, then the op's byte strings, each `len: u32 LE |
// bytes`, and an optional one as `0`, or `1` and the string.
const VERSION: u8 = 1;

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        out.extend_from_slice(&self.client.to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        match &self.op {
            Op::Get(k) => {
                out.push(0);
                put_bytes(&mut out, k);
            }
            Op::Put(k, v) => {
                out.push(1);
                put_bytes(&mut out, k);
                put_bytes(&mut out, v);
            }
            Op::Delete(k) => {
                out.push(2);
                put_bytes(&mut out, k);
            }
            Op::Cas { key, expect, new } => {
                out.push(3);
                put_bytes(&mut out, key);
                put_opt(&mut out, expect);
                put_opt(&mut out, new);
            }
        }
        out
    }

    /// `None` for anything that isn't exactly one well-formed command.
    pub fn decode(buf: &[u8]) -> Option<Command> {
        let mut r = Reader(buf);
        if r.take(1)? != [VERSION] {
            return None;
        }
        let client = r.u64()?;
        let seq = r.u64()?;
        let op = match r.take(1)?[0] {
            0 => Op::Get(r.bytes()?),
            1 => Op::Put(r.bytes()?, r.bytes()?),
            2 => Op::Delete(r.bytes()?),
            3 => Op::Cas {
                key: r.bytes()?,
                expect: r.opt()?,
                new: r.opt()?,
            },
            _ => return None,
        };
        r.0.is_empty().then_some(Command { client, seq, op })
    }
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
}

fn put_opt(out: &mut Vec<u8>, b: &Option<Vec<u8>>) {
    match b {
        None => out.push(0),
        Some(b) => {
            out.push(1);
            put_bytes(out, b);
        }
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn bytes(&mut self) -> Option<Vec<u8>> {
        let len = self.u32()?;
        Some(self.take(len as usize)?.to_vec())
    }

    fn opt(&mut self) -> Option<Option<Vec<u8>>> {
        match self.take(1)?[0] {
            0 => Some(None),
            1 => Some(Some(self.bytes()?)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(client: u64, seq: u64, op: Op) -> Command {
        Command { client, seq, op }
    }

    fn put(k: &str, v: &str) -> Op {
        Op::Put(k.into(), v.into())
    }

    /// Client 1's put times out, client 2 overwrites, and client 1 retries.
    /// The retry must not bring back client 1's value.
    #[test]
    fn retried_put_is_applied_once() {
        let mut kv = Kv::default();
        assert_eq!(kv.apply(&cmd(1, 1, put("x", "a"))), Some(Reply::Done));
        assert_eq!(kv.apply(&cmd(2, 1, put("x", "b"))), Some(Reply::Done));
        assert_eq!(kv.apply(&cmd(1, 1, put("x", "a"))), Some(Reply::Done));
        assert_eq!(kv.get(b"x"), Some(&b"b"[..]));
    }

    /// A cas that matched and wrote must say so again on retry, even though
    /// re-running it now would fail.
    #[test]
    fn retried_cas_returns_its_first_answer() {
        let mut kv = Kv::default();
        let create = Op::Cas {
            key: "x".into(),
            expect: None,
            new: Some("a".into()),
        };
        assert_eq!(kv.apply(&cmd(1, 1, create.clone())), Some(Reply::Cas(true)));
        assert_eq!(kv.apply(&cmd(1, 1, create.clone())), Some(Reply::Cas(true)));
        assert_eq!(kv.apply(&cmd(2, 1, create)), Some(Reply::Cas(false)));
        let delete = Op::Cas {
            key: "x".into(),
            expect: Some("a".into()),
            new: None,
        };
        assert_eq!(kv.apply(&cmd(2, 2, delete)), Some(Reply::Cas(true)));
        assert_eq!(kv.get(b"x"), None);
    }

    /// Seq 1 arrives again after seq 2 was applied: nobody waits for it, and
    /// it must change nothing.
    #[test]
    fn late_duplicate_changes_nothing() {
        let mut kv = Kv::default();
        kv.apply(&cmd(1, 1, put("x", "a")));
        kv.apply(&cmd(1, 2, Op::Delete("x".into())));
        assert_eq!(kv.apply(&cmd(1, 1, put("x", "a"))), None);
        assert_eq!(kv.get(b"x"), None);
        assert_eq!(
            kv.apply(&cmd(1, 3, Op::Get("x".into()))),
            Some(Reply::Value(None))
        );
    }

    /// A restored state answers like the original, retries included: a
    /// put retried after the snapshot gets its saved reply and changes
    /// nothing, where a state restored without sessions would apply it.
    #[test]
    fn snapshot_keeps_data_and_sessions() {
        let mut kv = Kv::default();
        kv.apply(&cmd(1, 1, put("x", "a")));
        kv.apply(&cmd(2, 1, put("x", "b")));
        kv.apply(&cmd(3, 4, Op::Get("x".into())));
        kv.apply(&cmd(
            4,
            1,
            Op::Cas {
                key: "y".into(),
                expect: None,
                new: Some(vec![0, 255]),
            },
        ));
        kv.apply(&cmd(5, 2, Op::Delete("z".into())));
        let snap = kv.snapshot();
        let mut restored = Kv::restore(&snap).unwrap();
        assert_eq!(restored, kv);
        assert_eq!(restored.apply(&cmd(1, 1, put("x", "a"))), Some(Reply::Done));
        assert_eq!(restored.get(b"x"), Some(&b"b"[..]), "retry not reapplied");
        assert_eq!(Kv::restore(&Kv::default().snapshot()), Some(Kv::default()));
        assert_eq!(Kv::restore(&snap[..snap.len() - 1]), None);
        let mut longer = snap.clone();
        longer.push(0);
        assert_eq!(Kv::restore(&longer), None);
        assert_eq!(Kv::restore(&[]), None);
    }

    #[test]
    fn replies_round_trip_and_reject_garbage() {
        for reply in [
            Reply::Value(None),
            Reply::Value(Some(vec![])),
            Reply::Value(Some("v".into())),
            Reply::Done,
            Reply::Cas(false),
            Reply::Cas(true),
        ] {
            let bytes = reply.encode();
            assert_eq!(Reply::decode(&bytes), Some(reply.clone()));
            assert_eq!(Reply::decode(&bytes[..bytes.len() - 1]), None);
            let mut longer = bytes.clone();
            longer.push(0);
            assert_eq!(Reply::decode(&longer), None);
        }
        assert_eq!(Reply::decode(&[2, 2]), None, "cas is 0 or 1");
        assert_eq!(Reply::decode(&[3]), None, "unknown tag");
    }

    #[test]
    fn commands_round_trip_and_reject_garbage() {
        let ops = [
            Op::Get("k".into()),
            put("k", ""),
            Op::Delete(vec![0; 300]),
            Op::Cas {
                key: "k".into(),
                expect: None,
                new: Some("v".into()),
            },
            Op::Cas {
                key: "".into(),
                expect: Some("v".into()),
                new: None,
            },
        ];
        for op in ops {
            let c = cmd(u64::MAX, 7, op);
            let bytes = c.encode();
            assert_eq!(Command::decode(&bytes), Some(c.clone()));
            assert_eq!(Command::decode(&bytes[..bytes.len() - 1]), None);
            let mut longer = bytes.clone();
            longer.push(0);
            assert_eq!(Command::decode(&longer), None);
        }
        assert_eq!(Command::decode(&[]), None, "a no-op is not a command");
        assert_eq!(Command::decode(&[2; 18]), None, "unknown version");
    }
}
