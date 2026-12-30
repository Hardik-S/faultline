//! The key-value state machine (D1, D6): what a committed Raft entry means.
//!
//! A client first opens a session, itself a log entry, whose index becomes
//! the session's id: unique, and never used again (Ongaro's thesis, §6.3).
//! Every command then carries `(client, seq)`, the session and a number. A
//! client has one request in flight and numbers them 1, 2, 3, and so on,
//! retrying the same `seq` until it gets an answer. The session table keeps
//! each client's last `seq` and reply, so a retry that finds its first
//! attempt already applied gets that reply back instead of being applied
//! twice (D6).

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
    /// The client's session.
    pub client: u64,
    pub seq: u64,
    pub op: Op,
}

/// What a client asks for, and what a log entry holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Opens a session. The client picks `nonce` at random, only to
    /// recognise the answer. A retry opens another session, which goes
    /// unused until it expires: when `idle` log entries (at most `MAX_IDLE`)
    /// have passed since its last command.
    Open {
        nonce: u64,
        idle: u64,
    },
    Command(Command),
    /// Reads all of `keys` as of one moment. It needs no session: doing it
    /// twice does no harm. `nonce` is as in `Open`.
    GetMany {
        nonce: u64,
        keys: Vec<Vec<u8>>,
    },
}

/// What came of a request once applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The session is open, under this id.
    Opened(u64),
    /// The command was applied, now or by an earlier attempt.
    Reply(Reply),
    /// A late duplicate of a command its client has moved on from: not
    /// applied, and nobody waits for it.
    Stale,
    /// The command's session doesn't exist, so it was not applied. An
    /// earlier attempt may have been, back when the session did.
    Expired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// The value a `get` read.
    Value(Option<Vec<u8>>),
    /// What a `GetMany` read, in the order of its keys.
    Values(Vec<Option<Vec<u8>>>),
    /// A `put` or `delete` was applied.
    Done,
    /// Whether a `cas` matched and wrote.
    Cas(bool),
}

/// The longest a session can go unused, in log entries, and so the most
/// sessions there can be. A retry must arrive within it: at 4,000 writes a
/// second this is 25 s, and fl-server's client gives up after 10.
pub const MAX_IDLE: u64 = 100_000;

/// One client's last command: its `seq` (0 before the first one) and reply.
#[derive(Debug, Default, PartialEq, Eq)]
struct Session {
    seq: u64,
    reply: Option<Reply>,
    /// The log index of its last command, or of its opening.
    used: u64,
    idle: u64,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Kv {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    sessions: BTreeMap<u64, Session>,
}

impl Kv {
    /// Applies the request at log index `index`.
    pub fn apply(&mut self, index: u64, request: &Request) -> Outcome {
        match request {
            Request::Open { idle, .. } => {
                // Only opens add sessions, so dropping idle ones here bounds
                // the table. The log decides which, not a clock, so every
                // replica drops the same ones at the same entry.
                // ponytail: scans every session per open; keep them ordered
                // by expiry if opens get frequent.
                self.sessions.retain(|_, s| index - s.used <= s.idle);
                let session = Session {
                    used: index,
                    idle: (*idle).min(MAX_IDLE),
                    ..Session::default()
                };
                self.sessions.insert(index, session);
                Outcome::Opened(index)
            }
            Request::Command(cmd) => self.command(index, cmd),
            Request::GetMany { keys, .. } => Outcome::Reply(self.get_many(keys)),
        }
    }

    /// Applies `cmd` once. A retry of the client's latest `seq` returns the
    /// saved reply. A command from an unknown session is refused: it could be
    /// a retry of one applied before the session was dropped.
    fn command(&mut self, index: u64, cmd: &Command) -> Outcome {
        let Some(session) = self.sessions.get_mut(&cmd.client) else {
            return Outcome::Expired;
        };
        session.used = index;
        if cmd.seq < session.seq {
            return Outcome::Stale;
        }
        if let (true, Some(reply)) = (cmd.seq == session.seq, &session.reply) {
            return Outcome::Reply(reply.clone());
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
        session.seq = cmd.seq;
        session.reply = Some(reply.clone());
        Outcome::Reply(reply)
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.data.get(key).map(Vec::as_slice)
    }

    pub fn get_many(&self, keys: &[Vec<u8>]) -> Reply {
        Reply::Values(keys.iter().map(|k| self.data.get(k).cloned()).collect())
    }

    /// The whole state, for a Raft snapshot (D5): the data *and* the session
    /// table. A node that loaded a snapshot without the sessions would refuse
    /// commands every other replica applies, and its data would diverge.
    ///
    /// Format: `version: u8 = 2 | count: u32 LE | (key, value)*` then
    /// `count: u32 LE | (client, seq, used, idle: u64 LE, reply)*`, with byte
    /// strings as in commands and a reply as `Reply` encodes it, or `3` for
    /// none yet.
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        out.extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        for (k, v) in &self.data {
            put_bytes(&mut out, k);
            put_bytes(&mut out, v);
        }
        out.extend_from_slice(&(self.sessions.len() as u32).to_le_bytes());
        for (client, s) in &self.sessions {
            for n in [*client, s.seq, s.used, s.idle] {
                out.extend_from_slice(&n.to_le_bytes());
            }
            match &s.reply {
                Some(reply) => reply.put(&mut out),
                None => out.push(NO_REPLY),
            }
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
            let (client, seq, used, idle) = (r.u64()?, r.u64()?, r.u64()?, r.u64()?);
            let reply = if r.0.first() == Some(&NO_REPLY) {
                r.take(1)?;
                None
            } else {
                Some(Reply::read(&mut r)?)
            };
            let session = Session {
                seq,
                reply,
                used,
                idle,
            };
            kv.sessions.insert(client, session);
        }
        r.0.is_empty().then_some(kv)
    }
}

/// Where a session in a snapshot has no reply yet. Not a reply's tag.
const NO_REPLY: u8 = 3;

// A reply as `0` + optional value, `1`, `2` + `0 | 1`, or `4 | count: u32 LE`
// + that many optional values: the same bytes inside a snapshot's session table and, on their own, on the wire to a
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
            Reply::Values(values) => {
                out.push(4); // 3 is NO_REPLY
                out.extend_from_slice(&(values.len() as u32).to_le_bytes());
                for v in values {
                    put_opt(out, v);
                }
            }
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
            4 => {
                let mut values = Vec::new();
                for _ in 0..r.u32()? {
                    values.push(r.opt()?);
                }
                Reply::Values(values)
            }
            _ => return None,
        })
    }
}

/// One request applied, at its log index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Applied {
    pub index: u64,
    pub request: Request,
    pub outcome: Outcome,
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
            let request = Request::decode(&entry.data).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("committed entry {index} is not a request"),
                )
            })?;
            let outcome = self.kv.apply(index, &request);
            out.push(Applied {
                index,
                request,
                outcome,
            });
        }
        Ok(out)
    }
}

/// What changed in a stretch of the committed log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Changes {
    /// Every key written by the entries up to `upto`, in log order. A key
    /// may be listed though its value stayed the same (a retry, or a cas
    /// that didn't match): the log alone doesn't say.
    Keys { upto: u64, keys: Vec<Vec<u8>> },
    /// Some of those entries are compacted away, so any key may have
    /// changed by `upto`.
    Compacted { upto: u64 },
}

// On the wire (fl-server): `0 | upto: u64 LE | key*`, each key as in a
// command, or `1 | upto: u64 LE`.
impl Changes {
    pub fn encode(&self) -> Vec<u8> {
        let (tag, upto, keys) = match self {
            Changes::Keys { upto, keys } => (0, upto, keys.as_slice()),
            Changes::Compacted { upto } => (1, upto, &[][..]),
        };
        let mut out = vec![tag];
        out.extend_from_slice(&upto.to_le_bytes());
        for key in keys {
            put_bytes(&mut out, key);
        }
        out
    }

    /// `None` for anything that isn't exactly one well-formed answer.
    pub fn decode(buf: &[u8]) -> Option<Changes> {
        let mut r = Reader(buf);
        let (tag, upto) = (r.take(1)?[0], r.u64()?);
        let mut keys = Vec::new();
        while !r.0.is_empty() {
            keys.push(r.bytes()?);
        }
        match tag {
            0 => Some(Changes::Keys { upto, keys }),
            1 if keys.is_empty() => Some(Changes::Compacted { upto }),
            _ => None,
        }
    }
}

/// What `node` has committed after index `after`: as many whole entries as
/// it takes for the framed keys to reach `max_bytes`. A node that hasn't committed
/// that far yet reports nothing.
pub fn changes(node: &Node, after: u64, max_bytes: usize) -> Changes {
    let commit = node.commit_index();
    if after < node.log().base() {
        return Changes::Compacted { upto: commit };
    }
    let (mut upto, mut keys, mut bytes) = (after, Vec::new(), 0);
    if after >= commit {
        return Changes::Keys { upto, keys };
    }
    let new = (commit - after) as usize;
    for entry in node.log().entries_from(after + 1, new) {
        if bytes >= max_bytes {
            break;
        }
        upto += 1;
        if let Some(Request::Command(cmd)) = Request::decode(&entry.data)
            && !matches!(cmd.op, Op::Get(_))
        {
            bytes += 4 + cmd.op.key().len(); // as `put_bytes` frames it
            keys.push(cmd.op.key().to_vec());
        }
    }
    Changes::Keys { upto, keys }
}

// Wire format, in a Raft entry's data: `version: u8 = 2 | tag: u8`, then
// for `Open` (tag 4) `nonce: u64 LE | idle: u64 LE`, for `GetMany` (tag 5)
// `nonce: u64 LE | key*`, and for a command `client: u64 LE | seq: u64 LE`
// and the op's byte strings, each `len: u32 LE | bytes`, and an optional one
// as `0`, or `1` and the string. Version 1 had no sessions
// to open: its logs and snapshots are refused, not misread.
const VERSION: u8 = 2;

impl Request {
    /// Names the request while it is in flight: a command's `(client, seq)`,
    /// or the nonce of one of the others with seq 0, which no command has.
    pub fn id(&self) -> (u64, u64) {
        match self {
            Request::Open { nonce, .. } | Request::GetMany { nonce, .. } => (*nonce, 0),
            Request::Command(cmd) => (cmd.client, cmd.seq),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let Command { client, seq, op } = match self {
            Request::Open { nonce, idle } => {
                let mut out = vec![VERSION, 4];
                out.extend_from_slice(&nonce.to_le_bytes());
                out.extend_from_slice(&idle.to_le_bytes());
                return out;
            }
            Request::GetMany { nonce, keys } => {
                let mut out = vec![VERSION, 5];
                out.extend_from_slice(&nonce.to_le_bytes());
                for key in keys {
                    put_bytes(&mut out, key);
                }
                return out;
            }
            Request::Command(cmd) => cmd,
        };
        let tag = match op {
            Op::Get(_) => 0,
            Op::Put(..) => 1,
            Op::Delete(_) => 2,
            Op::Cas { .. } => 3,
        };
        let mut out = vec![VERSION, tag];
        out.extend_from_slice(&client.to_le_bytes());
        out.extend_from_slice(&seq.to_le_bytes());
        put_bytes(&mut out, op.key());
        match op {
            Op::Get(_) | Op::Delete(_) => {}
            Op::Put(_, v) => put_bytes(&mut out, v),
            Op::Cas { expect, new, .. } => {
                put_opt(&mut out, expect);
                put_opt(&mut out, new);
            }
        }
        out
    }

    /// `None` for anything that isn't exactly one well-formed request.
    pub fn decode(buf: &[u8]) -> Option<Request> {
        let mut r = Reader(buf);
        if r.take(1)? != [VERSION] {
            return None;
        }
        let tag = r.take(1)?[0];
        let request = if tag == 4 {
            Request::Open {
                nonce: r.u64()?,
                idle: r.u64()?,
            }
        } else if tag == 5 {
            let (nonce, mut keys) = (r.u64()?, Vec::new());
            while !r.0.is_empty() {
                keys.push(r.bytes()?);
            }
            Request::GetMany { nonce, keys }
        } else {
            let (client, seq, key) = (r.u64()?, r.u64()?, r.bytes()?);
            if seq == 0 {
                return None; // they start at 1
            }
            let op = match tag {
                0 => Op::Get(key),
                1 => Op::Put(key, r.bytes()?),
                2 => Op::Delete(key),
                3 => Op::Cas {
                    key,
                    expect: r.opt()?,
                    new: r.opt()?,
                },
                _ => return None,
            };
            Request::Command(Command { client, seq, op })
        };
        r.0.is_empty().then_some(request)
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

    fn cmd(client: u64, seq: u64, op: Op) -> Request {
        Request::Command(Command { client, seq, op })
    }

    /// Applies `request`, at an index only `Open` cares about.
    fn apply(kv: &mut Kv, request: Request) -> Outcome {
        kv.apply(0, &request)
    }

    fn open(idle: u64) -> Request {
        Request::Open { nonce: 7, idle }
    }

    /// An empty store with sessions 1 to 5 open.
    fn sessions() -> Kv {
        let mut kv = Kv::default();
        for index in 1..=5 {
            kv.apply(index, &open(100));
        }
        kv
    }

    const DONE: Outcome = Outcome::Reply(Reply::Done);

    fn put(k: &str, v: &str) -> Op {
        Op::Put(k.into(), v.into())
    }

    /// Client 1's put times out, client 2 overwrites, and client 1 retries.
    /// The retry must not bring back client 1's value.
    #[test]
    fn retried_put_is_applied_once() {
        let mut kv = sessions();
        assert_eq!(apply(&mut kv, cmd(1, 1, put("x", "a"))), DONE);
        assert_eq!(apply(&mut kv, cmd(2, 1, put("x", "b"))), DONE);
        assert_eq!(apply(&mut kv, cmd(1, 1, put("x", "a"))), DONE);
        assert_eq!(kv.get(b"x"), Some(&b"b"[..]));
    }

    /// Session 1 may idle for 10 entries. At exactly 10 it stays. After one
    /// more it goes, and the retry of its last put, which would bring back
    /// an overwritten value, is refused. Session 2, used meanwhile, stays,
    /// and a restored snapshot drops the same sessions.
    #[test]
    fn an_idle_session_expires_and_its_retry_is_refused() {
        let mut kv = Kv::default();
        kv.apply(1, &open(10));
        kv.apply(2, &open(10));
        kv.apply(3, &cmd(1, 1, put("x", "a")));
        kv.apply(4, &cmd(2, 1, put("x", "b")));
        kv.apply(13, &open(10));
        assert_eq!(kv.sessions.len(), 3, "10 entries idle is not too long");
        let mut restored = Kv::restore(&kv.snapshot()).unwrap();
        for kv in [&mut kv, &mut restored] {
            kv.apply(14, &cmd(2, 2, Op::Get("x".into())));
            kv.apply(15, &open(u64::MAX));
            assert!(kv.sessions.keys().eq(&[2, 13, 15]));
            assert_eq!(kv.sessions[&15].idle, MAX_IDLE);
            let retry = cmd(1, 1, put("x", "a"));
            assert_eq!(kv.apply(16, &retry), Outcome::Expired);
            assert_eq!(kv.get(b"x"), Some(&b"b"[..]));
        }
        assert_eq!(kv, restored);
    }

    /// Values come back in the order of the keys, with absent and repeated
    /// keys in their places, and reading changes nothing.
    #[test]
    fn many_keys_are_read_in_order() {
        let mut kv = sessions();
        apply(&mut kv, cmd(1, 1, put("x", "a")));
        apply(&mut kv, cmd(1, 2, put("y", "")));
        let before = kv.snapshot();
        let many = Request::GetMany {
            nonce: 7,
            keys: ["y", "none", "x", "y"].map(Into::into).to_vec(),
        };
        let values = vec![Some(vec![]), None, Some("a".into()), Some(vec![])];
        assert_eq!(apply(&mut kv, many), Outcome::Reply(Reply::Values(values)));
        assert_eq!(kv.snapshot(), before);
    }

    /// A command under a session nobody opened is refused and changes
    /// nothing: it might be a retry the table no longer knows.
    #[test]
    fn an_unknown_session_is_refused() {
        let mut kv = sessions();
        assert_eq!(apply(&mut kv, cmd(6, 1, put("x", "a"))), Outcome::Expired);
        assert_eq!(kv, sessions());
    }

    /// Every open, a retried one included, gets a session of its own: the
    /// id is its place in the log.
    #[test]
    fn a_session_is_named_by_its_log_index() {
        let mut kv = Kv::default();
        let open = open(100);
        assert_eq!(kv.apply(3, &open), Outcome::Opened(3));
        assert_eq!(kv.apply(5, &open), Outcome::Opened(5));
        assert_eq!(kv.apply(6, &cmd(5, 1, put("x", "a"))), DONE);
        assert_eq!(kv.apply(7, &cmd(3, 1, put("x", "b"))), DONE);
        assert_eq!(kv.get(b"x"), Some(&b"b"[..]));
        // One of the snapshot's sessions has no reply yet.
        kv.apply(8, &open);
        assert_eq!(Kv::restore(&kv.snapshot()), Some(kv));
    }

    /// A cas that matched and wrote must say so again on retry, even though
    /// re-running it now would fail.
    #[test]
    fn retried_cas_returns_its_first_answer() {
        let mut kv = sessions();
        let create = Op::Cas {
            key: "x".into(),
            expect: None,
            new: Some("a".into()),
        };
        assert_eq!(
            apply(&mut kv, cmd(1, 1, create.clone())),
            Outcome::Reply(Reply::Cas(true))
        );
        assert_eq!(
            apply(&mut kv, cmd(1, 1, create.clone())),
            Outcome::Reply(Reply::Cas(true))
        );
        assert_eq!(
            apply(&mut kv, cmd(2, 1, create)),
            Outcome::Reply(Reply::Cas(false))
        );
        let delete = Op::Cas {
            key: "x".into(),
            expect: Some("a".into()),
            new: None,
        };
        assert_eq!(
            apply(&mut kv, cmd(2, 2, delete)),
            Outcome::Reply(Reply::Cas(true))
        );
        assert_eq!(kv.get(b"x"), None);
    }

    /// Seq 1 arrives again after seq 2 was applied: nobody waits for it, and
    /// it must change nothing.
    #[test]
    fn late_duplicate_changes_nothing() {
        let mut kv = sessions();
        apply(&mut kv, cmd(1, 1, put("x", "a")));
        apply(&mut kv, cmd(1, 2, Op::Delete("x".into())));
        assert_eq!(apply(&mut kv, cmd(1, 1, put("x", "a"))), Outcome::Stale);
        assert_eq!(kv.get(b"x"), None);
        assert_eq!(
            apply(&mut kv, cmd(1, 3, Op::Get("x".into()))),
            Outcome::Reply(Reply::Value(None))
        );
    }

    /// A restored state answers like the original, retries included: a
    /// put retried after the snapshot gets its saved reply and changes
    /// nothing, where a state restored without sessions would refuse it.
    #[test]
    fn snapshot_keeps_data_and_sessions() {
        let mut kv = sessions();
        apply(&mut kv, cmd(1, 1, put("x", "a")));
        apply(&mut kv, cmd(2, 1, put("x", "b")));
        apply(&mut kv, cmd(3, 4, Op::Get("x".into())));
        apply(
            &mut kv,
            cmd(
                4,
                1,
                Op::Cas {
                    key: "y".into(),
                    expect: None,
                    new: Some(vec![0, 255]),
                },
            ),
        );
        apply(&mut kv, cmd(5, 2, Op::Delete("z".into())));
        let snap = kv.snapshot();
        let mut restored = Kv::restore(&snap).unwrap();
        assert_eq!(restored, kv);
        assert_eq!(apply(&mut restored, cmd(1, 1, put("x", "a"))), DONE);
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
            Reply::Values(vec![Some("v".into()), None, Some(vec![])]),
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
            assert_eq!(Request::decode(&bytes), Some(c.clone()));
            assert_eq!(Request::decode(&bytes[..bytes.len() - 1]), None);
            let mut longer = bytes.clone();
            longer.push(0);
            assert_eq!(Request::decode(&longer), None);
        }
        assert_eq!(Request::decode(&[]), None, "a no-op is not a command");
        let open = open(1 << 40);
        let mut bytes = open.encode();
        assert_eq!(Request::decode(&bytes), Some(open));
        assert_eq!(Request::decode(&bytes[..bytes.len() - 1]), None);
        let many = Request::GetMany {
            nonce: 1 << 40,
            keys: vec!["k".into(), vec![], "k".into()],
        };
        let cut = many.encode().len() - 1;
        assert_eq!(Request::decode(&many.encode()[..cut]), None);
        assert_eq!(Request::decode(&many.encode()), Some(many));
        bytes[0] = 1;
        assert_eq!(Request::decode(&bytes), None, "version 1");
        let unnumbered = cmd(1, 0, put("k", "v")).encode();
        assert_eq!(Request::decode(&unnumbered), None, "seqs start at 1");
    }

    /// A cut-short list of changes must not pass for a shorter one.
    #[test]
    fn changes_round_trip_and_reject_truncation() {
        let keys = Changes::Keys {
            upto: 9,
            keys: vec![b"a".to_vec(), vec![], b"bcd".to_vec()],
        };
        for changes in [keys, Changes::Compacted { upto: 9 }] {
            let bytes = changes.encode();
            assert_eq!(Changes::decode(&bytes), Some(changes));
        }
        let one = Changes::Keys {
            upto: 9,
            keys: vec![b"abc".to_vec()],
        }
        .encode();
        for cut in (0..one.len()).filter(|&cut| cut != 9) {
            assert_eq!(Changes::decode(&one[..cut]), None, "cut at {cut}");
        }
    }
}
