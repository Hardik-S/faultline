//! Linearizability checking (D8), with Wing & Gong's search and Lowe's
//! memoisation, the algorithm Porcupine implements.
//!
//! A history is linearizable if its operations can be put in one order that
//! (a) keeps every operation that completed before another started ahead of
//! it, and (b) gives every completed operation the result it actually got
//! when run against a single copy of the data. A pending operation (no answer
//! ever came back) may have taken effect at any point after its invocation,
//! or not at all.
//!
//! Keys are independent objects, and a history is linearizable if and only
//! if each object's sub-history is (Herlihy & Wing's locality, the
//! P-compositionality Porcupine relies on). So `check` splits by key, and the
//! search space is the product of small per-key ones, not one huge one.

use fl_kv::{Op, Reply};
use std::collections::{BTreeMap, HashSet};
use std::fmt;

/// One client operation as the client saw it. Times are simulated
/// nanoseconds; `complete` and `result` are `None` for a pending operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub client: u64,
    pub invoke: u64,
    pub complete: Option<u64>,
    pub op: Op,
    pub result: Option<Reply>,
}

/// A key whose operations no order can explain.
#[derive(Debug, PartialEq, Eq)]
pub struct Violation {
    pub key: Vec<u8>,
    /// That key's operations, in invocation order.
    pub events: Vec<Event>,
}

/// One line per operation, readable without a debugger:
/// `client 1  803.545 ms–803.546 ms  cas 1.1 -> 1.2  = ok`. Values print as
/// text (lossily if they aren't UTF-8); `-` is an absent value.
impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key = String::from_utf8_lossy(&self.key);
        writeln!(f, "key {key:?} is not linearizable:")?;
        for e in &self.events {
            let done = e.complete.map_or("pending".into(), ms);
            let op = match &e.op {
                Op::Get(_) => "get".into(),
                Op::Put(_, v) => format!("put {}", text(Some(v))),
                Op::Delete(_) => "delete".into(),
                Op::Cas { expect, new, .. } => {
                    format!("cas {} -> {}", text(expect.as_ref()), text(new.as_ref()))
                }
            };
            let result = match &e.result {
                None => "?".into(),
                Some(Reply::Value(v)) => text(v.as_ref()),
                Some(Reply::Done) => "ok".into(),
                Some(Reply::Cas(true)) => "ok".into(),
                Some(Reply::Cas(false)) => "mismatch".into(),
                Some(Reply::Values(vs)) => format!("{vs:?}"), // no `Op` gets one
            };
            let span = format!("{}–{done}", ms(e.invoke));
            writeln!(f, "  client {}  {span}  {op:<20} = {result}", e.client)?;
        }
        Ok(())
    }
}

/// Simulated nanoseconds as milliseconds, to the microsecond.
fn ms(t: u64) -> String {
    format!("{}.{:03} ms", t / 1_000_000, t / 1_000 % 1_000)
}

fn text(v: Option<&Vec<u8>>) -> String {
    v.map_or("-".into(), |v| String::from_utf8_lossy(v).into_owned())
}

/// Checks a whole KV history, one key at a time. Returns the first key
/// (in key order) that fails.
pub fn check(history: &[Event]) -> Result<(), Violation> {
    let mut by_key: BTreeMap<&[u8], Vec<Event>> = BTreeMap::new();
    for e in history {
        by_key.entry(e.op.key()).or_default().push(e.clone());
    }
    for (key, mut events) in by_key {
        if !check_key(&events) {
            events.sort_by_key(|e| e.invoke);
            return Err(Violation {
                key: key.to_vec(),
                events,
            });
        }
    }
    Ok(())
}

/// The model for one key: a register that may be absent. Returns the new
/// value and the reply the operation should have seen.
fn step(value: &Option<Vec<u8>>, op: &Op) -> (Option<Vec<u8>>, Reply) {
    match op {
        Op::Get(_) => (value.clone(), Reply::Value(value.clone())),
        Op::Put(_, v) => (Some(v.clone()), Reply::Done),
        Op::Delete(_) => (None, Reply::Done),
        Op::Cas { expect, new, .. } => {
            if value == expect {
                (new.clone(), Reply::Cas(true))
            } else {
                (value.clone(), Reply::Cas(false))
            }
        }
    }
}

/// Whether the operations on one key, all starting from an absent value,
/// are linearizable.
pub fn check_key(events: &[Event]) -> bool {
    let mut search = Search {
        events,
        done: vec![0; events.len().div_ceil(64)],
        seen: HashSet::new(),
    };
    search.run()
}

struct Search<'a> {
    events: &'a [Event],
    /// Bit `i` set: event `i` is already in the order.
    done: Vec<u64>,
    /// (done, value) pairs already explored and found to lead nowhere.
    /// Two paths that linearized the same set and reached the same value
    /// have the same future, so each is searched once (Lowe's addition).
    seen: HashSet<(Vec<u64>, Option<Vec<u8>>)>,
}

impl Search<'_> {
    fn is_done(&self, i: usize) -> bool {
        self.done[i / 64] & (1 << (i % 64)) != 0
    }

    /// Events not yet in the order.
    fn open(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.events.len()).filter(|&i| !self.is_done(i))
    }

    fn flip(&mut self, i: usize) {
        self.done[i / 64] ^= 1 << (i % 64);
    }

    // Keep the path on the heap: a long history on one hot key can exhaust
    // the thread stack even when there is only one possible order.
    fn run(&mut self) -> bool {
        struct Frame {
            value: Option<Vec<u8>>,
            first_complete: u64,
            candidates: std::ops::Range<usize>,
        }

        let mut path: Vec<Frame> = Vec::new();
        let mut value = None;
        loop {
            // Pending events left on their own need never have happened.
            let Some(first_complete) = self.open().filter_map(|i| self.events[i].complete).min()
            else {
                return true;
            };
            if self.seen.insert((self.done.clone(), value.clone())) {
                path.push(Frame {
                    value,
                    first_complete,
                    candidates: 0..self.events.len(),
                });
            } else if let Some(parent) = path.last() {
                self.flip(parent.candidates.start - 1);
            }

            // Resume each parent just after the event it tried. A repeated
            // state has no new children, so backtrack immediately there too.
            loop {
                let Some(parent) = path.last_mut() else {
                    return false;
                };
                let next = parent.candidates.by_ref().find_map(|i| {
                    let event = &self.events[i];
                    if self.is_done(i) || event.invoke > parent.first_complete {
                        return None;
                    }
                    let (next, reply) = step(&parent.value, &event.op);
                    if event.result.as_ref().is_some_and(|r| *r != reply) {
                        return None;
                    }
                    Some((i, next))
                });
                if let Some((i, next)) = next {
                    self.flip(i);
                    value = next;
                    break;
                }
                path.pop();
                if let Some(previous) = path.last() {
                    self.flip(previous.candidates.start - 1);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(invoke: u64, complete: u64, op: Op, result: Reply) -> Event {
        Event {
            client: invoke,
            invoke,
            complete: Some(complete),
            op,
            result: Some(result),
        }
    }

    fn pending(invoke: u64, op: Op) -> Event {
        Event {
            client: invoke,
            invoke,
            complete: None,
            op,
            result: None,
        }
    }

    fn put(v: &str) -> Op {
        Op::Put("k".into(), v.into())
    }

    fn get() -> Op {
        Op::Get("k".into())
    }

    fn val(v: &str) -> Reply {
        Reply::Value(Some(v.into()))
    }

    #[test]
    fn long_single_key_history_fits_on_a_small_stack() {
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let mut history: Vec<_> = (0..2000)
                    .map(|i| ev(2 * i, 2 * i + 1, get(), Reply::Value(None)))
                    .collect();
                assert!(check_key(&history));
                history.last_mut().unwrap().result = Some(val("never written"));
                assert!(!check_key(&history));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn sequential_history_is_linearizable() {
        let h = [
            ev(0, 1, put("a"), Reply::Done),
            ev(2, 3, get(), val("a")),
            ev(4, 5, Op::Delete("k".into()), Reply::Done),
            ev(6, 7, get(), Reply::Value(None)),
        ];
        assert!(check_key(&h));
    }

    /// The put of "b" finished before the read started, so reading "a" is
    /// stale.
    #[test]
    fn stale_read_is_rejected() {
        let h = [
            ev(0, 1, put("a"), Reply::Done),
            ev(2, 3, put("b"), Reply::Done),
            ev(4, 5, get(), val("a")),
        ];
        assert!(!check_key(&h));
    }

    /// Overlapping with the put, the read may see either value.
    #[test]
    fn concurrent_read_may_see_either_value() {
        for seen in ["a", "b"] {
            let h = [
                ev(0, 1, put("a"), Reply::Done),
                ev(2, 6, put("b"), Reply::Done),
                ev(3, 5, get(), val(seen)),
            ];
            assert!(check_key(&h), "read {seen}");
        }
    }

    /// Two cas from the same value can't both win.
    #[test]
    fn double_cas_is_rejected() {
        let cas = |new: &str| Op::Cas {
            key: "k".into(),
            expect: Some("a".into()),
            new: Some(new.into()),
        };
        let h = [
            ev(0, 1, put("a"), Reply::Done),
            ev(2, 5, cas("b"), Reply::Cas(true)),
            ev(3, 6, cas("c"), Reply::Cas(true)),
        ];
        assert!(!check_key(&h));
        let mut fixed = h.clone();
        fixed[2].result = Some(Reply::Cas(false));
        assert!(check_key(&fixed));
    }

    /// A write that timed out may have happened, at any time after it was
    /// sent, or never: reads on both sides of it are fine. Reading it, then
    /// not reading it, is not.
    #[test]
    fn pending_write_may_or_may_not_take_effect() {
        let before = [pending(0, put("x"))];
        assert!(check_key(&[before[0].clone(), ev(5, 6, get(), val("x"))]));
        assert!(check_key(&[
            before[0].clone(),
            ev(5, 6, get(), Reply::Value(None))
        ]));
        let flicker = [
            before[0].clone(),
            ev(5, 6, get(), val("x")),
            ev(7, 8, get(), Reply::Value(None)),
        ];
        assert!(!check_key(&flicker));
        // And it can't take effect before it was sent.
        let early = [ev(0, 1, get(), val("x")), pending(2, put("x"))];
        assert!(!check_key(&early));
    }

    /// A write acknowledged and then lost: the later read doesn't see it.
    #[test]
    fn lost_write_is_rejected() {
        let h = [
            ev(0, 1, put("a"), Reply::Done),
            ev(2, 3, put("b"), Reply::Done),
            ev(4, 5, get(), val("b")),
            ev(6, 7, get(), val("a")),
        ];
        assert!(!check_key(&h));
    }

    fn on(key: &str, mut e: Event) -> Event {
        e.op = match e.op {
            Op::Put(_, v) => Op::Put(key.into(), v),
            Op::Get(_) => Op::Get(key.into()),
            other => other,
        };
        e
    }

    /// Two keys, interleaved in time. Key "a" is fine; key "b" has a stale
    /// read, and only its operations are reported.
    #[test]
    fn check_splits_by_key_and_names_the_bad_one() {
        let h = [
            on("a", ev(0, 1, put("1"), Reply::Done)),
            on("b", ev(0, 1, put("1"), Reply::Done)),
            on("b", ev(2, 3, put("2"), Reply::Done)),
            on("a", ev(4, 5, get(), val("1"))),
            on("b", ev(4, 5, get(), val("1"))),
        ];
        let v = check(&h).unwrap_err();
        assert_eq!(v.key, b"b");
        assert_eq!(v.events, [h[1].clone(), h[2].clone(), h[4].clone()]);
        assert_eq!(
            v.to_string(),
            [
                "key \"b\" is not linearizable:",
                "  client 0  0.000 ms–0.000 ms  put 1                = ok",
                "  client 2  0.000 ms–0.000 ms  put 2                = ok",
                "  client 4  0.000 ms–0.000 ms  get                  = 1",
                "",
            ]
            .join("\n")
        );
        assert_eq!(check(&h[..4]), Ok(()));
    }

    /// Reads on one key never see writes to another.
    #[test]
    fn keys_do_not_leak_into_each_other() {
        let h = [
            on("a", ev(0, 1, put("1"), Reply::Done)),
            on("b", ev(2, 3, get(), val("1"))),
        ];
        assert_eq!(check(&h).unwrap_err().key, b"b");
    }

    /// 14 concurrent writers, then two reads that no order can explain.
    /// Without the cache the search tries all 14! orders of the writes
    /// before giving up; with it, each of the 2^14 subsets is tried once per
    /// value.
    #[test]
    fn wide_concurrency_is_tractable() {
        let mut h: Vec<Event> = (0..14)
            .map(|i| ev(i, 1_000, put(&i.to_string()), Reply::Done))
            .collect();
        h.push(ev(2_000, 2_001, get(), val("7")));
        assert!(check_key(&h));
        h.push(ev(2_002, 2_003, get(), val("8")));
        assert!(!check_key(&h));
    }
}
