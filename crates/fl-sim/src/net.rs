//! Simulated network (D7). Every message in flight sits on one event queue, ordered
//! by delivery time. Drops, delays and duplicates are drawn from the simulator's
//! seeded rng, so a seed fixes which messages arrive, when, and how many times.
//! Reordering needs no fault of its own: two messages on independent delays can
//! arrive in either order.

use fl_env::{Nanos, NodeId};
use rand::Rng;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Message {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct NetFaults {
    /// Probability that a message is lost.
    pub drop: f64,
    /// Probability that a message that isn't lost arrives twice, each copy on its own delay.
    pub duplicate: f64,
    /// Delays are heavy-tailed: at least `min_delay`, above `min_delay * 2^k` with
    /// probability about 2^-k, and never above `max_delay`.
    pub min_delay: Nanos,
    pub max_delay: Nanos,
}

impl Default for NetFaults {
    /// A healthy network: nothing lost or duplicated, 100 µs to 200 µs per hop.
    fn default() -> NetFaults {
        NetFaults {
            drop: 0.0,
            duplicate: 0.0,
            min_delay: 100_000,
            max_delay: 200_000,
        }
    }
}

/// The message scheduler: an event queue of messages in flight.
pub struct Net {
    /// Keyed by (delivery time, send order). Ties go to whichever was sent first,
    /// so the order never depends on a hash or a memory address.
    queue: BTreeMap<(Nanos, u64), Message>,
    sent: u64,
    /// Delivery time of the last message handed out. Nothing is ever delivered before it.
    now: Nanos,
    pub faults: NetFaults,
}

impl Net {
    pub fn new(faults: NetFaults) -> Net {
        assert!(0 < faults.min_delay && faults.min_delay <= faults.max_delay);
        Net {
            queue: BTreeMap::new(),
            sent: 0,
            now: 0,
            faults,
        }
    }

    /// Puts `msg` in flight at time `now`, after applying the fault profile.
    pub fn send(&mut self, rng: &mut impl Rng, now: Nanos, msg: Message) {
        assert!(now >= self.now, "message sent from the past");
        if rng.random_bool(self.faults.drop) {
            return;
        }
        let copies = if rng.random_bool(self.faults.duplicate) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let at = now + self.delay(rng);
            self.queue.insert((at, self.sent), msg.clone());
            self.sent += 1;
        }
    }

    /// Removes the next message to arrive and returns it with its arrival time,
    /// which is never earlier than the previous one's.
    pub fn deliver(&mut self) -> Option<(Nanos, Message)> {
        let ((at, _), msg) = self.queue.pop_first()?;
        self.now = at;
        Some((at, msg))
    }

    /// When the next message arrives, if any is in flight.
    pub fn next_at(&self) -> Option<Nanos> {
        self.queue.first_key_value().map(|(&(at, _), _)| at)
    }

    pub fn in_flight(&self) -> usize {
        self.queue.len()
    }

    /// Doubles `min_delay` on each heads (capped at `max_delay`), then picks uniformly
    /// within that band. Integer only, so a seed gives the same delays on every platform.
    fn delay(&self, rng: &mut impl Rng) -> Nanos {
        let (min, max) = (self.faults.min_delay, self.faults.max_delay);
        let mut lo = min;
        while lo < max && rng.random_bool(0.5) {
            lo = lo.saturating_mul(2).min(max);
        }
        rng.random_range(lo..=lo.saturating_mul(2).min(max))
    }
}
