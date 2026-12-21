use fl_sim::net::{Message, Net, NetFaults};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

fn msg(i: u32) -> Message {
    Message {
        from: 0,
        to: 1,
        payload: i.to_le_bytes().to_vec(),
    }
}

/// Sends messages 0..n from node 0, 1 µs apart, then drains the network.
/// Returns (arrival time, message index) in arrival order.
fn blast(seed: u64, faults: NetFaults, n: u32) -> Vec<(u64, u32)> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut net = Net::new(faults);
    for i in 0..n {
        net.send(&mut rng, u64::from(i) * 1_000, msg(i));
    }
    std::iter::from_fn(|| net.deliver())
        .map(|(at, m)| (at, u32::from_le_bytes(m.payload.try_into().unwrap())))
        .collect()
}

fn lossy() -> NetFaults {
    NetFaults {
        drop: 0.2,
        duplicate: 0.1,
        min_delay: 100_000,
        max_delay: 50_000_000,
    }
}

#[test]
fn same_seed_same_schedule() {
    assert_eq!(blast(7, lossy(), 1000), blast(7, lossy(), 1000));
    assert_ne!(blast(7, lossy(), 1000), blast(8, lossy(), 1000));
}

#[test]
fn healthy_network_delivers_each_message_once_within_bounds() {
    let f = NetFaults::default();
    let got = blast(1, f.clone(), 1000);
    let mut seen: Vec<u32> = got.iter().map(|&(_, i)| i).collect();
    seen.sort();
    assert_eq!(seen, (0..1000).collect::<Vec<_>>());
    for (at, i) in got {
        let sent = u64::from(i) * 1_000;
        assert!((sent + f.min_delay..=sent + f.max_delay).contains(&at));
    }
}

#[test]
fn faults_happen_at_their_rates() {
    let n = 10_000;
    let got = blast(3, lossy(), n);
    let mut copies: BTreeMap<u32, u32> = BTreeMap::new();
    for &(_, i) in &got {
        *copies.entry(i).or_default() += 1;
    }
    let lost = n as usize - copies.len();
    let doubled = copies.values().filter(|&&c| c == 2).count();
    assert!(copies.values().all(|&c| c <= 2));
    // Expected: 2,000 lost, 800 doubled (10% of the 8,000 that survive).
    assert!((1_800..2_200).contains(&lost), "lost {lost}");
    assert!((650..950).contains(&doubled), "doubled {doubled}");
}

#[test]
fn delays_reorder_messages_and_have_a_heavy_capped_tail() {
    let f = lossy();
    let got = blast(4, f.clone(), 10_000);
    let reordered = got.windows(2).filter(|w| w[1].1 < w[0].1).count();
    assert!(
        reordered > 0,
        "independent delays must reorder some messages"
    );
    let delays: Vec<u64> = got
        .iter()
        .map(|&(at, i)| at - u64::from(i) * 1_000)
        .collect();
    assert!(delays.iter().all(|&d| d <= f.max_delay));
    // P(delay > 64 * min) is about 1/64: rare, but present in 10,000 sends.
    let slow = delays.iter().filter(|&&d| d > 64 * f.min_delay).count();
    assert!((40..400).contains(&slow), "slow {slow}");
}

/// Each node echoes every message it receives, so sends happen while other
/// messages are in flight. The clock must never run backwards.
#[test]
fn clock_is_monotonic_while_nodes_send_in_reply() {
    let mut rng = ChaCha8Rng::seed_from_u64(5);
    let mut net = Net::new(lossy());
    for i in 0..50 {
        net.send(&mut rng, 0, msg(i));
    }
    let mut last = 0;
    let mut delivered = 0;
    while let Some((at, m)) = net.deliver() {
        assert!(at >= last);
        last = at;
        delivered += 1;
        if delivered < 5_000 {
            let reply = Message {
                from: m.to,
                to: m.from,
                payload: m.payload,
            };
            net.send(&mut rng, at, reply);
        }
    }
    assert!(delivered > 100);
    assert_eq!(net.in_flight(), 0);
}

/// A cut is one-way, spares what was already in flight, and heals.
#[test]
fn cuts_are_one_way_and_heal() {
    let mut rng = ChaCha8Rng::seed_from_u64(1);
    let mut net = Net::new(NetFaults::default());
    let m = |from, to, i: u32| Message {
        from,
        to,
        payload: i.to_le_bytes().to_vec(),
    };
    net.send(&mut rng, 0, m(0, 1, 0)); // in flight before the cut
    net.cut(0, 1);
    net.send(&mut rng, 0, m(0, 1, 1)); // dropped
    net.send(&mut rng, 0, m(1, 0, 2)); // other direction: delivered
    net.send(&mut rng, 0, m(0, 2, 3)); // other link: delivered
    net.heal();
    net.send(&mut rng, 0, m(0, 1, 4)); // healed: delivered
    let mut got: Vec<u32> = std::iter::from_fn(|| net.deliver())
        .map(|(_, m)| u32::from_le_bytes(m.payload.try_into().unwrap()))
        .collect();
    got.sort();
    assert_eq!(got, [0, 2, 3, 4]);
}

/// A held message arrives again at the time given, in the order held,
/// after messages already due then, and never before the network's clock.
#[test]
fn held_messages_arrive_in_order_at_resume() {
    let mut rng = ChaCha8Rng::seed_from_u64(1);
    let mut net = Net::new(NetFaults::default());
    net.send(&mut rng, 0, msg(0));
    let (t, first) = net.deliver().unwrap();
    net.hold(5_000_000, first);
    net.hold(5_000_000, msg(1));
    net.hold(0, msg(2)); // in the past: due at once
    net.send(&mut rng, t, msg(3));
    let order: Vec<(u64, u32)> = std::iter::from_fn(|| net.deliver())
        .map(|(at, m)| (at, u32::from_le_bytes(m.payload.try_into().unwrap())))
        .collect();
    assert_eq!(order[0], (t, 2));
    assert_eq!(order[1].1, 3);
    assert_eq!(&order[2..], &[(5_000_000, 0), (5_000_000, 1)]);
}

/// The delay a client's answer gets is drawn like a message's: within the
/// profile's bounds, and as often short as the tail is long.
#[test]
fn delays_alone_stay_within_bounds() {
    let mut rng = ChaCha8Rng::seed_from_u64(4);
    let net = Net::new(lossy());
    let (min, max) = (net.faults.min_delay, net.faults.max_delay);
    let d: Vec<u64> = (0..10_000).map(|_| net.delay(&mut rng)).collect();
    assert!(d.iter().all(|&d| (min..=max).contains(&d)));
    let short = d.iter().filter(|&&d| d <= 2 * min).count();
    assert!(
        (4_000..6_000).contains(&short),
        "{short} within 2x the minimum"
    );
}
