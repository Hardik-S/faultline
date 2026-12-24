//! Real TCP mode (D2, D9): the second driver for the same synchronous Raft
//! and KV state machines the simulator drives. The only crate allowed to
//! touch `std::time` and `std::net` (D3).

pub mod client;
pub mod env;
pub mod frame;
pub mod server;
pub mod tail;
