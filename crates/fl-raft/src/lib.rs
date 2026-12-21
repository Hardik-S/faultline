//! Raft (D5). A synchronous state machine: the driver calls into it as time
//! passes and messages arrive, and it reaches the outside world only through
//! `fl_env::Env` (D2, D3).

pub mod latest;
pub mod log;
pub mod node;
pub mod snapshot;
pub mod stable;
