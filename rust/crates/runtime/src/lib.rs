#![forbid(unsafe_code)]
//! Reusable typed messaging and soft-deadline component execution.
//!
//! Components return staged publications. The scheduler validates completion
//! deadlines, input age and generation before making those outputs visible.
//! Rust timeouts do not preempt component code; isolated execution groups keep
//! an uncooperative inference callback from occupying a control worker.

mod bus;
mod clock;
mod graph;
mod scheduler;

pub use bus::*;
pub use clock::*;
pub use graph::*;
pub use scheduler::*;
