//! Pure Rust JetCar contracts and deterministic control units. Hardware opens are explicit.
#![deny(unsafe_code)]
pub mod config;
pub mod control;
pub mod input;
pub mod io;
pub mod link;
pub mod manual;
pub mod protocol;
pub mod simulation;
