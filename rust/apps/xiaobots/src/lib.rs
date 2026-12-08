//! Deployment composition for the XiaoBots Rust runtime.
#![forbid(unsafe_code)]

pub mod camera_node;
pub mod capture;
pub mod contracts;
pub mod deployment;
pub mod registry;
pub mod replay;
pub mod robot;
pub mod runner;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;
