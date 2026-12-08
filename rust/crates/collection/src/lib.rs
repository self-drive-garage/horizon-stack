//! Bounded collection, read-only replay and explicit command-supervision exports.
//!
//! No type in this crate can open an actuator. Source timestamps and input IDs are
//! evidence, never replaced with worker/recording time. MCAP compression and native
//! video dependencies are deliberately disabled.
#![forbid(unsafe_code)]

mod export;
mod record;
mod session;
mod types;

pub use export::*;
pub use record::*;
pub use session::*;
pub use types::*;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message.into()).into()
}
