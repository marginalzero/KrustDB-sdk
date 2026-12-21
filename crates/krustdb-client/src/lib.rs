//! Typed q IPC values and a synchronous client.
mod session;
pub use session::Session;
pub const LIMIT: usize = 8 * 1024 * 1024;
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Malformed,
    Limit,
    Transport,
    Deadline,
    Negotiation,
    Admission,
    Certificate,
    Configuration,
    Closed,
    Unknown,
    Q(Vec<u8>),
    Unsupported(i8),
}
mod codec;
mod frame;
pub use codec::Value;
mod owner;
pub use owner::{Job, Owner};
