//! A Hrana-over-HTTP client: the part of the [SQL over HTTP protocol] the
//! driver speaks, on the blocking client every HTTP driver shares
//! (`dbflux_egress_http::client`).
//!
//! The server keeps a *stream* (one SQLite connection, with its transaction
//! state) between requests and names it with a *baton*. Each request is a
//! pipeline POSTed to `/v3/pipeline` that carries the baton of the previous
//! answer; the answer carries the next one, or none when the server closed the
//! stream. DBFlux sends non-transactional batches (each statement gated on the
//! one before it, so a script stops at its first failure), asks the server for
//! the autocommit flag in the same round trip, and closes the stream by
//! sending `close`. Nothing else of the protocol is spoken: no cursor
//! endpoint, stored SQL, `describe`, managed transactions or remote encryption
//! key.
//!
//! Where the bytes go is the [`EgressPolicy`](dbflux_egress_http::EgressPolicy)'s
//! to decide: the desktop reaches `http://` and `https://` endpoints (and the
//! proxy the environment names) as it always did, while a daemon reaches
//! `https://` only, over the hop the profile names, with the certificate
//! verified against the real host.
//!
//! [SQL over HTTP protocol]: https://github.com/tursodatabase/turso/blob/main/serverless/PROTOCOL.md

mod database;
mod error;
mod value;
mod wire;

#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

pub use database::{Column, Database, Statement, StatementResult, Stream};
pub use error::Error;
pub use value::Value;
