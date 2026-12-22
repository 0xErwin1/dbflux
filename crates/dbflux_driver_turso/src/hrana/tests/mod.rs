//! The Hrana client against a fake Hrana server: the requests it sends, what
//! it makes of the answers, and how it reaches the server under each egress
//! policy.

mod egress;
mod plain;
mod stream;
mod value;
