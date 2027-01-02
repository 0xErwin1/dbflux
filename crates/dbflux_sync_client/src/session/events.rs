//! The stream that says a head of the account moved.

use std::fmt;

use reqwest::{Method, blocking::Response};

use super::Session;
use crate::{
    client::{Call, Client, SMALL, Token, read},
    error::ApiError,
};

const PULL: &[u8] = b"event: pull";

/// Opens one stream with the session it was made from. It never signs in, so
/// it can be used on another thread than the session.
pub struct Listener {
    client: Client,
    token: Token,
}

impl fmt::Debug for Listener {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Listener")
    }
}

impl Session {
    /// `None` until a request has signed in.
    pub fn listener(&self) -> Option<Listener> {
        Some(Listener {
            client: self.client.clone(),
            token: self.token.clone()?,
        })
    }
}

impl Listener {
    /// Returns once the stream is open: what is stored from then on is
    /// announced, and what was stored before is for a pull to find.
    pub fn open(self) -> Result<Listening, ApiError> {
        let call = Call::new(Method::GET, "/v1/events").token(&self.token);

        self.client.open_stream(call).map(Listening)
    }
}

/// An open stream.
#[derive(Debug)]
pub struct Listening(Response);

impl Listening {
    /// Waits until the stream ends, at most the deadline of a request. Whether
    /// it said that a head moved, which is a hint and no more.
    pub fn wait(self) -> Result<bool, ApiError> {
        let body = read(self.0, SMALL)?;

        Ok(body.split(|byte| *byte == b'\n').any(|line| line == PULL))
    }
}
