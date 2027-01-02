//! Driver responses larger than one frame.
//!
//! A frame carries at most [`MAX_MSG_SIZE`] bytes. A response that encodes to
//! more, usually a large result set, is encoded once and its bytes are cut into
//! `ResponseFragment` frames that share the request id. `done` is `true` on the
//! last one only. The receiver joins the bytes and decodes the original
//! envelope.

use std::io::{self, Write};

use zeroize::Zeroizing;

use crate::driver_protocol::{
    DriverResponseBody, DriverResponseEnvelope, DriverRpcErrorCode,
    protocol_carries_response_fragments,
};
use crate::framing::{MAX_MSG_SIZE, append_zeroized, encode_msg, send_encoded, send_msg};

/// The bytes of a response one fragment carries.
const FRAGMENT_BYTES: usize = 8 * 1024 * 1024;

/// The most bytes a fragmented response may add up to. It bounds what a
/// misbehaving host can make the client allocate.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024 * 1024;

const MIB: usize = 1024 * 1024;

/// Sends a driver response, in fragments when it does not fit one frame.
///
/// A response that cannot be sent, because the session negotiated a version
/// without fragments or because it passes the total limit, is replaced by an
/// error for the same request, so the connection and its sessions survive it.
pub fn send_driver_response<W: Write>(
    writer: W,
    response: &DriverResponseEnvelope,
) -> io::Result<()> {
    send_within(writer, response, MAX_RESPONSE_BYTES)
}

fn send_within<W: Write>(
    mut writer: W,
    response: &DriverResponseEnvelope,
    max_response_bytes: usize,
) -> io::Result<()> {
    let encoded = encode_msg(response)?;

    if encoded.len() <= MAX_MSG_SIZE as usize {
        return send_encoded(writer, &encoded);
    }

    let limit = if protocol_carries_response_fragments(response.protocol_version) {
        max_response_bytes
    } else {
        MAX_MSG_SIZE as usize
    };

    if encoded.len() > limit {
        return send_msg(writer, &too_large(response, encoded.len(), limit));
    }

    let last = encoded.len().div_ceil(FRAGMENT_BYTES) - 1;

    for (index, fragment) in encoded.chunks(FRAGMENT_BYTES).enumerate() {
        let envelope = DriverResponseEnvelope {
            protocol_version: response.protocol_version,
            request_id: response.request_id,
            session_id: response.session_id,
            done: index == last,
            body: DriverResponseBody::ResponseFragment {
                data: fragment.to_vec(),
            },
        };
        send_msg(&mut writer, &envelope)?;
    }

    Ok(())
}

fn too_large(
    response: &DriverResponseEnvelope,
    size: usize,
    limit: usize,
) -> DriverResponseEnvelope {
    DriverResponseEnvelope::error(
        response.protocol_version,
        response.request_id,
        response.session_id,
        DriverRpcErrorCode::Transport,
        format!(
            "The request ran, but its response is {} MiB, over the {} MiB this driver \
             connection can carry. Request fewer rows or columns.",
            size.div_ceil(MIB),
            limit / MIB
        ),
        false,
    )
}

/// Joins the `ResponseFragment` frames of one response.
#[derive(Default)]
pub struct ResponseAssembly {
    bytes: Zeroizing<Vec<u8>>,
}

impl ResponseAssembly {
    /// Adds the next fragment. Returns the response it completes when `done`.
    pub fn push(
        &mut self,
        fragment: &[u8],
        done: bool,
    ) -> io::Result<Option<DriverResponseEnvelope>> {
        self.push_within(fragment, done, MAX_RESPONSE_BYTES)
    }

    fn push_within(
        &mut self,
        fragment: &[u8],
        done: bool,
        max_response_bytes: usize,
    ) -> io::Result<Option<DriverResponseEnvelope>> {
        if self.bytes.len() + fragment.len() > max_response_bytes {
            return Err(io::Error::other("fragmented response too large"));
        }

        append_zeroized(&mut self.bytes, fragment);

        if !done {
            return Ok(None);
        }

        let encoded = std::mem::take(&mut self.bytes);
        postcard::from_bytes(&encoded)
            .map(Some)
            .map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests;
