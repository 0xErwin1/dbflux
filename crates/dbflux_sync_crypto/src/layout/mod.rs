//! The plaintext of records and enrollment requests: each field as a `u32`
//! length and its bytes, then zero bytes. And JSON written without leaving
//! copies behind.

use serde::Serialize;
use zeroize::Zeroizing;

/// Bytes of a `u32` length.
pub(crate) const LENGTH_BYTES: usize = 4;

/// `fields` followed by zeros up to `padded` bytes. `None` if they do not fit.
pub(crate) fn join_fields(fields: &[&[u8]], padded: usize) -> Option<Zeroizing<Vec<u8>>> {
    // Sized up front, so the buffer never grows and leaves a copy behind.
    let mut buffer = Zeroizing::new(Vec::with_capacity(padded));

    for field in fields {
        let length = u32::try_from(field.len()).ok()?;

        if buffer.len().checked_add(LENGTH_BYTES + field.len())? > padded {
            return None;
        }

        buffer.extend_from_slice(&length.to_be_bytes());
        buffer.extend_from_slice(field);
    }

    buffer.resize(padded, 0);
    Some(buffer)
}

/// The `N` fields at the start of `plaintext` and how many bytes they and their
/// lengths take. `None` if a length does not fit or what follows is not zero.
pub(crate) fn split_fields<const N: usize>(plaintext: &[u8]) -> Option<([&[u8]; N], usize)> {
    let mut fields: [&[u8]; N] = [&[]; N];
    let mut rest = plaintext;

    for slot in &mut fields {
        let (length, after) = rest.split_first_chunk::<LENGTH_BYTES>()?;
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        let (field, after) = after.split_at_checked(length)?;

        *slot = field;
        rest = after;
    }

    // Every padding byte is looked at, whatever the earlier ones are.
    let padding = rest.iter().fold(0, |seen, byte| seen | byte);

    (padding == 0).then(|| (fields, plaintext.len() - rest.len()))
}

/// The compact JSON of `value` in `buffer`, which does not grow. `None` if it
/// does not fit.
pub(crate) fn write_json<'a>(value: &impl Serialize, buffer: &'a mut [u8]) -> Option<&'a [u8]> {
    let capacity = buffer.len();
    let mut rest = &mut *buffer;
    serde_json::to_writer(&mut rest, value).ok()?;
    let unused = rest.len();

    buffer.get(..capacity - unused)
}

#[cfg(test)]
mod tests;
