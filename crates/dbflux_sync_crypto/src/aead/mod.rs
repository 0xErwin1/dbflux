//! XChaCha20-Poly1305, as records and enrollment messages use it.

use chacha20poly1305::{AeadInOut, KeyInit, Tag, XChaCha20Poly1305};
use dbflux_sync_protocol::{Nonce, limits::CIPHERTEXT_TAG_BYTES};
use zeroize::Zeroizing;

use crate::{error::Error, random::Entropy, wiped::Wiped};

/// A nonce is always drawn here, never taken from a caller of the crate.
pub(crate) fn fresh_nonce(entropy: &mut impl Entropy) -> Result<Nonce, Error> {
    let mut bytes = [0; Nonce::LEN];
    entropy.fill(&mut bytes)?;

    Ok(Nonce::new(bytes))
}

/// Encrypts `buffer` in place and then appends the tag.
pub(crate) fn seal(
    secret: &Wiped<32>,
    nonce: &Nonce,
    associated_data: &[u8],
    buffer: &mut Vec<u8>,
) -> Result<(), Error> {
    let tag = XChaCha20Poly1305::new(secret.expose().into())
        .encrypt_inout_detached(
            nonce.as_bytes().into(),
            associated_data,
            buffer.as_mut_slice().into(),
        )
        .map_err(|_| Error::Encryption)?;
    buffer.extend_from_slice(&tag);

    Ok(())
}

pub(crate) fn open(
    secret: &Wiped<32>,
    nonce: &Nonce,
    associated_data: &[u8],
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>, Error> {
    let (body, tag) = ciphertext
        .len()
        .checked_sub(CIPHERTEXT_TAG_BYTES)
        .and_then(|length| ciphertext.split_at_checked(length))
        .ok_or(Error::Decryption)?;
    let tag = <&Tag>::try_from(tag).map_err(|_| Error::Decryption)?;
    let mut buffer = Zeroizing::new(body.to_vec());

    XChaCha20Poly1305::new(secret.expose().into())
        .decrypt_inout_detached(
            nonce.as_bytes().into(),
            associated_data,
            buffer.as_mut_slice().into(),
            tag,
        )
        .map_err(|_| Error::Decryption)?;

    Ok(buffer)
}

#[cfg(test)]
mod tests;
