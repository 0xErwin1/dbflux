//! HKDF-SHA256 with an empty salt and 32 bytes of output.

use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroize;

use crate::{error::Error, wiped::Wiped};

pub(crate) fn derive_key(ikm: &[u8], info: &[u8]) -> Result<Wiped<32>, Error> {
    let (mut pseudorandom_key, hkdf) = Hkdf::<Sha256>::extract(None, ikm);
    pseudorandom_key.as_mut_slice().zeroize();

    let mut key = Wiped::zeroed();
    hkdf.expand(info, key.expose_mut())
        .map_err(|_| Error::Derivation)?;

    Ok(key)
}

#[cfg(test)]
mod tests;
