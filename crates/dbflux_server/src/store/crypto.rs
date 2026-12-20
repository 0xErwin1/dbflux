//! The store's cryptography: one Argon2id run per unlock, split into a verifier
//! key and an entry key, and ChaCha20-Poly1305 with detached tags.

use argon2::Algorithm;
use argon2::Argon2;
use argon2::Block;
use argon2::Params;
use argon2::Version;
use chacha20poly1305::ChaCha20Poly1305;
use chacha20poly1305::aead::AeadInPlace;
use chacha20poly1305::aead::KeyInit;
use chacha20poly1305::{Nonce, Tag};
use zeroize::Zeroizing;

use crate::hardening::{LockedBytes, LockedKey};

use super::format::{NONCE_LEN, TAG_LEN};
use super::{Argon2Params, Passphrase, StoreError};

/// The two subkeys one Argon2id run produces: the first seals (and proves) the
/// header, the second seals every entry. Splitting one 64-byte output keeps the
/// two uses from sharing a key without a second KDF run.
///
/// Both live in locked memory (C9'): swap never holds the key that opens the
/// store.
pub(super) struct DerivedKeys {
    pub verifier_key: LockedKey,
    pub entry_key: LockedKey,
}

pub(super) fn derive_keys(
    passphrase: &Passphrase,
    salt: &[u8; 16],
    params: &Argon2Params,
) -> Result<DerivedKeys, StoreError> {
    params.validate()?;

    let argon_params = Params::new(
        params.memory_kib,
        params.time_cost,
        params.parallelism,
        Some(64),
    )
    .map_err(|error| StoreError::Kdf {
        reason: error.to_string(),
    })?;
    // Read before the params move into the Argon2 instance: it sizes the
    // workspace below.
    let block_count = argon_params.block_count();
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, argon_params);

    let mut output = Zeroizing::new([0u8; 64]);

    // The workspace is the KDF's working memory, and every block of it holds
    // state derived from the passphrase. argon2's `zeroize` feature clears the
    // hashes the crate owns, not this memory, so the daemon owns the blocks
    // itself and zeroes them on drop (C11): the tens of megabytes the
    // derivation touched do not outlive it as readable freed memory.
    // Reserved fallibly: `vec!` aborts the process when the allocator refuses
    // the request, and a refusal must come back as a KDF error instead.
    let mut blocks = Vec::new();
    blocks
        .try_reserve_exact(block_count)
        .map_err(|error| StoreError::Kdf {
            reason: format!("cannot reserve the key derivation workspace: {error}"),
        })?;
    blocks.resize(block_count, Block::default());
    let mut workspace = Zeroizing::new(blocks);
    argon
        .hash_password_into_with_memory(
            passphrase.as_bytes(),
            salt,
            output.as_mut(),
            &mut *workspace,
        )
        .map_err(|error| StoreError::Kdf {
            reason: error.to_string(),
        })?;

    let (verifier_half, entry_half) = output.split_at(32);
    let mut verifier_key = Zeroizing::new([0u8; 32]);
    verifier_key.copy_from_slice(verifier_half);
    let mut entry_key = Zeroizing::new([0u8; 32]);
    entry_key.copy_from_slice(entry_half);

    Ok(DerivedKeys {
        verifier_key: LockedKey::take(&mut verifier_key),
        entry_key: LockedKey::take(&mut entry_key),
    })
}

pub(super) fn random_bytes<const N: usize>() -> Result<[u8; N], StoreError> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|error| StoreError::Entropy {
        reason: error.to_string(),
    })?;
    Ok(bytes)
}

/// Seals `plaintext` under `key` and `nonce` with `aad`, returning the
/// ciphertext and the detached tag.
pub(super) fn seal(
    key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Zeroizing<Vec<u8>>, [u8; TAG_LEN]), StoreError> {
    let cipher = ChaCha20Poly1305::new(key.as_slice().into());
    let nonce = Nonce::from_slice(nonce);

    let mut buffer = Zeroizing::new(plaintext.to_vec());
    let tag = cipher
        .encrypt_in_place_detached(nonce, aad, buffer.as_mut())
        .map_err(|_| StoreError::InvalidEntry {
            reason: "the secret is too large for the AEAD to seal".to_string(),
        })?;
    let mut tag_bytes = [0u8; TAG_LEN];
    tag_bytes.copy_from_slice(tag.as_slice());
    Ok((buffer, tag_bytes))
}

/// Opens a detached-tag ciphertext, refusing anything that does not
/// authenticate. The plaintext lands in locked memory: it is a secret the
/// store just decrypted.
pub(super) fn open(
    key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    ciphertext: &[u8],
    tag: &[u8; TAG_LEN],
) -> Result<LockedBytes, StoreError> {
    let cipher = ChaCha20Poly1305::new(key.as_slice().into());
    let nonce = Nonce::from_slice(nonce);

    let mut buffer = LockedBytes::copy_of(ciphertext);
    cipher
        .decrypt_in_place_detached(
            nonce,
            aad,
            buffer.as_mut_slice(),
            &Tag::clone_from_slice(tag),
        )
        .map_err(|_| StoreError::Corrupted {
            reason: "a sealed blob failed its authentication tag".to_string(),
        })?;
    Ok(buffer)
}
