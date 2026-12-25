//! The recovery phrase: 24 words of the BIP-39 English list.
//!
//! The words encode the 32 bytes and their checksum as BIP-39 does. The BIP-39
//! seed function and its passphrase are not used.

use std::fmt;

use sha2::{Digest, Sha256};
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};
use zeroize::Zeroizing;

use crate::{
    error::Error,
    random::{Entropy, OsEntropy},
    recovery::RecoveryKeys,
    wiped::Wiped,
};

/// The list of BIP-39, byte for byte.
const ENGLISH: &str = include_str!("english.txt");

const WORD_COUNT: usize = 24;
const WORD_BITS: u32 = 11;
/// The longest word of the list.
const WORD_BYTES: usize = 8;

/// 32 random bytes, as the user writes them down.
pub struct RecoveryPhrase {
    entropy: Wiped<32>,
}

impl RecoveryPhrase {
    pub fn generate() -> Result<Self, Error> {
        Self::generate_with(&mut OsEntropy)
    }

    pub(crate) fn generate_with(entropy: &mut impl Entropy) -> Result<Self, Error> {
        Ok(Self {
            entropy: Wiped::random(entropy)?,
        })
    }

    /// Reads 24 words separated by ASCII white space, in any ASCII case.
    pub fn parse(text: &str) -> Result<Self, Error> {
        let indices = word_indices(text)?;

        let mut bytes = Zeroizing::new([0; 33]);
        let mut slots = bytes.iter_mut();
        let mut pending: u32 = 0;
        let mut bits = 0;

        for index in indices.iter() {
            pending = (pending << WORD_BITS) | u32::from(*index);
            bits += WORD_BITS;

            while bits >= 8 {
                bits -= 8;

                if let Some(slot) = slots.next() {
                    *slot = (pending >> bits) as u8;
                }

                pending &= (1 << bits) - 1;
            }
        }

        let Some((given, drawn)) = bytes.split_last() else {
            return Err(Error::PhraseChecksum);
        };

        let mut entropy = Wiped::<32>::zeroed();
        entropy.expose_mut().copy_from_slice(drawn);

        if !bool::from(checksum(entropy.expose()).ct_eq(given)) {
            return Err(Error::PhraseChecksum);
        }

        Ok(Self { entropy })
    }

    /// The 24 words, lowercase, separated by one space.
    pub fn words(&self) -> Zeroizing<String> {
        // Sized up front, so the text never grows and leaves a copy behind.
        let mut text = Zeroizing::new(String::with_capacity(WORD_COUNT * (WORD_BYTES + 1)));
        let checksum = checksum(self.entropy.expose());
        let mut pending: u32 = 0;
        let mut bits = 0;

        for byte in self.entropy.expose().iter().chain([&checksum]) {
            pending = (pending << 8) | u32::from(*byte);
            bits += 8;

            if bits >= WORD_BITS {
                bits -= WORD_BITS;
                push_word(&mut text, (pending >> bits) as u16);
                pending &= (1 << bits) - 1;
            }
        }

        text
    }

    pub fn recovery_keys(&self) -> Result<RecoveryKeys, Error> {
        RecoveryKeys::from_phrase_entropy(self.entropy.expose())
    }
}

/// The first byte of the SHA-256 of the entropy.
fn checksum(entropy: &[u8; 32]) -> u8 {
    let digest = Zeroizing::new(<[u8; 32]>::from(Sha256::digest(entropy)));
    let [first, ..] = *digest;
    first
}

fn word_indices(text: &str) -> Result<Zeroizing<[u16; WORD_COUNT]>, Error> {
    let count = text.split_ascii_whitespace().count();

    if count != WORD_COUNT {
        return Err(Error::PhraseWordCount { count });
    }

    let mut indices = Zeroizing::new([0; WORD_COUNT]);
    let mut unknown = Vec::new();
    let tokens = text.split_ascii_whitespace();

    for (position, (slot, token)) in (1..).zip(indices.iter_mut().zip(tokens)) {
        match index_of(token) {
            Some(index) => *slot = index,
            None => unknown.push(position),
        }
    }

    if !unknown.is_empty() {
        return Err(Error::PhraseUnknownWords { positions: unknown });
    }

    Ok(indices)
}

/// A word as the list is compared: lowercase and padded with zero bytes.
fn padded(word: &str) -> [u8; WORD_BYTES] {
    let mut bytes = [0; WORD_BYTES];

    for (slot, byte) in bytes.iter_mut().zip(word.bytes()) {
        *slot = byte.to_ascii_lowercase();
    }

    bytes
}

/// Looks at every word of the list, so the time does not say which one matched.
fn index_of(token: &str) -> Option<u16> {
    // The letter check also rejects a zero byte, which would equal the padding.
    if token.len() > WORD_BYTES || !token.bytes().all(|byte| byte.is_ascii_alphabetic()) {
        return None;
    }

    let wanted = Zeroizing::new(padded(token));
    let mut found = Choice::from(0);
    let mut index = 0;

    for (candidate, word) in (0u16..).zip(ENGLISH.lines()) {
        let hit = wanted.as_slice().ct_eq(&padded(word));
        index.conditional_assign(&candidate, hit);
        found |= hit;
    }

    bool::from(found).then_some(index)
}

/// Appends the word at `index`, again without saying which one through time.
fn push_word(text: &mut String, index: u16) {
    let mut chosen = Zeroizing::new([0; WORD_BYTES]);

    for (candidate, word) in (0u16..).zip(ENGLISH.lines()) {
        let hit = candidate.ct_eq(&index);

        for (slot, byte) in chosen.iter_mut().zip(padded(word)) {
            slot.conditional_assign(&byte, hit);
        }
    }

    if !text.is_empty() {
        text.push(' ');
    }

    text.extend(
        chosen
            .iter()
            .filter(|byte| **byte != 0)
            .map(|byte| char::from(*byte)),
    );
}

impl fmt::Debug for RecoveryPhrase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveryPhrase(redacted)")
    }
}

#[cfg(test)]
mod tests;
