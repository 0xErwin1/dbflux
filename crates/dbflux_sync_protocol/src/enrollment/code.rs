//! The one-time code of an enrollment, in Crockford's base32.

use std::fmt;

use zeroize::{Zeroize, Zeroizing};

use crate::error::Error;

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// 128 bits and two zero bits, five to a character.
const CODE_CHARACTERS: usize = 26;

/// 16 random bytes the user carries between two devices. It is a secret: it has
/// no `Display` or `Serialize`, its `Debug` is redacted, and writing it out
/// takes a call to [`EnrollmentCode::to_code_string`]. It is wiped when dropped.
pub struct EnrollmentCode([u8; 16]);

impl EnrollmentCode {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The input key of the enrollment derivations.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Reads a typed code: hyphens, spaces and case are ignored, `O` is `0`,
    /// and `I` and `L` are `1`.
    pub fn parse(text: &str) -> Result<Self, Error> {
        // Sized for the whole text, so it never grows and leaves a copy behind.
        let mut values = Zeroizing::new(Vec::with_capacity(text.len()));

        for character in text
            .chars()
            .filter(|character| !matches!(character, '-' | ' '))
        {
            values.push(value_of(character)?);
        }

        if values.len() != CODE_CHARACTERS {
            return Err(Error::EnrollmentCodeLength { len: values.len() });
        }

        if values.last().is_some_and(|last| last & 0b11 != 0) {
            return Err(Error::EnrollmentCodeTrailingBits);
        }

        let mut bytes = [0; 16];
        let mut slots = bytes.iter_mut();
        let mut pending: u16 = 0;
        let mut bits = 0;

        for &value in values.iter() {
            pending = (pending << 5) | u16::from(value);
            bits += 5;

            if bits >= 8 {
                bits -= 8;

                if let Some(slot) = slots.next() {
                    *slot = (pending >> bits) as u8;
                }

                pending &= (1 << bits) - 1;
            }
        }

        Ok(Self(bytes))
    }

    /// The 26 characters to show to the user, uppercase and ungrouped.
    pub fn to_code_string(&self) -> Zeroizing<String> {
        let mut text = Zeroizing::new(String::with_capacity(CODE_CHARACTERS));
        push_base32(&self.0, &mut text);
        text
    }
}

/// The 16 characters of an 80-bit check code. It is not a secret.
pub fn check_code_text(prefix: &[u8; 10]) -> String {
    let mut text = String::with_capacity(prefix.len() * 8 / 5);
    push_base32(prefix, &mut text);
    text
}

/// Five bits to a character, with zero bits after the last to fill it.
fn push_base32(bytes: &[u8], text: &mut String) {
    let mut pending: u16 = 0;
    let mut bits = 0;

    for &byte in bytes {
        pending = (pending << 8) | u16::from(byte);
        bits += 8;

        while bits >= 5 {
            bits -= 5;
            text.push(character_of(pending >> bits));
        }

        pending &= (1 << bits) - 1;
    }

    if bits > 0 {
        text.push(character_of(pending << (5 - bits)));
    }
}

fn value_of(character: char) -> Result<u8, Error> {
    let symbol = match character.to_ascii_uppercase() {
        'O' => '0',
        'I' | 'L' => '1',
        other => other,
    };

    (0..)
        .zip(ALPHABET)
        .find(|(_, candidate)| char::from(**candidate) == symbol)
        .map(|(value, _)| value)
        .ok_or(Error::EnrollmentCodeCharacter)
}

#[expect(
    clippy::indexing_slicing,
    reason = "the index is masked to 5 bits and the alphabet has 32 characters"
)]
fn character_of(value: u16) -> char {
    char::from(ALPHABET[usize::from(value & 0b1_1111)])
}

impl Drop for EnrollmentCode {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for EnrollmentCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EnrollmentCode(redacted)")
    }
}
