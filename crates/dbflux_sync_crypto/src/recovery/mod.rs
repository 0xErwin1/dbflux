//! The keys a recovery phrase derives.

use std::fmt;

use dbflux_sync_protocol::{
    AccountId, Head, PublicKey, Signature, derivation, recovery_authorization_input,
};

use crate::{error::Error, kdf::derive_key, keypairs::KeyPairs};

/// The Ed25519 and X25519 keys of one recovery phrase.
pub struct RecoveryKeys {
    pairs: KeyPairs,
}

impl RecoveryKeys {
    pub(crate) fn from_phrase_entropy(entropy: &[u8; 32]) -> Result<Self, Error> {
        Ok(Self {
            pairs: KeyPairs {
                sign_seed: derive_key(entropy, &derivation::recovery_sign_info()?)?,
                kem_private: derive_key(entropy, &derivation::recovery_kem_info()?)?,
            },
        })
    }

    /// `recovery_sign_public` of the identity chain.
    pub fn sign_public(&self) -> PublicKey {
        self.pairs.sign_public()
    }

    /// `recovery_kem_public` of the identity chain.
    pub fn kem_public(&self) -> PublicKey {
        self.pairs.kem_public()
    }

    /// Signs one of the protocol's signature inputs.
    pub fn sign(&self, input: &[u8]) -> Signature {
        self.pairs.sign(input)
    }

    /// `recovery_authorization` of the `set_recovery` that follows `head` and
    /// puts `replacement` in the place of these keys.
    pub fn authorize_replacement(
        &self,
        account_id: &AccountId,
        head: Head,
        replacement: &RecoveryKeys,
    ) -> Result<Signature, Error> {
        let input = recovery_authorization_input(
            account_id,
            head.seq.saturating_add(1),
            &head.hash,
            &replacement.sign_public(),
            &replacement.kem_public(),
        )?;

        Ok(self.sign(&input))
    }

    pub(crate) fn pairs(&self) -> &KeyPairs {
        &self.pairs
    }
}

impl fmt::Debug for RecoveryKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecoveryKeys(redacted)")
    }
}

#[cfg(test)]
mod tests;
