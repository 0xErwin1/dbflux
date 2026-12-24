//! Login (README "Login").

mod origin;

pub use origin::Origin;

use crate::{
    bytes::{Challenge, Signature},
    encoding::{Writer, labels},
    error::Error,
    identity::Signer,
    ids::AccountId,
};

object_struct! {
    /// The answer to a server's challenge.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Login {
        pub account_id: AccountId,
        pub signer: Signer,
        pub challenge: Challenge,
        pub signature: Signature,
    }
}

/// A login before its signature exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedLogin {
    pub account_id: AccountId,
    pub signer: Signer,
    pub challenge: Challenge,
}

/// Everything in a login except the signature.
struct Fields<'a> {
    account_id: &'a AccountId,
    signer: &'a Signer,
    challenge: &'a Challenge,
}

impl Fields<'_> {
    fn signature_input(&self, origin: &Origin) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::LOGIN_SIG)?;
        writer.string(origin.as_str())?;
        writer.uuid(self.account_id.as_uuid());
        self.signer.write(&mut writer);
        writer.fixed(self.challenge.as_bytes());
        Ok(writer.finish())
    }
}

impl Login {
    fn fields(&self) -> Fields<'_> {
        Fields {
            account_id: &self.account_id,
            signer: &self.signer,
            challenge: &self.challenge,
        }
    }

    /// `origin` comes from the reader's own configuration, never from a peer.
    pub fn signature_input(&self, origin: &Origin) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(origin)
    }
}

impl UnsignedLogin {
    fn fields(&self) -> Fields<'_> {
        Fields {
            account_id: &self.account_id,
            signer: &self.signer,
            challenge: &self.challenge,
        }
    }

    pub fn signature_input(&self, origin: &Origin) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(origin)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> Login {
        Login {
            account_id: self.account_id,
            signer: self.signer,
            challenge: self.challenge,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
