//! A server's check of a login (README "Login").

use dbflux_sync_protocol::{DeviceId, Login, Origin, PublicKey, Signer};

use crate::{IdentityChain, crypto, error::Error};

/// Whose signature a login carries, which decides what the session allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginSigner {
    ActiveDevice(DeviceId),
    /// May only read the identity chain of its account.
    RevokedDevice(DeviceId),
    /// With the recovery key that was newest at the login.
    Recovery(PublicKey),
}

impl LoginSigner {
    /// What a session of this signer allows by `chain`, the server's newest:
    /// `None` if it allows nothing any more. A server keeps the signer of a
    /// session, not the login, and asks on every request, so that a revocation or
    /// a new recovery key takes effect at once.
    pub fn now(self, chain: &IdentityChain) -> Option<Self> {
        match self {
            Self::ActiveDevice(device_id) | Self::RevokedDevice(device_id) => {
                chain.sign_public(&device_id)?;

                Some(match chain.revocation(&device_id) {
                    Some(_) => Self::RevokedDevice(device_id),
                    None => Self::ActiveDevice(device_id),
                })
            }
            Self::Recovery(public) => (public == chain.recovery_sign_public()).then_some(self),
        }
    }
}

/// Checks the signature of `login` against the server's newest `chain` of the
/// account, with `origin` from the server's own configuration. Whether the
/// challenge is one the server gave out for the account, unused and not expired,
/// is the server's state and its own check.
///
/// The result holds for this moment; [`LoginSigner::now`] gives it later.
pub fn verify_login(
    login: &Login,
    origin: &Origin,
    chain: &IdentityChain,
) -> Result<LoginSigner, Error> {
    if login.account_id != chain.account_id() {
        return Err(Error::OtherAccount {
            expected: chain.account_id(),
            found: login.account_id,
        });
    }

    let (signer, public) = match login.signer {
        Signer::Device { device_id } => {
            let unknown = Error::UnknownLoginDevice { device_id };
            let public = chain.sign_public(&device_id).ok_or(unknown.clone())?;
            let signer = LoginSigner::ActiveDevice(device_id)
                .now(chain)
                .ok_or(unknown)?;
            (signer, public)
        }
        Signer::Recovery => {
            let public = chain.recovery_sign_public();
            (LoginSigner::Recovery(public), public)
        }
    };

    verify_login_signature(login, origin, &public)?;

    Ok(signer)
}

/// Whether `public` signed `login` for `origin`. It does not accept the login:
/// only [`verify_login`] says whether the key belongs to the account.
///
/// A server that keeps the keys of an account asks this first. A failed login then
/// costs the same whatever the length of the chain, and whether the account
/// exists.
pub fn verify_login_signature(
    login: &Login,
    origin: &Origin,
    public: &PublicKey,
) -> Result<(), Error> {
    let input = login
        .signature_input(origin)
        .map_err(|source| Error::MalformedLogin { source })?;

    if !crypto::verify(public, &input, &login.signature) {
        return Err(Error::BadLoginSignature);
    }

    Ok(())
}

#[cfg(test)]
mod tests;
