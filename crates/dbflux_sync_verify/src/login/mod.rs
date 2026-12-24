//! A server's check of a login (README "Login").

use dbflux_sync_protocol::{DeviceId, Login, Origin, Signer};

use crate::{IdentityChain, crypto, error::Error};

/// Whose signature a login carries, which decides what the session allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginSigner {
    ActiveDevice(DeviceId),
    /// May only read the identity chain of its account.
    RevokedDevice(DeviceId),
    Recovery,
}

/// Checks the signature of `login` against the server's newest `chain` of the
/// account, with `origin` from the server's own configuration. Whether the
/// challenge is one the server gave out for the account, unused and not expired,
/// is the server's state and its own check.
///
/// Rights are checked on every request: a server keeps the login and asks again,
/// so that a revocation or a new recovery key takes effect at once.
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
            let public = chain
                .sign_public(&device_id)
                .ok_or(Error::UnknownLoginDevice { device_id })?;
            let signer = match chain.revocation(&device_id) {
                Some(_) => LoginSigner::RevokedDevice(device_id),
                None => LoginSigner::ActiveDevice(device_id),
            };
            (signer, public)
        }
        Signer::Recovery => (LoginSigner::Recovery, chain.recovery_sign_public()),
    };

    let input = login
        .signature_input(origin)
        .map_err(|source| Error::MalformedLogin { source })?;

    if !crypto::verify(&public, &input, &login.signature) {
        return Err(Error::BadLoginSignature);
    }

    Ok(signer)
}

#[cfg(test)]
mod tests;
