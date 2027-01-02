//! What the application gives to sync.

use std::path::Path;

use dbflux_core::ReleaseChannel;

pub mod keyring;
pub mod tunnel_secrets;
pub mod worker;

/// The release channel in the names of the keys of sync.
///
/// It follows the database that is open and not the build: a nightly that uses
/// the database of the stable finds an account there, and needs its keys.
pub fn channel(database: &Path) -> &'static str {
    match database.file_name() == Some(ReleaseChannel::Nightly.db_file_name().as_ref()) {
        true => "nightly",
        false => "stable",
    }
}

#[cfg(test)]
mod tests;
