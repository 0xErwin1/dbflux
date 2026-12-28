//! `dbflux-server store init` and `dbflux-server store set`: the two ways an
//! operator touches the store outside the daemon.
//!
//! Both commands mark the process non-dumpable first (C11): the passphrase and
//! the plaintext secret pass through this process, and neither may be readable
//! from a core dump or a debugger. Both read the passphrase from a terminal
//! with the echo off, or, for `init --from-credential`, from the unit's
//! credential; `set` reads the secret itself from the terminal or from a named
//! file descriptor, and there is no flag that accepts either as an argument.

use std::path::{Path, PathBuf};

use secrecy::SecretString;

use super::file::Store;
use super::tty;
use super::{Passphrase, StoreError};
use crate::args::{StoreCommand, StoreInitArgs, StoreListArgs, StoreRemoveArgs, StoreSetArgs};

pub fn run(command: StoreCommand) -> i32 {
    let result = match command {
        StoreCommand::Init(arguments) => init(&arguments),
        StoreCommand::Set(arguments) => set(&arguments),
        StoreCommand::Remove(arguments) => remove(&arguments),
        StoreCommand::List(arguments) => list(&arguments),
    };
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("dbflux-server: {error}");
            2
        }
    }
}

/// Creates an empty store with the passphrase typed twice on a terminal, or
/// with the unit's credential. With the credential an existing store is left
/// as it is, so a unit can run this at every start.
fn init(arguments: &StoreInitArgs) -> Result<(), StoreError> {
    mark_process_non_dumpable()?;

    // The cost is refused before any prompt or file: a store created with a
    // cost outside the bounds could never be opened again.
    let params = arguments.argon2_params()?;

    if arguments.from_credential {
        return init_from_credential(arguments, &params);
    }
    if !tty::stdin_is_terminal() {
        return Err(StoreError::NotATerminal);
    }
    if arguments.store.exists() {
        return Err(StoreError::AlreadyInitialized {
            path: arguments.store.clone(),
        });
    }
    create(arguments, &params, &typed_new_passphrase()?)
}

fn init_from_credential(
    arguments: &StoreInitArgs,
    params: &super::Argon2Params,
) -> Result<(), StoreError> {
    if !arguments.store.exists() {
        let directory = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
        let passphrase = super::new_store_credential(directory.as_deref())?;
        match create(arguments, params, &passphrase) {
            // Another init published the store first. A dangling link also
            // counts as taken, and is still refused.
            Err(StoreError::AlreadyInitialized { .. }) if arguments.store.exists() => {}
            outcome => return outcome,
        }
    }

    // The init that created it may have failed before its directories were
    // synced.
    Store::sync_existing(&arguments.store)?;
    eprintln!(
        "a secret store already exists at {}; it is left untouched",
        arguments.store.display()
    );
    Ok(())
}

fn create(
    arguments: &StoreInitArgs,
    params: &super::Argon2Params,
    passphrase: &[u8],
) -> Result<(), StoreError> {
    Store::init(
        &arguments.store,
        &Passphrase::new(passphrase.to_vec()),
        params,
    )?;
    eprintln!(
        "{}",
        telemetry_notice(Path::new(crate::args::DEFAULT_DAEMON_CONFIG))
    );
    Ok(())
}

/// A new passphrase typed twice on the terminal.
fn typed_new_passphrase() -> Result<zeroize::Zeroizing<Vec<u8>>, StoreError> {
    let passphrase = read_sensitive_line("Store passphrase: ")?;
    if passphrase.is_empty() {
        return Err(StoreError::EmptyPassphrase);
    }
    let confirmation = read_sensitive_line("Confirm store passphrase: ")?;
    if passphrase.as_slice() != confirmation.as_slice() {
        return Err(StoreError::PassphraseMismatch);
    }
    Ok(passphrase)
}

/// What `store init` announces about the daemon that `config` configures.
pub(super) fn telemetry_notice(config: &Path) -> String {
    match crate::daemon::configured_telemetry(config) {
        Ok(level) => crate::telemetry::notice(level),
        Err(reason) => format!(
            "Telemetry: the daemon reports at the level telemetry names in {}, which could not \
             be read here ({reason}). Details: PRIVACY.md.",
            config.display()
        ),
    }
}

/// Adds or replaces one named entry bound to a profile, reading the secret from
/// the terminal or from the named file descriptor.
fn set(arguments: &StoreSetArgs) -> Result<(), StoreError> {
    mark_process_non_dumpable()?;

    if !tty::stdin_is_terminal() {
        return Err(StoreError::NotATerminal);
    }

    let passphrase = read_sensitive_line("Store passphrase: ")?;
    let unlocked = Store::unlock(&arguments.store, &Passphrase::new(passphrase.to_vec()))?;

    let secret = match arguments.fd {
        Some(file_descriptor) => tty::read_secret_from_fd(file_descriptor)?,
        None => read_sensitive_line("Secret: ")?,
    };
    let secret = secret_string(secret)?;

    unlocked.set(&arguments.profile, &arguments.name, &secret)
}

/// Removes one named entry bound to a profile. The passphrase comes from the
/// terminal like every other command's; the entry's value is never read.
fn remove(arguments: &StoreRemoveArgs) -> Result<(), StoreError> {
    mark_process_non_dumpable()?;

    if !tty::stdin_is_terminal() {
        return Err(StoreError::NotATerminal);
    }

    let passphrase = read_sensitive_line("Store passphrase: ")?;
    let unlocked = Store::unlock(&arguments.store, &Passphrase::new(passphrase.to_vec()))?;
    unlocked.remove_entry(&arguments.profile, &arguments.name)
}

/// Prints `profile id<TAB>name` for each entry, optionally of one profile.
fn list(arguments: &StoreListArgs) -> Result<(), StoreError> {
    mark_process_non_dumpable()?;

    if !tty::stdin_is_terminal() {
        return Err(StoreError::NotATerminal);
    }

    let passphrase = read_sensitive_line("Store passphrase: ")?;
    let unlocked = Store::unlock(&arguments.store, &Passphrase::new(passphrase.to_vec()))?;
    for (profile_id, name) in unlocked.entry_names()? {
        if arguments
            .profile
            .as_deref()
            .is_none_or(|wanted| wanted == profile_id)
        {
            println!("{profile_id}\t{name}");
        }
    }
    Ok(())
}

/// Turns the secret the reader returned into the [`SecretString`] the store
/// seals, with one copy and no reallocation (C11).
///
/// The reader's buffer is zeroizing and larger than the secret, so handing it
/// to a `String` and then to a [`SecretString`] would shrink it with a realloc
/// that frees the old block without clearing it. The secret is instead copied
/// once into a buffer of exactly its length, and the reader's buffer, which the
/// caller drops, is zeroized as it always was.
fn secret_string(secret: zeroize::Zeroizing<Vec<u8>>) -> Result<SecretString, StoreError> {
    Ok(SecretString::from(exact_text(&secret)?))
}

/// The secret as a `String` whose capacity is its length, so converting it
/// into a boxed string never reallocates. An invalid secret is refused without
/// copying it.
pub(super) fn exact_text(secret: &zeroize::Zeroizing<Vec<u8>>) -> Result<String, StoreError> {
    let text = std::str::from_utf8(secret).map_err(|_| StoreError::InvalidEntry {
        reason: "the secret is not valid UTF-8".to_string(),
    })?;
    let mut exact = String::with_capacity(text.len());
    exact.push_str(text);
    Ok(exact)
}

fn read_sensitive_line(prompt: &str) -> Result<zeroize::Zeroizing<Vec<u8>>, StoreError> {
    tty::show_prompt(prompt)?;
    tty::read_sensitive_line()
}

/// Marks this process non-dumpable before it holds any key material.
fn mark_process_non_dumpable() -> Result<(), StoreError> {
    crate::hardening::make_process_non_dumpable().map_err(|source| StoreError::Hardening { source })
}
