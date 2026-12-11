//! `dbflux-server store init` and `dbflux-server store set`: the two ways an
//! operator touches the store outside the daemon.
//!
//! Both commands mark the process non-dumpable first (C11): the passphrase and
//! the plaintext secret pass through this process, and neither may be readable
//! from a core dump or a debugger. Both read the passphrase from a terminal
//! with the echo off; `set` reads the secret itself from the terminal or from a
//! named file descriptor, and there is no flag that accepts either as an
//! argument.

use secrecy::SecretString;

use super::file::Store;
use super::tty;
use super::{Argon2Params, Passphrase, StoreError};
use crate::args::{StoreCommand, StoreInitArgs, StoreSetArgs};

/// Runs one store command and returns the process exit code.
pub fn run(command: StoreCommand) -> i32 {
    let result = match command {
        StoreCommand::Init(arguments) => init(&arguments),
        StoreCommand::Set(arguments) => set(&arguments),
    };
    match result {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("dbflux-server: {error}");
            2
        }
    }
}

/// Creates an empty store, asking for the passphrase twice on a terminal.
fn init(arguments: &StoreInitArgs) -> Result<(), StoreError> {
    mark_process_non_dumpable()?;

    if !tty::stdin_is_terminal() {
        return Err(StoreError::NotATerminal);
    }
    if arguments.store.exists() {
        return Err(StoreError::AlreadyInitialized {
            path: arguments.store.clone(),
        });
    }

    let passphrase = read_sensitive_line("Store passphrase: ")?;
    if passphrase.is_empty() {
        return Err(StoreError::EmptyPassphrase);
    }
    let confirmation = read_sensitive_line("Confirm store passphrase: ")?;
    if passphrase.as_slice() != confirmation.as_slice() {
        return Err(StoreError::PassphraseMismatch);
    }

    Store::init(
        &arguments.store,
        &Passphrase::new(passphrase.to_vec()),
        &Argon2Params::DEFAULT,
    )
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

/// Moves the secret the reader returned into the [`SecretString`] the store
/// seals, with no plain copy in between (C11).
///
/// The bytes stay in zeroizing memory from the read to the seal: the reader
/// returns a zeroizing buffer, [`String::from_utf8`] reuses that buffer's
/// allocation instead of copying it, and the [`SecretString`] the string moves
/// into zeroizes it on drop. An invalid secret is refused by handing its bytes
/// back to a zeroizing buffer, so not even the refusal leaks them.
fn secret_string(mut secret: zeroize::Zeroizing<Vec<u8>>) -> Result<SecretString, StoreError> {
    match String::from_utf8(std::mem::take(&mut *secret)) {
        Ok(text) => Ok(SecretString::from(text)),
        Err(error) => {
            let _invalid = zeroize::Zeroizing::new(error.into_bytes());
            Err(StoreError::InvalidEntry {
                reason: "the secret is not valid UTF-8".to_string(),
            })
        }
    }
}

/// Prompts and reads one sensitive line, without echo.
fn read_sensitive_line(prompt: &str) -> Result<zeroize::Zeroizing<Vec<u8>>, StoreError> {
    tty::show_prompt(prompt)?;
    tty::read_sensitive_line()
}

/// Marks this process non-dumpable before it holds any key material.
fn mark_process_non_dumpable() -> Result<(), StoreError> {
    crate::hardening::make_process_non_dumpable().map_err(|source| StoreError::Hardening { source })
}
