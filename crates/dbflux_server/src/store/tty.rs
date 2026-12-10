//! Reading secrets from a terminal, with the echo off, or from a named file
//! descriptor. Never from argv and never from a file path the caller names.

use std::io::Write;

use zeroize::Zeroizing;

use super::StoreError;

/// Whether stdin is a terminal the prompts can use.
pub(super) fn stdin_is_terminal() -> bool {
    #[expect(
        unsafe_code,
        reason = "`isatty` is a libc call with no safe wrapper; it only reads a descriptor flag"
    )]
    unsafe {
        libc::isatty(libc::STDIN_FILENO) == 1
    }
}

/// Prompts on stderr and reads one line from stdin with the echo turned off.
///
/// The terminal's original settings are restored before returning, even when
/// the read fails, and `TCSAFLUSH` discards whatever was typed ahead, so no
/// passphrase half sits in the terminal's buffer afterwards.
pub(super) fn read_sensitive_line() -> Result<Zeroizing<Vec<u8>>, StoreError> {
    let original = termios_of_stdin()?;

    let mut echo_off = original;
    // SAFETY: `termios` is a plain struct of flags; turning `ECHO` off is the
    // documented way to read a passphrase.
    echo_off.c_lflag &= !libc::ECHO;

    #[expect(
        unsafe_code,
        reason = "`tcsetattr` is a libc call with no safe wrapper; it applies the termios \
                  struct this function built and restores the original one after"
    )]
    unsafe {
        if libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, &echo_off) != 0 {
            return Err(io_error("cannot turn the terminal echo off"));
        }
    }

    let line = read_line_from_stdin();

    #[expect(
        unsafe_code,
        reason = "`tcsetattr` is a libc call with no safe wrapper; it restores the termios \
                  struct read at the start"
    )]
    unsafe {
        libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, &original);
    }

    let mut line = line?;
    strip_one_line_ending(&mut line);
    Ok(line)
}

/// The terminal settings of stdin, or the typed refusal when it is not a
/// terminal.
fn termios_of_stdin() -> Result<libc::termios, StoreError> {
    #[expect(
        unsafe_code,
        reason = "`tcgetattr` is a libc call with no safe wrapper; it fills the struct it is \
                  given and only reads a descriptor flag"
    )]
    unsafe {
        let mut termios = std::mem::MaybeUninit::uninit();
        if libc::tcgetattr(libc::STDIN_FILENO, termios.as_mut_ptr()) != 0 {
            return Err(StoreError::NotATerminal);
        }
        Ok(termios.assume_init())
    }
}

/// Reads one line, byte by byte, so no buffered reader can swallow input a
/// later prompt needs.
fn read_line_from_stdin() -> Result<Zeroizing<Vec<u8>>, StoreError> {
    let mut line = Zeroizing::new(Vec::new());
    let mut byte = [0u8; 1];

    loop {
        #[expect(
            unsafe_code,
            reason = "`read` is a libc call with no safe wrapper; it fills the one-byte buffer \
                      it is given"
        )]
        let read = unsafe { libc::read(libc::STDIN_FILENO, byte.as_mut_ptr().cast(), 1) };
        if read < 0 {
            return Err(io_error("cannot read from the terminal"));
        }
        if read == 0 {
            return Ok(line);
        }
        if byte[0] == b'\n' {
            return Ok(line);
        }
        line.push(byte[0]);
    }
}

/// Reads a secret from a named file descriptor, to its end.
///
/// The descriptor is borrowed, never owned, so the caller keeps control of its
/// lifetime. One trailing newline is removed: that is the convention of a
/// descriptor fed by a here-document or a credential pipe.
pub(super) fn read_secret_from_fd(fd: i32) -> Result<Zeroizing<Vec<u8>>, StoreError> {
    let mut secret = Zeroizing::new(Vec::new());
    let mut buffer = [0u8; 4096];

    loop {
        #[expect(
            unsafe_code,
            reason = "`read` is a libc call with no safe wrapper; it fills the buffer it is \
                      given"
        )]
        let read = unsafe { libc::read(fd, buffer.as_mut_ptr().cast(), buffer.len()) };
        if read < 0 {
            return Err(io_error("cannot read the secret from its file descriptor"));
        }
        if read == 0 {
            break;
        }
        let read = usize::try_from(read).unwrap_or(0);
        secret.extend_from_slice(
            buffer
                .get(..read)
                .ok_or_else(|| io_error("cannot read the secret from its file descriptor"))?,
        );
        if secret.len() > super::format::MAX_SECRET_BYTES {
            return Err(StoreError::SecretTooLarge {
                limit: super::format::MAX_SECRET_BYTES,
            });
        }
    }

    strip_one_line_ending(&mut secret);
    Ok(secret)
}

/// Removes one trailing newline, and one carriage return before it: the line
/// ending a terminal or a here-document adds, not part of the secret.
fn strip_one_line_ending(bytes: &mut Zeroizing<Vec<u8>>) {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
}

fn io_error(reason: &str) -> StoreError {
    let source = std::io::Error::last_os_error();
    StoreError::Io {
        path: std::path::PathBuf::from("/dev/stdin"),
        source: std::io::Error::new(source.kind(), format!("{reason}: {source}")),
    }
}

/// Flushes stderr so a prompt appears before the read blocks. A stderr that
/// cannot take the prompt means the operator sees nothing to answer, which is a
/// reason to refuse rather than read blind.
pub(super) fn show_prompt(prompt: &str) -> Result<(), StoreError> {
    let mut stderr = std::io::stderr().lock();
    writeln!(stderr, "{prompt}").map_err(|source| StoreError::Io {
        path: std::path::PathBuf::from("/dev/stderr"),
        source,
    })?;
    stderr.flush().map_err(|source| StoreError::Io {
        path: std::path::PathBuf::from("/dev/stderr"),
        source,
    })
}
