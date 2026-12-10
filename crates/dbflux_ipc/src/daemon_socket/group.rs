//! Group names for the sockets socket activation creates (C10').
//!
//! The daemon unit gives the agent socket a dedicated group (`SocketGroup=`), and
//! the daemon must check that group instead of trusting whatever the socket file
//! happens to say: a socket in an unexpected group is reachable by users the unit
//! did not intend, or unreachable by the ones it did. The configuration names the
//! group, so the daemon resolves that name once at startup and pins the number.

use std::io;

use super::DaemonSocketError;

/// The largest NSS buffer this lookup grows to before giving up.
const MAX_LOOKUP_BUFFER: usize = 1 << 20;

/// The number of a group name, as this host resolves it.
///
/// A name this host does not know is refused, so a unit and a configuration that
/// disagree cannot start a daemon that checks nothing.
#[expect(
    unsafe_code,
    reason = "libc FFI: `getgrnam_r` is the only way to resolve a group name, and its buffer \
              protocol (a caller-owned struct and buffer, an out-pointer) has no safe wrapper in \
              this crate"
)]
pub fn resolve_group_gid(name: &str) -> Result<u32, DaemonSocketError> {
    let group_name = std::ffi::CString::new(name).map_err(|_| DaemonSocketError::UnknownGroup {
        name: name.to_string(),
    })?;

    let mut buffer_length = 1024usize;
    loop {
        let mut buffer = vec![0 as libc::c_char; buffer_length];
        let mut group = std::mem::MaybeUninit::<libc::group>::uninit();
        let mut found: *mut libc::group = std::ptr::null_mut();

        // SAFETY: `getgrnam_r` fills the caller's `group` struct and buffer and
        // writes a pointer to the result; the pointers are valid for the call, the
        // buffer length matches its allocation, and nothing is read that the call
        // did not write.
        let status = unsafe {
            libc::getgrnam_r(
                group_name.as_ptr(),
                group.as_mut_ptr(),
                buffer.as_mut_ptr(),
                buffer_length,
                &mut found,
            )
        };

        if status == 0 {
            if found.is_null() {
                return Err(DaemonSocketError::UnknownGroup {
                    name: name.to_string(),
                });
            }
            // SAFETY: `status == 0` and a non-null `found` mean `getgrnam_r`
            // initialised `group` and pointed at it.
            let group = unsafe { group.assume_init() };
            return Ok(group.gr_gid);
        }

        if status == libc::ERANGE && buffer_length < MAX_LOOKUP_BUFFER {
            buffer_length = buffer_length.saturating_mul(4).min(MAX_LOOKUP_BUFFER);
            continue;
        }

        return Err(DaemonSocketError::GroupLookupFailed {
            name: name.to_string(),
            source: io::Error::from_raw_os_error(status),
        });
    }
}
