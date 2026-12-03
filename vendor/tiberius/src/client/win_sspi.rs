//! Native Windows SSPI (Negotiate / Kerberos) authentication for TDS integrated
//! security.
//!
//! Unlike the `winauth` crate's `NtlmSspiBuilder` (which hardcodes the `"NTLM"`
//! security package), this module acquires credentials against the Windows
//! `"Negotiate"` (SPNEGO) security package via `secur32.dll`. On Active
//! Directory domains with a valid `MSSQLSvc/...` SPN, Windows SSPI negotiates
//! Kerberos directly and verifies mutual authentication; on standalone or
//! workgroup hosts without a KDC, `"Negotiate"` falls back cleanly just as
//! Microsoft's ODBC and SqlClient drivers do.

use std::ffi::{c_void, OsString};
use std::io;
use std::net::IpAddr;
use std::os::windows::ffi::OsStringExt;
use std::ptr;
use std::slice;

use windows_sys::Win32::Foundation::{
    SEC_E_OK, SEC_I_COMPLETE_AND_CONTINUE, SEC_I_COMPLETE_NEEDED, SEC_I_CONTINUE_NEEDED,
};
use windows_sys::Win32::Networking::WinSock::{
    FreeAddrInfoW, GetAddrInfoW, ADDRINFOW, AI_CANONNAME,
};
use windows_sys::Win32::Security::Authentication::Identity::{
    AcquireCredentialsHandleW, CompleteAuthToken, DeleteSecurityContext, FreeContextBuffer,
    FreeCredentialsHandle, InitializeSecurityContextW, SecBuffer, SecBufferDesc,
    ISC_REQ_ALLOCATE_MEMORY, ISC_REQ_CONFIDENTIALITY, ISC_REQ_CONNECTION, ISC_REQ_INTEGRITY,
    ISC_REQ_MUTUAL_AUTH, ISC_REQ_REPLAY_DETECT, ISC_REQ_SEQUENCE_DETECT, NEGOSSP_NAME_W,
    SECBUFFER_TOKEN, SECBUFFER_VERSION, SECPKG_CRED_OUTBOUND, SECURITY_NATIVE_DREP,
};
use windows_sys::Win32::Security::Credentials::SecHandle;

const CONTEXT_REQ_FLAGS: u32 = ISC_REQ_ALLOCATE_MEMORY
    | ISC_REQ_CONFIDENTIALITY
    | ISC_REQ_INTEGRITY
    | ISC_REQ_REPLAY_DETECT
    | ISC_REQ_SEQUENCE_DETECT
    | ISC_REQ_CONNECTION
    | ISC_REQ_MUTUAL_AUTH;

pub(crate) enum SspiStep {
    /// Handshake needs another round-trip; caller must send these bytes to the
    /// server and feed the server's next SSPI token back into [`WinSspiClient::step`].
    Continue(Vec<u8>),
    /// Client-side SSPI context is complete. If `Some(bytes)`, those final bytes
    /// must still be sent to the server; if `None`, no further token is sent
    /// (for example after verifying a Kerberos mutual-auth AP-REP).
    Complete(Option<Vec<u8>>),
}

struct CredHandleGuard(SecHandle);

impl Drop for CredHandleGuard {
    fn drop(&mut self) {
        unsafe {
            FreeCredentialsHandle(&self.0);
        }
    }
}

struct CtxtHandleGuard(SecHandle);

impl Drop for CtxtHandleGuard {
    fn drop(&mut self) {
        unsafe {
            DeleteSecurityContext(&self.0);
        }
    }
}

struct AllocatedSecBuffer(*mut c_void);

impl Drop for AllocatedSecBuffer {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                FreeContextBuffer(self.0);
            }
        }
    }
}

struct AddrInfoGuard(*mut ADDRINFOW);

impl Drop for AddrInfoGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                FreeAddrInfoW(self.0);
            }
        }
    }
}

/// Resolves a host name to its canonical FQDN via `GetAddrInfoW(AI_CANONNAME)`
/// for Kerberos SPN construction, matching Microsoft's SQL Server drivers.
///
/// Leaves loopback aliases, raw IP addresses, and empty strings untouched, and
/// falls back to the input verbatim if DNS canonicalization fails.
pub(crate) fn canonicalize_spn_host(host: &str) -> String {
    let trimmed = host.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("localhost")
        || trimmed == "."
        || trimmed.parse::<IpAddr>().is_ok()
    {
        return trimmed.to_string();
    }

    let wide_host: Vec<u16> = trimmed.encode_utf16().chain(Some(0)).collect();
    let hints = ADDRINFOW {
        ai_flags: AI_CANONNAME as i32,
        ..Default::default()
    };
    let mut result: *mut ADDRINFOW = ptr::null_mut();

    let status = unsafe { GetAddrInfoW(wide_host.as_ptr(), ptr::null(), &hints, &mut result) };
    if status != 0 || result.is_null() {
        return trimmed.to_string();
    }

    let _guard = AddrInfoGuard(result);
    let canon_ptr = unsafe { (*result).ai_canonname };
    if canon_ptr.is_null() {
        return trimmed.to_string();
    }

    let canon = unsafe {
        let mut len = 0usize;
        while *canon_ptr.add(len) != 0 {
            len += 1;
        }
        OsString::from_wide(slice::from_raw_parts(canon_ptr, len))
            .to_string_lossy()
            .into_owned()
    };

    if canon.is_empty() {
        trimmed.to_string()
    } else {
        canon
    }
}

pub(crate) struct WinSspiClient {
    cred: CredHandleGuard,
    ctx: Option<CtxtHandleGuard>,
    target_spn_wide: Vec<u16>,
    target_spn: String,
}

impl WinSspiClient {
    pub(crate) fn new(target_spn: &str) -> io::Result<Self> {
        let mut cred_handle = SecHandle::default();
        let mut expiry = 0i64;

        let ret = unsafe {
            AcquireCredentialsHandleW(
                ptr::null(),
                NEGOSSP_NAME_W,
                SECPKG_CRED_OUTBOUND,
                ptr::null(),
                ptr::null(),
                None,
                ptr::null(),
                &mut cred_handle,
                &mut expiry,
            )
        };

        if ret != SEC_E_OK {
            return Err(sspi_error(
                "AcquireCredentialsHandleW(Negotiate)",
                ret,
                target_spn,
            ));
        }

        let target_spn_wide = if target_spn.is_empty() {
            Vec::new()
        } else {
            target_spn.encode_utf16().chain(Some(0)).collect()
        };

        Ok(Self {
            cred: CredHandleGuard(cred_handle),
            ctx: None,
            target_spn_wide,
            target_spn: target_spn.to_string(),
        })
    }

    pub(crate) fn step(&mut self, server_token: Option<&[u8]>) -> io::Result<SspiStep> {
        let mut new_ctx = SecHandle::default();
        let (ph_context, ph_new_context) = match self.ctx.as_mut() {
            Some(existing) => (
                &existing.0 as *const SecHandle,
                &mut existing.0 as *mut SecHandle,
            ),
            None => (ptr::null(), &mut new_ctx as *mut SecHandle),
        };

        let mut in_buf = SecBuffer {
            cbBuffer: server_token.map(|b| b.len() as u32).unwrap_or(0),
            BufferType: SECBUFFER_TOKEN,
            pvBuffer: server_token
                .map(|b| b.as_ptr() as *mut c_void)
                .unwrap_or(ptr::null_mut()),
        };
        let in_desc = SecBufferDesc {
            ulVersion: SECBUFFER_VERSION,
            cBuffers: 1,
            pBuffers: &mut in_buf,
        };
        let p_input = if server_token.is_some() {
            &in_desc as *const SecBufferDesc
        } else {
            ptr::null()
        };

        let mut out_buf = SecBuffer {
            cbBuffer: 0,
            BufferType: SECBUFFER_TOKEN,
            pvBuffer: ptr::null_mut(),
        };
        let mut out_desc = SecBufferDesc {
            ulVersion: SECBUFFER_VERSION,
            cBuffers: 1,
            pBuffers: &mut out_buf,
        };

        let target_name_ptr = if self.target_spn_wide.is_empty() {
            ptr::null()
        } else {
            self.target_spn_wide.as_ptr()
        };

        let mut attrs = 0u32;
        let mut expiry = 0i64;

        let ret = unsafe {
            InitializeSecurityContextW(
                &self.cred.0,
                ph_context,
                target_name_ptr,
                CONTEXT_REQ_FLAGS,
                0,
                SECURITY_NATIVE_DREP,
                p_input,
                0,
                ph_new_context,
                &mut out_desc,
                &mut attrs,
                &mut expiry,
            )
        };

        let _allocated = AllocatedSecBuffer(out_buf.pvBuffer);

        let is_success = matches!(
            ret,
            SEC_E_OK
                | SEC_I_CONTINUE_NEEDED
                | SEC_I_COMPLETE_NEEDED
                | SEC_I_COMPLETE_AND_CONTINUE
        );

        if !is_success {
            return Err(sspi_error(
                "InitializeSecurityContextW(Negotiate)",
                ret,
                &self.target_spn,
            ));
        }

        if self.ctx.is_none() {
            self.ctx = Some(CtxtHandleGuard(new_ctx));
        }

        if matches!(ret, SEC_I_COMPLETE_NEEDED | SEC_I_COMPLETE_AND_CONTINUE) {
            if let Some(ref ctx) = self.ctx {
                let complete_ret = unsafe { CompleteAuthToken(&ctx.0, &out_desc) };
                if complete_ret != SEC_E_OK {
                    return Err(sspi_error("CompleteAuthToken", complete_ret, &self.target_spn));
                }
            }
        }

        let token_bytes = if !out_buf.pvBuffer.is_null() && out_buf.cbBuffer > 0 {
            unsafe { slice::from_raw_parts(out_buf.pvBuffer as *const u8, out_buf.cbBuffer as usize) }
                .to_vec()
        } else {
            Vec::new()
        };

        match ret {
            SEC_I_CONTINUE_NEEDED | SEC_I_COMPLETE_AND_CONTINUE => {
                Ok(SspiStep::Continue(token_bytes))
            }
            SEC_E_OK | SEC_I_COMPLETE_NEEDED => {
                if token_bytes.is_empty() {
                    Ok(SspiStep::Complete(None))
                } else {
                    Ok(SspiStep::Complete(Some(token_bytes)))
                }
            }
            _ => unreachable!("checked above"),
        }
    }
}

fn sspi_error(call: &str, hresult: i32, target_spn: &str) -> io::Error {
    let code = hresult as u32;
    let hint = match code {
        0x8009_0303 => " (SEC_E_TARGET_UNKNOWN: verify the SQL Server SPN is registered in Active Directory)",
        0x8009_030C => " (SEC_E_LOGON_DENIED: Windows logon was denied)",
        0x8009_030E => " (SEC_E_NO_CREDENTIALS: no valid Kerberos/Windows credentials available for the current user)",
        0x8009_0311 => " (SEC_E_NO_AUTHENTICATING_AUTHORITY: could not contact a domain controller / KDC)",
        0x8009_0322 => " (SEC_E_WRONG_PRINCIPAL: target SPN does not match the SQL Server service account)",
        0x8009_0324 => " (SEC_E_TIME_SKEW: client and server clocks differ too much for Kerberos)",
        _ => "",
    };
    let os_msg = io::Error::from_raw_os_error(hresult);
    let spn_part = if target_spn.is_empty() {
        String::new()
    } else {
        format!(" [SPN: {target_spn}]")
    };
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("Windows SSPI {call} failed with 0x{code:08X}{hint}{spn_part}: {os_msg}"),
    )
}
