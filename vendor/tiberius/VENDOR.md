# Vendored `tiberius`

This directory is the published `tiberius` 0.13.0 crate with local patches for
native Windows Kerberos / SPNEGO (`Negotiate`) integrated authentication.

- Upstream: [`tiberius` 0.13.0 on crates.io](https://crates.io/crates/tiberius/0.13.0)
- License: MIT OR Apache-2.0; see `LICENSE-MIT.txt` and `LICENSE-APACHE.txt`.
- Archive SHA-256: `e07324791de2bdaed058af4aa433a0b5ec5c0beac407a9797419c19805df2415` (the checksum recorded in `Cargo.lock` for 0.13.0).

## Why vendor

Upstream `tiberius` 0.13.0 implements Windows `AuthMethod::Integrated` through
the `winauth` crate (`NtlmSspiBuilder`), which hardcodes the `"NTLM"` security
package and expects a fixed two-leg NTLM challenge-response. It cannot
negotiate Kerberos via Windows SSPI (`"Negotiate"` / SPNEGO), rejects Kerberos
mutual-authentication responses where `InitializeSecurityContextW` completes
with no further outgoing token, truncates SSPI blobs >= 65535 bytes instead of
populating `cbSSPILong`, and derives `MSSQLSvc/<host>:1434` instead of
`MSSQLSvc/<host>:<instance>` for named instances.

## Local patch list

- `Cargo.toml`: adds the `win-sspi` feature backed by `windows-sys` (`0.61`,
  already in the workspace lockfile) on Windows targets, trims `examples/` and
  `tests/` targets that are not vendored, and appends `[workspace]` so Cargo
  treats this directory as a standalone patched crate.
- `src/client/win_sspi.rs`: native Windows SSPI client calling
  `AcquireCredentialsHandleW` with `"Negotiate"` (`NEGOSSP_NAME_W`),
  `InitializeSecurityContextW` with `ISC_REQ_MUTUAL_AUTH`,
  `CompleteAuthToken`, and `GetAddrInfoW(AI_CANONNAME)` SPN host
  canonicalization.
- `src/client/auth.rs`, `src/client/config.rs`, `src/tds/context.rs`,
  `src/tds/codec/header.rs`: enables `AuthMethod::Integrated` and
  `PacketHeader::sspi` under `win-sspi`, adds `Config::server_spn` /
  `ConfigBuilder::server_spn` and ADO/JDBC `ServerSPN=` + `Trusted_Connection=`
  support, and derives named-instance SPNs as `MSSQLSvc/<host>:<instance>`.
- `src/tds/stream/token.rs`, `src/client/connection.rs`: adds
  `flush_sspi_or_done` and a multi-round SSPI loop under `win-sspi` that handles
  single-leg Kerberos, Kerberos mutual-auth (`SSPI` + `LOGINACK` + `DONE` in one
  TDS reply), and multi-leg SPNEGO/NTLM negotiation.
- `src/tds/codec/login.rs`: sets `cbSSPI = 0xFFFF` and populates `cbSSPILong`
  per MS-TDS 2.2.6.4 when an SSPI token is >= 65535 bytes (large Active
  Directory Kerberos PACs).

## Refreshing

When upstream `tiberius` ships native Windows `Negotiate` / Kerberos SSPI,
`cbSSPILong`, and `server_spn` support, remove this directory and its
`[patch.crates-io]` entry from the root `Cargo.toml`.
