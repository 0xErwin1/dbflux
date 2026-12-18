# Vendored `postgres`

This directory is the complete published `postgres` 0.19.14 crate with one local patch. The sync client could only dial its own socket; the patch adds the two entry points that take a stream the caller already connected.

- Upstream: [`postgres` 0.19.14 on crates.io](https://crates.io/crates/postgres/0.19.14), from the crates.io registry archive `postgres-0.19.14.crate`.
- License: MIT OR Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.
- Archive SHA-256: `33ad20e0aa0b24f5a394eab4f78c781d248982b22b25cecc7e3aa46a681605bd` (the checksum `Cargo.lock` recorded for 0.19.14 before the patch). The manifest (`Cargo.toml`, `Cargo.toml.orig`), `Cargo.lock` and `.cargo_vcs_info.json` are the published ones; no manifest adjustment is carried.
- Wiring: `[patch.crates-io]` in the root `Cargo.toml`, and `exclude` there so `--workspace` runs do not build or test the crate as a member.

## Why

The headless daemon opens no local TCP listener (C6): an SSH tunnel or a proxy hands the driver an in-process stream, never a `127.0.0.1` port that any local uid could use to reach the database past policy, confirmation, approvals and audit. `tokio-postgres` already has `Config::connect_raw` and `CancelToken::cancel_query_raw`, and the sync `Connection` already erases the stream type, but the sync `Config::connect` and `CancelToken::cancel_query` only dial a `Socket` themselves. The patch exposes the same two operations on the sync crate. TLS is negotiated by the caller's `TlsConnect` over the provided stream, so the server name it was built with is the real database host and the certificate is verified against it end to end.

## Patch size

44 lines added, 1 removed, in 2 files. Nothing else differs from the published crate.

## Exact diff

```diff
--- a/src/config.rs
+++ b/src/config.rs
@@ -11,6 +11,7 @@
 use std::str::FromStr;
 use std::sync::Arc;
 use std::time::Duration;
+use tokio::io::{AsyncRead, AsyncWrite};
 use tokio::runtime;
 #[doc(inline)]
 pub use tokio_postgres::config::{
@@ -466,6 +467,30 @@
 
         let connection = Connection::new(runtime, connection, self.notice_callback.clone());
         Ok(Client::new(connection, client))
+    }
+
+    /// Opens a connection to a PostgreSQL database over a stream the caller
+    /// has already connected.
+    ///
+    /// DBFlux patch: the stream is the whole transport, so nothing is dialled
+    /// from the host list. `tls` negotiates over `stream` according to the
+    /// configured `sslmode`.
+    pub fn connect_raw<S, T>(&self, stream: S, tls: T) -> Result<Client, Error>
+    where
+        S: AsyncRead + AsyncWrite + Unpin + 'static + Send,
+        T: TlsConnect<S> + 'static + Send,
+        T::Stream: Send,
+        T::Future: Send,
+    {
+        let runtime = runtime::Builder::new_current_thread()
+            .enable_all()
+            .build()
+            .unwrap(); // FIXME don't unwrap
+
+        let (client, connection) = runtime.block_on(self.config.connect_raw(stream, tls))?;
+
+        let connection = Connection::new(runtime, connection, self.notice_callback.clone());
+        Ok(Client::new(connection, client))
     }
 }
 
--- a/src/cancel_token.rs
+++ b/src/cancel_token.rs
@@ -1,5 +1,6 @@
+use tokio::io::{AsyncRead, AsyncWrite};
 use tokio::runtime;
-use tokio_postgres::tls::MakeTlsConnect;
+use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
 use tokio_postgres::{Error, Socket};
 
 /// The capability to request cancellation of in-progress queries on a
@@ -32,4 +33,21 @@
             .unwrap() // FIXME don't unwrap
             .block_on(self.0.cancel_query(tls))
     }
+
+    /// Like `cancel_query`, but sends the request over a stream the caller has
+    /// already connected to the server instead of dialling a new connection.
+    ///
+    /// DBFlux patch: lets a cancel travel through the same transport as the
+    /// connection it cancels.
+    pub fn cancel_query_raw<S, T>(&self, stream: S, tls: T) -> Result<(), Error>
+    where
+        S: AsyncRead + AsyncWrite + Unpin,
+        T: TlsConnect<S>,
+    {
+        runtime::Builder::new_current_thread()
+            .enable_all()
+            .build()
+            .unwrap() // FIXME don't unwrap
+            .block_on(self.0.cancel_query_raw(stream, tls))
+    }
 }
```

## Removing it

The patch is meant to go away: once the equivalent entry point is published upstream, delete this directory and its `[patch.crates-io]` and `exclude` entries, and point the driver at the released version. To refresh to a newer upstream release, copy the published crate over this directory and re-apply the diff above.
