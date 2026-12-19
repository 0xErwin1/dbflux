# Vendored `mysql`

This directory is the complete published `mysql` 28.0.0 crate with one local patch. The crate could only dial its own TCP or local socket; the patch adds constructors over a stream the caller already connected, and TLS over a socket pair.

- Upstream: [`mysql` 28.0.0 on crates.io](https://crates.io/crates/mysql/28.0.0), from the crates.io registry archive `mysql-28.0.0.crate`.
- License: MIT OR Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.
- Archive SHA-256: `4a732193888328fc060ab901c0ed1355521267a51ffbfd9a0b3786434c6b8e7f` (the checksum `Cargo.lock` recorded for 28.0.0 before the patch). The manifest (`Cargo.toml`, `Cargo.toml.orig`), `Cargo.lock` and `.cargo_vcs_info.json` are the published ones; no manifest adjustment is carried.
- Wiring: `[patch.crates-io]` in the root `Cargo.toml`, and `exclude` there so `--workspace` runs do not build or test the crate as a member.

## Why

The headless daemon opens no local TCP listener (C6): an SSH tunnel or a proxy hands the driver an in-process stream. A proxy leaves a connected `TcpStream`, an SSH channel leaves one end of a socket pair. The crate's TLS wrappers only exist for a `net::TcpStream`, and it deliberately skips TLS on a unix socket (a server's local socket is trusted), so a socket pair needs its own stream variant that is secured when TLS is requested; otherwise it would silently stay in clear. `Conn::new_with_tcp_stream` and `Conn::new_with_unix_stream` skip the dial and the swap for a local socket the crate does in `Conn::new`; the host option still names the real server, so `VERIFY_IDENTITY` checks the certificate against it. The unix variant is built only with the `rustls` feature, the one DBFlux uses.

## Patch size

132 lines added, 0 removed, in 3 files. Nothing else differs from the published crate.

## Build metadata

Besides the source diff below, `Cargo.toml` ends with a
`[package.metadata.cargo-machete]` section that ignores `flate2`. The crate
selects `flate2` only through its `minimal` and `minimal-rust` features, so
cargo-machete reports it as unused. The section changes no build.

## Exact diff

```diff
--- a/src/io/mod.rs
+++ b/src/io/mod.rs
@@ -38,6 +38,8 @@
     #[cfg(windows)]
     SocketStream(BufStream<np::PipeClient>),
     TcpStream(TcpStream),
+    #[cfg(all(unix, feature = "rustls"))]
+    ProvidedStream(ProvidedStream),
 }
 
 impl Stream {
@@ -136,9 +138,41 @@
     }
 
     pub fn is_insecure(&self) -> bool {
+        #[cfg(all(unix, feature = "rustls"))]
+        if matches!(self, Stream::ProvidedStream(ProvidedStream::Insecure(_))) {
+            return true;
+        }
         matches!(self, Stream::TcpStream(TcpStream::Insecure(_)))
     }
 
+    /// DBFlux patch: wraps a stream the caller connected.
+    pub fn provided_tcp(
+        stream: net::TcpStream,
+        read_timeout: Option<Duration>,
+        write_timeout: Option<Duration>,
+    ) -> MyResult<Stream> {
+        stream.set_read_timeout(read_timeout)?;
+        stream.set_write_timeout(write_timeout)?;
+        Ok(Stream::TcpStream(TcpStream::Insecure(BufStream::new(
+            stream,
+        ))))
+    }
+
+    /// DBFlux patch: wraps a socket pair end the caller connected. Unlike a
+    /// local server socket it is secured when TLS is requested.
+    #[cfg(all(unix, feature = "rustls"))]
+    pub fn provided_unix(
+        stream: unix::net::UnixStream,
+        read_timeout: Option<Duration>,
+        write_timeout: Option<Duration>,
+    ) -> MyResult<Stream> {
+        stream.set_read_timeout(read_timeout)?;
+        stream.set_write_timeout(write_timeout)?;
+        Ok(Stream::ProvidedStream(ProvidedStream::Insecure(
+            BufStream::new(stream),
+        )))
+    }
+
     pub fn is_socket(&self) -> bool {
         matches!(self, Stream::SocketStream(_))
     }
@@ -158,6 +192,8 @@
         match self {
             Stream::SocketStream(stream) => stream.get_ref().as_raw_fd(),
             Stream::TcpStream(stream) => stream.as_raw_fd(),
+            #[cfg(feature = "rustls")]
+            Stream::ProvidedStream(stream) => stream.as_raw_fd(),
         }
     }
 }
@@ -195,3 +231,32 @@
         }
     }
 }
+
+/// DBFlux patch: a socket pair end supplied by the caller, in clear or
+/// wrapped in TLS.
+#[cfg(all(unix, feature = "rustls"))]
+#[derive(Read, Write)]
+pub enum ProvidedStream {
+    Secure(BufStream<Box<rustls::StreamOwned<rustls::ClientConnection, unix::net::UnixStream>>>),
+    Insecure(BufStream<unix::net::UnixStream>),
+}
+
+#[cfg(all(unix, feature = "rustls"))]
+impl AsRawFd for ProvidedStream {
+    fn as_raw_fd(&self) -> RawFd {
+        match self {
+            ProvidedStream::Secure(stream) => stream.get_ref().get_ref().as_raw_fd(),
+            ProvidedStream::Insecure(stream) => stream.get_ref().as_raw_fd(),
+        }
+    }
+}
+
+#[cfg(all(unix, feature = "rustls"))]
+impl fmt::Debug for ProvidedStream {
+    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
+        match *self {
+            ProvidedStream::Secure(ref s) => write!(f, "Provided secure stream {:?}", s),
+            ProvidedStream::Insecure(ref s) => write!(f, "Provided insecure stream {:?}", s),
+        }
+    }
+}
--- a/src/io/tls/rustls_io.rs
+++ b/src/io/tls/rustls_io.rs
@@ -17,6 +17,9 @@
 };
 use rustls_pemfile::certs;
 
+#[cfg(unix)]
+use crate::io::ProvidedStream;
+
 use crate::{
     error::tls::TlsError,
     io::{Stream, TcpStream},
@@ -97,6 +100,22 @@
                 }
                 TcpStream::Secure(_) => Ok(Stream::TcpStream(tcp_stream)),
             },
+            #[cfg(unix)]
+            Stream::ProvidedStream(provided) => match provided {
+                ProvidedStream::Insecure(insecure_stream) => {
+                    let inner = insecure_stream
+                        .into_inner()
+                        .map_err(io::Error::from)
+                        .unwrap();
+                    let conn =
+                        rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();
+                    let secure_stream = rustls::StreamOwned::new(conn, inner);
+                    Ok(Stream::ProvidedStream(ProvidedStream::Secure(
+                        BufStream::new(Box::new(secure_stream)),
+                    )))
+                }
+                ProvidedStream::Secure(_) => Ok(Stream::ProvidedStream(provided)),
+            },
             _ => unreachable!(),
         }
     }
--- a/src/conn/mod.rs
+++ b/src/conn/mod.rs
@@ -415,6 +415,54 @@
         Ok(conn)
     }
 
+    /// Creates new `Conn` over a TCP stream the caller has already connected
+    /// (DBFlux patch).
+    ///
+    /// Nothing is dialled and the connection is never swapped for a local
+    /// socket. Host and TLS options still decide how the server is verified,
+    /// so the host names the server the stream leads to.
+    pub fn new_with_tcp_stream<T, E>(opts: T, stream: std::net::TcpStream) -> Result<Conn>
+    where
+        Opts: TryFrom<T, Error = E>,
+        crate::Error: From<E>,
+    {
+        let opts = Opts::try_from(opts)?;
+        let stream = Stream::provided_tcp(
+            stream,
+            opts.get_read_timeout().cloned(),
+            opts.get_write_timeout().cloned(),
+        )?;
+        Conn::new_over_stream(opts, stream)
+    }
+
+    /// Like `new_with_tcp_stream`, over one end of a socket pair. TLS is
+    /// applied when the options ask for it, unlike a server's local socket
+    /// (DBFlux patch).
+    #[cfg(all(unix, feature = "rustls"))]
+    pub fn new_with_unix_stream<T, E>(opts: T, stream: std::os::unix::net::UnixStream) -> Result<Conn>
+    where
+        Opts: TryFrom<T, Error = E>,
+        crate::Error: From<E>,
+    {
+        let opts = Opts::try_from(opts)?;
+        let stream = Stream::provided_unix(
+            stream,
+            opts.get_read_timeout().cloned(),
+            opts.get_write_timeout().cloned(),
+        )?;
+        Conn::new_over_stream(opts, stream)
+    }
+
+    fn new_over_stream(opts: Opts, stream: Stream) -> Result<Conn> {
+        let mut conn = Conn(Box::new(ConnInner::empty(opts)));
+        conn.0.stream = Some(MySyncFramed::new(stream));
+        conn.connect()?;
+        for cmd in conn.0.opts.get_init() {
+            conn.query_drop(cmd)?;
+        }
+        Ok(conn)
+    }
+
     fn exec_com_reset_connection(&mut self) -> Result<()> {
         self.write_command(Command::COM_RESET_CONNECTION, &[])?;
         let packet = self.read_packet()?;
```

## Removing it

The patch is meant to go away: once the equivalent entry point is published upstream, delete this directory and its `[patch.crates-io]` and `exclude` entries, and point the driver at the released version. To refresh to a newer upstream release, copy the published crate over this directory and re-apply the diff above.
