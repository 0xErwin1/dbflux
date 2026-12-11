/// A self-signed EC certificate (P-256) that `native_tls` accepts as a root
/// CA and, with [`TEST_CLIENT_KEY_PEM`], as a client identity. Used only by local test servers.
pub(crate) const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBhzCCAS2gAwIBAgIUfDqUB953evSPLrRZKIAd1X3MCjYwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOREJGbHV4IFRlc3QgQ0EwHhcNMjYwNzE0MDA1MjIyWhcNMzYw\nNzExMDA1MjIyWjAZMRcwFQYDVQQDDA5EQkZsdXggVGVzdCBDQTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABOFT5ZRd/rfnrUqTlNwrr9re7uketQQVH75KLhtCI+20\nw/mw4zpxD6qN0stYTUGGgBIlEHLqiCst1FRYEW/SCcGjUzBRMB0GA1UdDgQWBBRE\nfkCdgdaJ5XNuMH8foiUchEXQSzAfBgNVHSMEGDAWgBREfkCdgdaJ5XNuMH8foiUc\nhEXQSzAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIQD7tjjn6DCZ\nns9mSa35tCapkZPLQOL3lwhXI/9yZDr7WQIgejmcfurHGyGi88nkFtU3kvppcPU6\niDUm/dkd5PZo3ck=\n-----END CERTIFICATE-----\n";

pub(crate) const TEST_CLIENT_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgZmGGhghb5mjXoMRq\nSIgHgMKHiGoK1t5+k0wO/C8gYC6hRANCAAThU+WUXf63561Kk5TcK6/a3u7pHrUE\nFR++Si4bQiPttMP5sOM6cQ+qjdLLWE1BhoASJRBy6ogrLdRUWBFv0gnB\n-----END PRIVATE KEY-----\n";

/// A self-signed EC certificate (P-256) valid only for
/// `DNS:db.tunnel.test`, with [`TUNNEL_TEST_KEY_PEM`] as its key. Serves the
/// tunnel-seam tests: a connection that dials 127.0.0.1 but must verify the
/// profile's hostname succeeds against it, and one that verifies 127.0.0.1
/// fails. Used only by local test servers.
pub(crate) const TUNNEL_TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBrzCCAVagAwIBAgIUF/I8WyVhEBzuC32xv8NsN21d6dgwCgYIKoZIzj0EAwIw\nIDEeMBwGA1UEAwwVREJGbHV4IFR1bm5lbCBUZXN0IENBMB4XDTI2MTIxMDIwNDQ0\nNVoXDTQ2MTIwNTIwNDQ0NVowIDEeMBwGA1UEAwwVREJGbHV4IFR1bm5lbCBUZXN0\nIENBMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEh+GDPKlaTGzews3uEzsQ9XnM\nomPsdIW165qrz8KcAnwXtWtZV3sB8sN3KAKmu0PPn+pTRSIGFABQ4QEhqJRyNqNu\nMGwwHQYDVR0OBBYEFNB00x+qcSsoKPRqqqNtyfevMn1sMB8GA1UdIwQYMBaAFNB0\n0x+qcSsoKPRqqqNtyfevMn1sMA8GA1UdEwEB/wQFMAMBAf8wGQYDVR0RBBIwEIIO\nZGIudHVubmVsLnRlc3QwCgYIKoZIzj0EAwIDRwAwRAIgFseDdF2g4ugVu4cl/Qs9\nEfYVuh5DGITyH8NcL1Y4mBgCIAkGYfGGqCqVAIBH/MbQXz5wY5s5VRIh5emsku5Z\n0Pwv\n-----END CERTIFICATE-----\n";

pub(crate) const TUNNEL_TEST_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgEoc7GMABfEqL245U\nFTeiCtGp5ev7k/bx6xecTe0iEEqhRANCAASH4YM8qVpMbN7Cze4TOxD1ecyiY+x0\nhbXrmqvPwpwCfBe1a1lXewHyw3coAqa7Q8+f6lNFIgYUAFDhASGolHI2\n-----END PRIVATE KEY-----\n";
