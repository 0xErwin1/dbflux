//! A throwaway test PKI for the local test server: a CA and a leaf
//! certificate valid only for `DNS:db.tunnel.test`, with the leaf's private
//! key. The `mysql` crate verifies with rustls, which refuses a self-signed
//! certificate that is also the CA ("CaUsedAsEndEntity"), so the server needs a
//! real leaf. Used only by the local test server.

/// The CA the client trusts.
pub(super) const TUNNEL_TEST_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBqzCCAVGgAwIBAgIUQAZ0qKxAfcDZSWRc4txiPbcgwA8wCgYIKoZIzj0EAwIw\nIzEhMB8GA1UEAwwYREJGbHV4IFRyYW5zcG9ydCBUZXN0IENBMB4XDTI2MTIxODIy\nMjExMloXDTM2MTIxNTIyMjExMlowIzEhMB8GA1UEAwwYREJGbHV4IFRyYW5zcG9y\ndCBUZXN0IENBMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAElGOZwhe2SOmK9KVz\n1xu82aIlBjWFP69nJWAnvZ522v/Vfh2TDgck/4syV16MedxHi6fujDUpVwNa06J3\nS2rfeKNjMGEwHQYDVR0OBBYEFLrmM4UHWb2bF4G4c8r8LDMyVdjrMB8GA1UdIwQY\nMBaAFLrmM4UHWb2bF4G4c8r8LDMyVdjrMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0P\nAQH/BAQDAgEGMAoGCCqGSM49BAMCA0gAMEUCIQD4h9OuN6UaDPmYoXXRLFILtm4a\nnUxPaik/Ts8zK/4ewgIgGxjPZizGwB6Zm765JBVfD5ougXPAKbZHfGQDw4qe2/0=\n-----END CERTIFICATE-----\n";

/// The server's certificate, issued by the CA above.
pub(super) const TUNNEL_TEST_LEAF_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBzzCCAXagAwIBAgIUU/o+6D6mH8WxYy4G7VL/lA8Hh0YwCgYIKoZIzj0EAwIw\nIzEhMB8GA1UEAwwYREJGbHV4IFRyYW5zcG9ydCBUZXN0IENBMB4XDTI2MTIxODIy\nMjExMloXDTM2MTIxNTIyMjExMlowGTEXMBUGA1UEAwwOZGIudHVubmVsLnRlc3Qw\nWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAATnX+wMDb5CeaOuD6ZFw77vcOltRfd1\nscOkihjyDayK33DCYPq6YXKZ2JZsU6o7TrJQtk60Ra6KhIjzzYO61Rtbo4GRMIGO\nMBkGA1UdEQQSMBCCDmRiLnR1bm5lbC50ZXN0MAwGA1UdEwEB/wQCMAAwDgYDVR0P\nAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMB0GA1UdDgQWBBQOtH9CS4Zr\nCoWV7wc6k5dhm3mnAzAfBgNVHSMEGDAWgBS65jOFB1m9mxeBuHPK/CwzMlXY6zAK\nBggqhkjOPQQDAgNHADBEAiBKj+XsMuzDamBStD5RjGxbjKr6seRH9HS0r1psp+Ad\nngIgci7d8RwSiAM3+kWKu3T2VBN/2endh9a4tjmUjYDGO9c=\n-----END CERTIFICATE-----\n";

pub(super) const TUNNEL_TEST_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgbkP7XLg+l4ByoI7o\ngpmv/zgxwEtJHpd5Rk+jb5Bv4sqhRANCAATnX+wMDb5CeaOuD6ZFw77vcOltRfd1\nscOkihjyDayK33DCYPq6YXKZ2JZsU6o7TrJQtk60Ra6KhIjzzYO61Rtb\n-----END PRIVATE KEY-----\n";
