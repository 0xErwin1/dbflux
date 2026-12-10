//! Algorithm suites (README "Suite").

numeric_enum! {
    /// A suite fixes every algorithm. There is no negotiation.
    Suite, UnknownSuite, {
        /// XChaCha20-Poly1305, Ed25519, HPKE X25519/HKDF-SHA256/ChaCha20-Poly1305, HKDF-SHA256, SHA-256.
        V1 = 1,
    }
}

#[cfg(test)]
mod tests;
