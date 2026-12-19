# Release signing public key

`dbflux-release-signing.asc` is the armored OpenPGP **public** key that verifies
`SHA256SUMS.asc`, the detached signature on the `SHA256SUMS` published with
`dbflux-server` and `dbflux-agent` (docs/RELEASE.md § Headless server signing).
`scripts/setup-headless-server.sh` reads it from here and refuses to install a
signed release without it.

The file is **not in the repository yet**: the maintainer exports it from the
dedicated signing subkey and commits it, and nobody else adds key material here.
It holds public key material only, never a private key or a revocation
secret. Never put a private key in this directory.

To replace the key (rotation or revocation) see docs/RELEASE.md.
