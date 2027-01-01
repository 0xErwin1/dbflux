# Headless server

`dbflux-server` is the DBFlux binary for a machine with no desktop. It carries
the commands that never open a window — `query`, `run`, `export` and `mcp` —
and is built without the window stack, so a server, a container image or a CI
job runs them with no display server, GPU driver, font configuration or
desktop session installed.

It reads the same data as the desktop application: the profiles, auth profiles,
value sources, settings and audit log in `dbflux.db`, under the same paths.
Arguments, output, exit codes, policy and redaction are the ones
[Command line](CLI.md) documents, because both binaries parse the same
arguments and run the same code.

## Build

```bash
cargo build -p dbflux_server --release
```

A source build needs a C toolchain, CMake, `pkg-config`, the OpenSSL, zlib,
libssh2, zstd and D-Bus development files, and the `mold` linker:
`.cargo/config.toml` links the `x86_64-unknown-linux-gnu` target with
`-fuse-ld=mold`, so without `mold` on `PATH` the link fails. On Debian and Ubuntu
these are the packages behind the inputs of `nix/server.nix`:

```bash
sudo apt-get install -y build-essential cmake pkg-config mold \
    libssl-dev zlib1g-dev libssh2-1-dev libzstd-dev libdbus-1-dev
```

The release link needs a lot of memory: a machine with 3 GiB of RAM and no swap
is killed by the out-of-memory killer while linking. Build with one job at a
time (`CARGO_BUILD_JOBS=1 cargo build -p dbflux_server --release`), add a swap
file for the length of the build and remove it afterwards, or build on a larger
machine and copy the binary over.

or the Nix package, which takes no display, font or Vulkan input:

```bash
nix build .#dbflux-server
./result/bin/dbflux-server --help
```

The contract that makes this binary usable on a bare server is checked from the
manifests: `python3 scripts/lint.py server-deps` fails when GPUI, a UI crate,
`rfd`, or a Wayland, X11, xkbcommon, fontconfig or Vulkan crate reaches its
dependency tree. `ldd` on the binary lists no `libX11`, `libwayland`,
`libxkbcommon`, `libvulkan` or `libfontconfig`.

## Commands

| Command | What it does |
|---|---|
| `dbflux-server query` | Runs one statement and prints its result. |
| `dbflux-server run <FILE>` | Runs a script file, one statement after another. |
| `dbflux-server export` | Runs one statement and writes its result to a file. |
| `dbflux-server mcp --client-id <ID>` | Runs the MCP server for an AI client. |
| `dbflux-server trust-client add\|list\|remove` | Registers, lists or removes the trusted clients the daemon serves agents as. See [Trusted clients](#trusted-clients). |

Each one takes exactly the options its `dbflux` counterpart takes: see
[Command line](CLI.md) for `query`, `run` and `export`, and
[AI + MCP](MCP_AI_INTEGRATION.md) for `mcp`. Nothing about the desktop
application is reachable here: `--gui` and a bare script path are usage errors,
because this binary has no window to open or focus.

## Drivers

The binary ships the drivers a server reaches over the network: PostgreSQL,
MySQL/MariaDB, SQL Server, MongoDB, Redis, DynamoDB, CloudWatch, InfluxDB,
Redshift, ClickHouse, Trino, Presto, Turso, S3 and AWS Secrets Manager, plus the auth, SSH and
proxy machinery they use. The embedded engines (SQLite, DuckDB and the Parquet
and CSV file sources) are not included.

## Secret store

The daemon keeps secrets in an encrypted file with two commands that touch it
outside the daemon. Both ask for the passphrase on a terminal, never as an
argument (`store init` can also read it from a
[credential file](#unlock-with-a-credential-file-optional)), and `--store <PATH>` names the file.

```bash
dbflux-server store init --store /var/lib/dbflux/store.dbf
dbflux-server store set db-password --profile <PROFILE-ID> --store /var/lib/dbflux/store.dbf
dbflux-server store list --store /var/lib/dbflux/store.dbf
dbflux-server store remove db-password --profile <PROFILE-ID> --store /var/lib/dbflux/store.dbf
```

`store init` creates an empty store and refuses to touch a path that is already
occupied; with `--from-credential` it leaves an existing store as it is and
succeeds. Its passphrase key is Argon2id; the cost defaults to 64 MiB, 3 passes and
1 lane and can be raised with `--kdf-memory-mib` (1 to 1024), `--kdf-iterations`
(1 to 16) and `--kdf-parallelism` (1 to 8). The cost is written into the file's
header, so a store opens with the cost it was created with, and an unlock takes as
much memory as the header says. A value outside those ranges is refused with exit
code 2, naming the flags, before any prompt and with no file created. `store set` adds or replaces one entry bound to a profile; a profile
refers to it with the store locator `<profile-id>/<entry-name>`. Each write
publishes the next generation of the file atomically and syncs the directory
that holds it. When that sync fails after the file was replaced, the command
exits non-zero with an error saying the new content is in place but may not
survive a crash; run it again once the directory is reachable.

`store list` prints `<profile-id><TAB><entry-name>` for each entry (add `--profile <ID>`
to show one profile's), never a value, and `store remove` deletes one entry; a name
the store does not hold is refused with exit code 2 and the file is not rewritten.
Both ask for the passphrase on a terminal and are the offline way to revoke a
credential, for a daemon that is down or an operator without the desktop. Neither
refuses while the daemon runs: the store's file lock orders their write against the
daemon's, exactly as it orders `store set`, and the daemon reads the new generation
on its next resolution. Removing a whole connection with what is stored for it is
`remove_profile` (see Administering a connection).

The file is tamper-evident: a modified, spliced, reordered or truncated record
and, while the daemon runs, an older copy of the file are refused. Reading an
unreachable store reports its I/O error, not a missing entry.

### Swap and locked memory

Marking the process non-dumpable keeps its memory out of core files and away from
`ptrace`; it does nothing about swap. A page the kernel writes to a swap device
keeps whatever it held, and the daemon cannot clear a disk. So the daemon holds
the Argon2id-derived store keys, the passphrase (from an unlock, a credential file
or the `store` commands) and the plaintext of every entry it decrypts in memory
that is locked with `mlock`, excluded from core dumps with `MADV_DONTDUMP`, and
cleared when it is released. Each such buffer owns whole pages, so unlocking one
never unlocks another.

Locking needs room in `RLIMIT_MEMLOCK`. The unit sets `LimitMEMLOCK=16M`, which
covers thousands of locked pages; running the daemon or the `store` commands by
hand, check `ulimit -l`. A lock that fails is **not fatal**: the daemon logs
`cannot lock key material in memory`, once per process, naming the error and the
remedy, and the buffer is still cleared on release. It also tries one lock at
startup, so the warning appears when the daemon starts and not at the first unlock.

Three things are not locked, for the reasons given, so swap guidance still
applies:

- the Argon2 workspace (64 MiB with the default cost), which exists for the
  length of one derivation and is cleared at its end; locking it would need a
  `LimitMEMLOCK` as large as the cost you chose;
- the buffers a passphrase passes through before it is copied into locked memory:
  the operator protocol's JSON frame, the credential file read and the terminal
  line;
- a secret value handed to a database driver so that it can connect.

Therefore either **disable swap** on the host (`swapoff -a`, and remove the swap
entries from `/etc/fstab` or the swap units), or use **encrypted swap** with a key
that does not persist across boots (`cryptsetup` with a random key from
`/dev/urandom` in `/etc/crypttab`, `swap,cipher=aes-xts-plain64,size=256`).
Hibernation writes all of memory to disk regardless of `mlock`; do not hibernate a
host that runs the daemon. A VPS whose provider swaps the host's memory out from
under the guest is outside what a guest can lock.

### Recreating a store from an earlier format

Formats 1 and 2 were never released, and a store in either one is refused with
an unsupported-version error. The file cannot be converted, and `store init`
will not replace it. To move to format 3:

1. Stop the daemon and move the old file aside so its entries stay available
   while you re-enter them: `mv store.dbf store.dbf.old`. The lock file next to
   it (`store.dbf.lock`) can stay.
2. Run `dbflux-server store init --store store.dbf` and choose a passphrase.
3. Run `dbflux-server store set <NAME> --profile <PROFILE-ID> --store store.dbf`
   once for every entry the old store held.
4. Start the daemon and unlock the store, then delete `store.dbf.old` once
   every profile resolves.

### Where profiles may read values from

At startup the daemon checks every profile's value references and refuses to
start on one that is not a literal, one of the profile's own store entries, or a
file under the unit's credentials directory (`$CREDENTIALS_DIRECTORY`). A file
path is refused when it is relative, when it contains a `..` component, when it
does not start with the credentials directory, or when it resolves outside it
through a symlink. A symlink that stays inside the directory is accepted.
Environment variables, dotenv files, other providers and store locators naming
another profile are refused.

## Daemon mode

`dbflux-server daemon` is one long-lived process on the server. It owns
`dbflux.db`, serves agents over the agent socket and the desktop over the
operator socket, and refuses to start on a configuration it cannot make safe.

### Telemetry

The daemon reports itself to the project's collector, as a count of installations
and nothing else. This is the same collector and contract as the desktop's
telemetry; [PRIVACY.md](../PRIVACY.md#linked-machines-servers-and-the-headless-server)
is the policy, this section is how it behaves.

- **Level.** `telemetry = "basic"|"minimal"|"off"` in `daemon.toml`. The default is
  `basic`; an unknown value (or a value that is not a string) refuses to start, like
  every other key. `DBFLUX_TELEMETRY=off` in the daemon's environment wins over the
  file. `scripts/setup-headless-server.sh --telemetry LEVEL` writes the key when it
  creates the file; an existing `daemon.toml` is left as it is.
- **What is sent.** The server's identity is its `server_id` (the same random id the
  hello hands out; the telemetry install id *is* the server id, so a server counts
  once). Minimal sends a ping per build and one weekly `active` event; Basic sends the
  ping and a weekly `basic` report. Every event says `client: server` and carries the
  version, channel, OS and architecture. Basic carries **no feature counts**: the
  daemon keeps no usage counters whose numbers say more than the ping and the weekly
  event already do, and no profile, query, host, user, agent or path ever enters an
  event. A server never sends `account_id` or a server list.
- **Where it is announced.** The setup script and `dbflux-server store init` print a
  notice naming the level in `/etc/dbflux/daemon.toml` and how to turn it off, and the daemon logs one line at every
  start (`telemetry level is basic: … To turn it off set telemetry = "off" in
  daemon.toml, or start the daemon with DBFLUX_TELEMETRY=off`, or `telemetry is off`
  when it is). A build without the `telemetry` feature logs that it is not compiled in.
- **State.** The scheduler's state (pending events and what was acknowledged) is kept
  in the daemon's `dbflux.db` through `dbflux_storage`, apart from the encrypted store,
  so it needs no unlock. Lowering the level discards what was queued. A failed delivery
  is retried with backoff and logged as `telemetry delivery failed: <code>`; the code
  never carries the endpoint or a diagnostic. The sent payload is logged at debug level.
- **Egress.** Delivery uses `dbflux_telemetry`'s transport, one implementation shared
  with the desktop: HTTPS only, to `https://telemetry.dbflux.dev/v1/events` (or the HTTPS URL of
  `DBFLUX_TELEMETRY_ENDPOINT` in the daemon's environment; a debug build reports only
  to that variable), verified TLS against
  the public roots, no proxy (the environment's proxy variables are ignored), no
  redirects, a 10-second deadline. The daemon only dials out for it: it binds no
  socket and listens on nothing for telemetry.

### Startup refusals

The daemon refuses to start, and exits with the reason, at these points:

- **Before anything is bound or opened**, while it reads its configuration and the
  unit's environment: it runs as uid 0, or the operator uid is 0 or the daemon's
  own uid; `agents_gid` and `operator_gid` are the same group, so a member of one
  socket's group could reach both; `LISTEN_FDS` is anything but a plain decimal
  (no sign, no padding).
- **While binding or adopting the sockets**: the unit passed no agent or no
  operator socket descriptor, or a socket's directory, owner or group is wrong.
- **After the sockets are bound or adopted, while it opens its storage**: an RPC
  auth provider or secret provider is enabled in the daemon's database, and the
  unit provides `$CREDENTIALS_DIRECTORY/dbflux-store.passphrase` while the
  configuration does not declare `auto_unlock` (below), or it declares
  `auto_unlock = "credential-file"` and that credential is missing or empty or
  there is no store, or the declared credential does not unlock the store. A
  development run removes the sockets it bound when it refuses here; an adopted
  socket stays the unit's.
  Daemon mode resolves values through the encrypted store only, so disable or
  remove an RPC provider service first; disabled services and RPC drivers do not
  stop the daemon.

### Unlocking the store

```toml
auto_unlock = "physical-tpm"
```

The unit's `dbflux-store.passphrase` credential unlocks the store at startup only
when the configuration declares `auto_unlock`, which says where the passphrase
comes from:

| `auto_unlock` | The credential | Without the credential |
|---|---|---|
| absent | none; one that is there stops the daemon | the store starts locked |
| `"physical-tpm"` | sealed to a TPM you control physically, loaded with `LoadCredentialEncrypted=`, never `LoadCredential=` or `SetCredential=` | the store starts locked |
| `"credential-file"` | a file the server's administrator provides, loaded with `LoadCredential=` ([below](#unlock-with-a-credential-file-optional)) | the daemon refuses to start |

A vTPM counts as no TPM: on a VPS do not declare `"physical-tpm"`. The daemon
cannot tell how a credential was made, so the declaration is your statement about
it. No other value is accepted. One final newline in the credential is not part of
the passphrase.

**Breaking change.** A unit that ships `dbflux-store.passphrase` without
`auto_unlock` used to unlock the store; the daemon now refuses to start and names
the credential. Add the declaration that matches where the credential comes from
(table above) or remove the credential.

Unlock attempts over the operator channel are verified even when the store is
already unlocked. A successful unlock is audited before it takes effect; the audit
row of a refused attempt (wrong passphrase or throttled) is best effort, logged
when it cannot be written. After 3 wrong passphrases in a row from
one uid, the next attempt is not checked and answers `unlock_throttled`; the wait
starts at 2 s, doubles with each further failure and is capped at 300 s.

### Egress mode

A server runs in one egress mode, chosen by its operator. It decides where and how
the daemon connects to databases. Nothing in a profile or a copy changes it.

| Mode | Use it when | What you get |
|---|---|---|
| `strict` (default) | The server is shared, or AI agents run on it. | Verified TLS only, no local port ([SSM](#ssm-connections) excepted), and only drivers that can enforce both. |
| `relaxed` | You need what strict refuses: no TLS, MongoDB, Redis Cluster or Sentinel, plain `http://` or local endpoints. | Connections run as the profile names them, as on a desktop. |

**Choose it** in one of three ways:

- `scripts/setup-headless-server.sh` asks on a new installation that has a terminal.
- `--egress strict` or `--egress relaxed` for the script without a terminal.
- `egress = "strict"` or `egress = "relaxed"` in `/etc/dbflux/daemon.toml`. A file
  without the key means `strict`; any other value stops the daemon.

The script never changes an existing `daemon.toml`. After you edit the file, restart
the daemon (`systemctl restart dbflux-server`); the mode is read at start.

The desktop shows each linked machine's mode on its row, and the copy dialog says
before sending when a connection would be refused there.

> **The risk of relaxed mode.** When the daemon opens a local port, **any local user
> of the server, including the account an AI agent runs as, can reach the database
> through it without DBFlux's policies, approvals or audit.**

A local port is opened only for these profiles, and only when they go through an SSH
tunnel or a proxy:

- MongoDB (host and port);
- Redis Cluster and Sentinel;
- standalone Redis with host and port fields whose TLS trusts any certificate
  (`ssl_mode = on`, or the legacy `tls` flag with no `ssl_mode`). Redis with no TLS,
  verified TLS or a URI takes the stream instead.

Every other profile in relaxed mode takes the hop's stream, as in strict, or connects
directly with no port of the daemon's own.

#### What each mode allows

| Driver | `strict` | `relaxed` |
|---|---|---|
| PostgreSQL, Redshift | `sslmode=verify-full` only. | Any `sslmode` the profile names, including `disable`. |
| MySQL, MariaDB | `VERIFY_IDENTITY` only. | Any SSL mode the profile names. |
| SQL Server | Encryption required, certificate and host name verified. | Any encryption setting. Through a tunnel or proxy, named instances and ADO.NET or JDBC strings are still refused. |
| Redis, standalone | `ssl_mode = verify`, or `rediss://` without `#insecure`. | Any TLS setting, including none. |
| Redis Cluster, Sentinel | Refused. | Served. Through a tunnel or proxy, **nodes found at run time are dialled directly, bypassing it**. |
| MongoDB | Refused. | Served. Through a tunnel or proxy, host and port profiles use a local port (with `directConnection=true`, so no replica members are discovered); a URI profile is refused. |
| DynamoDB, CloudWatch Logs, S3, Secrets Manager | `https://` endpoint with a DNS host name; no IP address or `localhost`. | `http://`, IP address and `localhost` endpoints. |
| Trino, Presto, InfluxDB, Turso | `https://` only. | `http://` too. With no tunnel or proxy, they follow the daemon's `HTTP_PROXY` variables. |
| ClickHouse | `https://` only. | `http://` too, but not with a password to a host that is not local. With no tunnel or proxy, it follows the daemon's `HTTP_PROXY` variables. |
| SQLite, DuckDB, Parquet, CSV | Refused. | Refused. |

In both modes:

- The link-local and metadata range (`169.254.0.0/16`, `fe80::/10`) is refused as an
  endpoint.
- AWS endpoints from the environment or `~/.aws` and `credential_process` are refused.
  An interactive SSO login runs only when an operator asks for one (see
  [Signing the server in to AWS SSO](#signing-the-server-in-to-aws-sso)).
- Proxy and SSH tunnel rules that are not about TLS still apply: pinned or recorded
  bastion keys, HTTPS for a proxy login, one hop per profile, and the `egress_hop`
  audit row.

#### A database on the server itself

To reach PostgreSQL, Redis or MongoDB that listens on the server's `localhost`:

1. On the desktop, create the connection with host `localhost` and no tunnel.
2. Use **Copy to machine…**. The dialog warns that `localhost` is the server itself once
   copied, not your computer.
3. Set TLS by the server's mode:

| Database | `strict` | `relaxed` |
|---|---|---|
| PostgreSQL | `sslmode=verify-full`, with a certificate that names `localhost`. | No TLS needed. |
| Redis, standalone | `ssl_mode = verify`, with a certificate that names `localhost`. | No TLS needed. |
| MongoDB | Not served. | No TLS needed. |

The certificate must name the host you typed: for `127.0.0.1`, it must name that address.

The sections below describe `strict` in detail.

### Strict egress

> **The telemetry egress is outside these rules.** Everything below governs the
> daemon's connections to databases, proxies and tunnels. The daemon also makes one
> other outbound connection, the telemetry report (see [Telemetry](#telemetry)): it is
> not a profile, so it does not pass through the egress transport, the audit `egress_hop`
> rows, the environment rules or the agents' policies, and it is not governed by
> `proxy_ca_file`. Its own constraints replace them: HTTPS only, to the telemetry
> endpoint compiled into the binary (only the daemon's own environment can override it, with another HTTPS URL),
> certificate verification with the public roots, no proxy, no redirects, no listener,
> and a payload that holds no profile, host, user, query or path. A host that must have
> no outbound connection other than its databases sets `telemetry = "off"` (or
> `DBFLUX_TELEMETRY=off`) or blocks that address at its firewall; the daemon works the
> same either way. An attacker who controls an agent or a profile can neither choose
> that destination nor read the payload through it.

In strict mode, every profile the daemon loads at startup or receives through a copy
reaches its database over verified TLS, or is not served, except a profile admitted by the
loopback exception below.

- PostgreSQL, MySQL, MariaDB, Redshift, SQL Server and Redis profiles get
  `egress_tls = "true"` in their connection settings, whatever the profile said, so the
  driver refuses every mode that does not verify the server, naming the mode. A profile
  that never set an SSL mode is refused as `prefer` (PostgreSQL, Redshift). The daemon also removes
  `egress_tunnel_loopback` from these profiles: the exception below is not a way around
  verification for a driver that has the gate.
  - **PostgreSQL and Redshift** accept `verify-full` only. For Redshift that is every
    form of the connection: `disable`, `allow`, `prefer`, `require`, `verify-ca`, a
    misspelled or unset mode (read as `prefer`) and a `redshift://` or `postgresql://` URI
    without `sslmode=verify-full` are refused before anything is dialled. A custom root CA
    is still accepted.
  - **SQL Server** accepts encryption required with the certificate and its host name
    verified: `ssl_mode = required` with `trust_server_certificate` off, and a custom root
    CA is allowed. `off`, `disabled`, `on`, any other spelling, a profile that trusts the
    certificate, a `sqlserver://` or `mssql://` URL whose `encrypt` is not `required` (or
    `strict`) or that sets `trust=true`, and an ADO.NET or JDBC connection string (whose
    `Encrypt` and `TrustServerCertificate` cannot be read back from the parsed
    configuration) are refused before anything is dialled. A profile that uses a URI stores
    `on` and trust in its own fields; the gate reads the URL, not those fields.
  - **Redis** accepts TLS with the server certificate and host name verified, on the
    standalone topology only: `ssl_mode = verify` (a custom root CA and a client
    certificate for mutual TLS are allowed) or a `rediss://` URI without the `#insecure`
    fragment. `off`, `on` (TLS that trusts any certificate), any other spelling, the legacy
    `tls` flag when no `ssl_mode` is set (it never verifies) and a `redis://` URI or a
    `rediss://` URI with `#insecure` are refused before anything is dialled. **Cluster and
    Sentinel are refused** with a reason naming strict egress and the topology: a Cluster's
    other nodes and a Sentinel's master are found at run time, and a hop leads to the one
    host and port it was asked for, so neither can be verified node by node. A standalone
    profile whose server turns out to be a cluster or a Sentinel is refused the same way.
    The desktop is unchanged: it keeps every mode and topology.
- DynamoDB, CloudWatch Logs, S3 and AWS Secrets Manager profiles get the same
  `egress_tls = "true"`, which makes the driver talk to its AWS service only over
  TLS verified against the service's host name, with the refusals listed under
  [AWS drivers](#aws-drivers) below. The daemon removes `egress_tunnel_loopback`
  from these profiles too.
- Trino, Presto, InfluxDB, ClickHouse and Turso profiles get the same `egress_tls = "true"`,
  which makes the driver accept an `https://` URL only, with TLS verified against the
  URL's host name, as described under [HTTP drivers](#http-drivers) below. The daemon
  removes `egress_tunnel_loopback` from these profiles too.
- Every other driver is unavailable: a copy is refused, and a session on a loaded
  profile is refused, with `driver_unavailable` naming the driver.
- **Loopback exception.** A profile of another driver is admitted by this TLS rule only
  when all of these hold: it reaches its database through an SSH tunnel; it sets
  `egress_tunnel_loopback = "true"` in its connection settings; and the one
  `host:port` the driver dials is the bastion's own loopback (`127.0.0.1`, `::1`
  or `localhost`), with no value ref on `host` that could replace it before the
  driver dials. A URI (`use_uri`), a MongoDB host list or `mongodb+srv`, and
  every driver that does not reach a host through a tunnel are refused, because
  they can dial addresses outside the tunnel. The exception does not verify TLS: the SSH
  tunnel protects the hop to the bastion's loopback, but the database connection
  itself uses whatever the profile asks for. The exception relaxes TLS only. It
  never lets a driver open a listener: a profile that goes through an SSH tunnel is
  also subject to the next section, and only a driver that can take a provided
  stream is served through one. Those are PostgreSQL, MySQL, MariaDB, Redshift, SQL
  Server, Redis, the AWS SDK drivers and the HTTP drivers, and they all have the gate, so the daemon removes `egress_tunnel_loopback` from their profiles:
  the waiver never applies to them and they connect only over verified TLS. No driver
  takes the exception through a tunnel today.

### Proxies and SSH tunnels without a local listener

In [strict mode](#egress-mode) the daemon opens no TCP listener for an SSH tunnel or a proxy
([SSM](#ssm-connections) is the exception; this is the C6 row of the
threat model, now enforced for SSH as well as for proxies). On a shared host a
port on `127.0.0.1` is a door any local uid, an agent's included, could use to
reach the database past the read-only flag, the environment rules, typed
confirmation, approvals and audit. Instead the daemon hands the driver a
connected stream to the database and the driver runs its whole protocol over it,
TLS included, with the certificate verified against the real database host name:
the hop only relays bytes.

- **Which drivers.** A profile that names a proxy or an SSH tunnel is served only on
  a driver that runs over a provided stream (`PROVIDED_STREAM` in its capabilities):
  PostgreSQL, MySQL, MariaDB, Redshift, SQL Server, Redis, DynamoDB, CloudWatch Logs, S3, AWS Secrets
  Manager, Trino, Presto, InfluxDB, ClickHouse and Turso. The AWS and HTTP ones take a proxy
  only: their connections name a service or a URL and cannot hold an SSH tunnel. Every other driver is refused with
  `egress_unverifiable` naming the driver and the drivers that are served, instead of
  opening a listener. A profile that names both a proxy and a tunnel is refused as
  ambiguous: which hop applies first and which one verifies the other is not
  something the daemon guesses.
- **Proxies.** HTTP CONNECT, HTTPS CONNECT and SOCKS5. The proxy row is read from
  the daemon's own database and its password from the encrypted store
  (`proxy_secret`); a locked store refuses with `secrets_locked` before the proxy is
  dialled. The whole handshake is bounded (15 s, TLS handshake included), header
  lines and counts are capped, SOCKS5 sends host names for the proxy to resolve, and
  the answer is trusted for nothing but "the tunnel is open": a non-2xx answer, a
  redirect, bad credentials (without echoing them) and an NTLM or Negotiate
  challenge are refused with their reason. `no_proxy` is honoured: a target it
  matches connects directly, with the proxy taken out of the profile. A disabled
  proxy is refused, never connected around.
  - **HTTPS proxies.** The hop to the proxy is TLS verified like any other: the
    public web roots plus the CA bundle named by `proxy_ca_file` in the daemon's
    configuration (a PEM file, read at start; a file that is unreadable or holds no
    certificate stops the daemon) plus the CA a copy brought for that proxy (see
    [Copying the files a connection names by path](#copying-the-files-a-connection-names-by-path)),
    the proxy's host name as the server name, and no
    way to switch verification off. The CONNECT request, with its Basic login, is
    sent only after that handshake, and the database's own TLS (verified against the
    database host name, as for every proxy) runs inside the tunnel, so the proxy
    sees neither the login of the database nor its traffic. The daemon bridges the
    TLS session to the proxy onto one end of a socket pair and gives the driver the
    other end, exactly as for an SSH channel; no port is bound, and a cancel opens
    its own TLS session to the proxy.
    ```toml
    proxy_ca_file = "/etc/dbflux/proxy-ca.pem"
    ```

  - **Credentials need HTTPS.** HTTP Basic and the SOCKS5 username/password method
    send the password in clear on the hop to the proxy, so a proxy profile that has a
    login and whose scheme is `http` or `socks5` is refused with
    `egress_unverifiable` and the reason, before anything is dialled and before the encrypted store is read (a locked store
    answers with this reason too). `copy_profile` refuses such a proxy the same way and
    stores nothing, and the desktop's copy preview lists it as a blocking reason. There is no
    exception and no option: put the login on an HTTPS proxy, drop it, or use an SSH
    tunnel. This is the daemon's rule: the desktop's own HTTP drivers send a login that an environment or system proxy carries (`http://user:pass@…`, `socks5://user:pass@…`), as they always did. A proxy without a login is dialled as before, and the audit row's `via`
    (`HTTPS CONNECT proxy host:port`) never carries a credential.
- **SSH tunnels.** The stream is a `direct-tcpip` channel through a session whose
  host key is the pinned one (`ssh_host_key_pin`) or one already recorded; a key is
  never trusted on first use. The channel is bridged onto one end of a socket pair
  inside the daemon, so there is no port and no forwarding thread bound to one. A
  password or key passphrase comes from the store (`ssh_secret`).
- **Cancel.** A cancel request (the PostgreSQL and Redshift cancel packet, MySQL's
  `KILL QUERY`, SQL Server's `KILL <spid>` connection) opens its own stream through the
  same hop and is verified the same way; so does a SQL Server reconnect.
- **Audit.** Every hop writes a `connection` row, `egress_hop`, naming who asked (the
  operator's uid or the agent's client id), the profile, the target and the hop's
  address. It never carries a proxy login, a password or a key. The row gates the
  connection: when it cannot be written within its deadline, the connect is refused
  and the hop is closed, so no connection is made that the audit trail does not know.
- **No listener, checked.** `dbflux_core::own_listening_tcp_sockets` lists the
  listening sockets a process holds from the kernel's table; the daemon's tests
  compare it before and after a connect through a proxy, a tunnel and a cancel.
- **The desktop is unchanged.** Its connections keep opening the loopback tunnel
  and proxy listener they always did; this applies to the daemon only.
- **Relaxed mode** opens a local port for the drivers listed under
  [Egress mode](#egress-mode).

PostgreSQL, Redshift and MySQL/MariaDB run over a provided stream through patched
copies of the `postgres` 0.19.14 and `mysql` 28.0.0 crates under `vendor/` (about 40 and
130 added lines; see each `VENDOR.md`), because the published crates only dial their own
socket; Redshift uses the same `postgres` copy. The patches are meant to be replaced by
an upstream entry point. SQL Server needs no patch: the `tiberius` client takes any
stream, so the driver hands it the provided one with the real host name for the
certificate check. Through a stream, a SQL Server named instance (found with the SQL
Browser over UDP) and an ADO.NET or JDBC connection string are refused, because neither
names the one host and port the stream leads to; give the TCP port, a `sqlserver://`
URL or the host and port fields. Redis needs no patch either: the redis crate cannot run
over a given stream, so the driver does the TLS handshake itself with rustls (the real host
name as the server name) and speaks RESP through a small synchronous connection that
commands, pipelines, `SCAN` and `AUTH` use like any other. Only the standalone topology goes
through a stream: a profile with the Cluster or Sentinel topology, or a URI (whose host the
daemon does not read), is refused for a proxy or a tunnel with the reason that it dials more
than one host. The AWS
drivers need no patch: they run over a provided stream through
`dbflux_egress_http`, a hyper connector that asks the daemon's dialer for a stream to
the real `host:port` and runs rustls over it (see the next section).

### AWS drivers

This section describes [strict mode](#egress-mode). Relaxed mode also accepts `http://`,
IP address and `localhost` endpoints; the credential rules stay.

DynamoDB, CloudWatch Logs, S3 and AWS Secrets Manager (with its Systems Manager and
EC2 clients) reach AWS through the AWS SDK, which opens its own sockets, honours
proxy environment variables and accepts `http://` endpoints. In daemon mode the SDK
is given a different HTTP client instead, the same one for the service calls and for
the credential, SSO and STS calls the SDK makes while it resolves credentials:

- **Connection.** The client asks the profile's hop for a stream to the service's
  real `host:port` (a proxy's CONNECT) and runs TLS
  over it with the service's host name as the server name, so the hop only relays
  bytes and no local port is bound. A profile with no hop connects directly with the
  same client. Certificates are verified against the bundled web PKI roots; there is
  no setting that skips verification, and `http://` is refused with no connection
  attempt.
- **Endpoint override.** In strict mode a profile's endpoint must be an `https://`
  URL whose host is a DNS name. An IP address in any notation (`127.0.0.1`,
  `169.254.169.254`, `[::1]`, `2130706433`, `0x7f.1`), `localhost` and `*.localhost`,
  and user information in the URL are refused, naming the endpoint. To reach an
  emulator (LocalStack, MinIO, DynamoDB Local) or an on-prem S3 from a daemon, front it
  with TLS under a DNS name. A certificate that a private authority signs is accepted
  when that authority is the daemon's `egress_ca_file` (below); nothing a profile says
  can add a trust anchor.
- **Endpoints from outside the profile.** An `AWS_ENDPOINT_URL` or
  `AWS_ENDPOINT_URL_<SERVICE>` environment variable, and an `endpoint_url` or a
  `services` setting in the `~/.aws` profile in use (or one it reaches through
  `source_profile`), are refused: an endpoint comes from the DBFlux profile, where it
  is reviewed.
- **Hosts are not resolved by the check.** The endpoint check looks at the spelling of
  the host, never at what it resolves to. A DNS name that resolves to this machine (an
  entry in `/etc/hosts`, a wildcard record) passes it, and the connection still needs a
  certificate that the bundled roots or the `egress_ca_file` authority vouch for under
  that name, so the name resolving to a local service gains nothing without one.
- **Credential sources.** A `credential_process` in the credential chain the connection
  actually uses is refused, because it runs a command outside the verified client: the
  shared-config profile in use, and the profiles it reaches through `role_arn` and
  `source_profile` until one has static keys. A `credential_process` in a profile that
  chain never reaches (the `default` profile of a connection that names another, or
  one that environment keys answer before any profile) does not stop the connection.
  An S3 or AWS Secrets connection whose profile carries its own static access key and
  secret never reads a shared-config profile for credentials, so it skips this check
  (a `credential_process` in `~/.aws` does not stop it); the endpoint checks above
  still apply to it.
  The EC2 instance metadata service and the ECS container endpoint are plain http on a
  link-local address; the client refuses plain http, so they are unavailable and the
  daemon does not send the request through a proxy or a bastion. If the operator sets
  `AWS_CONTAINER_CREDENTIALS_FULL_URI` or `AWS_EC2_METADATA_SERVICE_ENDPOINT` to an
  `https://` URL, the SDK follows it over the same verified TLS (and the hop, when
  there is one); the endpoint checks above do not apply to these two variables, which
  only the operator's environment can set. Static access keys, environment keys, SSO
  (`sso_session` and legacy), roles through `source_profile`, and a web identity token
  file work.
- **Cancel and other work.** These drivers have no cancel request; every call is its
  own request over the same route.
- **The daemon's other AWS calls.** The AWS auth providers, the Secrets Manager and
  Parameter Store value sources, the SSO account listing and the RDS IAM token signer
  build their SDK clients through the same loader, so in a daemon they use the
  verified-TLS client too (direct: no hop applies to them), refuse an endpoint from the
  environment or `~/.aws`, and refuse a `credential_process`, exactly as above. The
  daemon declares itself to the AWS layer at start, so this covers profiles already in
  its database as well as copies. Secrets Manager and Parameter Store value refs,
  parameter refs and auth-profile value refs are refused when the daemon loads a
  profile, as for every driver.
- **SSO sessions.** A connection never starts an interactive SSO login, so the session
  must already be in the token cache: an operator puts it there with
  [`start_sso_login`](#signing-the-server-in-to-aws-sso). A token within five minutes of expiry is renewed
  only for an `sso_session` profile, while the cache file holds a refresh token and an
  unexpired client registration. A connection with an auth profile fails at once with
  `Login required for auth profile '<name>'` when there is no token, when it is due and
  cannot be renewed, or when SSO refuses it for good; the operator of the machine then has
  to sign in (an operator client is told [which profile](#operator-connects-that-use-an-auth-profile)). When a refresh gets no usable answer and SSO then rejects the old token,
  cannot be connected to, times out or returns a server error, the error says AWS could
  not be reached. An AWS profile or `[sso-session]` section missing from the config is a
  configuration error. A revoked token that has not expired yet, on a connection without
  value refs, fails with the driver's own error.
- **`egress_ca_file`.** A top-level key of `daemon.toml`: the absolute path of a PEM
  file with one or more certificate authorities the AWS drivers trust besides the
  bundled web PKI roots (an on-prem S3, MinIO, a TLS front for LocalStack). It applies to
  the whole daemon and never to one profile. The daemon reads and checks it before it
  binds anything: a relative path, an unreadable file, an empty file, a file with no PEM
  certificate, a certificate that cannot anchor trust and a certificate that is not a
  certificate authority (no `basicConstraints` `CA:TRUE`, such as a self-signed server
  certificate) each stop the daemon with the key named; put the authority that signed
  the endpoint's certificate in the file, not the endpoint's own certificate.
  Leave it out to trust the bundled roots only.

### HTTP drivers

Trino, Presto, InfluxDB, ClickHouse and Turso speak HTTP. They share one blocking HTTP client
(`dbflux_egress_http::client`, built on hyper and the same connector as the AWS drivers)
on every path, the desktop's included, and in a [strict](#egress-mode) daemon it runs
under strict egress:

- **Connection.** The client asks the profile's hop for a stream to the URL's real
  `host:port` (a proxy's CONNECT) and runs TLS over it with
  that host name as the server name, so the hop only relays bytes and no local port is
  bound. A profile with no hop connects directly with the same client. Certificates are
  verified against the bundled web PKI roots and the daemon's
  [`egress_ca_file`](#aws-drivers), which applies to these drivers too; there is no
  setting that skips verification. The proxy environment variables (`HTTP_PROXY`,
  `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY`) and the macOS and Windows system proxy settings
  are never read: a hop is the profile's, not the environment's. (The desktop reads them:
  a variable wins over the system setting of its own kind, the system fills what the
  variables leave unset, and `ALL_PROXY` serves a scheme without a proxy of its own;
  HTTP, SOCKS5 and `https://` proxies are supported, an `https://` proxy on a Unix host
  only, and refused with its reason elsewhere.)
- **`https://` only.** Under `egress_tls = "true"` a URL that is not `https://` is refused
  before anything is dialled, naming the host. The desktop's exceptions do not exist here:
  Trino, Presto and ClickHouse accept `http://` on the desktop for a loopback address or
  without a password, and InfluxDB accepts it unconditionally; a strict daemon refuses all of them.
  A flag that is neither `true` nor `false` refuses the connection instead of leaving it
  open. In a strict daemon, handing a driver a hop always means strict, whatever the
  profile says.
- **Redirects.** None are followed on any path: a 3xx is returned as the response, so a
  token or a password cannot be replayed to another host. (InfluxDB used to follow up to
  ten redirects on the desktop.)
- **Trino and Presto `nextUri`.** A coordinator behind a TLS terminator that does not
  forward the original scheme names itself as `http://` in `nextUri`. A `nextUri` that
  names the same host and explicit port as the URL the client reached over `https://` is
  read as `https://`, and the credentials follow it, as they do for any `nextUri` of the
  configured origin. A `nextUri` for another host or port stays as it is: it is polled
  without credentials, and strict egress refuses it when it is not `https://`.
- **Cancel.** A cancel (Trino and Presto send `DELETE` to the latest `nextUri`) opens its
  own stream through the same hop. ClickHouse stops a read-only query when the client closes
  the connection, which dropping the response does; InfluxDB and Turso have no cancel request.
- **Turso.** The driver speaks the Hrana-over-HTTP pipeline protocol with a client of its own on
  the shared HTTP client (the `turso_serverless` SDK, which carried its own `reqwest`, is gone).
  `libsql://` and `turso://` mean `https://`, and `https://` is the only scheme strict egress
  accepts: `http://`, including a local `sqld`, is refused before anything is dialled
  ([relaxed mode](#egress-mode) accepts it). The server
  keeps one stream per connection and names it with a baton; the daemon sends the auth token as
  a bearer token only over the verified TLS session, and closes the stream when the session
  ends. A `base_url` that the server asks the client to use for the next requests is followed
  only if it passes the same rule as the profile's URL (`https://` in a daemon, no credentials),
  and it is dialled through the same hop. Turso here is the remote service only: there are no
  local database files to refuse.

### Copying a profile with an SSH tunnel

A copy carries an inline SSH tunnel (host, port and user), never a reference to a
tunnel profile or an alias into the desktop's SSH config. The bastion's host key
travels as the connection setting `ssh_host_key_pin`, a `SHA256:<base64>`
fingerprint as `ssh-keygen -lf` prints it. The copy frame's existing
`bastion_host_key` field, sent beside the profile, is accepted too and is stored
as the same setting; the frame did not change. The copy validates the pin with
the parser the drivers use when they connect: a malformed pin, two different pins
(one in the setting, one beside the profile), or a pin on a profile with no tunnel
refuses the copy with `forbidden_reference`, naming the key. A pin for a driver
that does not enforce it (every driver but PostgreSQL, MySQL, MariaDB, Redshift, SQL Server
and Redis) is refused too, because it would be reported as verified while nothing checks it.
This holds for the setting under every driver, not only the six that enforce it.
Strict egress leaves the pin as it is.

A pinned copy whose pin matches a bastion key different from the one the daemon
has recorded for that bastion replaces the recorded key. The record is shared with
the other, unpinned profiles of the same bastion, so they connect against the new
key from then on; this is the key-rotation design, not a side effect.

The daemon never trusts a host key on first use. A tunnel with a pin connects
only to a bastion presenting that key. A tunnel copied without a pin is accepted,
but its connections are refused for an unknown host, so it connects only when the
daemon's own known-hosts file already holds the bastion's key.

### Copying a profile that uses a saved tunnel or proxy

On the desktop a connection can reference a saved SSH tunnel profile or a saved
proxy profile. The daemon has no such objects to reference, so a client that
declared `copy_inline_access` sends them with the copy, and the daemon keeps them
with the profile it stores. `copy_profile` takes two more optional fields:

```json
{"op": "copy_profile", "profile": {…}, "secrets": [{"field": "ssh_secret", "value": "…"}],
 "bastion_host_key": "SHA256:…",
 "ssh_tunnel_profile": {"id": "…", "name": "…", "config": {…}, "save_secret": true},
 "proxy_profile": {"id": "…", "name": "…", "kind": "Socks5", "host": "…", "port": 1080,
                   "auth": {"Basic": {"username": "…"}}, "no_proxy": null, "enabled": true}}
```

Each must be the profile the copied connection references (by its access kind, its
config or its proxy id); a carried profile nothing references, or one with another
id, is refused, and so is a reference to a saved profile that was not carried
(`forbidden_reference`, naming the id and the field to send it in). Everything else
a profile can reference stays refused with its own reason: an auth profile that is not
[AWS SSO](#copying-a-profile-that-uses-an-aws-sso-auth-profile), managed
access, and every environment, dotenv, file, secret-provider and parameter ref,
each naming its field.

- **SSH tunnel.** It becomes the copy's own inline tunnel, so it meets every rule
  an inline tunnel meets: an alias into the desktop's SSH config is refused, a
  password tunnel needs its password as the `ssh_secret` entry (kept in the
  encrypted store, never a value ref), `bastion_host_key` is checked by the SSH
  layer's parser, and the copy goes through the machine's [egress mode](#egress-mode) like any other. A driver
  with no tunnel slot refuses it.
- **Proxy.** It is validated (a usable host, a port, enabled — a proxy that is
  disabled on the desktop means "connect directly", so it is refused — and a
  well-formed user name and no-proxy list) and stored in the daemon's own proxy
  profiles under a fresh id that the copy references. A proxy that authenticates
  needs its password as the `proxy_secret` entry, kept in the store. The copy
  completes. A strict daemon dials through it without a local listener (see
  [Proxies and SSH tunnels without a local listener](#proxies-and-ssh-tunnels-without-a-local-listener)),
  on a driver that can take a provided stream; a profile of another driver
  answers `egress_unverifiable` on its first statement, and the agent socket
  refuses it the same way, instead of connecting directly and skipping the hop.
  The CA certificate of an HTTPS proxy travels like the other files a connection
  names by path (see
  [Copying the files a connection names by path](#copying-the-files-a-connection-names-by-path)):
  as content, or as the path of a file on the server. The desktop's own path is
  never sent. The daemon drops a CA path on a proxy that is not HTTPS.

A client that did not declare the capability and sends either field gets
`not_supported`; its copy of a profile that references a saved profile gets the
refusal it always got. The copy is audited, undone when its audit row cannot be
written (the proxy row included), and its values are zeroized like any other.

### Copying a profile that uses an AWS SSO auth profile

A connection bound to an AWS SSO auth profile can take that profile with it. No
credential travels and no token: only where to sign in and as what. The daemon
lists AWS auth profiles from the AWS config of its user, so that is where the copy
puts it. `copy_profile` takes one more optional field, from a client that declared
`copy_auth_profile`:

```json
{"op": "copy_profile", "profile": {…},
 "auth_profile": {"id": "…", "name": "dev", "provider_id": "aws-sso",
                  "fields": {"sso_session": "corp", "sso_start_url": "https://…",
                             "sso_region": "us-east-1", "sso_account_id": "…",
                             "sso_role_name": "…", "region": "eu-west-1",
                             "sso_registration_scopes": "sso:account:access"}}}
```

`id` is the one the copied profile references. The reply is
`profile_copied_with_auth`: `profile_id`, `warning` as in `profile_copied`,
`auth_profile_name` (the name on the machine) and `auth_profile_added`.

- **Reused.** When `~/.aws` already has a profile of that name that means the same
  (the fields above, with the `[sso-session]` compared by its contents), nothing is
  written. It has to read that way both to the AWS SDK and in the daemon's own
  profile list. A profile with a key that changes where credentials come from or
  where calls go (`credential_process`, `source_profile`, `role_arn`, static keys,
  `endpoint_url`, `services`, `use_fips_endpoint`, `use_dualstack_endpoint`, a
  nested block that sets an endpoint, and the like) never means the same.
- **Added.** Otherwise the daemon appends `[profile <name>]`, and its
  `[sso-session <name>]` when it has one, to `~/.aws/config`. It only appends, in
  one write: no byte already in the file changes, so it makes no backup. Then it
  reads the file back, and refuses the copy when an added section is missing, is
  there twice or does not read as copied. A name any header of either AWS file
  uses, whatever its case or spacing, is taken, and the copy gets the first free
  `<name>-2`, `<name>-3`. A symlinked config stays a link and its target is
  written. A config that cannot be written, one that belongs to another user or
  group, or one in a directory the daemon cannot write refuses the copy. A new
  directory and file are private to the daemon's user.
- **Bound.** The copied connection references the daemon's own id for that profile.
  Every driver setting that names an AWS profile (the profile field of the AWS
  drivers, `awsProfile` in a PostgreSQL RDS IAM URI) gets its name. A connection
  that signs with its own access key keeps it, and its profile field stays empty;
  without the secret for that key the copy is refused, because it would sign in
  with the daemon's default credentials. A setting the driver does not read when it
  connects does not count as a key. The copy is refused when a setting names a
  different profile, matched with exact case, or when a value reference or a sent
  value is named like the driver's profile field. A session still needs a signed-in
  SSO token (see
  [Signing the server in to AWS SSO](#signing-the-server-in-to-aws-sso)).
- **Refused.** The name `default` (rename the profile on the desktop), a field other
  than the ones above, an over-long value, or one that would not read back exactly
  (a line break, whitespace, a leading `#` or `;`) refuses the copy with
  `invalid_profile`, naming the field. Another provider keeps
  `forbidden_reference`. A config that cannot be read or written, or an
  `AWS_CONFIG_FILE` that points elsewhere, refuses the copy with `internal`.
- **Audit and undo.** The copy's row names the auth profile and says whether it was
  added or reused. A copy that fails, or whose row cannot be written, takes back
  what it appended. When another program has edited the file so that this cannot be
  done safely, the reply says that the sections remain, and the daemon tries to audit
  it too; that row can be missing when the audit log itself is what failed. A section
  another program has renamed is not recognised. A program that does not wait for
  the daemon can still lose an edit, or the added sections, if it writes in the
  instant between the daemon's last read and its removal of them, or rewrites the
  file from a copy it read earlier.

A client that did not declare the capability and sends the field gets
`not_supported`, and a daemon without the capability is never sent it.

### Signing the server in to AWS SSO

An operator can sign the daemon in to AWS SSO from their own computer: the daemon
runs `aws sso login --no-browser --use-device-code` and hands back the address and
code to open in a browser. The server needs the AWS CLI (`aws`) on the daemon's
`PATH`.

On the desktop, connect to the machine's connection. When the server needs a login,
the sign-in dialog opens with the address and code: choose **Open browser** and
approve the request. The connection then opens by itself. Connections that need the
same login wait on one. **Cancel** ends the wait of the connections behind that
dialog. The login on the server ends too, unless another of your connections still
waits for it.

The desktop uses these operator protocol operations.

**The token stays on the server**, in `~/.aws/sso/cache` of the daemon's user. It
gives access to every AWS account and role you have in that SSO session, not only
the ones your connections name, so sign in only to a server you trust with that.

A client declares both `sso_login` and `push_events` in its hello:

```json
{"op": "start_sso_login", "auth_profile": "dev"}
{"type": "sso_login_started", "login_id": "…",
 "verification_url": "https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH",
 "user_code": "ABCD-EFGH", "expires_in_seconds": 600}
{"type": "event", "sequence": 1, "lost": 0, "event": "sso_login_finished",
 "login_id": "…", "outcome": {"result": "signed_in"}}
```

- `auth_profile` is the name of an AWS SSO auth profile the daemon lists, such as
  the `auth_profile_name` a [copy](#copying-a-profile-that-uses-an-aws-sso-auth-profile)
  reported.
- The other answer is `{"type": "sso_login_signed_in"}`: the CLI needed nobody's
  approval, the daemon is signed in, and no event follows.
- `result` is `signed_in`, `denied`, `expired`, `cancelled`, or `failed` with a
  `reason`. `signed_in` also means that the token file the AWS SDK reads holds a
  usable token. `denied` and `expired` are read from the CLI's messages; anything
  else is `failed`. The CLI's output is never passed on.
- After `signed_in`, connections of the operator and of agents that use the same
  SSO session work without a restart.
- One login runs per SSO session. A request while it runs, for this or another
  auth profile of the session, gets the same `login_id`, and every waiting
  connection gets the result.
- `{"op": "cancel_sso_login", "auth_profile": "dev"}`, from a connection that asked
  for the login with that profile, ends it for all of them
  (`sso_login_cancelled`). It can be sent before `start_sso_login` is answered;
  that start then answers `sso_login_failed`.
- A login also ends when the last connection waiting for it closes, after 600
  seconds (the lifetime of the code) and when the daemon stops. The CLI runs in a
  process group of its own, which is killed as a whole, so what a wrapper script
  started ends with it.
- **No proxy.** The CLI is given no proxy variable, so a server that reaches AWS
  only through a proxy cannot sign in. When the CLI shows no address, within 30
  seconds or before it exits, the reason says that the server may not be able to
  reach AWS.
- Before the CLI runs, the daemon refuses an endpoint from the environment or the
  AWS config, as for every other AWS call. The CLI is given only `PATH`, `HOME`,
  `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_CA_BUNDLE`,
  `SSL_CERT_FILE` and `SSL_CERT_DIR`: no credential and no proxy variable.
- The token file and the directories the login creates are readable only by the
  daemon's user, whatever the daemon's umask is.
- The address is accepted only with `https` and one of the AWS sign-in hosts: the
  `device.sso.<region>` hosts, and the access portals the AWS CLI itself
  recognizes (`<name>.awsapps.com` and `.cn`, `identitycenter.amazonaws.com` and
  its partitions, and the regional `portal` hosts).
- A login that was cancelled or ran out keeps its SSO session until its CLI has
  ended. A request in that time starts a new login after it; the wait counts
  against the 30 seconds for the address, and `start_sso_login` answers
  `sso_login_failed` when the earlier login has not ended by then.
- Each request is audited before anything starts, and a second row records the
  result. A request whose row cannot be written starts nothing
  (`audit_unavailable`). No row, log or error carries the address or the code.
- When that second row cannot be written, the login still ends as it did: a
  token the CLI stored stays. The `sso_login_finished` event, and a
  `sso_login_signed_in` or failed `start_sso_login` reply, then carry
  `audit_unavailable`, saying that the login is not in the audit trail.

Agents have no such operation: an agent call that needs a session fails with a
login-required error and never starts or waits for a login.

### Operator connects that use an auth profile

An operator connect (a session's first use, a driver request, a reconnect) checks the
connection's auth profile through the same stage as an agent's connect, before anything
is dialled. It never starts a login and never waits for one. A session opened before the
login connects on its next use; the daemon needs no restart.

A client that declares `login_required` in its hello is told which profile to sign in
with `start_sso_login`:

```json
{"id": 4, "type": "login_required", "code": "login_required",
 "message": "Login required for auth profile 'dev': …", "auth_profile": "dev"}
```

When the connection's AWS profile takes a role through `source_profile`, the name is the
profile that has the SSO session, because that is the one to sign in with.

Any other client gets an `error` with the code `login_required` and the same message.
When AWS SSO cannot be reached to check or renew the session, or does not answer within
30 seconds, the connect is `connect_failed`. That limit includes the wait for another
connect's renewal of the same session.

A connection whose auth profile is unknown to the daemon or disabled is refused with
`invalid_profile` before anything is dialled, for agents too, so it never falls back to
the default AWS credentials of the daemon's user. So is one whose AWS profile or
`[sso-session]` is missing from the config. A profile added to the config by hand is
picked up by the next connect that uses it, without a restart.

While a connect waits for AWS, or is reaching its database through a proxy or a tunnel,
`cancel_statement` ends the wait (`requested`, and the connect answers `connect_failed`),
and so do `close_session`, closing the connection and removing the profile. Over a proxy
or a tunnel the driver has 60 seconds to connect, as it has for an agent. An SSM tunnel
ends with the wait; the stream of a proxy or an SSH tunnel stays until the driver's own
connect returns.

For its own checks the daemon renews one SSO session one connect at a time: AWS may
replace the refresh token on each renewal, so a second renewal with the old one could be
refused. The AWS CLI that an [SSM tunnel](#ssm-connections) starts reads the same token
cache and may renew the token itself, outside that order.

### SSM connections

A connection that reaches its database through AWS SSM managed access connects from
the server, for operators and agents alike. The server needs the `aws` CLI and
`session-manager-plugin` on the daemon's `PATH`, and Linux. It starts one
`aws ssm start-session` per connection, signed in with the connection's auth profile
(a missing or expired session is `login_required`, before anything starts), and
gives the driver a stream through it. TLS is verified against the database's host
name, never against `127.0.0.1`. A tunnel leads to one host and port, so SSM is not
chained with a proxy or an SSH tunnel, and a connection configured by URL or by service
(DynamoDB, CloudWatch Logs, S3, AWS Secrets Manager, Trino, Presto, InfluxDB,
ClickHouse, Turso) cannot use it, nor can a connection URI. In [strict mode](#egress-mode)
the drivers served are those that run over a provided stream: PostgreSQL, MySQL, MariaDB,
Redshift, SQL Server and a standalone Redis, with host and port fields. The instance is
an `i-…` or `mi-…` identifier, or an `ecs:<cluster>_<task>_<runtime>` container.

**The one local port.** The plugin can only forward through a port on `127.0.0.1`,
so other local users of the server can reach that port while the tunnel is open.
The database's own login still applies to them.

The port is chosen before the plugin takes it. The daemon dials it only while every
listener on it belongs to the processes it started, so another process that takes it
first is not used and the connect fails. To check that, the daemon reads the kernel's
table of listening sockets under `/proc/net`, which is why its unit keeps
`ProcSubset=all`; a sandbox that hides the table fails the connect at once.

A connect that fails for the tunnel is `connect_failed` and says why: the CLI or the
plugin is missing, AWS denied the session, the instance is not connected to Systems
Manager, or the tunnel did not come up within 30 seconds. The CLI's output is not
logged or returned. A tunnel that ends while in use fails the next request on the
connection, and the one after it opens a new tunnel.

`aws` and the plugin end when the connection closes, its connect fails or is cancelled,
its profile is removed or the daemon stops. Closing a session or removing a profile
while one of its statements runs ends the tunnel when that statement does. The daemon
sends them `SIGINT` first, on which the plugin closes its session at AWS, and kills
what is left after 2 seconds.

### Copying the files a connection names by path

A connection can name files by path: the private key of an SSH tunnel, the root
CA, client certificate and client key of a PostgreSQL or MySQL/MariaDB connection,
and the CA certificate of the HTTPS proxy it goes through.
On the desktop those are paths on the desktop, which mean nothing on the machine,
so the copy carries the **content** and the machine never keeps a path of the
desktop.

`copy_profile` has no new field. Each file arrives as a secret in `secrets`, named
after its kind:

| Secret name | Profile field it replaces |
|---|---|
| `ssh_private_key` | the inline SSH tunnel's `key_path` (a tunnel that authenticates with a key) |
| `tls_root_ca` | `ssl_root_cert_path` |
| `tls_client_cert` | `ssl_client_cert_path` |
| `tls_client_key` | `ssl_client_key_path` |
| `proxy_ca` | the `ca_certificate_path` of the HTTPS proxy in `proxy_profile` |

```json
{"op": "copy_profile", "profile": {…},
 "secrets": [{"field": "tls_root_ca", "value": "-----BEGIN CERTIFICATE-----\n…"}]}
```

- **The content.** It must be PEM text (it starts with a `-----BEGIN` line), not
  empty and at most 64 KiB, the store's limit for one entry; anything else refuses
  the copy, naming the secret and never quoting it. A secret for a file the profile
  has no place for (a key for a password tunnel, a CA for a driver without TLS
  files) is refused too, and so is a copy that sends one secret name twice.
- **The stored profile.** The path is removed and the profile keeps a store
  reference under the secret's name, like every other secret of the copy, bound to
  the new profile id. `store_status` counts such a profile in `unavailable_profiles`
  while the store is locked, and unlocking changes nothing else.
- **The desktop.** The copy dialog reads each file when it opens: bounded to 64 KiB,
  as text, off the foreground. **What travels** has one row per file, with the choice
  **Copy this file** (the default) or **Use a file on the machine**. A file to be
  copied that cannot be read, is too large or is not PEM text blocks the copy, and the
  row and the refusal say why. Paths of the desktop are not sent.
- **A file on the machine.** Choose **Use a file on the machine** on the file's row and
  type its absolute path on the machine (it starts with `/`; `~` is not expanded).
  Only that path is sent: the desktop does not send the file's content, and the local
  profile and its saved SSH tunnel keep their own paths. In the protocol this is the
  path in the profile and **no** secret of that kind. `copy_profile` is refused, naming
  the file, when the server cannot use it; the dialog then keeps what was typed so the
  file or the path can be fixed. The same checks run again at every connect, because
  the file can change. See [Where to put the file](#where-to-put-the-file).
- **A URI profile.** A connection URI that names a file parameter (`sslrootcert`,
  `sslcert`, `sslkey`, `ssl-ca`, `ssl-cert`, `ssl-key`, `tlsCAFile`,
  `tlsCertificateKeyFile`, and `TrustServerCertificateCA` in a SQL Server connection
  string), in any letter case or percent-encoding, hides a path inside a string, so
  the copy is refused, and so is a connect of a stored profile that has one; copy the
  connection in host and port mode.
- **SQL Server** has one such file, the root CA (`tls_root_ca`).
- **The proxy CA.** It belongs to the proxy, not to the connection: the desktop lists
  **Proxy CA certificate** only for an HTTPS proxy that names one. The content must
  hold at least one certificate the daemon can use as a trust anchor, and arrives
  only with an HTTPS `proxy_profile`. A path on the server is sent as that proxy's
  `ca_certificate_path` and kept on the daemon's proxy; that file meets the same
  limits as the content (at most 64 KiB, with a usable certificate), checked when the
  copy arrives and at each connect. Both refusals carry `file_kind: "proxy_ca"` and
  never quote the content.
- **Older servers.** A daemon that does not advertise the `proxy_ca` capability
  would drop the certificate, so the desktop sends it nothing and says why: update
  the server, remove the CA certificate from the proxy, or set `proxy_ca_file` on
  the server.

#### Where to put the file

The server accepts a path only when all of these hold:

| Rule | Detail |
|---|---|
| A regular file | A directory, device or socket is refused. Links are resolved and the file they reach is checked and is the one the connection opens. The stored profile keeps the path you typed. For SQL Server the resolved file name must end in `.pem`, `.crt` or `.der`. |
| Owner | `root` or the daemon's user (`dbflux`). |
| Mode | Not writable by its group or by others. A private key (`ssh_private_key`, `tls_client_key`) is also not readable by them: `0600` or `0400`. |
| Every directory above it | Up to `/`, owned by `root` or the daemon's user and not writable by group or others. A sticky directory of `root` (mode `1777`, such as `/tmp`) is accepted when the entry below it has a trusted owner. |
| Not the server's own files | The data, configuration, state and cache directories of the daemon, the directory of the secret store, the carried-files directory and the unit's credentials directory (`$CREDENTIALS_DIRECTORY`) are refused. A path inside one gets the same answer whether or not the file exists. |
| No `..` | A path that goes up with `..` is refused; name the file by its direct path. |
| Readable | The daemon's user can open it. |

A directory such as `/etc/dbflux/tls`, owned by `root`, works:

```bash
sudo install -d -o root -g root -m 0755 /etc/dbflux/tls
sudo install -o dbflux -g dbflux -m 0600 client.key /etc/dbflux/tls/client.key
sudo install -o root -g root -m 0644 ca.crt /etc/dbflux/tls/ca.crt
```

The systemd unit sets `ProtectHome=yes` and `PrivateTmp=yes`, so the service does not
see files under `/home`, `/root` or `/tmp`: do not put them there.

**At connect.** The daemon reads the content from the store only for a profile that
references it, so a locked store refuses only the profiles that need it
(`secrets_locked`). How each consumer receives it:

| Content | Consumer | Delivered |
|---|---|---|
| `ssh_private_key` | the SSH layer, `userauth_pubkey_memory` | in memory; no file is ever written, and nothing else is offered (no agent, no default key files) |
| `proxy_ca`, or the proxy's server file | the TLS session to the HTTPS proxy | in memory, as a trust anchor for that hop only, besides the public roots and `proxy_ca_file` |
| `tls_root_ca`, `tls_client_cert`, `tls_client_key` | the PostgreSQL, MySQL and SQL Server drivers (SQL Server takes the root CA only) | as a path to a `.pem` file: the drivers take file paths (the MySQL driver rereads them at every connect and cancel), so the content is written for the life of the connection |

A key tunnel copied with neither a key's content nor a path uses what the daemon's own user
has: its SSH agent, then the default key files in its home directory. Those files are not
checked by the rules above.

The files are written to a directory on tmpfs, so a private key never reaches the
disk: `/run/dbflux-carried`, or the `carried_directory` of `daemon.toml`. The unit has
no `RuntimeDirectory=` (the socket directory `/run/dbflux` stays root-owned, mode
0711) and its `PrivateTmp=yes` puts `/tmp` on the disk on Debian, so
`packaging/systemd/dbflux-server.tmpfiles.conf` declares the directory
(`d /run/dbflux-carried 0700 dbflux dbflux -`). `systemd-tmpfiles` creates it at every
boot; `scripts/setup-headless-server.sh` and the Nix package install the file, and the
script creates the directory at once. The unit lists it in `ReadWritePaths=` because
`ProtectSystem=strict` makes `/run` read-only.

The daemon never creates the directory, changes its mode or falls back to another
place. It checks the directory at start and before every write: if it is missing,
is not a directory (a link is refused) owned by the daemon's user, or is accessible
to group or others, a connection that needs carried files is refused with the reason
and nothing is written; connections that need none are unaffected. Each connection
has its own 0700 directory inside it and each file is 0600. The connection holds a
dialer that owns them: the files are overwritten and removed when the connection
closes or a connect fails, and the daemon removes everything under the directory
when it starts, before it serves anything, never following a link. Such a connection
dials its database itself and hands the driver the stream (`direct` in the hop's
route) so that the dialer lives as long as the connection; in strict mode the driver
still verifies TLS against the real host.

The content is a `SecretString`/`SecretValue`: it is zeroized, never in a log record,
an audit row, an error or a `Debug` rendering.

### The store's status

`store_status`, advertised as `store_status`, tells the desktop what an unlock
prompt and its notices need without sending a passphrase:

```json
{"op": "store_status"}
{"id": 7, "type": "store_status", "state": "locked",
 "started_at_epoch_ms": 1765843200000, "unavailable_profiles": 3, "agent_calls_refused": 12}
```

- `state` is `locked`, `unlocked` or `not_initialized` (no store file: `dbflux-server
  store init` has not run).
- `started_at_epoch_ms` is when the daemon started; the desktop shows "restarted N ago"
  from it, which is how an operator learns the daemon restarted and the store is locked
  again.
- `unavailable_profiles` counts the profiles that need the store to connect (a value
  that resolves through it, an inline tunnel that authenticates with a password, or a
  proxy, whose password is kept in the store) while it is not unlocked; it is `0` once it
  is. A locked store cannot say whether a proxy has a password, so every profile that
  names a proxy is counted.
- `agent_calls_refused` counts, since the daemon started, the resolutions the agent
  socket asked of the store and was refused because it was locked or missing. It is a
  count and names no agent and no call. A call that needs several entries counts each
  one the store refused.

A refused unlock tells a client that declared `store_status` how it stands. Instead
of an `error`, the daemon answers `unlock_refused`:

```json
{"id": 9, "type": "unlock_refused", "code": "wrong_passphrase", "message": "…",
 "attempts_left": 2, "retry_after_ms": 0}
```

`code` is `wrong_passphrase` or `unlock_throttled`. `attempts_left` is how many wrong
passphrases remain before the uid has to wait (the first three are free; `0` once the
wait has started), and `retry_after_ms` is how long until an attempt is checked again
(`0` while attempts are free). Both are the daemon's own throttle, so the desktop shows
them and never counts for itself. A client that did not declare the capability gets the
`error` reply it always got, and `store_status` itself is refused with `not_supported`
on its connection.

### Push events

A connection that declares `push_events` in its `hello` is sent unsolicited `event`
frames, so the desktop learns that an approval arrived or was decided, and that the
store was unlocked or locked again, without polling. An event has `"type": "event"` and
**no `id`**, so it can never be taken for the reply to a request; a client reads every
frame, answers the ones with an `id` by id, and hands the rest to its event stream:

```json
{"type":"event","sequence":3,"lost":0,"event":"approval_pending",
 "approval":{"pending_id":"…","actor_id":"…","connection_id":"…","tool_id":"update_records",
             "classification":"Write","status":"pending","created_at_epoch_ms":1765843200000}}
```

| `event` | When | Payload |
|---|---|---|
| `approval_pending` | An agent's call was queued for approval. | `approval`: the summary `list_pending_approvals` reports. |
| `approval_decided` | A pending execution was approved or rejected, by this operator, another connection or another process. | `approval`, with `status` `approved` or `rejected`. |
| `approval_expired` | A pending execution reached its deadline undecided. | `approval`. |
| `store_status_changed` | The store's state or a counter of `store_status` changed. | `state`, `unavailable_profiles`, `agent_calls_refused`. |
| `sso_login_finished` | A login this connection waits for ended; no other connection is sent it. | `login_id`, `outcome`, and `audit_unavailable` when the result has no audit row. |

- **No secret.** An event carries only a summary that a request can read: ids, the tool,
  its classification and its status. It never carries a statement, a plan, a value, a
  rejection reason or an agent's arguments. `get_pending_approval` is the call that
  returns the redacted plan.
- **Order.** `sequence` counts the events queued for this connection from 1, and the
  events arrive in that order. The hello reply is always the first frame. Approvals
  that were already pending at the hello are not announced: subscribe first (declare
  the capability), then call `list_pending_approvals` and `store_status`, and treat an
  event for something the list already shows as a repeat.
- **A slow client.** Each connection has its own queue of 64 events. When it is full
  the **oldest** event is dropped and counted; the connection is never closed for being
  slow. `lost` on every frame is the total dropped for that connection, and a gap in
  `sequence` marks where. A client that sees `lost` grow, or a gap, reads the approvals
  and the store's status again. The desktop client delivers events on a bounded stream
  of its own and reports how many a lagging consumer missed.
- **Timing.** The daemon reads the approval store and the store's status about once a
  second while any connection wants events (it stops when none does), and at once after
  a decision or an unlock the operator channel made itself. An approval queued and
  expired between two reads is never announced, since a list never shows it either.
  `store_status_changed` is sent when the state or a counter differs from the last one
  sent, so a burst of refused agent calls is one event per read, not one per call.
- **Who gets them.** Only connections that declared `push_events`; every other client
  is sent exactly the frames it was before. A frame that does not fit the 16 MiB cap
  closes the connection (an event is a summary, so this is a bug, not a case).

### The detail of a pending approval

`list_pending_approvals` gives a summary. `get_pending_approval`, advertised as
`approval_detail`, gives what an operator needs to decide one:

```json
{"op": "get_pending_approval", "pending_id": "…"}
{"id": 11, "type": "pending_approval_detail", "detail": {
  "approval": {…the summary…}, "expires_at_epoch_ms": null,
  "client": {"id": "agent-a", "label": "Claude on the build box"},
  "connection": {"id": "…", "profile_name": "shop-prod", "driver": "postgres", "environment": "production"},
  "rule": {"kind": "policy", "policy_ids": ["ask-before-delete"], "summary": "…"},
  "runs_as": "app", "transaction_mode": "single_statement",
  "plan": {"language": "sql", "text": "DELETE FROM \"orders\" WHERE …",
           "arguments": {…redacted…}, "redactions": 1},
  "estimate": {"status": "available", "rows": 214, "exact": true, "method": "count"},
  "sample": {"status": "available", "columns": ["id", "status"], "rows": [[…]],
             "truncated": true, "redacted_columns": []}}}
```

- **`rule`** says why the call was queued: `policy` names the policies assigned to the
  client that ask for approval of this tool and class, `environment` says the profile's
  environment rule requires it, `unknown` says neither does any more (the rules changed
  after the call was queued). `client.label` is the name the client is registered under.
- **`connection.environment`** is the profile's built-in environment by its id:
  `development`, `staging` or `production`, and `null` when the profile has none.
- **`plan.language`** names the grammar of `plan.text` by the editor mode of the
  driver's query language: `sql`, `javascript`, `plaintext`, `cypher`, `lua`,
  `python` or `bash`. A plan with text always carries it (a `truncate_table` plan is
  in the connection's own language); a plan without text has no language and shows
  its `arguments`.
- **`runs_as`** is the database user the profile connects as, by the driver's own account
  of its configuration, and `null` when the profile names none. `transaction_mode` is
  `single_statement` for the tools that run one statement in the database's own implicit
  transaction (inserts, updates, upserts, deletes, truncate, drops and the DDL tools) and
  `unknown` for any other.
- **`plan.arguments`** are the tool's arguments with every sensitive value replaced by
  `[REDACTED]`, and `redactions` counts them. One rule decides, the audit log's
  (`dbflux_audit::redaction`): a key is sensitive when its name contains `password`,
  `passwd`, `pwd`, `secret`, `token`, `api_key`, `access_key`, `private_key`, `credential`,
  `authorization` and the like, whatever its case or separators (`db_password`, `apiToken`,
  `X-Api-Key`), at any depth, in a `set`, a `where` or anywhere else. In text (a raw SQL
  `query`, a command line, a connection string) the quoted literal after `PASSWORD`,
  `IDENTIFIED BY`, `SECRET` or `TOKEN`, a `key = 'value'` or `key=value` with such a name,
  a `--password value` flag, URL credentials, and long hex and base64 strings are replaced
  too, strings inside arrays included. **`plan.text`** is the statement the tool would run,
  planned by the connection's driver from those redacted arguments and redacted again by the
  same rule (those replacements count in `redactions` too); it is `null` when the daemon
  cannot plan it for this tool or driver.
- **A decided execution** (approved, rejected or consumed) has nothing left to decide: it
  answers `pending_not_found` and no read reaches a database.
- **`estimate` and `sample`** are computed on the daemon, read-only: a `count` of the rows
  the call's predicate selects, and up to 5 of those rows (at most 24 columns, text cells
  cut at 200 characters and redacted as text, bytes shown by size; columns whose names are
  sensitive by the same rule read `[REDACTED]` and are listed in `redacted_columns`). Both are reads under
  `ReadOnlyEnforcement::Required`, so the database itself refuses a write while they run, and
  a driver that cannot enforce that is never asked. **The pending statement itself is never
  executed**: only planning and these two reads reach the connection. They are bounded to
  20 seconds in all.
- **What it covers.** `delete_records`, `update_records` and `truncate_table` on a
  relational connection. For every other tool, and whenever the daemon cannot do a part
  read-only, that part is `{"status": "unavailable", "reason": "…"}` and says why: the tool
  has no preview here, the connection is not a profile of this daemon, the driver cannot
  enforce read-only, the store is locked (`secrets_locked`), the profile goes through a
  proxy or tunnel it cannot give a stream (`egress_unverifiable`), the connection failed, the
  driver is not relational. The
  daemon never fills a part in with a guess.

The call is rate limited like any other operation, and **audited before it returns**: an
`operator_approval_detail_read` row names the pending execution, the tool, the connection,
who asked, whether the estimate and the sample were available and how many rows the sample
holds, and never a value; a row that cannot be written within its bound answers
`audit_unavailable` and returns no detail, so the operator never sees rows the audit
trail does not know about. An unknown or malformed id answers `pending_not_found`; a
client that did not declare the capability is refused with `not_supported`.

### Operator statements

A statement through the operator channel follows the profile's read-only flag, its
environment rule and the dangerous-query check, in the same order as the headless
commands. Two things can stand between the statement and the database that the
operator can answer, and the rest are refusals nothing answers:

- **A typed confirmation** is what the environment rule "typed confirmation" and a
  dangerous statement (such as `DELETE` without `WHERE`) ask for. See "Typed
  confirmation" below.
- **No confirmation changes** a read-only profile (`read_only`), an environment that
  refuses mutations or destructive statements (`environment_refused`), an
  environment that requires an approval (`confirmation_required`, with no challenge:
  a typed phrase is not an approval and the operator channel does not grant
  approvals). These are answered the same with or without a confirmation attached.

For SQL, Redis, InfluxDB and CloudWatch the read-only, environment and approval
refusals come before any connection is made. For other languages (MongoDB, DynamoDB)
only the open connection can rate the text, so those rules are checked after it opens.
The dangerous-statement check comes before the connection for SQL only; for every
other language it needs the open connection. Where a refusal comes after the
connection opens, the tunnel and database session are used and nothing runs.

A statement is rated as the desktop rates it, and a read runs as the desktop runs it.
On a connection that is not read-only the database is not asked to refuse writes, so a
function that writes works as it does locally. On a read-only connection (its
read-only flag, or a read-only environment) anything that does not rate as a read is
refused, and a driver that can enforce read-only execution is also asked to; on a
driver that cannot, the rating alone decides. Agents keep their own rules.

### Typed confirmation

A client that declares `typed_confirmation` is offered a way to run a statement the
rules would otherwise refuse for a confirmation. The daemon decides everything; the
client only answers.

1. The statement is sent without a confirmation. The daemon refuses it with
   `confirmation_required` and a `confirmation` challenge in the error:
   `token` (128 random bits), `phrase` (the profile's name, which the operator must
   type), `reasons` (`environment_confirm_typed`, `dangerous:<kind>`) and
   `expires_in_ms` (120 s).
2. The client shows the reasons and asks the operator to type the phrase, then sends
   the same `execute_statement` with `confirmation: {token, phrase}`.
3. The daemon recomputes the rules itself, from the statement, the profile and the
   environment (nothing about the statement's class or the profile's rules is read
   from the client), and looks the token up **in that session's store, removing it
   whatever follows**: a token is single-use, so a wrong phrase, a guess or a replay
   costs it. It accepts only a token that has not expired, was issued for exactly
   this statement (a SHA-256 over the profile and every field of the request) and a
   phrase equal to the profile's current name, byte for byte.
4. A refused confirmation answers `confirmation_refused`, the statement does not run,
   and the error carries a fresh challenge when the statement can still be confirmed.
5. The reasons the daemon finds once the connection is open (the driver's own
   dangerous-query detection, a higher classification) must be covered by what the
   operator was shown. If the statement grew a requirement, it is challenged again
   with the whole set.

A session keeps at most 8 unspent challenges and drops the oldest. A client that did
not declare the capability is never offered a challenge, gets the refusal it always
got, and a confirmation it sends anyway is refused.

Every statement row in the audit log names what confirmation did in
`details_json.confirmation`: `not_required`, `challenge_issued` (the refusal that
issued a challenge), `confirmed` (the execution), or `refused:<why>` (`unknown_or_used`,
`expired`, `statement_mismatch`, `wrong_phrase`, `not_declared`). The token and the
typed phrase are never written.

**Codes are the contract; messages are informational.** A client must branch on the `code` field of an error (`confirmation_required`, `confirmation_refused`, `cursor_not_found`, …) and never on its `message`. Messages may be reworded between releases. In particular, a client that did not declare `typed_confirmation` still receives `confirmation_required` for a statement that needs a typed confirmation or an approval, but the message text is now different from earlier builds. Show it to the operator, but do not parse it.

**A confirmation on a statement that needs none is refused.** If a request carries a `confirmation` but the daemon's own rules say the statement needs none, the daemon answers `confirmation_refused` and does not run the statement. The token is spent, and the refusal is audited. A client sends a confirmation only in reply to a `confirmation_required` challenge for that exact statement.

### Profile listing

`list_profiles` answers one summary per profile: `id`, `name`, `driver`,
`environment`, `read_only` and `secret_source`, and never a secret value. A summary
also carries `driver_metadata`, the driver's own metadata on this daemon: its
category, query language, capabilities and the rest of what a local connection reads
from its driver. It describes the driver, not the profile, and holds no secret. A
desktop that needs to know what a remote connection can do (a document store, a
key-value store, which grid actions exist) reads it from there instead of guessing
from the driver id. The field is absent when the daemon does not have the profile's
driver, and from daemons that predate it.

### The hello

The first frame of a connection is a `hello`. It carries no `sequence` and no
`session_nonce`, and every field of it is read strictly:

```json
{"id":1,"op":"hello","protocol_version":2,"client_name":"my-tool","capabilities":["sessions","approvals"]}
```

- `protocol_version` must be 2; another version is answered `version_mismatch` and
  the connection closes.
- **`client_name` is required.** A hello without it is not a valid request: the
  daemon answers `protocol_violation` (the message names the missing field
  `client_name`) and closes the connection. It is a label for the daemon's log; at
  most 64 printable characters of it are kept.
- `capabilities` is optional and defaults to none.

The reply carries the `session_nonce`, the `server_version`, the `capabilities` and
`server_id`: the daemon's own random UUIDv4. The daemon creates it the first time it
opens its `dbflux.db` and keeps it in a single-row table there
(`cfg_server_identity`, migration 059), not in the encrypted store, because the
hello is answered before the store is unlocked. It never changes and says nothing
about the host. `server_id` is optional on the wire and does not change the
protocol version: a daemon that predates it sends none and a client that predates
it ignores the field, and a daemon whose database cannot give an id omits it and
logs why. The desktop keeps the id only when it is a valid random UUID.

Every later frame must carry the session nonce as
`session_nonce`, with a `sequence` that starts at 1 and rises by exactly 1.

A frame that breaks these rules — a repeated or skipped `sequence`, a
`session_nonce` that is missing, empty or another session's, a second `hello`, an
operation before the hello, a frame that is not a request — is answered
`protocol_violation` and the connection closes. Each refusal also writes an audit
row, `operator_protocol_violation` (category System, outcome failure, actor
`operator-uid-<uid>`), whose details name the rule (`sequence_replayed`,
`sequence_skipped`, `wrong_session_nonce`, `missing_session_nonce`,
`missing_sequence`, `hello_again`, `before_hello`, `invalid_frame`) and the
connection; the frame itself is never recorded. The row is written before the
refusal is sent. A peer that reconnects in a loop cannot flood the trail: each uid
writes at most 5 rows per rule per 60 seconds, the rest are counted, and the count
is written as one aggregated row (`suppressed` in its details) when the window
closes or the daemon stops.

### Operator protocol capabilities

The operator protocol is version 2 and stays so: new features are added as new
operations and optional fields, never by changing a shape a version-2 peer already
sends. The daemon's `hello` reply lists what it can do in `capabilities`, and a
client uses a feature only when the daemon advertised it. The desktop client
(`OperatorClient::request`) enforces that: an operation that needs a capability the
daemon did not advertise fails locally with `CapabilityUnavailable` and nothing is
written, because a daemon that does not know an operation answers by closing the
connection.

A peer newer than this build can list a capability this build does not know. It
reads as `unknown` instead of failing the `hello`, so a `hello` from a newer peer
still parses; `unknown` is never advertised and no operation needs it.

| Capability | Adds |
|---|---|
| `sessions`, `copy_profile`, `approvals`, `audit`, `unlock` | The operations of the first version-2 daemons. |
| `schema_granular` | `list_databases`, `schema_for_database` and `table_details`. |
| `result_paging` | A statement's rows come back a page at a time, with `fetch_page` for the rest. |
| `typed_confirmation` | `execute_statement` takes a `confirmation` that answers a challenge. |
| `driver_tunnel` | `driver_request` carries one request of the driver protocol to the session's connection. |
| `store_status` | `store_status`, and `unlock_refused` replies with the attempts left and the wait. |
| `approval_detail` | `get_pending_approval`: the redacted plan of a pending execution, its rule, what it runs as, and a read-only estimate and sample of the rows it touches. |
| `push_events` | Unsolicited `event` frames: approvals added, decided or expired, and the store's status. |
| `copy_inline_access` | `copy_profile` takes `ssh_tunnel_profile` and `proxy_profile`: the saved profiles the copy references travel with it. |
| `profile_admin` | `profile_impact`, `remove_profile` and `replace_secret`, and the `profile_removed` and `secret_replaced` events. |
| `profile_edit` | `read_profile` and `update_profile`: [editing a connection](#editing-a-connection), and the `profile_updated` event. |
| `connection_form` | `test_profile`, `cancel_profile_test` and `list_drivers`: [testing settings and listing drivers](#testing-settings-and-listing-drivers). |
| `copy_auth_profile` | `copy_profile` takes `auth_profile`, an AWS SSO profile without credentials, and answers `profile_copied_with_auth`. |
| `copy_managed_access` | `copy_profile` takes a connection with [SSM managed access](#ssm-connections), with its auth profile. |
| `sso_login` | `start_sso_login` and `cancel_sso_login`: [signing the server in to AWS SSO](#signing-the-server-in-to-aws-sso). Needs `push_events` too. |
| `login_required` | A [connect that needs a sign-in](#operator-connects-that-use-an-auth-profile) is answered with a `login_required` reply that names the auth profile. |
| `proxy_ca` | `copy_profile` takes the CA certificate of the HTTPS proxy, as the `proxy_ca` secret or as `ca_certificate_path` in `proxy_profile`. |
| `agent_session` | `agent_session {client}` turns this connection, for good, into an MCP stream served by the machine's agent engine as that trusted client. Offered only when the daemon has an agent engine. |

### Agent session over the operator channel

An operator client that saw `agent_session` in the `hello` reply may send one
last operator request:

```json
{"id":10,"sequence":2,"session_nonce":"…","op":"agent_session","client":"claude"}
```

On acceptance the daemon answers `{"id":10,"type":"agent_session_started","client":"claude"}`
and from the next byte on the connection is an MCP stream served by the machine's
existing agent engine (the same server, policies, approvals, sessions and audit
trail the agent socket uses). No later frame is read as an operator request:
operator frames for approvals, unlocks, profile edits or driver requests are only
MCP input and do nothing, including frames sent in the same write as the switch.
The reply to the switch is the last operator frame on that connection.

- **Conditions.** The request is accepted only when the client is a trusted,
  active client of the machine with a usable name (not empty, overlong,
  whitespace or control characters; at most 64 characters), and when nothing of
  this connection is open: no session, running test, object transfer,
  in-flight statement or other request, and no SSO login it is waiting for.
  Event frames already queued are written whole before the switch reply; no
  writer is aborted mid-frame. A busy connection is refused with
  `invalid_request` and stays an operator connection. An unknown or inactive
  client is refused with `untrusted_client`, an invalid name with
  `invalid_request`, and the connection closes; a refused request opens nothing,
  stores nothing and takes no agent-stream or session slot.
- **Identity and audit.** The agent engine's actor combines the operator uid
  (`operator-uid-<uid>`) and the client id, separated by U+001F (a character no
  configured client id can contain); policy assignments and trusted-client rows
  still use the client id. Every audit row the engine writes
  carries both in `actor_id` and `details_json` (`via: "operator_link"`,
  `operator_uid`, `client`), plus the operator-link suffix in its summary. The
  audit tools of the engine filter by that same actor. The switch itself writes
  an `operator_agent_session` row for a success or a refusal (invalid name,
  untrusted client, busy connection, cap reached, or no agent engine) naming the
  operator uid and a bounded, control-free representation of the client (at most
  64 characters); a long or unsafe name is never written or logged in full.
  Rate-limited frames of a switched stream write their refusal row with the
  operator uid, the client and the operator-link origin. Every daemon log line
  for a first-frame MCP error names only the error kind, never its payload.
- **Its rules.** The stream follows the agents' strict rules, not the operator's:
  the MCP policy engine, connection MCP gates, read-only and environment rules,
  approval queue and `self_approval_forbidden` apply unchanged. `approve_execution`
  and `reject_execution` are not listed by `tools/list` on this stream and are
  refused if called. No tool answers a stored credential.
- **Caps.** Agent streams have their own per-uid cap, separate from
  `max_connections_per_uid`: a switch holds one agent-stream slot only while it is
  served, releases the operator connection slot before the MCP stream begins, and
  leaves the operator's own connection allowance free. The slot is given back on a
  clean close, a lost link, a refused client and a daemon stop. The default cap is
  2 and is configured in `daemon.toml`; `max_agent_streams_per_uid = 0` refuses to
  start like a zero `max_connections_per_uid`:

  ```toml
  [limits]
  max_agent_streams_per_uid = 2
  ```

  A uid at its cap is refused with `too_many_sessions` (the operator cap code) and
  the connection stays an operator connection.
- **Ending.** Closing the link ends the agent's sessions and cancels its running
  queries, unlike the agent socket's sessions, which outlive their connection.
  A link that is lost ends the stream the same way. The switched stream keeps the
  daemon's idle timeout (`idle_timeout_seconds`): a stream silent past it closes
  and is torn down. Every exit from a link removes its per-link state, so a
  profile change or removal closes the linked sessions and a daemon stop closes
  and awaits them.
- **Logs.** No MCP frame, argument or result reaches the daemon's log at any
  level, including the debug level; first-frame errors log their kind only.

An older daemon never advertises `agent_session` and answers an unknown operation
the way it always did; an older desktop never sends it and sees the extra
capability as unknown. The operator protocol version stays 2.

### Administering a connection

A client that declares `profile_admin` can remove a connection from the machine and
replace one of its stored credentials. The desktop sends one request and the machine
decides; every refusal says why and applies nothing.

`profile_impact {profile_id}` reads what a removal or a replacement would touch and
changes nothing: the connection's name, driver and environment, the executions
waiting for a person on it, the agents a policy assignment binds to it (with their
roles, policies and whether one asks for approval), the credentials it carries
(`stored` is `null` while the store is locked, and `detail` names the database user
and host or the tunnel user and host, never a value), the inline tunnel's host, how
many operator sessions are open on it, and, for a production connection, the
challenge to type its name against.

`remove_profile {profile_id, confirmation?}` deletes the connection and what is
stored for it. In this order:

1. A **production** connection needs its name typed. The daemon issues the challenge
   (a single-use token bound to the protocol connection and the connection, the
   connection's name as the phrase, `production_removal` as the reason, 120 s) in
   `profile_impact` or in the refusal that asks for it (`confirmation_required`), and
   checks the answer itself: a wrong phrase, another connection's token, a replay or
   an expired token answers `confirmation_refused` with a fresh challenge, and the
   token is spent. A client that did not declare `typed_confirmation` can never remove
   a production connection. Other environments need no phrase.
2. Pending approvals refuse the removal: the reply is `removal_refused` with code
   `approvals_pending` and the pending calls. The check is made again under the
   profile registry's write lock, at the moment of removal.
3. A locked store refuses it with `secrets_locked` (`store_not_initialized` when
   there is no store) when the connection holds stored credentials; a connection that
   holds none is removed whatever the store's state.
4. The audit row (`operator_remove_profile`, with the uid, the connection and the ids
   of the agents bound to it, never a value) is written **before anything is
   deleted**; a row that cannot be written answers `audit_unavailable` and applies
   nothing.
5. The profile row and the saved proxy row only this connection used are deleted,
   then every store entry of the connection. A store that cannot sync its directory
   leaves the removal in place with a `warning`; a store that cannot be written after
   the row is gone says which credentials remain (and writes a second audit row)
   so they can be removed with `dbflux-server store remove`.
6. The connection's operator sessions and every agent's sessions on it are closed,
   and `profile_removed` is pushed.

Policy assignments are **reported, never edited**: an assignment to the removed
connection stays and matches nothing, so the agents bound to it are refused on their
next call because the connection no longer exists. The reply carries how many there
were (`agents_bound`).

`replace_secret {profile_id, kind, value, second_value?}` overwrites one credential.
The kinds are `database_password`, `tunnel_password`, `tunnel_private_key` (key text;
`second_value` is its passphrase, and a key sent without one removes the old key's),
`proxy_password` and `tls_client_certificate` (`value` is the certificate and
`second_value` its key, written together in one publication). Only kinds the
connection carries are accepted (`secret_not_carried`): a database password the
connection reads from the store, a tunnel with that authentication method, a saved
proxy with authentication, and key and certificate content the connection reads from
the store. A value of the wrong shape (empty, a key that is not PEM, an OpenSSH key
for TLS, a certificate without its key) answers `invalid_request` naming the rule and
never quoting the value. A locked store answers `secrets_locked`. The audit row
(`operator_replace_secret`) is written before the store, names the kind and carries no
value, length or text of one; the value is held in zeroizing strings from the frame to
the store and appears in no log, audit row, error or event. After the store is written,
the connection's operator sessions and every agent's sessions on it are closed, so the
next connection resolves the new value; calls waiting for approval resolve it when they
run. `secret_replaced` is pushed with the kind only.

`profile_removed {profile_id}` and `secret_replaced {profile_id, kind}` are push
events for the other desktops linked to the machine; they carry no name and no value.

### Editing a connection

A client that declares `profile_edit` can read the settings of a connection of the
machine and change them. Renaming is such a change. The result is what editing a local
connection gives, with the rules a copy already meets on the machine.

`read_profile {profile_id}` answers `profile_settings`: the connection (`profile`, a
`ConnectionProfile`), the saved proxy it goes through (`proxy_profile`), `stored`, one
`{name, stored}` for each credential or file (`stored` is `null` while the store is
locked), and `auth_profile_name` when it uses one. No value and no file content is
sent. Hooks are not sent. References into the machine's store are left out of
`profile`; `stored` names them. A literal secret in the settings is not sent either:

- A connection URI whose only credential is the password before the host is sent
  without it, as the desktop does when it edits a local connection, and `password` is
  listed as stored.
- Any other text that may hold a credential (a password or token parameter, another
  form of password before the host, a connection string with a password) is sent empty,
  whole, and its setting (`uri`, `url`, `endpoint`) is listed as stored.
- A literal value or a secret field of a driver is left out, and listed as stored.

The settings are read from the daemon's database, so they include what the running
daemon does not keep in memory.

`update_profile {update}` replaces the settings. `update.profile` is the connection
under the id it already has; `secrets` carries only the values that were replaced,
`cleared` the names of the stored ones the operator removed, and `ssh_tunnel_profile`,
`proxy_profile`, `auth_profile` and `bastion_host_key` mean what they mean in
`copy_profile`. Everything else is kept while the new settings still use it: stored
credentials and files, value references set on the machine, the pinned bastion key
while the tunnel leads to the same host and port, hooks, and the connection's MCP
governance. What the new settings no longer use leaves the store (the password of a
tunnel that now signs in with a key, for example). A replaced key keeps the stored
passphrase unless the update sends another or clears it. Changing a host keeps the stored
password, which is then sent to the new host, as on the desktop. Agent assignments
and policies are not changed.

A setting handed back as it was sent (empty, or the URI without its password) keeps
the stored text. A new text replaces the stored one: nothing of the old text is put into
it. A URI edited without a password keeps the stored password, even when the host
changes, as the connection's stored password, unless the update sends another or clears
it. A new URI that carries its own password drops the old one from the store too.
Listing a setting in `cleared` empties it.

A connection URI that holds its own password and was sent empty cannot take a new
`password` beside it, because the driver would go on using the one in the URI: the
update answers `invalid_profile`. Type the URI again without the password, or clear it.
Only a password parameter by its whole name, or a password between `://` and the first
`/`, `?` or `#`, counts here: an `@` or a longer name such as `sslpassword` does not.
When it cannot be told (an unencoded `/`, as in `app:pa/ss@host`), the new password is
refused too and the stored one is never dropped.

The server does not serve external (RPC) drivers, so a connection of one is neither
read nor updated (`invalid_profile`).

A connection whose stored hooks this server cannot read is not updated, and a load
error that the update does not resolve stays.

The daemon holds the profile registry's write lock for the whole update. In this order:

1. The checks. A connection that does not exist answers `unknown_profile`, an empty
   name `invalid_profile`, and the refusals of a copy keep their codes. An update of a
   connection that holds stored credentials, or that sends one, needs the store
   unlocked (`secrets_locked`, `store_not_initialized`). A refusal changes nothing and
   is audited.
2. The audit row (`operator_update_profile`, with the uid, the connection, and the
   names of the fields and credentials that change, never a value) is written **before
   anything changes**; a row that cannot be written answers `audit_unavailable`.
3. A new AWS SSO auth profile is added to the AWS config, the store entries change in
   one publication, then the proxy row and the profile row are saved. When a row
   cannot be saved, the previous store entries, proxy row and AWS config are put back.
   What cannot be put back is named in the reply and in a second audit row
   (`update_incomplete`); check that connection and save it again.
4. The connection's operator sessions and every agent's sessions on it are closed,
   and `profile_updated {profile_id}` is pushed to the connections that declared
   `profile_edit`. The reply, `profile_updated`, says how many sessions were closed.

### Testing settings and listing drivers

A client that declares `connection_form` can test the settings of the connection form
before saving them, as Test connection does for a local connection, and ask which
drivers the machine serves.

`test_profile {test_id, stored, settings}` opens the connection and closes it.
`settings` has the shape of the `update` of `update_profile`. With `stored: true`,
`settings.profile.id` names a connection of the machine, and what was neither sent nor
cleared is the stored one, as an update would keep it. With `stored: false` (the
default) the connection is new, and the rules of `copy_profile` apply. The reply is
`profile_tested {test_id, rtt_ms?}`; `rtt_ms` is how long opening took, and is absent
for settings that connect through the pipeline (an auth profile, a value reference or
an access method), for which the desktop shows no time either.

A failure is answered as for a session: `error` with the code and the driver's own
message (`connect_failed`, `secrets_locked`, `driver_unavailable`,
`egress_unverifiable`, the refusals of a copy or an update), or `login_required` with
the auth profile. A bastion host key the server does not know fails as it does for a
session. A credential the driver repeats in its message is replaced by `***`, unless
the same text also appears in the settings that are not secret (a password equal to the
user name stays, since replacing it would tell what it is). A value shorter than four
characters is replaced only where it is not part of a word.

Nothing is written: no connection, proxy row, store entry, AWS config section or known
host. The credentials the connection needs are kept in memory, apart from the store
file, under a random one-off id for the length of the test. The `egress_hop` audit row
of a proxy or tunnel names that id beside the connection's name. Temporary files,
tunnels and SSM sessions end with the test. A cancel or a lost connection cannot
interrupt a driver that is already connecting: a direct connection's carried TLS files
stay until the driver returns (or until the next start, if the daemon stops), and the
values of a tunnel can stay in memory until the blocking connect gives up.

- A locked store refuses only a test that needs a stored credential.
- A test writes no AWS config, so an AWS SSO auth profile is used when the server
  already lists one with the same values. Otherwise the answer is `invalid_profile`:
  saving the connection adds the profile.
- Connection hooks do not run, as in every operator session.

A running test counts as a session of its connection and uid, with the same caps, and
runs beside other requests. `cancel_profile_test {test_id}` ends it (`session_not_found`
when none is running) and is answered `profile_test_cancelled`; the test answers
`connect_failed`. A driver that is already connecting over its own socket cannot be
interrupted: its connection is closed when it arrives.

Every test writes one audit row, `operator_test_profile`, with the uid, the connection
(or the name of a new one) and the outcome, never a value.

`list_drivers` answers `drivers`, one `{id, metadata}` for each driver the daemon
serves in its [egress mode](#egress-mode). A driver that strict mode refuses is left
out. Form definitions are not sent: the desktop uses its own.

### The driver tunnel

`execute_statement` and the schema calls serve a relational SQL client. A linked
machine serves every driver it has, with the same calls a local connection makes,
because `driver_request` carries the driver protocol's own request and response
types (`DriverRequestBody` and `DriverResponseBody`, the types an external driver
host speaks): statements, schema, browsing and counting tables and collections,
explain and describe, row and document edits, key-value operations, code
generation, the root sections of object stores with their item actions, and the
buckets and objects of object stores (§ Buckets and objects), and the stores of an
AWS Secrets Manager connection (§ Secret stores of a connection). It is
advertised as `driver_tunnel`, and a connection uses it only when its client
declared the capability in its `hello`; a client that did not declare it gets
`not_supported` and sees nothing else change. Everything that existed before is
kept: the tunnel adds an operation and a reply, and the older operations are a
subset of it.

```json
{"id": 9, "sequence": 8, "session_nonce": "…", "op": "driver_request",
 "session_id": "…", "body": {"KvKeyCount": {"keyspace": null}}}
```

```json
{"id": 9, "type": "driver_response", "body": {"KvKeyCountResult": {"count": 7}},
 "classification": "Read", "environment": "allow"}
```

`body` is the JSON form of the driver protocol's request, and the reply's `body` is
its response. A failure of the driver itself (a missing table, a driver without the
call) is a `DriverResponseBody::Error` inside a `driver_response`, with the driver
protocol's own error codes; a refusal by the daemon's rules is an operator `error`
with one of the codes below, as for every other operation. `classification` and
`environment` say what the daemon rated the request at and what the profile's
environment decided, as in a statement reply.

**The daemon classifies every request itself.** Nothing about a request's class, or
whether it only reads, is taken from the client; the class comes from the request
kind and, for text, from the language's classifier and the driver's own language
service. The classifier has no default for a request kind it does not know, so a
request kind the driver protocol gains later is not served until the daemon is
taught what it is.

| Request | Treated as |
|---|---|
| `Ping`, `Schema`, `ListDatabases`, `SchemaForDatabase`, `TableDetails`, `ViewDetails`, `SchemaTypes`, `SchemaIndexes`, `SchemaForeignKeys`, `SchemaColumns`, `ActiveDatabase`, `SetActiveDatabase`, `PlanSemantic`, `CodeGenerators`, `GenerateCode`, `RootSections` | Metadata: no row of data is read or written, no audit row. `SetActiveDatabase` moves the session's own connection and no other. Code generators write text from a table's description and run nothing. |
| `BrowseTable`, `CountTable`, `BrowseCollection`, `CountCollection`, `DescribeTable`, `Explain`, `RootSectionItems`, `KvScanKeys`, `KvGetKey`, `KvExistsKey`, `KvKeyType`, `KvKeyTtl`, `KvBulkGet`, `KvKeyCount` | Read, audited as `operator_driver_request` with `details_json.request_kind`. |
| `Execute`, `ExecuteWithHandle` | Rated by the language's classifier exactly as `execute_statement` rates the text, and audited as a statement. |
| `Hello`, `OpenSession` | Never open anything. `Hello` answers the driver's description (kind, metadata, form definition) and `OpenSession` the session's own facts, with the operator session's id as the session id. An `OpenSession` that carries a profile or a secret is `invalid_request`: a tunnel cannot switch the session to another profile. |
| `CloseSession` | `invalid_request`; close the operator session with `close_session`. |
| `Cancel`, `CancelActive`, `CleanupAfterCancel` | The session's own cancel, answered at once on the cancel bucket. |

A read that carries raw SQL the driver splices into a query of its own (the `filter`
of `BrowseTable` and `CountTable`, the `query` of `Explain`) is rated at the higher
of a read and what the text itself is, by the shared classifier. Text that rates as a
read runs as the operator's own read does: on a read-only connection whose driver
enforces read-only execution the database is asked to refuse writes, and nowhere else.
The enforcement is the daemon's to set, never the client's (it is not part of the
request on the wire). An explained query is refused when it holds more than one
statement. The structured form of the same requests carries no raw SQL.

**Requests that change data meet the rules of a statement.** Every request that can
write goes through the one gate `execute_statement` uses: the profile's read-only
flag, the environment's decision at the request's class, the dangerous-request check,
the typed confirmation and, where the driver rates text, the driver's own language
service. The same refusals no confirmation changes apply (`read_only`,
`environment_refused`, `confirmation_required` without a challenge when the
environment requires an approval), the same challenge is issued for what a typed
confirmation can answer, and the request runs only when it is sent again with
`confirmation: {token, phrase}`. The token is bound to the exact request, every field
of it and the profile (a tunnelled statement has the identity `execute_statement`
gives the same statement), so a token issued for one key, row or document is refused
for another, and it is single-use. A client that did not declare `typed_confirmation`
gets the refusal and never a challenge. Rate limits, the cap on sessions and the cap on
requests in flight apply as to every other operation.

| Request | Class | Dangerous when |
|---|---|---|
| `InsertRow`, `InsertRowV2`, `UpdateRow`, `UpdateRowV2` | Write | an update's row identity names no column (`dangerous:update_no_where`), or a cell is a raw SQL expression (`dangerous:raw_expression_in_set`) |
| `DeleteRow` | Destructive | the identity names no column (`dangerous:delete_no_where`) |
| `InsertDocument`, `UpdateDocument` | Write | an `updateMany` has an empty filter (`dangerous:mongo_update_many`) |
| `DeleteDocument` | Destructive | a `deleteMany` has an empty filter (`dangerous:mongo_delete_many`) |
| `KvSetKey`, `KvExpireKey`, `KvPersistKey`, `KvRenameKey`, `KvHashSet`, `KvListSet`, `KvListPush`, `KvSetAdd`, `KvZSetAdd`, `KvStreamAdd` | Write | |
| `KvDeleteKey`, `KvHashDelete`, `KvListRemove`, `KvSetRemove`, `KvZSetRemove`, `KvStreamDelete` | Destructive | |
| `ExecuteRootSectionAction` | the `classification` the driver declares for that action | |
| `Execute`, `ExecuteWithHandle`, `Explain` with a `query`, a raw `filter` | what the shared classifier and the driver's language service rate the text at, never below a read | whatever the dangerous-query detection finds in the text |

A root section action is rated by what the driver declares for it, so its connection
opens before the rules are checked. An action or section the driver does not
declare, and a row identity whose columns and values do not pair up, cannot be rated:
the request is refused with `unclassifiable_request` and runs nothing, never guessed
at. Every request that reads data or changes it is a row of the audit log
(`operator_driver_request`, with `details_json.request_kind`, `classification`,
`environment` and `confirmation`; a tunnelled statement is a statement row), including
the refusals and the challenges, and neither the token, the phrase nor the request's
contents are written.

**Results are paged like a statement's.** The driver protocol's `QueryChunk` is never
sent: the rows of an `Execute*` or a browse come in the `driver_response`'s body as
`ExecuteResultSets`, `ExecuteWithHandleResultSets` or `BrowseResultSets`, and a client
that declared `result_paging` gets the first page with a `page` and fetches the rest
with `fetch_page`. Without paging, a statement keeps its 500-row clamp, and a reply
that would not fit the 16 MiB frame is replaced by `response_too_large`.

#### Buckets and objects

`ObjectStore` carries the object storage calls of an S3-like connection, rated like
the desktop's own actions on a local connection. No confirmation is asked beyond the
profile's environment rules: there is no dangerous-request check for objects, and the
desktop's own delete dialogs are the same as for a local connection.

| `ObjectStore` request | Class | Audit row names |
|---|---|---|
| `ListBuckets`, `BucketDetails`, `EstimateBucketSize`, `List`, `Head`, `Versions` | Read | the bucket, and the prefix or key |
| `Presign` for `Get` | Read | the key, method and lifetime |
| `CreateEmpty`, `CreateBucket`, `Presign` for `Put` | Write | the bucket and key |
| `Copy`, `Delete`, `DeletePrefix` | Destructive | the keys or prefix |
| `DeleteBucket` | AdminDestructive, as the S3 driver rates its bucket action | the bucket |
| `ReadBegin` and its chunks | Read | the key and size, one row when the read ends |
| `WriteBegin`, its chunks and `WriteCommit` | Write | the key and size, one row when the write ends |

A presigned URL gives whoever holds it access with the server's credentials until it
expires, whatever the profile allows afterwards. A download URL is therefore a read
and an upload URL a write, refused on a read-only profile. The URL is returned to the
operator and never written to the audit log or a log file.

The desktop renames an object with a `Copy` and a `Delete`. A copy can replace the
object at the new key, so both have the same class and a rule that refuses the
deletion refuses the rename before anything changes. A deletion that fails later, for
example because S3 denies it, leaves both objects: delete the old one again.

Replies are bounded: a listing comes a page at a time, buckets and versions stop with
an error past 10,000 entries, and a size estimate walks at most 100,000 objects.
`DeletePrefix` removes every object under the prefix; in a versioned bucket their
older versions stay. If it takes longer than the desktop waits for a reply
(5 minutes), the desktop reports a timeout while the server goes on, and the audit row
is written when it ends. A server that stops before that leaves no row.

**Content.** Downloading, uploading, previewing, editing and opening an object as a
table or spreadsheet work as on a local connection. Content travels in chunks of 2 MiB
(see `docs/DRIVER_RPC_PROTOCOL.md`, § Object content). No request takes a file path:
the desktop reads and writes its own files. An upload or an edit is rated once, as a
write, when it begins, so a typed confirmation is asked once and names the object.
Each object has one audit row, written when its transfer ends, with the bucket, key,
size and outcome, never the content. The many ranges read from one object are one row;
an object without an ETag or date is grouped by a digest of its copied content. A
successful `DeletePrefix` row also holds the number of objects deleted.

What waits on the server:

- A read of an S3 object whose store names the version it read holds nothing but the
  chunk being sent, so it has no size limit. Each chunk is a `GetObject` of its own,
  conditional on that version.
- A write waits in a file under `object-transfers/` in the server's data directory,
  readable by the server's user only, and is sent to the store with one `PutObject`
  when it is complete. That needs as much free disk as the object.
- A store that cannot read ranges, or reports neither an ETag nor a date, is copied there
  first, at most the size `HeadObject` announced; an object that grows fails as changed.

An object written, or copied for reading, is at most 5 GiB, the largest a local upload
takes too; a larger one is refused before anything is sent. A connection may have 8
transfers and 5 GiB of temporary files under way, and the server 64 and 10 GiB. A
transfer that fails, is given up, loses its link or goes 10 minutes without a request
stores nothing and its file is removed; so is every file when the server stops, and
when it starts every file no running server holds. A profile that became read-only,
or whose environment now refuses writes, stores nothing at the commit either.

A commit already under way runs to its end. Until then the server refuses another
write of that bucket and key, and a copy, rename or deletion of it, so that the older
write cannot end after a newer change and undo it. The server matches on bucket and
key alone, so it holds across sessions, profiles and credentials, and also refuses the
same names on an unrelated endpoint while the write lasts. It does not cover writes
made by anything other than this server, deleting the bucket, or a server restarted
while the store is still receiving an upload.

The other changes hold their keys the same way until the store has answered. While a
copy, a deletion, a folder deletion or a new folder is under way, a save of a key it
touches is refused, and so is another change that writes one of them. Deletions do not
refuse each other, and neither do two copies of one source.

#### Secret stores of a connection

An AWS Secrets Manager connection of a linked machine opens in the same window as a
local one, with its Secrets Manager and Parameter Store stores and its region picker.
`SecretStore` carries the calls (see `docs/DRIVER_RPC_PROTOCOL.md`, § Secret stores).
They run with the server's credentials, and both the server and the desktop need this
version.

| `SecretStore` request | Class | Audit row on the server |
|---|---|---|
| `Stores`, `Regions` | Metadata | none |
| `List`, `Describe`, `Versions` | Read | `operator_driver_request` with the store and name |
| `GetValue` | Read | `secret_value_retrieved`, or `secret_value_retrieve_failed`, with the version |
| `PutValue`, `Create` | Write | `secret_value_written`, `secret_created` |
| `RollBack`, `Restore`, `RotateNow`, `UpdateRotation`, `UpdateTags`, `UpdateDescription` | Write | the desktop's action of the same operation |
| `Delete` with a recovery window | Destructive | `secret_delete_scheduled` |
| `Delete` without recovery | AdminDestructive | `secret_deleted` |

The rows of a value read and of a write are in the `secret_store` category, as on the
desktop, and name the operator, the profile, the store, the name and the version.
No row holds a value, a description, a tag value, or any text of a store, a driver or
a panic.

- A refusal recorded by the machine keeps its own words. A blank name is recorded as
  `(blank name)`.
- A failure the store answered is recorded with the generic fixed text.
- A change that failed after reaching the store is `*_failed`, with the fixed text `the
  request failed after it reached the store; the change may have been made`. A panic
  or internal error there answers the desktop with that same fixed text as a
  connection failure, never a panic's words.
- A panic or internal error in a read after reaching the store answers the fixed text
  `the store request failed after it reached the store`.
- These guarantees cover replies, captured log records and audit rows. The default
  Rust panic hook still writes a panic's payload to stderr, as for a local connection.
- A dead hop, a required sign-in, a locked store or a challenge keeps its own error
  code and words, for reads and changes.
- A failed `GetValue` answers the desktop with the store's own message, detail, hint,
  code and retriable flag, as a local connection shows it; its audit row keeps only
  the generic text.

The desktop's own write seam records its row on this computer as well. A change that
needs no typed confirmation leaves one row on the machine: the change's own action
(`secret_value_written`, `secret_deleted`, and so on), or its `*_refused` or
`*_failed` action.

A change under an environment rule that asks for a typed confirmation leaves two
rows on the machine: the challenge first, as the operation's `*_refused` action with
outcome `failure`, error `confirmation_required` and confirmation `challenge_issued`,
and then, once confirmed and run, the change's own row. If the confirmation is
declined or never sent, only the first row remains.

A read-only profile reads values, as on the desktop, and refuses every change. The
environment rules and typed confirmation apply as to any other change; a
confirmation is bound to the exact request, so one asked for a name runs nothing
else. The server also holds a write to the store's own rules before calling it:
what the store supports, the recovery window, and the exact name for a deletion
without recovery.

**Values.** A value crosses only in `GetValue`'s answer, which the window asks for
when you retrieve a value, and in `PutValue` and `Create`, when you save one. No
listing, description, version list, confirmation or log line carries it. The
server keeps none: the value, the base64 buffer made to encode it and the server's
operator and driver-socket frame buffers are wiped once the answer is written, and
each frame buffer wipes every allocation it releases when it grows. Memory the JSON
decoder holds, the machine link client's read buffer and the SSH pipes the link
travels through are not wiped. An error the store words itself reaches the desktop
as on a local connection, while the audit row keeps only the generic fixed text.

**Agents.** These requests exist only on the operator socket, which takes operator
accounts. No MCP tool, agent session, approval or script of the server can reach
them.

**Region.** Switching the region opens another session with `OpenInRegion`. The
server moves the session's copy of the profile to that region and keeps its
endpoint, auth profile, access key and egress rules; the request carries nothing but
a region name, and the saved profile does not change. The region starts with a
lowercase letter and stays in the saved profile's partition. The regions offered
are the ones the server's credentials can list.

### Granular schema calls

`browse_schema` returns the whole server's snapshot in one frame, which a server
with many databases or tables cannot always fit. With `schema_granular` a client
asks for one node at a time, as a sidebar expands it. All three run on the
session's connection, which opens on first use like any other call of the session:

| Operation | Request fields | Reply |
|---|---|---|
| `list_databases` | `session_id` | `databases`: each `name` and `is_current`. |
| `schema_for_database` | `session_id`, `database` | `database_schema`: the schema's tables and views, without column details. |
| `table_details` | `session_id`, `database`, optional `schema`, `table` | `table_details`: the table's `columns`, `indexes` and `foreign_keys`. |

They are reads that touch no row of data and, like `browse_schema`, write no audit
row; the request rate limit applies to them as to every other operation. An unknown
database, schema or table answers `object_not_found`, a driver without the call
answers `not_supported`, and an empty, NUL-containing or over-512-byte name is
`invalid_request` before the driver is reached. Whatever the operation, a reply
larger than the 16 MiB frame cap is never sent: it is replaced by
`response_too_large` with the same id and the connection stays open, so ask for one
database or one table instead. `browse_schema` is unchanged.

### Paged results

Without paging, a statement's result is cut at 500 rows and the cut is only a
`rows_truncated` flag. A client that declares `result_paging` in its `hello` gets
every row the daemon keeps, a page at a time, and the cut, when there is one, is
reported explicitly. The daemon turns the feature on for a connection only when
that connection's client declared it, so a client that predates it keeps the 500-row
clamp and a reply without a `page`.

How it works: **the statement runs once.** The daemon asks the driver for up to
10,000 rows, answers the first page, and keeps the rest in the session behind a
cursor. It never runs the statement again for a later page, because a second run can
see different rows or repeat a write, and only some drivers have a cursor that stays
valid between calls.

- **The page.** The request's `limit` is the page size, clamped to 500 (500 when
  absent). A page also stops at 4 MiB of serialized rows, so a page of wide rows holds
  fewer, and a single row wider than that goes out alone. The reply's `page` says
  where the page sits: `page_size`, `rows_in_page`, `rows_before`, `rows_retained`
  (the rows the result has after the cap), `truncated_at_hard_cap` and `next_cursor`.
  The reply of a result that fits one page carries a `page` with no cursor.
- **The hard cap.** One result keeps at most 10,000 rows and 8 MiB of serialized
  rows. When the result is longer, or the driver says it dropped rows,
  `truncated_at_hard_cap` is true on every page: the statement may have more rows
  than the daemon holds. A result of exactly 10,000 rows reports it too, because the
  driver was asked for no more. `truncated_by` names the limit that cut it, and is
  present exactly when `truncated_at_hard_cap` is true: `rows` (the 10,000-row cap,
  reached or exceeded), `bytes` (the 8 MiB cap, reached first) or `driver` (the driver
  dropped rows below both caps). It is sent only to clients that declared
  `result_paging`, like the rest of `page`; a client must not guess a cause when it
  is absent. Only the first result set of a batch is paged; the
  others come back cut to the page size with their `rows_truncated` set.
- **Cursors.** `next_cursor` is 128 random bits, opaque, and works only on the
  session that ran the statement. `fetch_page` (`session_id`, `cursor`) answers
  `page_fetched` with `rows` and a `page`, and spends the cursor: the page's own
  `next_cursor` is the next one. A cursor that was already used, has expired (5
  minutes after it was issued), was dropped, or never existed all answer
  `cursor_not_found`, the same for every cause. A session's next statement, closing
  the session, and the end of its connection (including the idle timeout) drop its
  cursors.
- **Bounds.** A session keeps at most 4 results (more than one only when its
  statements run at the same time) and all sessions together keep at most 128 MiB.
  A result that does not fit still delivers its first page, with no `next_cursor` and
  `cursor_unavailable` set to `too_many_cursors` or `memory_budget`, so the missing
  rows are never silent.

Fetching a page is not a statement: it writes no audit row, because the statement
that produced the rows was audited, and it draws on the same request rate limit.

**Retained-result budget.** Rows kept behind cursors share one daemon-wide budget of 128 MiB. Each operator connection may hold at most its share of it: the budget divided by `max_connections_per_uid`, the cap on concurrent operator connections. Agent streams have their own cap (`max_agent_streams_per_uid`, default 2) and do not count against `max_connections_per_uid`. One connection (one desktop's sessions) therefore cannot starve another connection of the same operator, and every admitted connection can always keep a cursor. When a result does not fit, either in the daemon budget or in the connection's share, its first page is still delivered, with `cursor_unavailable: "memory_budget"` and no `next_cursor`. Cursors expire after 300 s. Their bytes are returned when a cursor is fetched, dropped by the session's next statement, or released when its session or connection closes. When a new result does not fit, the daemon first drops the expired cursors of every session and tries once more, so an idle session cannot keep budget that nobody can use. A larger `max_connections_per_uid` means a smaller share per connection.

### Limits and error codes

| Code | Meaning |
|---|---|
| `confirmation_required` | The statement needs a typed confirmation (the error carries a challenge for a client that declared `typed_confirmation`), or needs an approval, which no confirmation replaces. |
| `confirmation_refused` | The confirmation sent was refused and the statement did not run; its token is spent. |
| `driver_unavailable` | In strict mode, the driver has no verified-TLS gate and no exception applies; in either mode, it is not built in or (relaxed) not served. The message names only the routes that serve that driver: the bastion-loopback SSH tunnel only for a driver that can run over a provided stream, and otherwise that no route serves it in this build. |
| `protocol_violation` | The frame broke the protocol (see [The hello](#the-hello)); the connection closes and the refusal is audited. |
| `read_only_unenforceable` | Sent by an older server: the driver cannot enforce read-only execution for a read. |
| `too_many_statements` | 32 statements already in flight on the connection. |
| `too_many_sessions` | 8 open sessions on the connection, 16 for the uid, or the operator uid's `max_agent_streams_per_uid` agent streams. |
| `rate_limited` | The uid's request bucket is empty; the connection stays open. |
| `untrusted_client` | `agent_session` named a client the machine does not trust or has deactivated; the connection closes. |
| `unlock_throttled` | The uid is waiting out an unlock backoff. |
| `audit_unavailable` | The action's audit row could not be written within 6 s: a copy, unlock, approval or rejection is reported failed (an approval or rejection stays applied). A statement or driver request is different, see [A statement that ran without its audit row](#a-statement-that-ran-without-its-audit-row). |
| `object_not_found` | A granular schema call named a database, schema or table the driver does not have. |
| `not_supported` | The driver does not implement the granular schema call. |
| `invalid_request` | A name in a granular schema call is empty, contains NUL or is over 512 bytes, or a replacement's value has the wrong shape. |
| `approvals_pending` | Executions are waiting for a person on the connection; answered as `removal_refused` with the list. |
| `secret_not_carried` | The connection does not carry the kind of credential `replace_secret` named. |
| `unclassifiable_request` | A tunnelled request the daemon cannot rate (a root section action the driver does not declare, a row identity that does not pair its columns and values); nothing ran. |
| `egress_unverifiable` | The profile goes through a proxy or an SSH tunnel the daemon cannot give a stream: its driver cannot take a provided stream, it names both a proxy and a tunnel, its proxy is disabled, has a login over `http` or `socks5`, or is not on this daemon, or it dials several hosts. The profile is kept and does not connect; the message says which. |
| `cursor_not_found` | The cursor was already used, expired, dropped by the session's next statement, or is not this session's. |
| `response_too_large` | The reply would not fit in one 16 MiB frame; it was not sent. |
| `aws_cli_missing` | `start_sso_login`: the `aws` command line tool is not on the daemon's `PATH`. |
| `login_required` | The connection's auth profile has no session the daemon can use; sign in with `start_sso_login`. |
| `invalid_profile` | The connection, or the AWS profile its auth profile names, cannot be used as configured. |
| `sso_login_failed` | `start_sso_login`: the login was cancelled or ended before there was a verification address to hand out, or the address was not an AWS one. |

Requests are limited per uid with a token bucket of 100 requests that refills at
50 per second. Cancelling a statement draws on a bucket of its own, 10 cancels
refilling at 5 per second, so a uid that spent its request allowance can still stop
the statement it is running. The wait a `rate_limited` reply advertises is rounded
up to a whole millisecond, so a retry after it finds a token.

Copy and unlock are audited first or they do not stand, each in its own
order. An unlock verifies the passphrase, writes its audit row, and only then
installs the store's keys, so a row that cannot be written leaves the store as it
was. A copy that passed validation writes a request row,
`operator_copy_profile_requested`, before it writes anything: the operator, the source
and new profile ids and, when one is carried, the auth profile's name. When that row
cannot be written, nothing is written and the reply is `audit_unavailable`. A refused
copy has only its `operator_copy_profile` row. The copy then publishes its store entries
and profile row, writes its `operator_copy_profile` result row within the bound, and is
undone (entries and row removed, nothing registered) when the row cannot be written. A rollback that itself fails says so in the reply,
names the copied profile's id and what remained, because that copy can come back
at the next start. The same holds when the profile save itself fails and the removal of the
store entries then fails: the reply says the copy failed and that its secret entries may
remain under the profile id (remove them from the secret store; `dbflux-server store` has no remove command yet), and an error audit row
records the failed rollback. The whole copy, its audit row and its rollback run to their end
even if the connection that asked for it goes away meanwhile.

A request row with no `operator_copy_profile` row after it for that copy means the
daemon stopped in the middle, or could not write the result row. The connection, its
store entries or the AWS config section may exist: check for the new profile id.

A copy whose store write was applied but could not be made durable — the store file
was replaced and syncing its directory then failed — is kept, not undone: the new
content is in place. The reply is still `profile_copied`, with an added `warning`
field saying the copy may not survive a crash (the field is absent for a durable copy,
so clients that predate it are unaffected), and the audit row is a warning with
`"durable": false` in its details. If the daemon's host crashed before the
directory was synced, first check whether the profile exists. When it does not, copy it
again, so the profile is not duplicated. When it does, check that each secret it needs
is in the store, because the profile row can survive a store replacement that was lost,
and restore any missing entry under the existing profile id with `store set`.

An approval or rejection cannot be taken back. When its audit row cannot be
written the reply is `audit_unavailable` and says the decision was applied but not
audited; the decision stays applied. When the decision does not finish within the
6 s bound, the reply says it may or may not have been applied and recorded.

A copy refused because the store is locked or missing is audited like any
other refusal. A statement that
started is audited even if its connection ends while it runs: the connection's end
sends the driver's own cancel, but never drops the row. A copy interrupted between the
store batch and the profile save removes the batch.

#### A statement that ran without its audit row

A statement or driver request has already run when its audit row is written, so
the reply cannot say it did not run. When the row cannot be written within the 6 s
bound, the reply is the statement's own — its result, or its own error — with one
more top-level key, `audit_unavailable`, holding a message that says the action
ran and is not in the audit trail:

```json
{"id":7,"type":"statement_executed","results":{...},"classification":"Read","environment":"allow","audit_unavailable":"the statement ran, but its audit row could not be written: ...; it is not in the audit trail"}
```

The key is absent when the row was written, so a frame without it is audited. An
older client that reads only the fields it knows ignores the key and still gets the
result; a client should show the message to its operator, because the action is
not in the trail. It is also logged as a warning. A reply that is replaced because
it exceeds the frame cap (`response_too_large`) carries the key too.

**What the desktop does with it.** The desktop reads the key on every reply and
tells the operator, by the place the action's answer is shown, that the action ran
on the machine and is not in its audit log:

| The answer holds | The desktop shows the notice |
|---|---|
| A result set a grid shows (a statement, a browse, nearest neighbors, an instance inspector) | As a `WARNING` line of the result: in the footer of a result with columns, in the body of a statement without a result set, which keeps its result tab for it. |
| A result no view draws (the samples of a chart, the statements of a schema change, a visual mutation, an import script, a count, the version read of a profile copy) | As a warning toast naming the machine, once for every distinct notice of the run. |
| A row edit (insert, update, delete, in a table or a collection) | As a warning toast naming the machine, once for every distinct notice of a bulk edit. |
| Anything else (a key-value write, a root section action, opening or closing a session, a refusal) | As the same warning toast. |

The result footer says it in the language of the desktop, and the toast names the machine
and carries what the machine said as its cause; the toast is also an entry of the
desktop's own audit log and its notification center. The desktop never hides the
result because its audit row is missing: the action ran, and the notice only says
where it is not recorded.

The desktop's driver for a machine carries the notice as data, never as text: a
result holds the machine's name and what it said, and the desktop words it in its own
language where it shows it.

## The agent socket

Agents reach the daemon through `dbflux-agent`, the forced command of their SSH key,
which forwards MCP to the agent socket. Every limit below is enforced by the daemon,
per kernel-attested peer uid. Every refusal is audited, except a connection
closed for silence, which is only logged.

- **First byte.** A connection that has not sent a byte within 5 seconds is closed
  and takes no connection slot. The daemon logs it once per refusal window.
  `dbflux-agent` prints `the daemon … closed the connection before replying` and
  exits with code 1.
- **Pending connections.** A uid may hold at most 8 connections that have not yet
  sent their first byte. The ninth is closed at accept and audited as
  `per_uid_pending_cap`, so silent connects cannot exhaust descriptors.
- **Sessions.** A uid may hold the configured number of connections that have spoken
  (`DaemonLimits::new`); the next one is closed and audited as
  `per_uid_connection_cap`. A connection that is silent for the idle timeout is
  closed. The timeout is per connection, so a tool call that runs longer than it
  without any byte moving ends the session. The sessions the agent opened survive in
  the daemon, but `dbflux-agent` does not reconnect once it has started forwarding: it
  exits, and the MCP client has to start a new agent connection to reach them again.
- **Frame size.** One MCP frame may carry at most 16 MiB; a larger one ends the
  connection.
- **Request rate.** Every frame a uid sends takes a token from its bucket: a burst of
  100, refilling at 50 per second. The bucket belongs to the uid, not the connection,
  so reconnecting does not refill it. A request over the rate is not run: the peer
  gets a JSON-RPC error with code `-32600` and `error.data.code` set to
  `rate_limited` (with `burst` and `refill_per_second`), and the connection stays
  open. A client that half-closes its side still receives the reply to a request
  that was refused. Refusal replies waiting for a slow peer are held to 1 MiB per
  connection; a refused request whose id is larger than that closes the connection.
  A frame cut off by a read error, such as one past the size cap, is not charged.
  A notification over the rate is dropped. Each refusal is audited as
  `request_rate_limited`, with at most five rows per minute per uid and one aggregate
  row for the rest.
- **Audit queue.** Refusal, cap and escalation rows are written by a single task
  behind a queue of 256 rows, so a wedged audit database cannot stop the daemon from
  accepting a legitimate peer. If the queue fills, the newest rows are dropped,
  counted and logged; the next row that finds room is preceded by one
  `system_audit_rows_dropped` row with the count, and a count still unreported at
  shutdown is written then.
- **Shutdown.** `DaemonServer::shutdown` writes the pending aggregate rows, closes
  the queue, waits for every queued row to be written and then writes the aggregate
  of any rows the full queue dropped, all inside one bound; if the bound passes, the
  number of rows lost is logged. `accept_peers` calls it when it ends by
  itself, and `dbflux-server daemon` calls it in its teardown after a signal,
  once the connections and client sessions have stopped.

## Deployment

The daemon runs only under systemd, started by its two sockets, as the
unprivileged `dbflux` user. Nothing an agent or the desktop can reach ever starts
it, creates its sockets or replaces its binary. The files for this live in
`packaging/systemd/` (units), `packaging/headless/` (examples) and
`scripts/setup-headless-server.sh` (setup).

### What the setup creates

| Item | Value |
|---|---|
| Daemon user | `dbflux`, no login shell, state in `/var/lib/dbflux` (mode 0700): `dbflux.db` and `store.db` |
| Agent group | `dbflux-agents`; each agent is its own user `dbflux-agent-<name>`, a member of it |
| Operator | user `dbflux-operator` in group `dbflux-operator`; its uid is `operator_uid` in the configuration |
| Socket directory | `/run/dbflux`, mode 0711, root:root, created by systemd |
| Agent socket | `/run/dbflux/agent.sock`, mode 0660, owner `dbflux`, group `dbflux-agents` |
| Operator socket | `/run/dbflux/operator.sock`, mode 0660, owner `dbflux`, group `dbflux-operator` |
| Binaries | `/usr/lib/dbflux/dbflux-server` and `dbflux-agent`, root-owned |
| Digest file | `/etc/dbflux/dbflux.sha256`, root-owned: the digests of both binaries |
| Configuration | `/etc/dbflux/daemon.toml`, root:dbflux, mode 0640 |

The daemon checks the owner, group and mode of both inherited sockets and refuses
to start when they differ (see [Startup refusals](#startup-refusals)).
`scripts/test_headless_packaging.py` fails when a unit and the daemon's constants
disagree.

### Install

There are two ways to get the two binaries onto the server. Both end in the same
script, run as root, and both are checked before anything is installed.

**From a release (signed).** Each stable and rc release, and the nightly when its
signing key is configured, publishes `dbflux-server-linux-x86_64`,
`dbflux-server-linux-aarch64`, `dbflux-agent-linux-x86_64` and
`dbflux-agent-linux-aarch64`, a `SHA256SUMS` file listing all four, and
`SHA256SUMS.asc`, its detached GPG signature. The binaries are built on Ubuntu
22.04 (glibc 2.35) like the desktop packages. The signature is made with a
dedicated signing subkey; its public key is committed to the repository at
`packaging/keys/dbflux-release-signing.asc` (see [Release](RELEASE.md) for the
fingerprint and how the key is rotated or revoked).

You need `gpg` and `gpgv` on the server (Debian and Ubuntu: `apt install gnupg
gpgv`). Download the two binaries for your architecture, `SHA256SUMS` and
`SHA256SUMS.asc` into one directory, take the setup script and the public key
from a checkout of the same release tag, and check the key's fingerprint against
the one in [Release](RELEASE.md) before you trust it:

```bash
gpg --show-keys --fingerprint packaging/keys/dbflux-release-signing.asc
```

Then, as root:

```bash
scripts/setup-headless-server.sh \
  --server-binary ./dbflux-server-linux-x86_64 \
  --agent-binary  ./dbflux-agent-linux-x86_64 \
  --sha256sums ./SHA256SUMS \
  --signing-key-fingerprint <fingerprint from the release page> \
  --operator-key ./operator.pub --operator-from 203.0.113.7 \
  --agent claude=./claude.pub --agent-from 198.51.100.0/24
```

On a new installation the script asks for the [egress mode](#egress-mode); without a
terminal, add `--egress strict` or `--egress relaxed`.

The script copies `SHA256SUMS` and `SHA256SUMS.asc` to a private scratch
directory, checks the signature with `gpgv` against the public key (converted
into a throwaway keyring: your own GnuPG home is never touched), then runs
`sha256sum --check --ignore-missing` on the two binaries against the signed file,
and refuses on any failure: no signature, an invalid or wrong-key signature, a
`SHA256SUMS` that was edited, a binary that was changed, or a binary the release
does not list. `--signing-key-fingerprint` additionally requires the signature to
come from that signing subkey (or its primary key); without it any key in the
committed file is accepted. While the maintainer has not yet committed the
public key the script refuses with a message saying where it belongs. Add
`--verify-only` to check a download without root and without installing
anything. The digests it takes from the signed file are the ones it writes to
`/etc/dbflux/dbflux.sha256`.

**Built from source (digest only).** Build the binaries yourself (see
[Build](#build)), compute their digests on the machine that built them, and pass
them:

```bash
sha256sum ./dbflux-server ./dbflux-agent
scripts/setup-headless-server.sh \
  --server-binary ./dbflux-server --server-sha256 <hex> \
  --agent-binary  ./dbflux-agent  --agent-sha256  <hex> \
  --operator-key ./operator.pub --operator-from 203.0.113.7 \
  --agent claude=./claude.pub --agent-from 198.51.100.0/24
```

`--egress` works here too.

There is no signature on this path: the digest is the one you computed yourself.

**What each check protects.** The signature proves that the maintainers' signing
key vouched for `SHA256SUMS`, so a binary swapped on the download mirror, in
transit or in a release asset by someone without the key cannot match it, and
neither can a `SHA256SUMS` edited to fit. It does not protect against a
compromised signing key (revoke it, see [Release](RELEASE.md)), against a public
key you fetched from the same place as the artifacts and never compared, or
against a bug in a correctly signed release. A digest you computed yourself only
detects a change made after you computed it: it says nothing about where the
binary came from. In both cases the digest is then written to the root-owned
`/etc/dbflux/dbflux.sha256`, which the unit checks at every start (see
[The units](#the-units)), so a binary replaced on the server later stops the
daemon from starting.

Running it again is safe: it never overwrites `daemon.toml` or a store, replaces a
key file only when the key changed, and creates users, groups and directories only
when they are missing. To add an agent, run it again with one more `--agent`; to
update, run it again with the new release's binaries and `SHA256SUMS` (or
digests). A running daemon reads its binary, unit, agents and trusted clients
once, at start, so when a run changes the server binary, a unit or an agent
registration and `dbflux-server.service` is active, the script restarts it (with
its sockets when a socket unit changed) and says so. **The store is then locked
again: unlock it from the desktop.** An unchanged rerun, or a daemon that is not
running, is not restarted, and a restart that fails makes the run fail. It does
not remove an agent: delete the user and its `[[agents]]` entry by hand.

An agent name is at most 19 lowercase letters, digits and hyphens, so that
`dbflux-agent-NAME` stays within the 32-byte login limit of `useradd`. Each public
key is also parsed with `ssh-keygen -l`, so a truncated key is refused before
anything is installed (the script needs the OpenSSH client for this).

A key needs a source: `--operator-key` without `--operator-from` and `--agent`
without `--agent-from` are refused, because a key with no `from=` works from
anywhere. A pattern that matches every address is refused the same way, with
"not a plain address pattern": a bare `*`, a wildcard-only form such as `*.*`,
a zero-length prefix such as `0.0.0.0/0` or `::/0`, and a list with no positive
entry. Give the address or network the key is used from.

One public key belongs to one account. The script refuses the same key material
(the key itself, not its comment or options) for `--operator-key` and any
`--agent`, for two agents, and for a key that is already installed for another
account, because an agent host that held the operator's key could log in as the
operator and approve its own executions. The script creates the operator and each agent as a system user with a
root-owned home, so the account cannot rewrite its own forced command, and an
unlocked account with no usable password (`*`), because sshd rejects a locked one
even for a key. The script asks for the store passphrase on a terminal. Without
one (`--skip-store-init`, or no terminal) and no store exists yet, it prints the
exact command to run, and it does **not** enable the sockets: socket activation
would start a daemon with no store to unlock at the first connection. It prints
the `store init` command and the `systemctl enable --now` command to run after it,
and running the script again once the store exists enables them. `--no-enable`
leaves the sockets alone in every case.

The script does not install the [AWS tools](#what-aws-connections-need). When the
daemon's `PATH` has no `aws` or no `session-manager-plugin`, or one of them is really
under `/home` or `/root`, it says so in one line and carries on.

Each `--agent NAME` registers `client_id = "NAME"` for that user's uid in
`daemon.toml`. A server without agents serves the desktop alone and refuses every
agent connection. When the user was deleted and created again, the entry keeps its
client id and takes the new uid.
The same id must also be a trusted client in the daemon's governance settings, or
governance denies every call of the agent: the script registers it with
`dbflux-server trust-client add` as the `dbflux` user (see [Trusted
clients](#trusted-clients)). Once the sockets are enabled (which needs a store) the first connection starts the daemon, which starts with the store
locked: unlock it from the desktop (see [Unlocking the store](#unlocking-the-store)).

#### What the digest protects

The digest file `/etc/dbflux/dbflux.sha256` is root-owned and the unit checks it
before every start (`ExecStartPre=`), so a binary in `/usr/lib/dbflux` that was
replaced or truncated after the install keeps the daemon from starting. That is
all it protects:

- It protects against **tampering after install**: a process or user that can
  write the binary but not the root-owned digest file.
- It does **not** vouch for where the binary came from. For a release, the GPG
  signature on `SHA256SUMS` does that before the digest is written (see
  [Install](#install)); for a binary you built, the digest is only the one you
  computed, so compute it on the machine that built it.
- It does **not** protect against root, who can replace the binary and the digest
  file together, or against a compromised build.

### NixOS

The flake exports a module, `nixosModules.default` (also
`nixosModules.dbflux-server`), that does what the setup script does, so do not
run the script on NixOS:

```nix
{
  imports = [ inputs.dbflux.nixosModules.default ];

  services.openssh.enable = true;

  services.dbflux-server = {
    enable = true;
    operator.authorizedKeys = [ "ssh-ed25519 AAAA..." ];
    operator.from = "203.0.113.7";
    store.passphraseFile = "/run/secrets/dbflux-store";
    settings.egress = "strict";
  };
}
```

It creates the users and groups, writes `/etc/dbflux/daemon.toml`, gives each key
its forced command and enables the two sockets. The units, with their sandbox and
digest check, are the ones of the package. It does not enable `sshd`.

| Option | Value |
|---|---|
| `enable` | turns the daemon on |
| `package`, `agentPackage` | `dbflux-server` and `dbflux-agent`; default: built from this flake with your package set |
| `operator.authorizedKeys` | the operator's public keys, without options; at least one |
| `operator.from` | required: the `from=` pattern of those keys, with the rules of [`--operator-from`](#install) |
| `agents.<name>.uid` | required per agent: the uid of `dbflux-agent-<name>`, which `daemon.toml` maps to the client id `<name>`; for example 421 |
| `agents.<name>.authorizedKeys`, `agents.<name>.from` | required per agent: its keys and their `from=` pattern |
| `store.passphraseFile` | optional: the file that holds the store's passphrase |
| `settings` | keys of `daemon.toml`; `egress` is required, see [Egress mode](#egress-mode) |

`agents` is empty by default. The configuration is refused at evaluation without
an operator key, a `from=` pattern or an egress mode, with a key that has options
of its own, with one key given to two accounts, or with a `passphraseFile` that is
a Nix path or a store path.

The operator's uid is 420. If it is taken on your host, set
`users.users.dbflux-operator.uid`. NixOS does not change the uid of a user that
already exists, so give a new agent a uid of its own. The service does not start
while an account's uid on the host differs from the configured one, because the
daemon would take one client for another.

`settings.telemetry` defaults to `"basic"`; see [Telemetry](#telemetry).

**The store.** With `store.passphraseFile`, the unit loads the file with
`LoadCredential`, creates the store from it on the first start and unlocks it at
every start. It is a path written as a string and it never enters the Nix store.
A `settings.store_path` outside `/var/lib/dbflux` needs its directory to exist
and to belong to `dbflux`; the module lets the unit write there.
What this protects, what the file may contain and why the passphrase cannot be
rotated are under [Unlock with a credential file](#unlock-with-a-credential-file-optional).

Without it there is no store yet and the sockets stay off, so nothing starts a
daemon with nothing to unlock. Create the store on a terminal, as root, then start
the sockets; they start by themselves at later boots. The daemon then starts
locked and is unlocked from the desktop.

```bash
runuser -u dbflux -- dbflux-server store init --store /var/lib/dbflux/store.db
systemctl start dbflux-server-agent.socket dbflux-server-operator.socket
```

**Trusted clients.** The module does not register an agent's client id. Do it
once per agent, then restart the daemon if it is running (see
[Trusted clients](#trusted-clients)):

```bash
runuser -u dbflux -- env XDG_DATA_HOME=/var/lib HOME=/var/lib/dbflux \
    dbflux-server trust-client add claude --name "Claude agent"
systemctl restart dbflux-server.service
```

`daemon.toml` is a restart trigger of the service, so a `nixos-rebuild switch`
that changes it is meant to restart a running daemon (the test below does not run
a switch). Without `store.passphraseFile` the store is then locked again.

`nix build .#checks.x86_64-linux.headless-module` boots the module in virtual
machines: a host with a passphrase file, through a daemon restart and a reboot,
and one without. CI does not run it.

**With sops-nix** (an example; not run by that test), in a configuration that
already imports its module and sets `sops.defaultSopsFile`. sops-nix decrypts the
file on the host, and its `path` is a string outside the Nix store:

```nix
{ config, ... }:
{
  sops.secrets.dbflux-store = { };
  services.dbflux-server.store.passphraseFile = config.sops.secrets.dbflux-store.path;
}
```

With agenix, the `path` of an `age.secrets.dbflux-store` you define would take the
same place (also an example).

**With deploy-rs** (an example; not run by that test). deploy-rs activates an
ordinary NixOS configuration, so the module needs nothing of its own:

```nix
{
  nixosConfigurations.db = nixpkgs.lib.nixosSystem {
    system = "x86_64-linux";
    modules = [ dbflux.nixosModules.default ./db.nix ];
  };

  deploy.nodes.db = {
    hostname = "db.example.com";
    profiles.system = {
      user = "root";
      path = deploy-rs.lib.x86_64-linux.activate.nixos self.nixosConfigurations.db;
    };
  };
}
```

### Trusted clients

The daemon derives an agent's client id from its uid, and governance then admits
only a client id that is a trusted client in `dbflux.db`. The desktop adds one in
Settings → MCP → Clients; a host with no desktop uses `trust-client`, which writes
the same row and records it in the audit log as a `config_create`,
`config_update` or `config_delete` event on object type `trusted_client`.

```bash
runuser -u dbflux -- env XDG_DATA_HOME=/var/lib HOME=/var/lib/dbflux \
    /usr/lib/dbflux/dbflux-server trust-client add claude --name "Claude agent"
runuser -u dbflux -- env XDG_DATA_HOME=/var/lib HOME=/var/lib/dbflux \
    /usr/lib/dbflux/dbflux-server trust-client list
runuser -u dbflux -- env XDG_DATA_HOME=/var/lib HOME=/var/lib/dbflux \
    /usr/lib/dbflux/dbflux-server trust-client remove claude
```

`add` takes the client id, which is the `client_id` of the agent's `[[agents]]`
entry, and `--name` (default: the id). It is safe to run again: an id that is
already registered with that name changes nothing and writes no audit row, and a
different `--name` renames it. `list` prints `client-id<TAB>active|inactive<TAB>name`
per line. `remove` exits 2 when the id is not registered. A client id with
whitespace or control characters is refused before anything is written.

Registering the id only makes it a trusted client. What it may do on a connection
is that connection's governance binding, as on the desktop.

Run it as the `dbflux` user with `XDG_DATA_HOME=/var/lib`, the value the unit
sets, so it opens the daemon's own database; it prints that path. It refuses to run
as root, which would leave a root-owned `dbflux.db` the daemon could not open.

It can run while the daemon is up: SQLite in WAL mode lets the two processes
share the file, and a write waits up to five seconds for the other's. What the
daemon does not do is notice the change. It reads its trusted clients when it
starts, so a client added or removed while it runs takes effect at its next start:
`systemctl restart dbflux-server.service`, then unlock the store again. A change
whose audit row cannot be written is undone and reported as an error.

### The units

`dbflux-server-agent.socket` and `dbflux-server-operator.socket` are two units
because a socket unit gives every `ListenStream=` the same user, group and mode,
and the two sockets have different groups. Both name `dbflux-server.service` and
the descriptor names `agent` and `operator` the daemon tells them apart by.
`dbflux-server.service` runs the daemon as `dbflux` with:

- `ExecStartPre=` checking `/etc/dbflux/dbflux.sha256`: the unit does not start
  when a binary no longer hashes to the value in the root-owned file. The command
  has no `-` prefix, so its failure stops the unit;
- `TimeoutStopSec=90s`: the daemon's teardown is bounded stage by stage (four
  stages of up to 10 s and an audit drain of up to 15 s, 55 s in all, plus a
  refusal-row write of up to 6 s), after which it gives each SSM plugin up to 2 s
  to close, and systemd must not kill it halfway through writing its audit trail;
- `KillMode=mixed`: stopping the unit asks only the daemon to end (see
  [Stopping the daemon](#stopping-the-daemon));
- `Environment=PATH=`: where the daemon looks for the
  [AWS tools](#what-aws-connections-need);
- `LimitMEMLOCK=16M`: the daemon locks the pages that hold the store's key in
  memory (see [Swap and locked memory](#swap-and-locked-memory)), and with no
  capability the limit is its whole budget;
- `LimitCORE=0`, `NoNewPrivileges=yes`, an empty `CapabilityBoundingSet=`,
  `ProtectSystem=strict` with `StateDirectory=` as the only writable place,
  `PrivateTmp=`, `ProtectHome=`, `PrivateDevices=`, `MemoryDenyWriteExecute=yes`,
  a system-call allowlist and the kernel-protection set;
- `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6`: unix for the sockets, inet
  for the databases it reaches.

Two things are absent on purpose. The unit has no `PrivateUsers=`, which would
remap the uids `SO_PEERCRED` reports and break the uid-to-client-id mapping, and
no `InaccessiblePaths=`: the embedded engines run in a separate worker, never in
this unit. Every directive carries a comment naming the security-design row it
enforces. `systemd-analyze security --offline=true` rates the unit 1.4 (OK).

On NixOS and with the Nix package, `nix build .#dbflux-server` also installs the
units under `lib/systemd/system` and the examples under `share/dbflux`. The units
there point into the store, and the digest file is generated from the binary in
the same output, after the build's own fixup (reference removal, stripping, rpath
shrinking), so the check holds for the store's immutable, root-owned copy.
`sha256sum --check --strict result/share/dbflux/dbflux.sha256` verifies it.
The agent forwarder is the separate `dbflux-agent` package.

### What AWS connections need

[AWS SSO sign-in](#signing-the-server-in-to-aws-sso) needs the AWS CLI (`aws`,
version 2) on the server. [SSM connections](#ssm-connections) need it and
`session-manager-plugin`. Other connections need neither.

- **NixOS and the Nix package.** The package brings both, from `awscli2` and
  `ssm-session-manager-plugin`, and the unit's `PATH` holds those two and nothing
  else. To use other builds, override the two inputs, for example
  `dbflux-server.override { awscli2 = myAwsCli; }`. No other command can be
  found by name there, so give an external provider's command, and the commands a
  hook runs when hooks are enabled, as absolute paths. On NixOS, anything set
  under `systemd.services.dbflux-server` would add NixOS's default `PATH` to the
  unit, which replaces this one. The [NixOS module](#nixos) sets
  `enableDefaultPath = false`; do the same in a configuration of your own.
- **Other systems** (the setup script, from a release or a source build). Install
  both yourself, following AWS's instructions for the AWS CLI version 2 and the
  Session Manager plugin. The unit looks in `/usr/local/sbin`, `/usr/local/bin`,
  `/usr/sbin`, `/usr/bin`, `/sbin` and `/bin`. Install them outside `/home` and
  `/root`: the unit's `ProtectHome=yes` hides both from the daemon, even behind a
  link in `/usr/local/bin`.

The daemon finds the tools when it needs them, so installing them needs no
restart.

**Where the sign-in is kept.** The daemon's `HOME` is `/var/lib/dbflux`, so its
AWS config is `/var/lib/dbflux/.aws/config`, the SSO token is under
`.aws/sso/cache` and the AWS CLI keeps the role credentials it obtains under
`.aws/cli/cache`. The files belong to `dbflux` and only that user can read them.

### Stopping the daemon

`systemctl stop` and `systemctl restart` close every open connection, SSM tunnels
included. The unit's `KillMode=mixed` sends `SIGTERM` to the daemon only, which
then ends `aws` and `session-manager-plugin` itself, so the plugin closes its
session at AWS. Whatever is still running once the daemon has exited, or after
90 s, is killed. The SSO token stays on disk, so no new sign-in is needed while
it is valid; the store is locked again unless `auto_unlock` unlocks it.

### Unlock with a physical TPM (optional)

A VPS skips this: every VPS, one with a vTPM included, starts locked and is
unlocked from the desktop, or uses a
[credential file](#unlock-with-a-credential-file-optional). On a machine whose TPM you
control physically, seal the
passphrase and install the drop-in:

```bash
systemd-creds encrypt --with-key=tpm2 --tpm2-pcrs=7 \
    --name=dbflux-store.passphrase - /etc/dbflux/dbflux-store.passphrase.cred
install -D -m 0644 packaging/systemd/physical-tpm.conf.example \
    /etc/systemd/system/dbflux-server.service.d/physical-tpm.conf
systemctl daemon-reload
```

`--tpm2-pcrs=7` binds the credential to the Secure Boot state: without a PCR
policy the TPM unseals it on any boot state, so a replaced kernel or boot chain
could still read the passphrase. Then add `auto_unlock = "physical-tpm"` to
`daemon.toml` as a top-level key, before the first `[[agents]]` table (at the end
of the file it would belong to the last agent, and the daemon would refuse to
start), and restart the unit. The
drop-in uses `LoadCredentialEncrypted=` only; the default unit carries no
credential, and a credential without the declaration stops the daemon.

### Unlock with a credential file (optional)

Use this when the store must be unlocked after a restart with nobody present and
the machine has no TPM of yours. The passphrase is a file that sops-nix, agenix
or you (owner root, mode 0400) provide; systemd copies it into the unit's private
credentials directory. Add a drop-in, here for a file at
`/run/secrets/dbflux-store`:

```ini
# /etc/systemd/system/dbflux-server.service.d/credential-file.conf
[Service]
LoadCredential=dbflux-store.passphrase:/run/secrets/dbflux-store
# Creates the store on the first start and leaves an existing one untouched.
ExecStartPre=/usr/lib/dbflux/dbflux-server store init --from-credential --store /var/lib/dbflux/store.db
```

Add `auto_unlock = "credential-file"` to `daemon.toml` as a top-level key, before
the first `[[agents]]` table, then reload, enable the sockets and restart the
unit:

```bash
systemctl daemon-reload
systemctl enable --now dbflux-server-agent.socket dbflux-server-operator.socket
systemctl restart dbflux-server.service
```

The setup script leaves the sockets disabled while there is no store, and without
them nothing starts the daemon after a reboot. `--store` must name the same file
as `store_path`. On a system built by Nix, use the path of the package's
`dbflux-server`. The [NixOS module](#nixos) does all of this from
`store.passphraseFile`.

`store init --from-credential` reads
`$CREDENTIALS_DIRECTORY/dbflux-store.passphrase` and refuses a missing or empty
one. It also refuses one that nobody could type later: after the final newline it
must be one line of UTF-8 text without control characters, of at most 65,536 bytes.
When the store exists, it succeeds without reading the credential or changing the
store. Changing the file does not change the store's passphrase: the daemon then
refuses to start. Rotating the passphrase is not supported.

**What it protects.** The secrets in `store.db` stay encrypted in a copy or a
backup that does not also contain the passphrase.

**What it does not.** Whoever is root on the server, or can read the file, can
open the store. So can whoever gets a disk image or snapshot that holds the file
in the clear, or holds it encrypted together with its key (a sops-nix or agenix
host key).

Prefer the [physical TPM](#unlock-with-a-physical-tpm-optional) on hardware you
control, where the sealed passphrase is useless off that machine. Prefer unlocking
from the desktop, with no `auto_unlock`, when the server's disk, snapshots or
administrators must not be able to open the store by themselves and somebody can
unlock it after each restart.

### SSH keys

Both templates are in `packaging/headless/`. Every key is `restrict` with no pty
and no forwarding, is limited to a source with `from=`, and runs one forced command
by absolute path. An agent's key runs `dbflux-agent`, which carries no client id:
the daemon derives it from the agent user's uid.

The operator's key runs the same forwarder against the operator socket, which is
what `--socket` is for. The unlock passphrase passes through that process, so the
forwarder marks itself non-dumpable (`PR_SET_DUMPABLE=0`) and sets the core-file
limit to zero before it connects, and exits 1 if the kernel refuses either:

```text
restrict,no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding,no-user-rc,from="203.0.113.7",command="/usr/lib/dbflux/dbflux-agent --socket /run/dbflux/operator.sock" ssh-ed25519 AAAA...
```

The desktop's machine link has no code in this version, so this is the command it
will be given: the forwarder checks, before it writes a byte, that the socket sits
in a root-owned directory and that the peer's kernel uid is the socket's owner,
which is the daemon. When the link ships with its own bridge command, this line is
the one to change, and nothing else in the deployment.

Set `PasswordAuthentication no` for these users in `sshd_config`, or in a `Match
User dbflux-agent-*,dbflux-operator` block. A hardware-backed key (`sk-ssh-ed25519`)
suits the operator, because the link keeps one connection open for the session.

### Checks

```bash
systemctl status dbflux-server-agent.socket dbflux-server-operator.socket
stat -c '%a %U:%G %n' /run/dbflux /run/dbflux/*.sock
systemd-analyze security dbflux-server.service
```

The `stat` line should read `711 root:root /run/dbflux`, `660 dbflux:dbflux-agents`
for the agent socket and `660 dbflux:dbflux-operator` for the operator socket.

## Linking a machine from the desktop

The desktop reaches a daemon's operator socket over SSH. The `dbflux_machine_link`
crate is the core of that link: the machine records, the pinned host key, the `ssh`
bridge and one supervised connection per machine. It has no window code; the
sidebar section and dialogs described in "In the sidebar" below sit on top of it, and
"Querying through a link" describes the connections a machine's profiles become.

### In the sidebar

Once a machine is linked, the Connections tree shows your local connections under a
**This computer** group and each machine as a row below it, with the state its link
reports. **Link a machine**, the link button in the sidebar header or the add menu, opens the wizard:

1. **Machine**: name, host, port, user, an optional identity file and the operator
   socket (`/run/dbflux/operator.sock` by default). A field the core refuses is
   marked with the core's own message. There is no jump host, and no field to edit
   a machine later: to change one, unlink it and link it again.
2. **Host key**: DBFlux asks the server for its `ssh-ed25519` key without
   credentials and shows the fingerprint. Read the fingerprint on the server's
   console (`ssh-keygen -lf` on its host key file), type it into the field and
   choose **Pin host key and link**. A fingerprint that differs, or is not a
   `SHA256:` fingerprint, writes nothing and the key is asked for again.

Nothing is stored until the pin is: the record is saved in the same step as the pin
and its keyring copy, so Back, Cancel, Esc, a failed scan and a wrong fingerprint
leave nothing behind. A machine whose record exists without a pin (one linked by an
earlier build) shows as *not enrolled*, with **Enroll** to open the host key step.

Every enrolled machine connects when the app starts, and each row shows what its
link reports. A row that has something to say or a button to offer carries a block
under it; the same actions are in the row's menu (right click, the **⋯** button
or `m`), which is how the keyboard reaches them, and Enter runs the action the state
asks for:

| Row | Link state | Offers |
|---|---|---|
| not enrolled | no pin | Enroll, Unlink |
| connecting | connecting | menu: Disconnect, Unlink |
| connected, `vX.Y.Z` | connected | menu: Disconnect, Unlink |
| disconnected | link closed | Connect, Unlink |
| unreachable | unreachable, with the reason and `retry in S s` | Unlink; menu: Connect (restarts the backoff) |
| host key changed | pin mismatch, host key refused | Details, Unlink |
| no ed25519 key | the server offers no Ed25519 host key | Unlink |
| keyring locked | the OS keyring is unavailable | Check again, Unlink |
| pin altered | pin file and keyring copy disagree | Details, Unlink |
| pin file unsafe | the pin file is not private, unreadable, malformed or disagrees with the record | Check again, Unlink |

Red states (unreachable, host key changed, pin altered, pin file unsafe) mean the
link failed or the key or the pin may be hostile; amber states (not enrolled, no
ed25519 key, keyring locked) mean the machine waits for something you can do. The
unreachable countdown follows the scheduled retry. **Details** opens a
dialog with no retry and no override: the link stays stopped until the machine is
unlinked. There is no retry button on an unreachable machine because the retry is
already scheduled.

**Unlink machine…** asks first. It removes the record, the pinned host key and its
keyring copy; the connections, secrets and audit on the machine are not touched.
If the pin file or the record cannot be removed the machine stays linked and the
dialog shows the error and offers **Try again**. Linking the machine again is a new
enrollment, which is also how a changed server key is accepted.

### Querying through a link

When a machine's link connects, DBFlux asks it for its profiles (`list_profiles`)
and lists them under the machine's row, with the driver's logo and the environment
tag of each. They are the machine's connections, not copies: they are opened,
refreshed and closed from the desktop, and edited, moved and deleted on the machine,
so their menu offers only **Connect**, **Disconnect** and **Refresh**. The list is
read again each time the link reconnects, and a profile exists on the desktop only
while the machine lists it: it is never saved, and its id on the desktop is derived
from the machine and the machine's own id together, so it cannot collide with a local
connection or another machine's. A machine that cannot list its profiles keeps its
version and its green dot, and a block under its row shows what it answered
with **Check again**, which asks once more; nothing retries by itself.

**A remote connection has everything a local one of the same driver has.** The
machine tunnels the driver protocol (§ The driver tunnel), so the desktop's
connection to a remote profile is the driver protocol's own client over the link,
for every driver the machine has: the connections tree opens as a local one does
(databases, tables and views with their columns, indexes and foreign keys, types
and routines, collections, keys, buckets and other root sections), and the data
grid, the document and key editors and the object browsers read, edit and run
actions through the machine (§ Buckets and objects for what an S3 connection does). Nothing runs on this computer. What a profile's driver
is and can do comes from `driver_metadata` in its summary; a machine that sends none
falls back to the driver this desktop has registered under the same id, and a
profile with neither says that the machine did not describe the driver when you
connect. Dashboards, instance metrics, bulk import and the other features the
driver protocol has no request for are not offered on a remote connection.

A query tab bound to such a connection says where it runs without taking any room
above the editor: the machine is a muted segment at the end of the connection chip
in the context bar (`shop-prod PROD | vps-agents`), and the status bar's connection
chip carries the same segment. Hovering the segment, or focusing the chip with the
keyboard, shows "Runs on <machine>." The segment stays muted while the link is
healthy, turns red with "unreachable" when the machine cannot be reached, and amber
with "locked" when the machine waits for the keyring to be unlocked, the colours the
machine's row has in the sidebar. A screen reader announces the chip as one control
named by the connection, its environment and the machine ("shop-prod, Production, on
vps-agents"). The machine applies the profile's own rules, read-only and environment
included, and the desktop does not apply its own environment rules a second time.

**Confirmations.** Everything the machine would refuse until the operator confirms it
is answered with a challenge: a dangerous statement, an environment that asks for a
typed confirmation, and every write that can change data (a row or document edit, a
key write, a bucket action). The desktop shows one dialog for all of them, the
dangerous-statement dialog with the machine's reasons and a line naming the machine
("Runs on <machine>."); typing the profile's name sends the
same request again with the machine's token, and declining sends nothing. The machine
checks everything again; a wrong or expired confirmation runs nothing and a refused
one asks again. A request the machine refuses outright, such as one on a read-only
profile, or one that needs an approval, shows the machine's own message; approvals
are decided in the approvals document (§ Approvals from a machine).

**Results.** They arrive a page at a time. The desktop fetches the pages it needs
(`fetch_page`) up to the row limit the editor asks for, and scrolling to the end of a
limited result loads the next rows, with the footer naming the range and the machine
("Loading rows 501–1,000 from vps-agents…"). The machine keeps at most 10,000 rows
(or 8 MiB) of one result: a result cut there says so in its footer ("Stopped at
10,000 rows on vps-agents — refine the query to see the rest"; the byte wording is
shown only when the machine's `truncated_by` is `bytes`, and a cut the database made
below the caps reads as a row stop at the rows kept), and a result the
machine had no room to keep past its first page says why ("Only the first 500 rows
are available — vps-agents could not keep more pages (memory budget)…"). The protocol
has no ping, so the latency shown beside a connection is a database listing. A server
older than the `driver_tunnel`, `result_paging` and `typed_confirmation` capabilities
has to be updated first.

### Copying a connection to a machine

**Copy to machine…** in a local connection's menu (shown once a machine is linked)
opens a dialog with the machines as destinations, each in the state its link
reports (connected with its version, connecting, unreachable with the retry
countdown, host key changed, keyring locked, not enrolled, disconnected) and the
action that fixes it (**Unlock…**, **Check again**, **Enroll…**, **Connect**). A
machine can be picked when it is connected and takes copies; one whose store is
locked can be picked too, but the dialog then says the copy is refused until the
store is unlocked and offers **Unlock**. A server that does not advertise
`copy_profile`, or has no store, cannot be picked.

The preview is computed on this computer from the connection and what it references.
**What travels** is one line that lists the connection, the password, a saved SSH
tunnel and a saved proxy (sent inline with `copy_inline_access`, their passwords as
the `ssh_secret` and `proxy_secret` entries of the store) and the
[AWS SSO auth profile](#copying-a-profile-that-uses-an-aws-sso-auth-profile). Under it
are a warning when the TLS mode does not verify the server (a [strict](#egress-mode)
machine refuses it; a relaxed one uses it as named), one row per SSH key or TLS file
the connection names by path (its content goes into the store; see
[Copying the files a connection names by path](#copying-the-files-a-connection-names-by-path))
and the bastion's host key as this computer recorded it. **What stays on this
computer** appears when the connection has hooks or Lua scripts: a copy never carries
them and the machine never runs them.

An AWS SSO auth profile needs a server that advertises `copy_auth_profile`; on an
older one the dialog says to update the server and sends nothing. When the machine
binds the copy to another profile name than the desktop's, the success toast names it.

A connection with [SSM managed access](#ssm-connections) travels with its instance,
region, remote port and auth profile. It needs a server that advertises
`copy_managed_access`; on an older one the dialog says to update the server and sends
nothing.

A connection that reads an environment variable, a dotenv file, a file, a secret or
parameter provider, another kind of auth profile, managed access other than SSM or
with no auth profile, or an SSH config alias is blocked, and each refusal names the field and where it reads from;
**Open connection settings** fixes it. A loopback host without a tunnel is not blocked:
the dialog warns that it means the machine itself (see
[A database on the server itself](#a-database-on-the-server-itself)). The name on the machine can differ from the local one; the local connection
is never renamed or moved.

What only the machine can know comes back as its answer: `secrets_locked` (the dialog
offers **Unlock**), `driver_unavailable` (the machine's own message says which drivers
it serves), `audit_unavailable` (the machine undid the copy; nothing was copied) and a
`warning` on a copy whose store directory could not be synced (shown as a warning
toast). A copy that succeeds reloads the machine's profiles.

### Creating and editing a connection on a machine

A machine's menu has **New Connection** when the server advertises `connection_form`
and `copy_profile`. Its connections have **Edit** and **Rename** when it advertises
`profile_edit`; **Edit** also needs the connection's driver on this computer. All of
them use the connection window of a local connection, whose title names the machine.
Saving, renaming and **Test connection** happen on the machine, and nothing is written
to this computer's profiles, keyring or MCP assignments.

A stored password, key or file is never sent to the desktop. Its field is empty, says
that leaving it blank keeps the current value, and a new value replaces it. To remove
one, do what removes it from a local connection: clear **Save** beside the password or
the SSH secret, or clear a TLS file with the button beside it. Turning the SSH tunnel
off or changing how it signs in removes what it no longer uses, and switching from
**Connection URI** to **Fields** drops a URI the machine kept. A stored SSH key and a
withheld setting that has its own field cannot be removed on its own. Saved SSH
tunnels, proxies and AWS SSO auth profiles of this computer are offered and travel with
the connection, as in a copy; a proxy or auth profile the connection already has on the
machine is kept.

The window leaves out what a machine does not support: new value sources other than a
literal, hooks, the MCP tab, diagnostics, importing, the SSH config host,
**Test SSH**, **Save as tunnel**, the auth profile's **Login** and **Refresh**,
external drivers and drivers that open a local file. A value source the connection
already has on the machine stays visible and is kept.

### Unlocking a machine's store

A machine without `auto_unlock` starts with its store locked after every restart. Its row shows **locked**
with how long ago it restarted and how many connections wait; **Unlock** in its
block, or **Unlock secrets…** in its menu, opens the passphrase prompt. Every number
on the prompt comes from the machine: a wrong passphrase reports the `attempts_left`
of the `unlock_refused` reply, a throttle counts the button down from
`retry_after_ms`, and the desktop counts nothing itself. A right passphrase the
machine could not audit is refused with `audit_unavailable` and nothing is applied.
The prompt follows the store's pushed status: a store unlocked elsewhere closes it,
and a machine with no store says how to create one (`dbflux-server store init`) and
turns into the unlock prompt when the store appears. The passphrase field is a secret
input, hidden from UI automation.

### Removing a connection and replacing its secrets

A connection of a machine has **Replace secret…** and **Remove from machine…** in its
row menu, connected or not, when the machine advertises `profile_admin`. Both open a
dialog that first asks the machine what the operation touches (`profile_impact`).

**Remove from machine…** is the delete-connection dialog, naming the machine. It adds
the pending approvals (they refuse the removal, and the refusal lists them with
**Open approvals**) and the agents bound by policy (their next call is refused; the policy
is not edited), only when there are any. A production connection also asks for its name:
the button stays off until what is typed is exactly the name, and the machine checks it
again. The request keeps running if the dialog is closed; the row is dimmed with
"removing" until the machine answers, the result is a notification, and the row leaves
the tree when the machine confirms. Every other connection of the machine's list reloads
when any desktop removes one.

**Replace secret…** lists the five kinds with what each belongs to and whether the
machine stores it, never a value, and offers the ones the connection carries. The value
is typed once in a secret input (key and certificate content in multi-line ones). Its
shape is checked on this computer with the machine's own rules before anything is sent.
The inputs are cleared the moment the request is sent, so a refused replacement
(`secrets_locked`, `audit_unavailable`, an unreachable machine) keeps nothing of the
value and the operator enters it again. Open sessions on the connection are closed,
agents' included, and the next connection uses the new value.

### Approvals from a machine

The MCP approvals document merges this computer's pending calls with those of every
linked machine, oldest first, each row tagged with where it waits. A machine reports
its list when its link connects and pushes each approval and each decision after that
(`push_events`), so the list is live and a follower that fell behind reads it again.
Chips under the count narrow it to one source (also in the pane actions menu); a
machine out of reach says so on its chip and keeps its last known rows, with
**Approve** and **Reject** off until the link is back. Selecting a machine's call
reads `get_pending_approval`, under a line that names the machine: the client, the connection
and environment, the rule that queued the call, the rows it would touch as the machine
estimated them read-only, the database user it runs as, the transaction, the plan with
secrets redacted by the machine, and a sample of the affected rows. **Approve** sends
`approve_execution` and **Reject** sends `reject_execution` with the typed reason; the
agent's call runs once when it retries. A decision the machine could not audit stays on
screen with the explanation and is not sent twice; a call someone else decided first
(`pending_not_found`) says so and leaves the list. Once a machine is linked the view
has no refresh button: nothing polls.

### Machine records

A linked machine is stored in `dbflux.db` (`cfg_linked_machines`) with a display
name, the SSH destination (user, host and port), an optional identity file, the path
of the operator socket on the server (`/run/dbflux/operator.sock` by default) and
the fingerprint the user confirmed. A record holds no key and no secret. Every field
that reaches the `ssh` command line is validated when it is saved and again when it
is read: a host or user that `ssh` could read as an option, and a socket path with
anything but letters, digits, `/`, `.`, `-` and `_`, are refused. An identity file
must be an absolute path without `%`, `$`, quotes, a backslash, `#` or control
characters, because OpenSSH expands or interprets them (`%d`, `${HOME}`) and the
file it opens could differ from the one the record names; a space is fine.

### Enrolling the host key

A machine cannot connect until its host key is pinned, and nothing pins a key
except the enrollment flow:

1. The desktop fetches the server's `ssh-ed25519` host key with `ssh-keyscan`,
   which sends no credentials, and shows its fingerprint. Nothing is written.
2. Compare that fingerprint with the one `ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub`
   prints on the server, read from the hoster's console or another channel you
   already trust. Do not read it over an SSH session to that server: it is not
   pinned yet, so it proves nothing.
3. Confirm by giving the fingerprint back. Only then is the pin written. A
   fingerprint that differs from the one shown, and one that is not a `SHA256:`
   fingerprint, write nothing. So does a machine edited before the confirmation
   starts; an edit that lands while the pin is being written is not detected, and
   a changed host then fails the next connection as a pin mismatch, which is
   fixed by unlinking and enrolling again.

There is no trust on first use: connecting never records a key, and a refusal never
edits the pin. Only `ssh-ed25519` host keys are accepted.

### Where the pin lives

The pin is an OpenSSH `known_hosts` file with exactly one line, in a private
directory of the desktop's data directory: mode `0600` in a `0700` directory, owned
by the user, a regular file and never a symlink. `ssh` reads it through
`UserKnownHostsFile`. A second copy lives in the desktop's OS keyring: the SHA-256 of
the file. Before every connection attempt the desktop checks the file's type, mode
and owner, that its digest equals the keyring copy, and that its key has the
fingerprint recorded for the machine. A missing keyring entry, an unavailable
keyring, a digest that differs and a file that does not match the record all refuse
the connection and show the machine as *pin mismatch*. An attacker who can rewrite
both the file and the keyring entry is not stopped; this protects against a process
that can write only the file. The directories above the pin directory must not be
writable by group or others (a sticky directory such as `/tmp` is accepted), and the
pin directory's own path is held to the same character rules as an identity file,
checked when the desktop is set up. On Windows the mode and owner check does not
apply.

`ssh` does not read the stored file. Once every check passes, the desktop writes
exactly the bytes it verified to a new `0600` file in a new `0700` directory inside
the pin directory and gives `ssh` that path, removing it when the attempt ends. A
process that swaps the stored file between the check and the moment `ssh` opens it
changes nothing `ssh` sees. Both paths reach `ssh` quoted
(`-o 'UserKnownHostsFile="…"'`), which keeps a directory with a space, as on macOS,
one file instead of the whitespace-separated list OpenSSH would split it into.

Several DBFlux processes can use the same pin directory at once. Two lock files in
it, `run.lock` and `enrollment.lock`, keep one process from removing a copy that the
`ssh` of another still reads, and from enrolling a machine while another unlinks it.
The system releases both when their process ends, also after a crash.

Only `ssh-ed25519` is accepted. A server whose `sshd` offers no Ed25519 host key
makes `ssh` fail with "no matching host key type found"; the machine then shows as
*pin mismatch* with a message to enable an Ed25519 `HostKey` and enroll again,
rather than retrying forever as unreachable.

Unlinking removes the pin file, then the record, then the keyring copy. If the
keyring refuses the last step the machine is still gone and the failure is logged;
the leftover is a digest under the old machine's id that nothing reuses.

A server key that changes is a hard stop: the link does not retry. To accept a new
key, unlink the machine and enroll it again after comparing the new fingerprint.
Enrollment never replaces an existing pin.

### The ssh command

The bridge runs `ssh -F /dev/null -T` and sets every option explicitly, so nothing
in the user's SSH configuration file changes it. The environment is cleared down
to a short allowlist, and what remains still matters: `PATH` selects the `ssh`
executable, and `HOME` and `SSH_AUTH_SOCK` decide which identities and agent it
can use:

```
BatchMode=yes  StrictHostKeyChecking=yes  UserKnownHostsFile=<the pin file>
GlobalKnownHostsFile=/dev/null  KnownHostsCommand=none  HostKeyAlgorithms=ssh-ed25519
UpdateHostKeys=no  CheckHostIP=no  VerifyHostKeyDNS=no  HashKnownHosts=no
ControlMaster=no  ControlPath=none  ProxyCommand=none  ProxyJump=none
ForwardAgent=no  ForwardX11=no  ClearAllForwardings=yes  PermitLocalCommand=no
PasswordAuthentication=no  KbdInteractiveAuthentication=no  RequestTTY=no
ServerAliveInterval=15  ServerAliveCountMax=3  ConnectTimeout=10  LogLevel=ERROR
HostName, Port and User from the machine record
```

`ssh` runs with a cleared environment: only `PATH`, `HOME`, `USER`, `LOGNAME`,
`SSH_AUTH_SOCK` and `XDG_RUNTIME_DIR` pass, so an agent (and a FIDO2 key in it)
works and an `SSH_ASKPASS` or `LD_PRELOAD` does not. There are no jump hosts:
OpenSSH applies command-line options to the destination only, never to a jump host,
so a hop could not be held to the pin. The remote command is
`dbflux-agent --socket <socket path>`. The server's `authorized_keys` forced command
decides what runs, whatever the client sends, and for the operator's key it must be
`dbflux-agent --socket /run/dbflux/operator.sock`.

### One connection, with backoff

Each machine has one long-lived connection. It carries the operator protocol over
the `ssh` process's stdio: a `hello` naming protocol version 2, then every request
with the session nonce the server issued and the next number of a sequence that
starts at 1. A server that speaks another version is refused, not negotiated with;
frames are capped at 16 MiB and a reply nobody asked for ends the connection. The
connection never re-authenticates on idle: the desktop sends a cheap read
(`list_pending_approvals`) every 5 minutes, a third of the daemon's default 15-minute
idle timeout, and drops a connection that does not answer it within 30 seconds. While
another request is waiting the 30 seconds are not enforced, because the probe may be
answered after it; the probe then waits until it is answered, its own request timeout
passes, or the connection ends. The interval must stay below the daemon's
`idle_timeout_seconds`. A daemon with a shorter timeout needs `MachineLinks` built with
`LinkConfig::for_daemon_idle_timeout`. `MachineLinks::production` uses the 5-minute
default, and the desktop uses it.
Once a request has been sent, a reply that does not arrive within 5 minutes fails it
with a timeout while the connection stays open; time spent waiting to send the
request is not part of those 5 minutes. The server is not told to cancel it, so it may still run, and
its late reply is discarded: before retrying a write, check whether it took effect.

An operator session belongs to the connection that opened it, so it ends when that
connection does, whether the daemon restarted or only the link dropped. When a link
connects again the desktop asks about each open connection of the machine and marks
the ones whose session is gone as disconnected; connect them again as usual.

The state the UI subscribes to is one of:

| State | Meaning |
|---|---|
| connecting | Dialing; the attempt number counts tries since the last healthy connection. |
| connected | Handshake done; the server version and capabilities are known. |
| unreachable | Not reachable, with the reason (`ssh` failed with its output, the handshake failed, a connection was lost) and when the next attempt starts. |
| pin mismatch | The pin cannot be trusted or `ssh` refused the server's key. No retry. |

The retry delay doubles from 1 s to 60 s. A connection that lasted 30 s starts the
schedule over. Text from the server or from `ssh` shown in a state is reduced to
printable ASCII and truncated.
