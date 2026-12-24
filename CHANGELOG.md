# Changelog

All notable changes to DBFlux will be documented in this file.

## [Unreleased]

### Added

* **Relaxed egress mode for the headless server** — `daemon.toml` takes `egress = "strict"` (default) or `"relaxed"`, and `scripts/setup-headless-server.sh` asks on a new installation (`--egress` without a terminal). Relaxed mode runs connections as the profile names them: any TLS mode, MongoDB and Redis Cluster/Sentinel, and `http://`, IP or `localhost` endpoints. Some tunnelled or proxied connections then use a local port that any local user of the server can reach, without DBFlux's policies, approvals or audit. The desktop shows each linked machine's mode on its row, and **Copy to machine…** says before sending when the machine would refuse the connection. **Copy to machine…** no longer refuses a connection to `localhost`, `127.0.0.1` or `::1`: it warns that the address means the machine itself once copied, so a database on the server can be set up from the desktop. See `docs/HEADLESS_SERVER.md` § Egress mode.
* **The CA certificate of an HTTPS proxy travels to a linked machine** — In **Copy to machine…**, a connection that goes through an HTTPS proxy with its own CA certificate now lists **Proxy CA certificate**, with **Copy this file** (the content goes into the machine's encrypted store) or **Use a file on the machine** (only its absolute path there is sent, checked like the other server files when it arrives and at each connect). The daemon trusts it for the proxy hop only, besides the public roots and `proxy_ca_file`. A server older than this release does not advertise the new `proxy_ca` capability: the desktop sends it nothing and says why. See `docs/HEADLESS_SERVER.md` § Copying the files a connection names by path.
* **A CA certificate per HTTPS proxy** — A saved proxy of type HTTPS takes an optional CA certificate (**Settings → Proxies**): the path of a PEM file, with one or more certificates, for a proxy whose certificate your organization issued. The certificates are added to the system's trust store for the TLS connection to that proxy only, and verification is never turned off. A file that cannot be read or holds no certificate blocks saving the proxy, and fails the connection with the proxy's name and the path if it breaks later. Exported bundles carry the path with a portability warning; copying a connection to a linked machine carries it as described above. See `docs/CONNECTIONS.md` § Proxies.
* **Copy a connection using files the machine already has** — In **Copy to machine…**, each SSH key and TLS file the connection names by path now offers **Copy this file** (the default, unchanged) or **Use a file on the machine**, with its absolute path there; only the path is sent and the local connection is not changed. A file the server cannot use keeps the dialog open with the server's reason on the row, and the refusal carries the file's kind (an optional `file_kind` on the operator protocol's error reply, which older clients ignore). The server now checks every directory above such a path (owned by root or the daemon's user and not writable by group or others, a sticky root directory excepted) and refuses a path inside its own data, configuration, state, cache, store or carried-files directories, both when the copy arrives and at each connect. A server-local path accepted before under a writable ancestor is now refused. The connection opens the resolved file the check looked at, the unit's credentials directory is refused too, and a path inside a refused directory gets the same answer whether or not the file exists, and a path with `..` is refused. A SQL Server connection's root CA now travels and is checked like the others (it was copied as a path of this computer and never checked), and a connection URI that names a file is refused however its parameter is written (percent-encoded keys, Redshift URIs and SQL Server `TrustServerCertificateCA`), at the copy and at connect. See `docs/HEADLESS_SERVER.md` § Copying the files a connection names by path.
* **Telemetry for the headless server and linked machines** — The desktop now counts four more Basic features: `linked_machine` (a machine's link reaching connected, once per machine per session), `remote_query` (a statement or browse that completes on a linked machine's connection), `machine_approval` (an approval or rejection sent from the desktop and confirmed by the machine) and `copy_to_machine` (a confirmed copy). At Basic its weekly report also lists the `server_id` of up to eight distinct servers its machines identified this session, plus the total; the list lives in memory, is rebuilt from the machines' hellos and is never written to the telemetry state, and the weekly report waits (up to 90 s) while a link is still connecting. No `account_id` is sent (there is no sync yet). The headless daemon reports itself too: `telemetry = "basic"|"minimal"|"off"` in `daemon.toml` (default `basic`; an unknown value refuses to start; `DBFLUX_TELEMETRY=off` wins), written by `setup-headless-server.sh --telemetry LEVEL`, announced by the setup script, `store init` and a log line at every daemon start that names the level and how to turn it off. The server's telemetry id is its `server_id`; Minimal sends a ping and a weekly activity event, Basic a ping and a weekly report without feature counts; state is kept in the daemon's `dbflux.db`, delivery uses the shared transport (HTTPS only, verified TLS, no proxy, no redirects) and opens no listener. PRIVACY.md and its Spanish, Korean and Simplified Chinese translations describe the server id, the desktop's server list, `account_id`, what the collector sees, retention and the purpose (counting, including whether a paid sync is viable; no marketing, no sale of data); the telemetry egress is documented in `docs/HEADLESS_SERVER.md` as outside the database egress rules. Deploy the collector first. See `docs/HEADLESS_SERVER.md` § Telemetry.
* **Telemetry contract for the headless server** — The Basic usage report can now count four more features (`linked_machine`, `remote_query`, `machine_approval`, `copy_to_machine`) and the event can carry the optional identity fields the collector accepts: `client` (`server`; a desktop omits it), the server's `server_id` (its install id), a desktop's `account_id` and up to eight seen `servers` with `servers_total`. Events that do not use them are byte-for-byte what they were, and a telemetry state saved by an older build still loads. Nothing records the new features or sends the new fields yet. The headless daemon now creates a random server id once, keeps it in its own `dbflux.db` (migration 059, `cfg_server_identity`) and sends it as the optional `server_id` of the operator `hello` reply, without a protocol version change; the desktop's `ServerHello` carries it. See `docs/HEADLESS_SERVER.md` § The hello.
* **Headless server: Turso** — The daemon now serves remote Turso / libSQL databases with verified TLS and without a local listener. The driver no longer uses the `turso_serverless` SDK, which built its own `reqwest` client and so could not be routed: it speaks the Hrana-over-HTTP pipeline protocol (`/v3/pipeline`) with a client of its own on the shared blocking HTTP client (`dbflux_egress_http::client`), on every path, the desktop's included, and `reqwest` 0.13 and the Tokio runtime each connection owned are gone. The client sends non-transactional batches (each statement gated on the one before it), reads the autocommit flag in the same round trip, keeps the server stream with the baton the server returns, follows a `base_url` the server names only if it passes the same egress rules as the profile's URL, and closes the stream when the connection or session ends. In daemon mode the client asks the profile's proxy or SSH hop for a stream to the URL's real `host:port` and runs TLS over it with that host name as the server name, trusting the bundled web PKI roots and the daemon's `egress_ca_file`. The driver advertises `PROVIDED_STREAM` and implements `connect_with_transport`, a profile gets `egress_tls = "true"` like the other gated drivers, and a profile that names a proxy or an SSH hop is served instead of refused with `egress_unverifiable`. Strict mode accepts `libsql://`, `turso://` and `https://` URLs (all `https://`) and refuses `http://`, including a local `sqld`. On the desktop the driver keeps `libsql://`, `turso://`, `https://` and `http://` and reads the proxy environment variables and the macOS and Windows system proxy settings through the shared client, as the other HTTP drivers do. See `docs/HEADLESS_SERVER.md` § HTTP drivers.
* **Headless server: Trino, Presto, InfluxDB and ClickHouse** — The daemon now serves the four HTTP drivers with verified TLS and without a local listener. They share one blocking HTTP client (`dbflux_egress_http::client`: hyper's legacy client over the same connector as the AWS drivers, with query pairs, headers, basic and bearer auth, bytes and JSON bodies, per-request and client timeouts that cover the body, gzip, keep-alive, response bodies streamed as they arrive and closed when dropped early, and no redirects) on every path, the desktop's included, and `reqwest` is gone from the four crates. In daemon mode the client asks the profile's proxy or SSH hop for a stream to the URL's real `host:port` and runs TLS over it with that host name as the server name; the bundled web PKI roots and the daemon's `egress_ca_file` are trusted and nothing skips verification. The four drivers advertise `PROVIDED_STREAM` and implement `connect_with_transport`, a profile gets `egress_tls = "true"` like the other gated drivers, and a profile that names a proxy or an SSH hop is served instead of refused with `egress_unverifiable`. Strict mode accepts an `https://` URL only: the desktop's `http://` exceptions (Trino, Presto and ClickHouse on loopback or without a password, InfluxDB unconditionally) do not exist there, and the proxy environment variables are never read. A Trino or Presto `nextUri` that says `http://` for the host and port the client reached over `https://` (a TLS terminator that does not forward the scheme) is now read as `https://`. On the desktop the drivers keep `http://`, `https://` and the proxy configuration they had: the `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` variables, the macOS system proxy settings and the Windows `Internet Settings` proxy (`ProxyEnable`, `ProxyServer`, `ProxyOverride`), with the precedence `reqwest` had (a variable wins over the system setting of its own kind, the system fills what the variables leave unset, `ALL_PROXY` serves a scheme that has no proxy of its own), through HTTP CONNECT, SOCKS5 and, new, `https://` proxies (TLS to the proxy is verified against the platform trust store as well as the bundled web roots, as `reqwest` did, so a corporate proxy whose private CA is installed in the system works; a login on an `http://` or `socks5://` proxy is sent as `reqwest` sent it, because refusing a login over a clear hop is the daemon's strict-egress rule and not the desktop's; a Unix socket pair carries the session, so on Windows an `https://` proxy is refused with its reason and never contacted in clear; the daemon never reads proxy variables or system settings). InfluxDB no longer follows redirects (it followed up to ten), so a token cannot be replayed to another host. See `docs/HEADLESS_SERVER.md` § HTTP drivers.
* **A linked machine's missing audit row is shown on the desktop** — When a machine runs a statement or driver request and cannot write its audit row (the `audit_unavailable` key of its reply), the desktop now tells the operator instead of dropping the key. A result carries it as a `WARNING` line (the result footer, or the body of a statement without a result set, which keeps its tab); a row edit and every other answer without a result (a count, a key-value write, a root section action) show a warning toast naming the machine, saying the action ran and is not in its audit log, with what the machine said as its cause. The visual-mutation run reports it once for all its statements. `OperatorClient::request_noticed`, `MachineLink::request_noticed`, `MachinesHost::request_noticed` and `RemoteTransport::request_noticed` return the notice next to the reply; `request` is unchanged. The notice travels as data (`dbflux_core::AuditGap` on a `QueryResult` or `CrudResult`), so the driver carries no wording and the desktop words it in the operator's language; answers without a result reach the operator through `dbflux_driver_remote::AuditNoticeSink`, which `RemoteDriver::new` takes. Opening and closing a session, a schema change, an import script, a chart, a count and the version read of a profile copy report it as well. A machine that keeps running actions without its audit row keeps one toast, whose title counts the actions ("N actions ran, but they are not in its audit log") and whose cause holds the machine's latest words, instead of a stack of toasts; a toast the operator closed is not brought back for 30 seconds, and every gap is still recorded in the notification center and the audit trail. A count that answers after its deadline reports through the same notice path. Strings in English, Spanish, Korean and Simplified Chinese. See `docs/HEADLESS_SERVER.md` § A statement that ran without its audit row.
* **Headless server: stricter `egress_ca_file` and a narrower credential check** — `egress_ca_file` now refuses a certificate that is not a certificate authority (no `basicConstraints` `CA:TRUE`, for example a self-signed server certificate), naming the key, because a trust anchor must not be a leaf. In a daemon every AWS connection is strict whatever its `egress_tls` setting says, and the `credential_process` check follows the credential chain the connection uses (its profile, `role_arn` and `source_profile` until static keys; environment keys end it) instead of refusing a connection for a command in a profile it never reaches; an S3 or AWS Secrets Manager connection with its own static access keys skips the check entirely, since it never reads a shared-config profile for credentials (endpoint keys in `~/.aws` and `AWS_ENDPOINT_URL*` are still refused). See `docs/HEADLESS_SERVER.md` § AWS drivers.
* **Headless server: a private CA for the AWS drivers, and every AWS call on the strict route** — `daemon.toml` takes `egress_ca_file`, the absolute path of a PEM file whose certificate authorities the AWS drivers trust besides the bundled web PKI roots, so an AWS-compatible endpoint behind a private CA (an on-prem S3, MinIO, a TLS front for LocalStack) can be served; the daemon reads and checks the file before it binds anything, and a relative path, an unreadable or empty file or one with no valid certificate stops it. It is a daemon-wide setting that no profile can influence. The daemon also declares itself to the AWS layer at start, so the AWS auth providers, the Secrets Manager and Parameter Store value sources, the SSO account listing and the RDS IAM signer, which used to build SDK clients with the default HTTP client, now use the verified-TLS client, refuse an endpoint from the environment or `~/.aws` and refuse `credential_process`, for the profiles already in the daemon's database as for copies; interactive SSO login (it runs the `aws` command line tool and needs a browser) is refused with its reason. The desktop is unchanged. See `docs/HEADLESS_SERVER.md` § AWS drivers.
* **Headless server: DynamoDB, CloudWatch Logs, S3 and AWS Secrets Manager** — The daemon now serves the four AWS SDK drivers with verified TLS and without a local listener. In daemon mode the SDK is given a new HTTP client (the new `dbflux_egress_http` crate: a hyper connector that asks the profile's proxy or SSH hop for a stream to the service's real `host:port` and runs rustls over it, with that host as the server name, the bundled web PKI roots and no way to skip verification) for the service calls and for the credential, SSO and STS calls it makes while resolving credentials. A profile with no hop connects directly with the same client, so the SDK's own sockets, its proxy environment variables and `http://` endpoints are not used. The four drivers advertise `PROVIDED_STREAM` and implement `connect_with_transport`, a profile gets `egress_tls = "true"` like PostgreSQL and MySQL, and a profile that names a proxy or an SSH hop is served instead of refused with `egress_unverifiable`. Strict mode refuses an endpoint override that is not an `https://` URL with a DNS host name (an IP address in any notation, `localhost` and URL user information are refused), an endpoint that arrives through `AWS_ENDPOINT_URL*` or an `endpoint_url`/`services` entry of the `~/.aws` profile in use, and `credential_process`; the EC2 instance metadata and ECS container credential endpoints are plain http and are unavailable. A private certificate authority is trusted only through the daemon's new `egress_ca_file` key (see below). The desktop is unchanged: the four drivers build their clients through one shared builder (`dbflux_aws::egress`), which installs nothing outside strict mode. See `docs/HEADLESS_SERVER.md` § AWS drivers.
* **Headless server: HTTPS proxies, and logins only over HTTPS** — The daemon now dials HTTPS proxies: TLS to the proxy is verified (the public web roots plus the PEM bundle named by the new `proxy_ca_file` setting of the daemon's configuration, the proxy's host name as the server name, no insecure option), the CONNECT request and its Basic login travel inside that TLS, and the database's own verified TLS runs inside the tunnel. The TLS session to the proxy is bridged onto a Unix socket pair so drivers still receive a connected stream and no port is bound; a cancel opens its own TLS session. In daemon mode a proxy profile that has a login and whose scheme is `http` or `socks5` is refused with `egress_unverifiable` and the reason (the password would cross the hop in clear), before the proxy is dialled; credentials are accepted only over HTTPS. The refusal happens before the encrypted store is read, so a locked store answers with the scheme reason too, and `copy_profile` refuses such a proxy with the reason and stores nothing; the desktop's copy dialog shows it as a blocking reason (en, es, ko, zh_Hans). A live test runs a real squid with `https_port` in front of a TLS PostgreSQL (verified TLS to both, and a cancel). The audit `via` never carries a credential. The desktop's proxy listener is unchanged. See `docs/HEADLESS_SERVER.md` § Proxies and SSH tunnels without a local listener.
* **Remove a connection from a linked machine and replace its stored secrets** — A connection of a linked machine gains **Replace secret…** and **Remove from machine…** in its row menu. The dialogs ask the machine what the operation touches (pending approvals, the agents bound by policy, the credentials it carries and whether each is stored, never a value) and show the machine's own refusals: pending approvals (listed, with **Open approvals**), a locked store (with **Unlock…**), an audit row that could not be written (nothing is applied), an unreachable machine, a durability warning. Removing a production connection needs its name typed; the machine issues the single-use challenge and checks it, so a wrong name, a replay, another connection's token or a client that cannot confirm never removes it. Removal deletes the connection, the saved proxy only it used and every store entry of it, writes its audit row first, closes the operator and agent sessions on it and leaves policy assignments untouched. Replacing one of the five kinds (database, tunnel and proxy passwords, the tunnel's private key with its optional passphrase, the TLS client certificate with its key) is checked for its shape on this computer and on the machine, overwritten in one store publication, audited without the value, and clears every input when the request is sent, so a refused replacement keeps nothing. The operator protocol gains `profile_impact`, `remove_profile` and `replace_secret` under the `profile_admin` capability and the `profile_removed` and `secret_replaced` events; `dbflux-server store list` and `store remove` revoke an entry offline. See `docs/HEADLESS_SERVER.md` § Administering a connection.
* **Headless server: signed release binaries** — Each release now publishes `dbflux-server` and `dbflux-agent` for Linux x86_64 and aarch64 (built on Ubuntu 22.04 like the desktop packages, glibc 2.35), a `SHA256SUMS` listing the four binaries and `SHA256SUMS.asc`, its detached GPG signature, made with a dedicated signing subkey whose public key is committed at `packaging/keys/dbflux-release-signing.asc`. `scripts/setup-headless-server.sh --sha256sums SHA256SUMS` verifies the signature with `gpgv` against that key (optionally pinned with `--signing-key-fingerprint`), then checks both binaries with `sha256sum --check --ignore-missing`, and refuses on a missing or invalid signature, an edited `SHA256SUMS`, a changed binary or a binary the release does not list; `--verify-only` checks a download without root and installs nothing. The build-from-source path (`--server-sha256`, `--agent-sha256`) is unchanged and is documented as a digest you computed yourself, with no signature. A tag release fails when the signing configuration is missing; the nightly warns and publishes no server assets. See `docs/HEADLESS_SERVER.md` § Install and `docs/RELEASE.md` § Headless server signing.
* **Headless server: Redis (standalone)** — Redis is now served by the daemon like PostgreSQL, MySQL, Redshift and SQL Server: every egress over verified TLS (C1') and proxy and SSH hops through a stream the daemon provides, with no listener on a local port (C6). The daemon sets `egress_tls = "true"` on Redis profiles and the driver refuses, naming the mode and before anything is dialled, everything that does not verify the server: it accepts `ssl_mode = verify` (the system roots or a custom root CA; a client certificate for mutual TLS is allowed) or a `rediss://` URI, and refuses `off`, `on` (TLS that trusts any certificate), any other spelling of the mode, the legacy `tls` flag when no `ssl_mode` is set (it never verifies), a `redis://` URI and a `rediss://` URI with `#insecure`. **Redis Cluster and Sentinel are refused in the daemon** with a reason that names strict egress and the topology (their other nodes and their master are found at run time, so no hop can verify them), and so is a standalone profile whose server turns out to be one; the desktop is unchanged and keeps every mode and topology. The driver advertises `PROVIDED_STREAM` and implements `DbDriver::connect_with_transport`: the redis crate cannot run over a given stream, so the driver does the TLS handshake itself with rustls (the `ring` provider, the real host name as the server name, so the certificate is verified against the database and not against the hop) and speaks RESP through a small synchronous `ConnectionLike`, which commands, pipelines, `SCAN` key browsing, `AUTH` with a user, database selection and the instance catalog use unchanged. Session setup is bounded to 15 seconds. A proxied or tunnelled profile of a Redis host (not a URI, not Cluster or Sentinel) now has a hop target, so the daemon can open its hop; `ssh_host_key_pin` pins the bastion key of a tunnel the driver opens itself and a copy may carry it. See `docs/HEADLESS_SERVER.md` § Strict egress and the Redis driver page.
* **Headless server: Redshift and SQL Server** — Amazon Redshift and SQL Server are now served by the daemon exactly like PostgreSQL and MySQL: every egress over verified TLS (C1') and proxy and SSH hops through a stream the daemon provides, with no listener on a local port (C6). The daemon sets `egress_tls = "true"` on their profiles and the drivers refuse, naming the mode and before anything is dialled, everything that does not verify the server: Redshift accepts `verify-full` only (`disable`, `allow`, `prefer`, `require`, `verify-ca`, an unset or misspelled mode and a URI without `sslmode=verify-full` are refused); SQL Server accepts `ssl_mode = required` with the certificate not trusted (a custom root CA is allowed) and refuses `off`, `disabled`, `on`, a trusted certificate, a `sqlserver://` or `mssql://` URL that does not set `encrypt=required` or sets `trust=true`, and ADO.NET and JDBC strings, whose encryption settings the driver cannot read back. Both drivers advertise `PROVIDED_STREAM` and implement `DbDriver::connect_with_transport`: the TLS ClientHello carries the real database host name, a wrong certificate is refused, and a cancel (Redshift's cancel packet; SQL Server's `KILL` connection and every reconnect) opens its own stream through the same dialer. A Redshift cancel on a session that used TLS is now sent over TLS too; it always went in clear before. A SQL Server named instance and an ADO.NET or JDBC string cannot go through a stream and are refused with the reason. `ssh_host_key_pin` now pins the bastion key of a tunnel either driver opens itself, so a copy may carry the pin for them. See `docs/HEADLESS_SERVER.md` § Strict egress and the two driver pages.
* **Copy a connection to a linked machine, unlock its store and decide its approvals** — **Copy to machine…** in a connection's menu previews what travels (the connection, its TLS mode, the password, a saved SSH tunnel and proxy inline, the bastion's recorded host key) and what stays (hooks and Lua), blocks references that read this computer (environment, dotenv, file, secret and parameter providers, auth profile, managed access, SSH config alias, loopback host) naming the field, lists each machine with the state its link reports and the action that fixes it, and shows the machine's own answer (`secrets_locked`, `driver_unavailable`, `audit_unavailable`, a durability warning). A locked machine shows **locked** with its restart age and waiting connections, and **Unlock** opens a passphrase prompt whose attempts left and wait come from the machine and which follows the store's pushed status. The MCP approvals document merges this computer's pending calls with every linked machine's, live by push, with machine tags, source filters, the full detail (plan, rule, runs as, transaction, estimated rows, sample) and decisions sent to the machine that holds the call. The desktop client follows a link's pushed events across reconnects. See `docs/HEADLESS_SERVER.md` § Copying a connection to a machine.
* **Headless server: proxies and SSH tunnels without a local listener** — The daemon now connects a profile that goes through a proxy or an SSH tunnel by handing its driver a connected stream to the database, never a port on `127.0.0.1` (C6): on a shared host such a port is a way for any local uid, an agent's included, to reach the database past the read-only flag, the environment rules, typed confirmation, approvals and audit, and the daemon's SSH tunnels used to open one. PostgreSQL, MySQL and MariaDB (the drivers that advertise the new `PROVIDED_STREAM` capability and implement `DbDriver::connect_with_transport`) run their whole protocol over the stream with TLS verified against the real database host name, so the hop only relays bytes; a cancel (the PostgreSQL cancel packet, MySQL's `KILL QUERY`) opens its own stream through the same hop. Proxies are HTTP CONNECT and SOCKS5, with Basic or username/password authentication from the encrypted store (a locked store answers `secrets_locked` before the proxy is dialled); the handshake is bounded, SOCKS5 sends names for the proxy to resolve, and a non-2xx answer, a redirect, bad credentials (never echoed) and an NTLM or Negotiate challenge are refused with their reason. `no_proxy` is honoured, a disabled proxy is refused instead of connected around, and HTTPS proxies are refused with the reason that a connected socket cannot carry TLS to the proxy. SSH tunnels open a `direct-tcpip` channel through a session whose host key is the pinned one or one already recorded, bridged onto a socket pair inside the daemon. A profile that names both a proxy and a tunnel is refused as ambiguous, and every driver that cannot take a stream is refused with `egress_unverifiable` naming the drivers that are served, for the operator and agent connect paths alike. Each hop writes an `egress_hop` audit row (who asked, the profile, the target, the hop's address; no credential), and a hop whose row cannot be written is refused and closed rather than connected unrecorded. A daemon whose transport is not installed refuses a profile that names a hop with `egress_unverifiable` on the agent path as on the operator's, and never leaves the hop to the driver's own listener. The desktop's own tunnels and proxy listener are unchanged. To run PostgreSQL and MySQL over a stream, `vendor/postgres` (the `postgres` 0.19.14 crate, 44 lines added: `Config::connect_raw` and `CancelToken::cancel_query_raw`) and `vendor/mysql` (the `mysql` 28.0.0 crate, 132 lines added: constructors over a provided TCP or socket-pair stream, with TLS applied to the socket pair) are patched copies, wired through `[patch.crates-io]` with a `VENDOR.md` each; they are meant to go away once upstream has the entry points. See `docs/HEADLESS_SERVER.md` § Proxies and SSH tunnels without a local listener.
* **Headless server: the detail of a pending approval** — A client that declares the new `approval_detail` capability can call `get_pending_approval` to decide a pending execution with what it needs in front of it: who asked (the client's id and registered name), which policy or environment rule queued the call, the connection and its environment, the database user it runs as, how it runs (one statement), the plan with every credential-looking value replaced (the arguments and, for deletes, updates and truncates, the statement text planned from them), and an estimate and a sample of the rows it would touch. The estimate (a count of the rows the predicate selects) and the sample (up to 5 rows, columns whose names look like credentials redacted, cells bounded) are computed on the daemon with read-only reads run under `ReadOnlyEnforcement::Required`; the pending statement itself is never executed. Whatever the daemon cannot do read-only (a tool with no preview, a driver that cannot enforce read-only, a locked store, a proxy or tunnel the daemon cannot give a stream, a connection that fails) is reported as unavailable with its reason instead of guessed. The read is rate limited like any other operation and audited before it returns (`operator_approval_detail_read`, with counts and no value): a row that cannot be written means no detail is returned. See `docs/HEADLESS_SERVER.md` § The detail of a pending approval.
* **Headless server: push events** — A client that declares the new `push_events` capability is sent unsolicited `event` frames on the operator connection (`"type":"event"`, no request id, so they can never be read as a reply) when an agent's call is queued for approval, decided (approved or rejected, by anyone) or reaches its deadline, and when the store's state or counters change. An event carries the same summary a list reports and never a statement, a plan, a value or a reason. Each connection has its own queue of 64 events with a `sequence` from 1; when a slow client lets it fill, the oldest event is dropped, counted in `lost` on every following frame, and the connection stays open, so a client that sees `lost` grow or a gap in the sequence reads the approvals and the store's status again. The daemon watches the approval store and the store's status about once a second while any connection wants events, and at once after a decision or an unlock of its own. `OperatorClient::events()` delivers them on a bounded stream that never disturbs a reply's correlation, and a frame whose sequence does not advance closes the connection. A client that does not declare the capability is sent nothing new. See `docs/HEADLESS_SERVER.md` § Push events.
* **Headless server: the store's status** — The operator protocol gains `store_status`, advertised as the `store_status` capability: whether the encrypted store is `locked`, `unlocked` or `not_initialized`, when the daemon started (so the desktop can say "restarted N ago"), how many profiles the store's state makes unavailable, and how many resolutions the agent socket was refused because the store was locked or missing (a count that names no agent and no call). A refused unlock now tells a client that declared the capability how it stands: an `unlock_refused` reply carries `attempts_left` (the three free attempts, then `0`) and `retry_after_ms`, both from the daemon's own throttle; a client that did not declare it gets the `error` replies it always got. See `docs/HEADLESS_SERVER.md` § The store's status.
* **Headless server: copy a connection with its saved tunnel or proxy** — A client that declares the new `copy_inline_access` capability can copy a connection that references a saved SSH tunnel profile or a saved proxy profile: `copy_profile` takes `ssh_tunnel_profile` and `proxy_profile` beside the profile. The tunnel becomes the copy's own inline tunnel and meets every rule an inline tunnel meets (no SSH-config alias, its password as the `ssh_secret` entry of the encrypted store, the bastion pin parsed by the SSH layer, strict egress); the proxy is validated and stored in the daemon's proxy profiles under a fresh id that the copy references, its password in the store as `proxy_secret`. A profile or reference that does not match, a disabled proxy, an auth profile, managed access and every env, dotenv, file, secret-provider and parameter ref are refused with a reason that names the field. The daemon dials through the proxy and the tunnel without a local listener (see the next entry); the copy itself completes, and a failed audit row undoes it, proxy row included. A client that does not declare the capability sees nothing change. See `docs/HEADLESS_SERVER.md` § Copying a profile that uses a saved tunnel or proxy.
* **Trino** — A new Trino connection reaches a coordinator over its REST client protocol with a URL, a user and an optional password (HTTP Basic, refused over plain `http://` because Trino rejects it). Catalogs appear as databases in the sidebar and their schemas group the tables and views, loaded per catalog from `information_schema`; `USE catalog.schema` and `SET SESSION` apply to the following statements of the connection. Queries run asynchronously, follow every result page, honour the editor row limit (the result is marked truncated when more rows arrive) and a statement timeout, and a running query can be cancelled from another thread. Trino column types map to column kinds, so sorting, filtering and charts work. Writes depend on the connector behind each catalog, so the data grid offers no insert, update or delete and DBFlux declares no DDL or transaction support; statements typed in the editor still run and go through the same classification, policy, approval and audit rules as every other driver, and a request that requires read-only execution is refused, because Trino cannot enforce it. Kerberos, OAuth2, JWT, client certificates, query parameters and the spooling protocol are not supported. See the Trino driver page.
* **Presto** — A new Presto connection reaches a coordinator over the same REST client protocol as Trino, with a URL, a user and an optional password (HTTP Basic, refused over plain `http://`), and shares the Trino driver's client instead of copying it. Catalogs appear as databases and their schemas group the tables and views, loaded per catalog from `information_schema`; queries run asynchronously, follow every result page, honour the editor row limit and a statement timeout, and a running query can be cancelled from another thread. Presto-specific behaviour is handled in the driver: the `X-Presto-` headers, `OFFSET` (which Presto 0.300 rejects unless the `offset_clause_enabled` session property is set, sent only with statements that use it), missing objects that Presto reports as syntax errors, and array, map and row values that arrive as JSON text. Verified against Presto 0.300. As for Trino, writes depend on the connector behind each catalog, so the data grid offers no insert, update or delete, DBFlux declares no DDL or transaction support, and a request that requires read-only execution is refused. See the Presto driver page.
* **Headless server: the driver tunnel** — A linked machine can now serve every driver it has with the same calls a local connection makes, not only relational SQL: the operator protocol gains `driver_request`, advertised as the `driver_tunnel` capability, which carries a request of the driver protocol (statements, schema, table and collection browsing and counts, explain and describe, row and document edits, key-value operations, code generation and root sections with their item actions) to the session's connection and answers with the driver protocol's own response, and a profile summary now carries its driver's metadata (category, query language, capabilities). The daemon classifies every request itself and never reads a class from the client: reads and metadata calls run under the profile's rules, and everything that can change data meets the read-only flag, the environment rule, the dangerous-request check, a typed confirmation bound to the exact request (a token issued for one key or row is refused for another) and the same rate limits, with the same audit rows (`operator_driver_request`, naming the request kind and what the confirmation did). A request the daemon cannot rate (a root section action the driver does not declare, a row identity that does not pair its columns and values) is refused with `unclassifiable_request`, raw SQL inside a read (a filter, an explained query) is refused on a profile that refuses writes because it cannot run where the database refuses them, and a tunnelled `Hello`, `OpenSession` or `CloseSession` never opens or closes anything: the operator session is the only session. Rows are paged like a statement's, never chunked. A client that does not declare the capability sees nothing change. The desktop client gains `driver_request` and refuses the operation locally when the daemon did not advertise it. See `docs/HEADLESS_SERVER.md` § The driver tunnel.
* **Query and browse a linked machine's connections** — A linked machine's row is now expandable: when its link connects, DBFlux lists the machine's profiles under it, each with its driver's logo and environment tag. A machine's connection has everything a local connection of the same driver has, for every driver the machine has (relational, document, key-value, object stores and the rest): the driver protocol's own requests travel through the operator link, so the tree opens exactly as a local one does (databases, tables and views with their columns, indexes, foreign keys, types and routines; collections; keys; buckets and other root sections), and the data grid, the document and key editors and the object browsers read, edit and run actions through the machine, over SSH, with nothing running on this computer. The driver's description comes from what the machine reports for the profile; a desktop that lacks the driver still opens it, and a profile the machine did not describe and this build does not have says so when you connect. A query tab on such a connection names the machine as a muted segment of its connection chip, in the editor and in the status bar. The machine's read-only profiles, environment rules and typed confirmations are applied there and not a second time on the desktop. Every write the machine wants confirmed (a statement, a row or document edit, a key write, a bucket action) opens one dialog with the machine's reasons and the line "Confirmed on <machine>"; typing the profile's name sends the same request again with the machine's token, and declining sends nothing. Results are fetched a page at a time up to the row limit, scrolling to the end loads the next rows with the range and the machine named in the footer, and a result the machine cut at its 10,000-row or 8 MiB cap, or could not keep past its first page, says so in the result's footer. A machine that cannot list its profiles shows the error it answered under its row, with **Check again**. Approvals, copying a connection and unlocking a machine's secrets are not in the desktop yet. See `docs/HEADLESS_SERVER.md` § Querying through a link.
* **Headless server: typed confirmation over the operator protocol** — A statement that needs a typed confirmation (an environment rule of typed confirmation, or a dangerous statement such as `DELETE` without `WHERE`) is no longer a dead end for a client that declares the `typed_confirmation` capability. The refusal carries a challenge: a single-use token bound to the session and the exact statement, the phrase to type (the profile's name), the reasons and a 120-second lifetime. Sending the statement again with `confirmation: {token, phrase}` runs it only after the daemon has recomputed the rules itself and accepted the token and the exact phrase; a wrong phrase, a token for another statement or session, a replay or an expired token answers `confirmation_refused`, spends the token and runs nothing, and a requirement that only the driver's own rating finds after connecting challenges the statement again for the whole set. A read-only profile, an environment that refuses mutations, an environment that requires an approval and a read on a driver that cannot enforce read-only stay refused whatever is attached. Every statement row of the audit log now names what confirmation did (`details_json.confirmation`), without the token or the phrase. A client that does not declare the capability gets the same refusal as before. See `docs/HEADLESS_SERVER.md` § Typed confirmation.
* **Headless server: paged results over the operator protocol** — A client that declares the `result_paging` capability gets a statement's rows a page at a time: the request's `limit` is the page size (at most 500, and a page of wide rows holds fewer to stay under 4 MiB), the reply carries a `page` with a single-use cursor for the rest, and the new `fetch_page` operation returns the next page. The statement runs once: the daemon asks the driver for up to 10,000 rows and keeps what follows the first page in the session, never re-running it for a later page. The 500-row cut is no longer silent: past the hard cap of 10,000 rows or 8 MiB, `truncated_at_hard_cap` says so on every page, and a result the session or the daemon has no room to keep (4 results per session, 128 MiB in all) delivers its first page with `cursor_unavailable` naming why. Cursors are bound to their session and connection, expire after 5 minutes, and are dropped by the session's next statement, closing it or the connection ending; every refused cursor answers `cursor_not_found`. A client that does not declare the capability keeps the 500-row clamp and the old reply. See `docs/HEADLESS_SERVER.md` § Paged results.
* **Headless server: which limit cut a result** — The `page` of a paged result now carries `truncated_by` (`rows`, `bytes` or `driver`) whenever `truncated_at_hard_cap` is set, so a client no longer infers the cause from the row count; it is additive and sent only to clients that declared `result_paging`. The desktop footer shows the 8 MiB wording only when the machine says `bytes`, so a result cut by the database itself below 10,000 rows is no longer reported as a byte cap. See `docs/HEADLESS_SERVER.md` § Paged results.
* **Headless server: granular schema calls over the operator protocol** — The operator protocol gains `list_databases`, `schema_for_database` and `table_details`, advertised by the daemon's hello as the `schema_granular` capability, so a desktop can expand one database or table at a time instead of fetching the whole server's `browse_schema` snapshot, which stays. They are read-only, rate limited like every other operation and, like `browse_schema`, write no audit row; an unknown database or table answers `object_not_found`, a driver without the call `not_supported`. A reply that would not fit in the 16 MiB frame is now replaced by a `response_too_large` error instead of being sent, so the connection is no longer closed by the client's frame cap. The desktop client refuses an operation the daemon did not advertise before writing anything. Protocol version 2 is unchanged. See `docs/HEADLESS_SERVER.md` § Operator protocol capabilities.
* **Linked machines in the sidebar** — Linked machines are rows of the Connections tree, with your local connections under a **This computer** group, each showing the state its link reports (not enrolled, connecting, connected with the server version, disconnected, unreachable with the reason and the retry countdown, host key changed, no Ed25519 key, keyring locked, pin altered, pin file unsafe). A block under a row carries the link's own message and the buttons its state offers; the row's context menu (right click, the **⋯** button or `m`) offers only what the state allows, and Enter runs the action the state asks for. **Link a machine** (the link button in the sidebar header, or the add menu) takes the machine's details, fetches its host key without credentials and pins it only when the fingerprint you type back from the server's console matches: the machine is stored together with its pin, so Back, Cancel, a failed scan and a wrong fingerprint write nothing; a host with nothing listening reports a failed scan, and only a host that answers without an Ed25519 key reports a missing one. A stopped link's **Details** explains the hard stop without offering a retry, and **Unlink machine…** lists what it removes and keeps, and stays open with the error when the pin or the record cannot be removed. Enrolled machines connect at startup. Changing a machine means unlinking it and linking it again. Copying a connection and approvals from a machine are not in the desktop yet. See `docs/HEADLESS_SERVER.md` § Linking a machine from the desktop.
* **Linked machines, desktop core** — The desktop can now hold a list of linked headless machines (`cfg_linked_machines`, migration 058) and keep one supervised operator connection to each over `ssh -F /dev/null` with every option set explicitly, no jump hosts and a cleared environment. A machine connects only after you compare its `ssh-ed25519` fingerprint out of band and confirm it: that enrollment is the only thing that writes the pin, a `0600` `known_hosts` file whose SHA-256 is kept in the OS keyring, and a file that no longer matches the keyring, a missing keyring entry or an unavailable keyring refuses to connect. A server key that changes stops the link without retrying. The connection speaks operator protocol version 2 (session nonce and sequence), reconnects with a 1 s to 60 s backoff and publishes connecting, connected, unreachable (with the reason) and pin mismatch states for the sidebar views that follow. The desktop runs `dbflux-agent --socket <path>` on the server; the server's `authorized_keys` forced command decides what runs and must be `dbflux-agent --socket /run/dbflux/operator.sock`. `ssh` reads a private copy of exactly the verified pin bytes rather than the stored file, identity-file and pin paths reach it quoted (so a space is safe) and a path OpenSSH would expand is refused, a server without an Ed25519 host key stops the link with a clear state, and unlinking forgets the machine even if the keyring cannot delete its copy. See `docs/HEADLESS_SERVER.md` § Linking a machine from the desktop.
* **Headless server deployment** — `packaging/systemd/` ships the hardened units for the daemon: two socket units with socket activation (directory 0711 root:root, agent socket 0660 `dbflux:dbflux-agents`, operator socket 0660 `dbflux:dbflux-operator`) and `dbflux-server.service`, which runs as the `dbflux` user with no core dumps, no new privileges, no capabilities, a read-only file system but its state directory, a system-call allowlist and `MemoryDenyWriteExecute`, and refuses to start when the binaries no longer match a root-owned digest file. `scripts/setup-headless-server.sh` creates the users and groups, installs the binaries (checked against the digests you give it), the units, the configuration and the agent and operator SSH keys, initialises the store and enables the sockets; it must run as root and can be run again. `packaging/headless/` has the `authorized_keys` templates (forced command, `restrict`, `from=`) and the configuration example, an optional drop-in loads the store passphrase from a physical TPM with `LoadCredentialEncrypted=`, and `nix build .#dbflux-server` installs the units and examples. `scripts/test_headless_packaging.py` checks the units against the daemon's own socket constants. See `docs/HEADLESS_SERVER.md` § Deployment.
* **Headless server: trusted clients, key separation and hardening** — `dbflux-server trust-client add|list|remove` registers an agent's client id as a trusted client in the daemon's `dbflux.db` (the same row the desktop's MCP settings write), audits each change as a `config_create`, `config_update` or `config_delete` event on `trusted_client`, runs as the `dbflux` user (it refuses root), and says that a running daemon reads trusted clients at start; `scripts/setup-headless-server.sh` now registers every `--agent` with it, which a headless host could not do before, so every agent was refused. The script also refuses the same public key for `--operator-key` and an `--agent`, for two agents, or for a key installed for another account (the operator key held by an agent host would let it approve its own executions), refuses `*`, `*.*`, `0.0.0.0/0` and other from-patterns that match every address, and rewrites the uid of an agent whose user was recreated. `dbflux-agent` sets `PR_SET_DUMPABLE=0` and `RLIMIT_CORE=0` before it connects, because the operator bridge (`--socket /run/dbflux/operator.sock`) carries the unlock passphrase. `dbflux-server.service` has `TimeoutStopSec=90s`, which covers the daemon's 55 s of teardown bounds, the documented `systemd-creds encrypt` command adds `--tpm2-pcrs=7`, and the Nix package computes the digest the unit checks in `postFixup`, after the build rewrites the binary, so the check passes. The packaging workflow runs on pushes to `main` and on every file its test reads. See `docs/HEADLESS_SERVER.md` § Trusted clients.
* **Tamper-evident audit log** — Every row of the audit log is now chained to the one before it with a SHA-256 hash (`chain_seq`, `prev_hash`, `row_hash`), so deleting, editing, reordering or inserting a row is detected by `AuditService::verify_chain`, which names the first broken sequence number and why. Appends are serialized in one transaction, and the extended export includes the chain columns. A retention purge or a clear appends a chained `system_audit_purge` / `system_audit_clear` event that names the new chain anchor, and verification accepts a stored anchor only when the latest such event names it, so moving the anchor needs an append that changes the head. A head hash kept outside the database detects a truncated tail and rewritten rows up to that head (rows appended after the head was recorded are not covered until a later head is recorded); someone who can write the database file and recompute hashes can still delete old rows behind a forged purge event, which shows as a moved anchor. The `dbflux-server` verify command is a follow-up. **Upgrade cost:** the migration only adds the chain columns; the existing rows are chained afterwards in batches of 5,000 rows, each in its own short write transaction with a 100 ms pause between batches, so other writers of the database can take the lock between batches instead of failing after their 5 s busy timeout (a batch took about 0.15 s in one measurement; that is a sample, not a bound). Measured on 1,000,000 rows (nice 15, 2 cores): 45 s in total and a longest lock wait of 0.53 s, which is the schema step; peak memory stays under 20 MB. The backfill is resumable: a run that stops halfway is finished by the next start, or by the next audit write of any process, which chains the remaining rows before it stores its event (the event is stored only after the backfill succeeded; if a batch fails with an error other than lock contention, the append returns it and stores nothing). While it is pending, `verify_chain` reports that the backfill is in progress instead of a break. A database that already has rows and no chain columns when the standalone audit store opens it is chained the same way. Rows an older DBFlux build writes after the chain started are not chained later: verification reports them as inserted. `verify_chain` reads on its own connection, so appends do not wait for it (34 s per 1,000,000 rows). A purge or a clear finishes a pending backfill before it deletes anything, so an untampered log still verifies after one, and `verify_chain` reports the backfill as in progress from the moment the chain columns exist, not only after the first batch. Opening a database whose migrations are all applied no longer takes the write lock, unless a backfill is still pending. An audit append, purge or clear that finds the database locked retries until its write deadline (6 s by default, `AuditRepository::with_write_deadline`) and then fails; the busy timeout is cut to the time left, so the write is committed within the deadline or not at all, and the daemons give the storage layer 4 s of their 6 s bound, so an action they report as not done never gets its audit row afterwards. A write that has to wait logs a warning when it starts waiting and one when it gives up. The periodic audit purge and the hook lifecycle rows are written off the UI thread. **Purge behaviour:** a purge deletes only the oldest rows of the chain, never a row before its retention, so an expired row stays behind a newer row that comes before it (for example one with a future timestamp) until that row expires; `PurgeStats::held_back` reports how many expired rows were held back, and each purge batch that deletes rows appends one event. Do not run a DBFlux build older than this one against the log; see `docs/AUDIT.md` § Tamper Evidence.
* **`store init` takes the Argon2id cost** — `dbflux-server store init` accepts `--kdf-memory-mib` (1 to 1024), `--kdf-iterations` (1 to 16) and `--kdf-parallelism` (1 to 8). The defaults stay 64 MiB, 3 passes and 1 lane; a value outside the ranges is refused before any prompt, with no store file created. See `docs/HEADLESS_SERVER.md` § Secret store.
* **Agent socket limits** — The daemon's agent socket takes a connection slot only once the peer sends its first byte (within 5 seconds), caps connections that have not spoken at 8 per uid, and limits each uid to a burst of 100 requests refilling at 50 per second across reconnects; a request over the rate gets a JSON-RPC `-32600` error with `data.code = "rate_limited"` and the connection stays open. Refusal audit rows are written off the accept loop through a 256-row queue that `dbflux-server daemon` drains, within a bound, when it stops, and rows dropped when it is full are reported in one aggregate row. `dbflux-agent` exits with code 1 and says so when the daemon closes before replying, and waits for a slow daemon start with a backoff of about 15 seconds. See `docs/HEADLESS_SERVER.md` § The agent socket.

* **Connection diagnostics** — **Diagnose** in the Connection Manager footer, the new **Diagnostics** tab, and **Diagnose…** on a failed connection explain why a connection fails or is slow. Ten read-only checks run in order: configuration, DNS, tunnel and proxy, network reachability, TLS, authentication, database selection, basic permissions, metadata access and a safe query. Each step shows its outcome, what was observed and a suggested fix. A read-only role shows as **Limited** apart from failures, checks a driver cannot answer show as **Not supported**, and neither fails the report. Connection hooks are not run. **Copy as Markdown** copies the report with passwords, tokens and URI credentials replaced by `[REDACTED]`. PostgreSQL and MySQL/MariaDB report TLS and privilege details; other drivers show those two steps as Not supported. See `docs/CONNECTION_DIAGNOSTICS.md` (#1498).
* **Environment safety rules** — Connections can belong to Development, Staging, Production or a custom environment with its own name and tone (Settings → Environments), and each environment can carry one safety rule: **Warn only**, **Require typed confirmation**, **Require approval**, **Block destructive operations** or **Read-only**. Every environment, Production included, starts with **No rule**, so nothing changes until you choose one. A connection's **Safety rule** can only make the environment's rule stricter, and the stricter of the two applies to each statement. Reads always run. The rules are enforced where a statement runs: the editor, grid and query builder mutations, the headless commands and MCP. Headless runs and MCP refuse a typed confirmation (`environment_requires_typed_confirmation`), MCP refusals use `environment_rule_refused`, and a required approval queues the statement and runs it once when the same statement is run again after approval. Audit events record the environment in `details_json`, a rule id the app does not recognize is treated as read-only, and a custom environment still used by a connection cannot be deleted. The same rules gate inline grid edits, key-value and object storage writes, schema apply, sidebar drops, root-section and inspector actions, the import and migration wizards and the console; where a surface has no typed or approval prompt those two rules refuse. An approval survives a restart. See `docs/ENVIRONMENTS.md` (#1499).
* **Headless server binary** — `dbflux-server` runs the headless commands (`query`, `run`, `export` and `mcp`) on a machine with no desktop, from a binary whose dependency tree contains no GPUI, UI, display-server or font-stack crate: `python3 scripts/lint.py server-deps` checks that, and `ldd` on the binary lists no X11, Wayland, xkbcommon, Vulkan or fontconfig library. It takes exactly the arguments its `dbflux` counterpart takes and runs the same code, against the same profiles, policy and audit log; the embedded engines (SQLite, DuckDB and the Parquet and CSV file sources) are not included. A Nix package builds it without display inputs. See `docs/HEADLESS_SERVER.md` (#1521).
* **SSH host keys are pinned, not trusted on first use** — An SSH tunnel no longer records whatever key it sees. A host whose key changed refuses with both fingerprints, and a new host refuses until you compare its fingerprint out of band and choose **Trust this host**, which records exactly the fingerprint it showed. **Recorded host keys** in Settings → SSH tunnels lists what this desktop trusts and removes an entry, which makes the next connection refuse that host again (#1521).
* **AWS IAM for MongoDB Atlas** — Direct URI connections can authenticate with an AWS profile or the default SDK credential chain over verified TLS (#1518).
* **Headless command line** — `dbflux query`, `dbflux run` and `dbflux export` run a statement, a script file or an export against a saved connection profile without opening a window, for scripts, CI jobs and agents. They use the app's drivers, profiles and auth profiles, never prompt (a password the profile does not save comes from `--password-env`; a needed sign-in, SSH passphrase or locked keyring is reported instead), apply the editor's read-only, approval and dangerous-query rules (`--confirm-dangerous`), check every statement of a script before running any, and record the same audit rows. Results print in any format the export engine offers for them; exit codes tell success (0), a failed statement (1), a configuration problem (2) and a policy refusal (3) apart, and error messages have every secret the connection used (password, SSH and proxy secrets, resolved values) and URI credentials removed. See `docs/CLI.md` (#804).
* **Schema designer** — The schema diagram has an **Edit** mode (`e`), also opened from **Design schema…** on a database or connection and **Edit structure…** on a table. Create tables (`n`) and columns (`a`), rename and retype columns, set nullability, defaults and the primary key, and add, change or drop foreign keys (drag from a column, or `f`), unique and check constraints in an inspector beside the canvas. Every edit across every table is one changeset: nodes, columns and edges mark what is new, renamed, changed or dropped, and designer issues such as a foreign key whose column types no longer match are shown on the cell and in the edit bar. **Review changes** (`Ctrl+Enter`) lists each change in the order it will run with its risk badge and DDL, and **Apply** runs them in one go after the hard confirmation, honouring read-only and approval-required connections; a change the driver cannot make is refused with its reason before anything runs, and a partial failure lists the tables applied, failed and not attempted. A renamed column is applied as a rename, never as a drop and add, and a check expression that names it is rewritten. SQLite constraint changes on existing tables are not supported yet (#1506). See `docs/SCHEMA_BROWSER.md` § Edit mode: the schema designer (#1497).
* **Amazon RDS IAM for PostgreSQL** — Direct connections can use an AWS auth profile or the default SDK credential chain. SSM tunnels require an access profile and can use a separate profile to sign the database token (#1511).
* **CLI help and version output** — On Linux and macOS, `dbflux --help` and `dbflux --version` print the commands and options from the terminal; Windows builds still show no console output. `dbflux <path>...` opens every script it is given in the running instance, so selecting several files in the file manager opens all of them instead of only the first. This foundation enables future headless capabilities for queries, scripts and exports.

* **Key hints for pending key sequences** — After the first key of a multi-key shortcut (the Vim leader by default), DBFlux lists the keys that can come next and the command each runs (or, for a key that starts longer sequences, how many bindings follow it), read from the keymap in force, so your overrides show. Settings → Keybindings has a Key hints group: **Show key hints**, **Style** (Island, centered at the bottom of the document; Bar, a full-width band above the status bar; Corner, a column at the bottom right), **Delay** (200 ms by default), **Order** (keymap order or alphabetical) and **Show for** (the leader key only, or any pending keys such as `d d` in the results grid). Changes apply at once. While the hint is open the pending sequence does not time out. See `docs/SETTINGS.md` § Keybindings.
* **Reduce motion** — Settings → Appearance has a Reduce motion checkbox, off by default. When it is on, modals, the command palette, toasts and the sidebar appear without animating and spinners stay still. See `docs/SETTINGS.md`.
* **Interface motion** — Modals and the command palette fade and rise into place over a fading backdrop, toasts fade in, and the sidebar dock slides open and closed, reversing from where it is when toggled mid-slide. Spinners share one clock, so a view redraws once per step however many spinners it shows, and a view with nothing moving draws no frames. The motion tokens and helpers live in Bolt; see `docs/DESIGN_SYSTEM.md` § Motion.
* **Dismiss a failed connection's error** — The error block under a profile whose connect failed has a close button, and the profile's context menu (right click or `m`) lists **Dismiss error** after **Retry**. Both clear the error from the sidebar without reconnecting.
* **MongoDB updates accept an aggregation pipeline** — `updateOne` and `updateMany` take an array of update stages as their update argument, as mongosh does (MongoDB 4.2+), both as a single statement and in scripts, so a field can be rewritten from its own value, for example `db.pages.updateMany({ url: { $regex: "^https://old" } }, [{ $set: { url: { $replaceAll: { input: "$url", find: "old", replacement: "new" } } } }])` (`$replaceAll` needs MongoDB 4.4). They used to fail with `Expected BSON document`. An empty pipeline is rejected with `updateMany requires at least one stage in the update pipeline`, and `updateMany({}, [...])` still asks for confirmation like the document form (#1357).
* **Typing a bracket or quote wraps the selection** — In code editors, typing `(`, `[`, `{`, `"`, `'` or `` ` `` with text selected wraps the selection in the pair instead of replacing it, and keeps the original text selected, so a second pair goes inside the first. Each selection of a multi-cursor edit is wrapped on its own, a selection can span lines, and one Undo removes every pair. When a cursor has nothing selected, typing works as before, and Vim's Replace mode still overwrites. See `docs/EDITOR.md` § Wrapping a selection (#1453).
* **MCP tool calls can be cancelled and show up as background tasks** — When an MCP client cancels a request, the server stops the call as far as the database allows and never reports a stop it did not achieve: a call cancelled before its statement is sent sends nothing; a write, DDL, destructive call or write script runs to the end once sent; a read on the connection every request shares (most reads, on every driver) runs to the end, and only a read on its own isolated session (DuckDB today) is stopped. While the DBFlux window is open, every running MCP tool call appears in the tasks panel as `<connection> · MCP · <tool>` with the MCP client in its details, and its Cancel follows the same rules, showing the reason when the call cannot be stopped. App control moves to version 1.2. See `docs/MCP_AI_INTEGRATION.md` § Cancelling a tool call (#1431).
* **MCP clients can reach the objects a driver declares at the root of a connection** — Three governed tools publish the same root sections the sidebar shows, so an agent can list an object-storage connection's buckets and act on one. `list_root_sections` returns the sections a connection declares, with each one's item actions and their classifications; `list_root_section_items` returns one page and continues from its `next_page_token`; `run_root_section_action` runs one declared item action, for example deleting a bucket. An action is decided with the classification the driver declared for it, so a destructive one goes to approval and is audited like any other MCP call, and one above `read` is refused on a read-only connection with `connection_read_only`. A section, action or item id the connection does not declare is refused as an invalid parameter, with no action run. See `docs/MCP_AI_INTEGRATION.md` § Canonical Tool Surface (#1224).
* **The tasks panel names what runs and what a cancel did** — Each row reads "target · kind" (`prod-pg · DROP TABLE users`, `staging · Connect`). Cancelling a task that has to confirm shows **Cancelling…** until the work really stops, and a task that cannot be stopped (a statement already sent, changes applied without a transaction, a driver without cancel) keeps running with its cancel disabled and the reason under the row. The stages of a connection, including a plain profile with no sign-in, values or tunnel, appear under it as **Waiting**, **Cancelled** or **Not started**, and cancelling the parent cancels them all. Testing a connection, switching database, loading or refreshing a schema, and root-section and secret-store fetches now show up as tasks, and **Test connection** does not count toward the background task cap. The status bar adds an **N cancelling** chip. See `docs/KEYBOARD.md` § Background Tasks and `ARCHITECTURE.md` § Background Tasks (#1430).
* **Query plans** — **Explain** in the editor (toolbar button, `Leader e`, or the pane actions menu) asks the driver for the plan of the selection or the statement under the cursor, without running it, and opens it in a **Plan** result tab. **Diagram** shows the operators left to right from the tables to the result, with each node's estimated cost, rows, the share of the plan's cost it spends itself, and its main condition (filter, index, join or sort key); edges get thicker with the rows they carry, and the costliest node is marked. **Tree** lists the same plan as indented rows, and **Raw** shows the engine's own output with Copy. Selecting a node opens an inspector with the driver's explanation of the operation and every detail the engine reports, and hovering a value explains what it means. A result's cell menu offers **Explain this query** for the query that produced it, on the connection that ran it. Plans come from PostgreSQL, MySQL/MariaDB, SQLite, Turso, DuckDB and SQL Server; other drivers say they do not provide plans, and a buffer with more than one statement asks you to select one. See `docs/QUERY_PLANS.md` (#1409).
* **Analyzed query plans** — The Plan tab has an **Estimate | Analyze** switch. **Analyze** runs the statement for real after a confirmation, only for plain reads, inside a read-only transaction that is rolled back; side effects outside the transaction, such as a function that writes through another connection or takes a session lock, still happen. The plan then shows the actual rows, time and loops beside the estimates, marks the slowest node, and flags the node whose estimate is off by 10x or more. Available for PostgreSQL, MySQL 8.0.18+/MariaDB and DuckDB; other drivers keep the estimate. See `docs/QUERY_PLANS.md` (#1409).
* **Commands without a default key are listed in Settings → Keybindings** — Settings lists the commands that declare a home context and ship without a shortcut there. Copy as Markdown is the first: it now has a row in its home context (Results), showing **No shortcut**. A command with no home context, such as Go to query error, is not listed. Assign keys to it like any other row: the shortcut works at once, counts as overridden in the footer, takes part in conflict detection, and the row's reset arrow returns it to no binding. The override is stored in `cfg_keybinding_overrides` with an empty default key, and builds that predate this change skip such a row. See `docs/SETTINGS.md` § Keybindings (#1417).
* **Code snippets** — Settings → Snippets stores reusable query templates in the local database, each with a name, a prefix, a query language and a body. Six SQL snippets ship built in (`sel`, `ins`, `upd`, `del`, `cte`, `cnt`); they can be edited or deleted like your own, and a deleted one does not come back. Typing a prefix in a SQL editor lists the snippet in the completion menu with the word `snippet`, and **Insert snippet** (`Ctrl+Alt+J`, `Cmd+J` on macOS, or the command palette) opens a filterable picker with a preview. A body takes `$1`, `${1:default}` and `$0` placeholders: after inserting, the first field is selected, `Tab` and `Shift+Tab` move between fields, repeating a number mirrors the field as you type, and `Esc`, an edit outside the fields or reaching `$0` ends the session. While the completion menu is open `Tab` keeps cycling it. Placeholders are drawn as neutral chips in the picker and the Settings body. Snippets only appear in editors of their language. See `docs/EDITOR.md` § Snippets (#910).
* **Copy as Markdown from the results menu and the palette** — The table cell context menu (right click or `m`) lists **Copy as Markdown** right after **Copy**, and the command palette lists **Copy as Markdown** with no default key binding (command `ResultsCopyAsMarkdown`). Both copy the selected cell range as a Markdown table, or every loaded row when one cell is selected, with the same toast and audit row as the export menu's copy. Right-clicking a cell inside the current selection keeps it, so Copy, Copy as Markdown and Copy as Query act on the whole range. See `docs/RESULTS.md` § Exporting (#1408).
* **Markdown in the results export menu** — For table results the export menu (`Ctrl+E`) offers Markdown next to CSV and JSON: save the loaded rows as a `.md` file or copy them to the clipboard as a GitHub Flavored Markdown table, escaped the same way as the export wizard's Markdown (`|` as `\|`, line breaks as `<br>`). See `docs/RESULTS.md` § Exporting (#1408).
* **Copy a table name** — The sidebar context menu of a table (right click or `m`) lists Copy table name after View relationships, a view lists Copy view name, and a collection lists Copy collection name after Refresh. Each copies the bare name, without the schema or database, the way Copy column name does (#1394).
* **Completion shows what each suggestion is** — In SQL editors every suggestion carries a translated word on the right of its row: table, view, schema, column, alias, keyword, or cte for a name from the query's own `WITH` clause, which is told apart from a table or view with the same name. Labels are drawn in the color the same token has in the editor (type, namespace, field, keyword, function and so on), and the MongoDB, Redis and Lua editors color their method, function, class and operator suggestions the same way, without the word; values and any other kind keep the plain style. The menu counts the word when it sizes itself, and its width cap follows the interface font size, in editors and the Redis console that were already open too. The match highlight is unchanged. See `docs/EDITOR.md` § Completion (#1013).
* **Mark the token a failed query names** — When PostgreSQL, Redshift or SQLite reports where it rejected a statement, the editor underlines that token as an error and the error notification offers **Go to error** next to **Copy error**. The same action is **Go to query error** in the pane actions menu and the command palette, enabled only while a mark exists and with no default key binding; nothing moves until you invoke it. The mark follows the statement that ran (under the cursor, the whole buffer or the selection, and the failing statement of a script) and goes away at the first edit or the next run; no mark is placed when the sent text differs from the buffer, as with time macros. The position is not part of the notification text. See `docs/EDITOR.md` § Query errors (#1030).
* **Accent color per theme** — Settings → Appearance has an Accent color row under Theme, with one `#RRGGBB` field for Dark and one for Light. It sets the primary buttons, checked boxes, the progress bar, the text cursor, the selection, the focus ring and selected rows, and their hover, pressed and text shades, in every open window when you save. DBFlux lightens (Dark) or darkens (Light) the color until the fills reach 3:1 against the pane and the text tint 4.5:1, and the text on a primary button turns near-black when white would fall under 4.5:1. Reset, or `R` on a field, returns it to the palette's own accent, which is used exactly as before; an invalid color is not saved. Syntax colors, including editor keywords and the schema tree, do not follow the accent.
* **The editor and results split is remembered** — The split you drag the divider to between the query editor and its results is kept, one for results below the editor and one for results beside it. New query tabs, showing the results pane again and the next start open with it. A split that leaves one side under a fifteenth of the other opens at half instead, so the pane never reopens collapsed. See `docs/RESULTS.md` § Results beside the editor (#1037).
* **Format query** — `Ctrl+Shift+F` in the editor (`Cmd+Option+L` on macOS, where `Cmd+Shift+F` stays Replace) reformats the selection, or the statement under the cursor with the same boundaries as Run query. The toolbar Format button and its pane actions entry now work, and the command palette lists **Format query**. It is offered on SQL connections whose language service can format: PostgreSQL, MySQL/MariaDB, SQLite, SQL Server and the other built-in SQL drivers. Formatting keeps a variable or parameter glued to an operator whole (`id=@id` no longer becomes `id =@ id`), keeps MySQL and T-SQL `@@` variables intact, and leaves comments and PostgreSQL operators such as `<@` untouched; this also fixes the **Format statement** code action. A statement with a backslash inside a quoted string is left unformatted, and sqlformat can still split a PostgreSQL `E'...'` literal. See `docs/EDITOR.md` § Formatting (#839).
* **Bolt draws cascading menus** — The design system gains a reusable submenu: a menu is a tree of `MenuNode`s, a row with children opens a flyout beside its parent, and the cascade nests to any depth. A flyout opens with its first row level with the parent row, flips to the left when the right edge would overflow, slides up instead of growing past the bottom edge and scrolls inside itself when it is taller than the surface. It opens on hover after 150 ms and stays open while the pointer crosses the triangle toward it, another parent row switches it, and Up/Down, Right/Enter, Left/Escape walk it level by level. A checkable or radio row keeps the menu open and re-renders its mark from the caller's state, and activation reports the row's own id back to the caller, so no closure is stored in the model. See `docs/DESIGN_SYSTEM.md` § Cascading menus.
* **JSON Lines export, and JSON export as one array** — The export wizard and **Export all rows to file** now offer JSON Lines, which writes one object per line to a `.jsonl` file. JSON now writes a single valid JSON array, with one object per line, instead of one object per line under a `.json` name. Import reads either shape from a `.json` file, so export folders written by earlier versions still import (#805).
* **HTML, Markdown and XML export** — The export wizard and **Export all rows to file** can write a table as an HTML document, a Markdown table or XML, streamed page by page like CSV. XML writes a `<row>` per row and a `<field name="...">` per column and marks a NULL with `null="true"`. These formats are for reading and sharing; HTML and Markdown files cannot be imported, and a folder whose manifest says `xml` imports like any other (#805).
* **Export options for delimiter, encoding, NULL text and dates** — The export wizard's Format step now offers the options each format uses and hides the rest. CSV takes a delimiter (comma, semicolon, tab or pipe) and an encoding (UTF-8, UTF-8 with BOM, UTF-16LE or Windows-1252; a character Windows-1252 cannot represent stops the export with an error naming it instead of being replaced). CSV, HTML and Markdown take the text written for NULL; a value whose text equals a non-empty NULL text would import as NULL, so the export stops with an error naming the value and the column. Every format takes a date format: RFC 3339, `YYYY-MM-DD HH:MM:SS` or epoch seconds, written as a number in JSON and JSON Lines. The defaults write exactly what earlier versions wrote, **Export all rows to file** keeps them, and the folder's `manifest.json` records the options so importing the folder reads the files back the same way (#805).
* **SQL export as batched INSERT statements** — The export wizard offers a SQL format when the source connection's driver can generate bulk `INSERT` statements. It writes one `.sql` file per table of `INSERT` statements in that connection's dialect, one batch of rows per statement, each ending with `;`. The script replays into an empty copy of the table: running it twice fails on unique keys or duplicates the rows. A PostgreSQL `GENERATED ALWAYS AS IDENTITY` column is written with `OVERRIDING SYSTEM VALUE`, and a SQL Server table with an `IDENTITY` column is wrapped in `SET IDENTITY_INSERT ... ON;` and `OFF;`, so the original ids are kept. After a PostgreSQL table's last statement the script moves the sequence of every identity or serial column past the exported values (the largest for an ascending sequence, the smallest for a descending one), so a default insert after the replay does not reuse an id. Columns the database computes (PostgreSQL and MySQL/MariaDB generated columns, SQL Server computed, `rowversion` and temporal period `GENERATED ALWAYS AS ROW START/END` columns) are left out of the statements so the database computes them again on replay. A **Rows per INSERT** option sets the batch size (500 by default, at least 1) and a driver that limits rows per statement, such as SQL Server, caps it; the dialect writes NULL and dates, so the NULL text, delimiter, encoding and date options are hidden for SQL. A table with no rows writes an empty file, and SQL files cannot be imported yet (#805).
* **Import a single CSV, JSON or JSON Lines file** — The import wizard has a **Choose File…** action next to the folder picker. It reads the columns from the CSV header row or the keys of the first JSON records, targets a table named after the file (or one you name), and reuses the column mapping and table modes of a folder import. Values going into an existing table are read as that table's column types; nested JSON is stored as JSON text. A new table gets a text column for every field on any SQL engine (`TEXT`, `NVARCHAR(MAX)` on SQL Server, `LONGTEXT` on MySQL, `VARCHAR(65535)` on Redshift, `String` on ClickHouse). CSV offers the delimiter, encoding and NULL text; the whole file is checked before anything is written, so a malformed row stops the import with the target unchanged (#805).
* **Run a SQL script from the import wizard** — On a SQL connection, **Choose File…** also offers `.sql` files (other connections never see them). A script is read as UTF-8, split with the editor's splitter and shown on Configure with its statement count, size, counts per classification and first statements. **On error** stops at the first error or continues and lists the failures, and **Run in one transaction** (offered only when the connection supports transactions, and off with **Continue after errors**) rolls everything back when a statement fails. Every script goes through Confirm, with a danger block counting destructive statements by kind; Running shows "statement N of M" with **Cancel Run**, and Done says what was rolled back or kept, lists the statements that failed and warns when a commit or rollback could not finish. Scripts over 100 MB are refused, a read-only connection refuses a script that changes data, and each run is recorded in Audit. A script that uses `DELIMITER` or `GO` lines, a routine body whose statements end with `;`, a `COPY … FROM stdin` block or a psql meta-command is refused before anything runs, with the line and what to do. A script that manages its own transactions runs as written with **Run in one transaction** off and the reason shown, statements that change a sequence count as writes, and a run that stopped without a transaction tells you to reconcile the partial changes and keep the session settings before running the rest. A script that switches off autocommit is refused, a transaction a script opens and never ends is rolled back and reported, and a run where schema statements committed on their own never claims that nothing was saved. On a driver that offers separate sessions the script runs on its own session, so other work on the profile cannot interleave with it and Cancel Run stops only the script; elsewhere it runs on the profile's connection and other work on it should wait until the run ends (#805).

* **Import XML files in the export shape** — **Choose File…** in the import wizard also accepts `.xml` files written in the shape the XML export produces: a `<rows>` root with a `<row>` per row and a `<field name="...">` per column, where `null="true"` is NULL and character references such as `&#10;` are decoded. Columns are the field names of the first 100 rows, and a field that first appears in a later row (like a JSON key after the first 100 records) stops the import with an error naming the field and the row, with nothing written, so no value is dropped silently; values are read as the target table's column types, and any other XML shape is rejected with a message that states the expected one. The Configure step says XML files have no import options. Importing a folder whose manifest says `xml` now works too, and every folder table file is read through before a Truncate or Recreate touches the target. Epoch-second dates, times and timestamps in a loose file are read into DATE, TIME and TIMESTAMP columns (#805).

* **Import spreadsheets** — **Choose File…** in the import wizard also accepts `.xlsx`, `.xlsm`, `.xls` and `.ods` files. One sheet is imported at a time: the Configure step adds a **Sheet** dropdown with the workbook's visible worksheets (the first one is chosen, hidden sheets are not listed, and choosing another reads the file again at once), row 1 is the header, an empty cell is NULL and a formula is read as the result saved in the file. A sheet that is empty, has a blank or repeated header name, holds an error cell such as `#DIV/0!` (row 1 included, so an error value is never used as a column name) or has more than 10,000,000 cells stays on Configure with a danger block that names the problem and what to do next (another sheet to choose, or, when the workbook has no other visible sheet, fixing the sheet and choosing the file again), and the footer says why Continue is off (#805).

* **SQL expressions and type values in grid cells** — A data-grid cell can hold a SQL expression instead of a literal: press `Ctrl+Shift+I` in the cell editor (or on a cell) to switch to expression mode, shown with an `ƒx` marker, so `gen_random_uuid()` or `now()` is written into the `INSERT` or `UPDATE` as is. Typed text stays a literal unless the cell is in expression mode. The cell menu has a **Set value** submenu with the column default, the values the driver's SQL dialect offers for the column type (for example `now()`, `CURRENT_TIMESTAMP` and `CURRENT_DATE` for a PostgreSQL `timestamptz`), NULL and **Expression…**. Saving a change that carries an expression asks for confirmation first. External RPC drivers need protocol v1.10 for expressions; on older drivers such a write is refused and every other write keeps working (#1358).

* **Optional usage statistics** — DBFlux can send pseudonymous usage statistics to help guide development, at one of three levels chosen in the Welcome dialog or in Settings › Updates & privacy. Off sends nothing. Minimal sends one ping per published build and one weekly activity event with the app version, channel, OS, architecture and a random installation id. Basic, the preselected level, replaces the weekly event with a report that adds the system language, the coarse country the collector's edge resolves (the IP address is never stored) and counts of six kinds of operation (queries, visual query builder, dashboards, scripts, MCP tools and schema inspection). Nothing is sent and nothing is counted until you confirm the Welcome disclosure; if you had turned the Welcome dialog off, it opens again at startup after updating, whenever usage statistics start, until you confirm the disclosure. Events never carry queries, results, paths, hostnames or connection details, every delivery is recorded in the local Audit log, and a failed delivery never interrupts your work. `DBFLUX_TELEMETRY=off` disables delivery without opening the app, and a build without the `telemetry` feature contains no telemetry code. See `PRIVACY.md` § Telemetry.
* **Import connections from TablePlus** — The connection manager's import from another client lists TablePlus next to DBeaver and Beekeeper Studio. Pick TablePlus's `Connections.plist` to import its PostgreSQL, MySQL, MariaDB, SQL Server, Redis and SQLite connections with host, port, user, database, SSL mode and SSH tunnel settings; a TLS mode the importer does not recognize skips the connection rather than weakening it. Passwords are not in that file, so each connection imports with a note to re-enter its password, and an SSH tunnel uses the SSH agent and default keys because TablePlus stores only the key's file name. Socket connections, entries without a host and other drivers are listed as skipped with the reason. A binary plist is refused with a hint to convert it with `plutil -convert xml1` (#1393).

* **Alerts when an MCP agent asks for approval** — When an agent call is parked for a person, DBFlux shows a desktop notification while it is in the background, or a toast while it is focused, naming the client, tool, classification and connection. Clicking it, or its **Review** button, opens MCP approvals on that request. Several requests arriving together share one alert. Settings → General → **Notify when an MCP agent requests approval** turns this off; it is on by default. Desktop notifications use the system notification center on Linux, macOS and Windows; on macOS they need DBFlux to run from its app bundle, so a `cargo run` build shows only the toast.
* **MCP agents can wait for a decision** — A call that needs approval now returns a normal result with the pending id and next steps instead of an error, and the new `wait_for_approval` tool waits up to 120 seconds (60 by default) and reports `approved`, `rejected` with the reason, `expired` or `still_pending`. `get_pending_execution` now reports approved, rejected and expired requests instead of not finding them. Agents that can run a background command can use `dbflux mcp approvals watch`, which prints one JSON line per approval event, or waits for one request with `--pending-id` and exits with its outcome; the queued result carries the ready-to-run `watch_command`. Custom policies need `wait_for_approval` added to use it. See `docs/MCP_AI_INTEGRATION.md`.
* **SQLite rebuilds keep CHECK constraints and DEFAULT expressions** — Changing a column's type, nullability or default on a SQLite table, from the schema diff or the schema designer, no longer refuses a table that has column or table `CHECK` constraints or a `DEFAULT (expr)`: the rebuild copies those clauses exactly as written, and its proof confirms they survive. A change is refused before anything runs when a `CHECK` that stays on the table uses the column being dropped or changed, naming that constraint. See `docs/SCHEMA_BROWSER.md` (#1506).
* **SQLite rebuilds keep generated columns** — The same rebuild now accepts tables with generated columns (`GENERATED ALWAYS AS (expr)` or `AS (expr)`, `STORED` or `VIRTUAL`): it copies the clause exactly as written and leaves those columns out of the row copy, because SQLite recomputes them. Retained `STORED` values are compared with the source rows, so a rebuild that would change one fails and rolls back. A generated column can be dropped but not altered ("SQLite rebuild cannot alter generated column main.{table}.{column}"), and a change is refused before anything runs when a generated column that stays on the table uses the column being dropped or changed ("SQLite rebuild found known dependency: generated column main.{table}.{owner} uses selected column {column}"). See `docs/SCHEMA_BROWSER.md` (#1506).

### Changed

* **Turso: no redirects, and a port can no longer read as a bad token** — The Turso driver no longer follows an HTTP redirect (a 3xx is a connection error), as the other HTTP drivers do, so the token cannot be replayed to another host. A connection error that happens to contain `401` or `403` (a port such as `4013` in the URL) was reported as an authentication failure; an authentication failure is now only an HTTP 401 or 403 answer, or a server message that says the token is unauthorized, forbidden or invalid.
* **The editor header no longer stacks informational bars** — The "Runs on <machine>" banner and the "Production connection" banner above the editor are gone, so a remote production tab gets back 70 px of editor. The machine is a muted segment inside the connection chip (`shop-prod PROD | vps-agents`) and in the status bar's connection chip, in place of the accent-filled machine chip of both; it turns red with "unreachable" when the machine cannot be reached and amber with "locked" when it waits for the keyring, as in the sidebar, and redraws when the link changes. A production connection's chip gets a 1 px danger ring beside its PROD badge, also for a connection on this computer. The old banner texts are tooltips on the machine segment and on the PROD badge, shown on hover and when the chip has keyboard focus, and the chip stays one tab stop whose accessible name includes the environment and the machine ("shop-prod, Production, on vps-agents"). The typed confirmation for dangerous statements is unchanged. `bolt`'s `Dropdown` gains a label segment, badge tooltips, `set_aria_label` and a tooltip for keyboard focus. See `docs/HEADLESS_SERVER.md` § Querying through a link.
* **Recorded host keys scale to thousands of hosts** — Settings → SSH tunnels → Recorded host keys shows the number of keys in its header (`· 1,284`), has a search field that keeps the keys whose `host:port` or fingerprint contains what you type (`· 3 of 1,284` while it filters; **Esc** or **Clear filter** empties it), and lists the keys in their own scroll area that grows with the window and draws only the rows in view. **↑ ↓** move, **PgUp PgDn** jump a page and **Enter** removes the key under the cursor. **Open Settings** on the Connection Manager's changed-key warning arrives with the list filtered to that host and port, and removing its key clears the filter. The group no longer builds a row per key on every frame. See `docs/CONNECTIONS.md` § Recorded host keys.
* **Faster SQLite table expansion** — Expanding a SQLite table finds the tables whose foreign keys point at it with one query instead of one per table in the database.
* **Faster scrolling in wide results** — The data grid builds its cells and header cells only for the columns in view, so scrolling a result with many columns no longer lays out every column on each frame.
* **Breaking: the daemon unlocks its store from the unit's credential only when told to** — `dbflux-server daemon` used to unlock the secret store from `$CREDENTIALS_DIRECTORY/dbflux-store.passphrase` whenever the file existed. It now needs `auto_unlock = "physical-tpm"` in its configuration, for a credential sealed to a physical TPM and loaded with `LoadCredentialEncrypted=`; a credential without the declaration refuses startup, naming it. A unit that ships the credential must add the declaration, or drop the credential and unlock the store over the operator channel. See `docs/HEADLESS_SERVER.md` § Daemon mode.
* **Faster PostgreSQL schema loading** — Connecting to or refreshing a PostgreSQL database lists the tables and views of every schema in two queries instead of two per schema, so a database with many schemas loads its tree in a fraction of the round trips.
* **MySQL SSL modes are read once, in upper case** — A profile's SSL mode is trimmed and upper-cased where the profile is read, so a hand-edited `preferred`, `verify_ca` or `Verify_Identity` is read as the canonical mode. This changes hand-edited lowercase modes on the desktop: before, only the exact upper-case spelling was recognized and any other spelling connected with TLS, accepted invalid certificates and never fell back to plaintext. Now a lowercase `preferred` falls back to plaintext when the server offers no TLS, where it used to fail instead of connecting without TLS; a lowercase `disabled` connects without TLS, where it used to use TLS; a lowercase `verify_ca` or `verify_identity` verifies the certificate chain (and the hostname for `verify_identity`), where it used to accept invalid certificates; a lowercase `required` is unchanged. The Connection Manager writes the upper-case spellings, so only hand-edited profiles are affected. See `crates/dbflux_driver_mysql/README.md`.
* **Strict egress settings are checked, not guessed** — The strict egress and bastion-loopback settings (`egress_tls`, `egress_tunnel_loopback`) must be `true` or `false` in any case. Any other value refuses the connection with an error naming the key and the value, on PostgreSQL and MySQL/MariaDB, where it used to leave the profile silently non-strict. A strict MySQL/MariaDB profile that connects through an SSH tunnel is refused before the tunnel is opened unless the bastion-loopback exception applies, because the client would verify the tunnel's loopback listener instead of the database host. A strict PostgreSQL profile accepts only `postgres://` and `postgresql://` URIs in the URI field, and refuses a connection string whose TLS mode the PostgreSQL client reads differently from the strict gate. A new `ssh_host_key_pin` setting carries a `SHA256:` fingerprint that the bastion must present.
* **Faster sidebar with many tables** — Rebuilding the connections tree no longer slows down quadratically with the number of tables, and the sidebar search filters once typing pauses for 120 ms instead of rebuilding the tree on every keystroke; clearing the search still applies at once.
* **Smoother interface** — Views whose content did not change are drawn again from GPUI's view cache instead of being rebuilt: the sidebar, the closed modals and the key hints, and each row of the sidebar tree on its own, so a key press or a hover in a large schema tree redraws only the rows it changes. Resize handles, toasts, the rail and segmented controls redraw only themselves instead of the whole window. Opening the command palette no longer rebuilds the keymap for every row, which made its opening animation stutter. Debug builds optimize their dependencies, so they no longer draw each frame several times slower than release.
* **Schema diff applies the selection as one ordered changeset** — Apply in the schema diff now runs the selected changes of every table in one ordered unit (one transaction on drivers with transactional DDL) instead of table by table: new tables are created before the foreign keys that reference them, a table is dropped after the tables that reference it, and foreign keys broken by other work are dropped and re-added. Foreign key, unique, check and primary key changes now carry their detail and are applied through the driver (PostgreSQL, MySQL/MariaDB, SQL Server); a foreign key's `ON DELETE`/`ON UPDATE` and unique and check constraints are now compared, and a side whose constraints were not loaded is not compared. The confirmation shows only the statements that run, with a note for each table SQLite rebuilds (#1497).
* **Open query tabs do less work on app updates** — Each open code tab used to copy its whole buffer and split it into statements again on every app-state change, such as a connection or schema refresh. It now splits again only when the language, the split options or the gutter changed; edits still split as you type.
* **Failed MCP tool calls leave the tasks panel on their own** — A tool call that ends in an error is removed from the background tasks panel about a minute after it ends, like a finished one, instead of staying until dismissed. Other failed tasks still stay until you dismiss them, and the call stays in the audit log. See `docs/MCP_AI_INTEGRATION.md` § Cancelling a tool call.
* **MongoDB reads a hex string as an ObjectId only under `_id`** — A string of 24 hexadecimal digits used to become an `ObjectId` wherever it appeared in a filter or document sent as JSON, so `{ $unset: "<hex>" }` sent an invalid stage and an inserted hex string was stored as an `ObjectId`. It is now an `ObjectId` only as an `_id` value, including paths such as `author._id` and operators such as `$in` under them, and stays a string anywhere else: in shell statements, scripts, the query slots and MCP document tools. To match an `ObjectId` in another field, write `{ "$oid": "…" }`, or `ObjectId("…")`, which shell statements and scripts now accept, for example `{ owner: ObjectId("…") }`. Adding or duplicating a row in a collection's Table view still stores its `ObjectId` fields as `ObjectId`s. In the visual builder, a text condition still rejects 24-digit hex text and an ObjectId condition sends it as an `ObjectId` (#1469).
* **Smoother typing with SQL completion on large schemas** — Completion builds its list of tables, views and columns once and reuses it until the schema changes, instead of rebuilding it on every keystroke, and keeps the same completion provider while the connection, database and schema stay the same.
* **One record of what is running per connection and database** — The sidebar spinners and the duplicate guards for connect, database switch, schema refresh and DROP now read the background task itself, instead of a separate pending-operation set. A connect, database switch or database refresh that was cancelled but has not stopped still counts as running, so its spinner stays and a retry is refused until it stops. A second DROP on the same connection and database is refused while one is in flight. See `ARCHITECTURE.md` § Background Tasks (#1430).
* **Markdown tables right-align numeric columns** — The Markdown export (export wizard, Export all rows, and the results export menu's Save and Copy) writes `---:` in the separator for integer and float columns, so numbers line up when the table renders; every other column keeps `---`. See `docs/RESULTS.md` § Exporting (#1408).
* **Faster cold start on Linux** — The window no longer waits for the system fonts or for every installed Vulkan driver. System fonts load in the background and the interface switches to them as soon as they arrive (a font named in settings is applied then, and text drawn before they arrive uses a bundled font instead of failing). The app restarts itself once at launch with only the boot GPU's Vulkan driver selected (`VK_LOADER_DRIVERS_SELECT`), retries with every driver if that one cannot open the window, and does nothing when a `VK_*` driver variable is already set or `GPUI_VULKAN_DRIVER_SELECT=0`. On a hybrid Intel/NVIDIA laptop the first frame of a cold start went from about one second to about 200 ms.

* **Settings → Appearance** — Theme, density, language and the interface, editor and data grid font and size settings moved from Settings → General to a new Appearance page listed right after General. Show scrollbars moved with them and is the last row of the page. The settings, their saved values and their keyboard navigation are unchanged, and the duplicate "Appearance" heading is gone.
* **The query editor shows the run time once** — The editor's context bar no longer ends with "last run 0.32 s"; it keeps the statement count, and the run time stays in the status bar next to the query it belongs to (#1028).
* **Editor runs no longer wait on a schema check, and grid writes check the primary key instead** — A query now starts as soon as you run it, without the "Checking…" state and the "Schema changed" dialog that offered to refresh or continue. In its place, saving a row, deleting rows, **Save All** or a chunked builder mutation in the data grid first reads the table's primary key and compares it with the one the grid uses. If it changed or the table is gone, nothing is sent and a **Reload table** / **Cancel** dialog opens: Reload table takes the new key and reloads the rows, discarding the pending edits (their row identities were taken under the old key), and Cancel leaves them pending and unsaved. A failed check also sends nothing and reports the error. **Refresh Schema** and a DDL statement run from DBFlux now drop the connection's cached table details, so the next use reads them again (#1007).

* **The export and import wizards follow the approved design, and every blocked state says why** — The import wizard now uses the top stepper and the shared footer (Cancel, Continue, and Back on the confirmation) of the export wizard instead of a left rail, and the export dialog is 760 px wide so the seven-format picker fits. A file that cannot be read shows a danger block with an icon and what to do next, a target-table lookup failure now says so instead of claiming the file could not be read, and an invalid batch size, chunk size or folder gets a danger frame, an alert icon and a hint. The footer names why Continue is off, SQL not being offered, JSON having no options and Truncate not being listed are explained, and a finished run lists one row per table, marks the tables a failure stopped and says what to do next. In the import wizard, `Escape` in the target table or NULL text field returns the keys to the dialog and a second `Escape` closes it. The target table field shows its `Enter` key hint, the export confirmation has Cancel, and a destructive import confirmation lists each affected table with its mode in a danger block. (#805)
* **Headless server: the setup script waits for a store before enabling the sockets** — `scripts/setup-headless-server.sh` no longer enables the agent and operator sockets when no store exists (`--skip-store-init`, or no terminal): socket activation would start a daemon with nothing to unlock at the first connection. It prints the `store init` and `systemctl enable --now` commands to run, and running the script again once the store exists enables the sockets. `docs/HEADLESS_SERVER.md` now says what the installed digest protects: a binary replaced after the install, not where it came from (the release signature covers that).
* **Headless server: the unit locks memory** — `dbflux-server.service` sets `LimitMEMLOCK=16M` so the daemon can lock the pages that hold the store's key. `docs/HEADLESS_SERVER.md` now documents the Debian build packages and `mold`, the memory a release link needs (`CARGO_BUILD_JOBS=1` or swap on a 3 GiB machine), that a `hello` requires `client_name`, the audit row of a refused protocol violation, the `audit_unavailable` key and the swap guidance (encrypted swap, or none).

### Fixed

* **A restarted headless server is taken up, and shown** — `scripts/setup-headless-server.sh` now restarts a running `dbflux-server.service` when a run changes the server binary, a systemd unit or an agent registration (the sockets too when a socket unit changed), and says that the store is locked again; a failed restart fails the run, and an unchanged rerun restarts nothing. Before, the old daemon kept running and the script only asked for a restart after a registration change. `store init` now announces the telemetry level `daemon.toml` names instead of always "basic". On the desktop, when a linked machine's link comes back, the connections whose session the machine no longer holds are shown disconnected, instead of staying marked connected until a query failed with `session_not_found`.
* **Headless server: HTTP and AWS drivers through a proxy** — ClickHouse, Trino, Presto, InfluxDB, Turso, DynamoDB, CloudWatch Logs, S3 and Secrets Manager connections that go through a proxy were accepted by a copy and then refused at connect. The daemon now routes and audits each host the driver asks for.
* **Saved queries and recent files keep their real dates** — After every restart they showed the start time as the moment they were created, last used or opened.
* **The copy dialog names a file in the right case inside a sentence.** A refusal read "cannot use the file for the Proxy CA certificate" (and in Spanish "el archivo de Clave privada SSH"); refusals and path labels now use the name as a sentence needs it, while the rows keep their titles.
* **DBFlux processes no longer overwrite each other's recorded SSH host keys** — Two processes that share a data directory, such as two `dbflux` commands, could each record or remove a host key at the same moment and lose one of the changes. They now take turns through a lock file, `ssh_known_hosts.lock`, beside the store. A connection to a host whose key is already recorded does not wait for it.
* **Retrying an interrupted unlink removes the leftover key file** — When DBFlux stopped in the middle of unlinking a machine, the machine's pinned host key stayed on disk under a temporary name, even after unlinking it again. The second unlink now removes it.
* **The password field no longer says "via Auth Profile" for a typed password** — The PostgreSQL and Redshift connection forms showed "via Auth Profile · resolved at runtime, never persisted on disk" under the password whatever its source was. The text is gone.
* **Large numbers follow the app language in more places** — Most counts used a comma between thousands in every language, and two screens used a dot in Spanish and Portuguese, where a dot also marks decimals. These counts now use a narrow space in Spanish and Portuguese (`1 204 331`), and Spanish leaves four-digit numbers together (`1204`). English, Korean and Chinese keep the comma.
* **A connection refused for an unknown or changed SSH host key offers Review host key.** The error block and the item menu open the connection at its SSH test, where you can trust a new host or, for a changed key, open Settings to remove the old one. Before, the error only named the refusal, and Retry failed the same way.
* **Redis: `ssl_mode = on`, the legacy TLS flag and `#insecure` URIs connected to nothing** — The redis crate builds TLS that trusts any certificate only with its `tls-rustls-insecure` feature, which the driver did not enable, so these desktop modes failed with "Cannot create insecure client without tls-rustls-insecure feature". The feature is now enabled and the three paths connect to a server with an untrusted certificate; `verify` still refuses it. Strict egress and the daemon's provided-stream path still refuse these modes before anything is dialled. The headless copy check also names the real reason when a Cluster or Sentinel Redis profile with a tunnel carries a pinned bastion key (the daemon serves standalone Redis only), instead of blaming a URI, and `DbConfig::single_dial_host()` now returns the host of a standalone host-mode Redis profile (and `None` for Cluster, Sentinel, extra seed nodes and URIs), so copying a Redis profile that dials the desktop's own loopback to a linked machine is now refused like every other driver's.
* **Copying a connection to a linked machine carries its key and certificate files** — A copy no longer leaves the SSH tunnel's private key path and the TLS root CA, client certificate and client key paths of a PostgreSQL or MySQL/MariaDB connection as paths of this computer on the machine. The copy reads each file (up to 64 KiB, PEM text; an unreadable, too large or non-PEM file blocks the copy and names the field and the reason), lists it in **What travels**, and the machine keeps its content in its encrypted store; the profile keeps a store reference and no path. At connect the daemon passes an SSH key to the SSH library from memory and writes the TLS files, for exactly the life of the connection, into `/run/dbflux-carried` (`carried_directory` in `daemon.toml`), a tmpfs directory owned by `dbflux` with mode 0700 that `systemd-tmpfiles` creates from `dbflux-server.tmpfiles.conf` (the setup script and the Nix package install it), so a private key never reaches the disk; each connection gets its own 0700 directory with 0600 files, removed when the connection closes and at daemon start. The daemon never creates that directory or falls back to `/tmp`: when it is missing, not owned by the daemon's user or accessible to group or others, a connection that needs carried files is refused with the reason. A path to a file on the machine itself is accepted only when root or the daemon's user owns the file, others cannot write it and, for a private key, cannot read it. See `docs/HEADLESS_SERVER.md` § Copying the files a connection names by path.
* **The Linux installer names the libraries DBFlux needs to start** — `install.sh` reported success on a desktop that lacked the shared libraries the release binary loads (`libxkbcommon-x11`, and on a minimal system also `libxcb`, `libxkbcommon` and `libdbus-1`), and `dbflux` then failed to start. After installing it now checks the binary with `ldd` and, when a library is missing, says so instead of reporting success and prints the `apt`, `dnf` and `pacman` command that adds it. See `docs/INSTALL.md` § Tarball (#1571).
* **Linked machines: reads cannot write and replies always parse** — Tunnelled reads on a linked machine run raw SQL (a browse or count filter, an explained query) under database-enforced read-only execution, so a filter that calls a writing function can no longer write on a profile whose writes are gated; a driver that cannot enforce it is refused with `read_only_unenforceable` on such profiles. `explain` on PostgreSQL, MySQL/MariaDB, SQLite and Turso accepts exactly one statement. The operator protocol reads an unknown capability in a `hello` as `unknown`, a tunnelled request the gate refuses no longer discards the session's paged-result cursors, driver capabilities and non-finite floats (NaN, ±infinity) round-trip through operator replies, and a typed confirmation dialog closes when its challenge expires.
* **SQLite column changes explain CHECK problems before or when they happen** — A plain column drop that a `CHECK` staying on the table uses is now refused before anything runs: the message names the column that owns a column-level `CHECK` ("SQLite native DROP found known dependency: CHECK constraint on main.{table}.{owner} uses selected column {column}", which does not say which of that column's CHECKs it is when it has several) or quotes a table-level `CHECK` clause, instead of failing with SQLite's "no such column" and rolling back; a table outside the rebuild grammar (STRICT, AUTOINCREMENT, WITHOUT ROWID, a table-qualified CHECK) still fails the old way, and so does a drop of a column that a retained generated column uses, since only `CHECK` constraints are checked before the drop. Function names, CAST types, collation names, blob and hex literals and expression keywords, quoted or not, no longer count as uses of a column. Setting a column's default to an expression in a rebuild says a DEFAULT change must be a single literal value instead of "expected punctuation )". A rebuild whose existing rows already violate a `CHECK` reports "SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}" with SQLite's code and a hint, instead of a generic copy error. See `docs/SCHEMA_BROWSER.md` (#1506).
* **A copy whose rollback fails says so** — When an operator copy's profile save failed and removing its secret-store entries failed too, the reply carried only the save error and the failure was only logged. It now says the copy failed and that its secret entries may remain under the profile id, so they can be removed from the secret store, and an audit row records the failed rollback. See `docs/HEADLESS_SERVER.md` § Limits and error codes.
* **A copy whose store could not sync is kept and flagged, not undone** — When the secret store replaces its file but cannot sync its directory, an operator copy is no longer treated as a failed write and rolled back: the copy stands, its audit row is a warning with `"durable": false`, and the `profile_copied` reply carries a `warning` saying it may not survive a crash. See `docs/HEADLESS_SERVER.md` § Limits and error codes.
* **A copied profile can carry its pinned bastion key** — `dbflux-server` accepts a profile whose SSH tunnel carries `ssh_host_key_pin`, or a pin sent beside the profile in the copy, validates it with the drivers' own parser and keeps it through strict egress, so a copied tunnel profile can connect to a bastion presenting exactly that key. A malformed or contradicting pin, or a pin for a driver that does not enforce it, refuses the copy. A tunnel copied without a pin is accepted and connects only to a bastion the daemon already knows. See `docs/HEADLESS_SERVER.md` § Copying a profile with an SSH tunnel.
* **Clicking a data-grid context menu item works again** — Clicking an item in the results grid's right-click menu, such as Copy, did nothing and left the menu open. Items now run when clicked, and the menu closes, as they did before the move to gpui 0.3.0. Keyboard use of the menu was not affected.
* **Right-to-left text on Windows** — Arabic, Hebrew and Persian text in the results grid, the editor and other text drew its letters left to right on Windows, so a word read backwards. It now reads right to left. The fix comes with the move of the UI toolkit to the official GPUI 0.3.0 and gpui-component 1.0.0; building DBFlux now needs Rust 1.100 (#1536).
* **SSH host key prompts in the Connection Manager** — **Test SSH** and **Test connection** on an unknown host show the host-key banner with **Trust this host**, which records exactly the fingerprint shown, instead of a raw error; a changed key shows both fingerprints and **Open Settings**, which opens Settings → SSH tunnels at Recorded host keys, and never offers to trust it. The banner keeps all of its content inside its fill at any window width, disappears when the tested host or port is edited (in Settings, **Trust this host** no longer records the edited target), and is cleared when the key it names is removed (#1521).
* **DuckDB opens database files in the Linux release builds** — Connecting to any `.duckdb` file with the Linux tarball, AppImage, `.deb` or `.rpm` failed with `Cannot get database instance out of file opener, because file opener is nullptr`, and the file was never created; in-memory DuckDB connections were not affected, nor were builds made with a newer GCC and mold. Both Linux release targets are now built with GCC 13 instead of Ubuntu 22.04's GCC 11, x86_64 links with mold 2.41 instead of mold 1.0.3 (aarch64 keeps the default linker). The release links the C++ runtime statically so it still runs on Ubuntu 22.04, and runs the DuckDB driver tests with that toolchain before packaging (#1528). The aarch64 build also links `libgcc` after the static C++ runtime, whose atomic helpers live there; without it the arm64 DuckDB driver tests failed to link and the arm64 nightly was not published (#1556).
* **A statement that returns no rows no longer opens an empty result tab** — Running an `UPDATE`, `DELETE`, DDL or `COMMIT` in the SQL editor opened a **Result** tab that said `0 rows` while the panel beside it said `1 row affected` for the same statement. A statement that returns no result set no longer opens a tab and no longer replaces the result you are reading; the status bar reports what it did instead (`Statement executed · 1 row affected`, or `Statement executed` when the driver reports no count). A statement the server warned about keeps its tab so the warning stays visible, a `SELECT` that matched nothing still shows its result with `0 rows`, and a failing statement still reports its error.
* **`dbflux` no longer hangs on an unresponsive instance** — `dbflux <path>` and `dbflux` waited forever when a running DBFlux accepted the request but never answered. Each request to the running instance now gives up after 5 seconds, reports that DBFlux is running but not responding, and exits with code 1 without starting a second window. The first request to a window DBFlux has just started waits up to 60 seconds, so a slow start still opens the script, and only once (#1307).
* **Dashboards no longer show a panel twice** — After moving panels and removing one, the next change elsewhere in the app (for example connecting to a database) could show some divider or inspector panels twice in the open dashboard. Each stored panel now keeps a single slot.
* **SQLite tables show in the focused schema diagram** — **View relationships** on a SQLite table showed an empty diagram because the table was loaded without its implicit `main` schema; the focused diagram now shows the table and its neighbours (#1497).
* **Dashboards keep their panels after a rename** — Renaming a dashboard, or changing its shared time range or refresh policy, deleted its stored panels. The dashboard still looked complete until DBFlux was restarted, and then opened empty. The panels are now kept.
* **Driver settings save for a driver without overrides** — Changing a driver-specific setting in Settings → Drivers failed with a storage error when that driver had no behavior override set. The setting is now saved.
* **PostgreSQL queries use the schema selected in the editor** — The schema picked in the editor's context bar now resolves unqualified names, so `SELECT * FROM widgets` with `app` selected reads `app.widgets` instead of failing with `relation "widgets" does not exist` until the script ran `SET search_path`. Before each query that carries a schema it goes first on the session's `search_path`, ahead of the session's own path, like `USE` on MySQL. It stays on the shared session, so requests on the same connection that select no schema resolve against the last selected one (a selection made inside a rolled-back transaction is undone with it), and a `SET search_path` the script runs itself applies until the next query with a selected schema (#1505).
* **An MCP approval and a rejection of the same request can no longer both succeed** — When the app and the `dbflux mcp` server decided the same pending request at the same moment, the later decision could overwrite the earlier one and both were reported as successful. Only the first decision is stored now, and the other one is told the request is no longer pending. A rejection that loses this way no longer leaves a "rejected" entry in the audit log.
* **A backslash no longer joins two statements in PostgreSQL** — In the SQL editor and the SQL script import, `SELECT 'C:\'; SELECT 2;` was treated as one statement on PostgreSQL, SQLite and SQL Server because a backslash was always read as escaping the closing quote, so Run Statement, the gutter markers and result captions covered both. The editor now follows the connection's dialect: only MySQL and ClickHouse treat a backslash in a string as an escape, and PostgreSQL `E'...'` strings still do. Running a SQL script from the import wizard splits it the same way.
* **Disabled dropdowns and text fields read as disabled to screen readers** — They already looked disabled, but their accessibility nodes still reported them as enabled.
* **The shutdown spinner turns** — The spinner shown while DBFlux shuts down never moved: its timer stopped on the first tick at startup.
* **The Run button sits on the query, not on the comment above it** — In the SQL editor, a statement with a comment directly above it showed its Run button and its result caption ("Statement L7–16") on the comment line. Both now sit on the first line of SQL. The comment is still sent with the statement, so optimizer hints such as `/*+ ... */` keep working.
* **Large text values open quickly in the cell editor** — A cell with a very long line, such as HTML with an embedded base64 image, could make the cell editor dialog slow to open and to type in, or seem not to open at all. A value with a line longer than 4096 bytes now opens as plain text without wrapping. The dialog also stopped highlighting every text value as JSON: it highlights JSON and XML values and shows other text plain. See `docs/RESULTS.md` § Editing and CRUD (#1466).
* **Documents with a numeric `_id` can be edited and deleted from the grid** — Editing, saving or deleting a document whose `_id` is a number, a boolean or a finite float from the grid failed with "unsupported _id value", because only an ObjectId or text `_id` was accepted there. Copying it as a query already worked when the result marked `_id` as the primary key, as MongoDB results do, and now works without that metadata too. A NaN or infinite `_id` is still refused, since it cannot be written as a JSON filter. A result without an `_id` column no longer uses its first column as the document key; the edit or delete is refused with that message instead of targeting the wrong document.
* **Redshift trusts every certificate of a root CA bundle** — A root CA file with several certificates, such as AWS's `redshift-ca-bundle.crt`, now adds all of them to the trust store; only the first was read, so `verify-ca` and `verify-full` failed on a chain that needed a later one. The `require` and `prefer` modes no longer read the root CA file at all, so a stale path left in the form no longer breaks the connection.
* **CloudWatch and DynamoDB recognise an IPv6 loopback endpoint as local** — A custom endpoint such as `http://[::1]:4566`, in any spelling of the IPv6 loopback address, now gets the dummy local credentials that `localhost` and `127.0.0.1` get when no AWS credentials are configured, instead of failing for lack of credentials.
* **Disconnecting a PostgreSQL or Redshift connection no longer freezes the window** — When an editor tab or another view still held the connection after a disconnect, the client was closed on the interface thread as that view let go of it, for example when its tab closed. Closing a client waits for the server, so a slow or unreachable server, often one behind an SSH tunnel or VPN, froze DBFlux until the operating system offered to terminate it. The client now always closes on its own thread. A disconnect still waits for its client to close before post-disconnect hooks run, unless a view still holds it; that client closes in the background once the view lets go.
* **A late query cancel is far less likely to stop the next query on PostgreSQL or Redshift** — Cancelling a query records the statement running at that moment, and the cancel request is sent only while that statement still runs. A cancel that reaches the driver after the query finished, when another query has already started on the same connection, is dropped instead of interrupting the new one. A cancel requested while nothing runs sends nothing. On PostgreSQL a cancel of one query no longer aborts the row-limited batch that runs after it, and the cancelled query's `ROLLBACK` still runs, after it, when another query takes the connection first; a cancel that was never sent, or one followed by a statement that succeeded, no longer leaves a `ROLLBACK` owed. A cancel targets the whole request, so in a row-limited run of several statements it can stop a later statement of that run. Both servers apply a cancel request asynchronously, so one sent just as the statement ends can still reach the next. Other drivers keep cancelling whatever runs when the request arrives (#1439).
* **Schema diagram layouts and edges no longer overlap or point the wrong way** — Left-Right cuts a foreign-key cycle inside the cycle, so a table that a cycle points at is drawn after it and the edge points forward. Snowflake places the tables outside the ring from their real sizes, so a tall or wide table no longer covers its neighbours. Edges keep a visible first and last segment, so the arrowhead and crow's foot always have a direction, even with many edges in a narrow gap. Tables dragged close together keep both ends of an edge between them, and tables that touch are joined around the pair. The horizontal segments of an edge step around other tables, and parallel edges that go around a table or back to the same table each get their own lane (#1424).
* **Cancelling a DROP or a query no longer claims it stopped when it did not** — A DROP from the sidebar can be cancelled until it reaches the gate before dispatch; from there Cancel is no longer offered in the Tasks panel and a cancel request that still arrives is refused, even while the statement is still being handed to the server, and the task ends with the real outcome, so a DROP that committed is never shown as Cancelled. A cancel that wins after DBFlux released the database's connection says so, so you can connect again, and a released active database is set back on the driver. Cancelling a query in the editor or the data grid asks the driver to stop it and shows the task as cancelling until the worker reports the actual result, which is Completed if the query finished before the stop took effect; on a driver that cannot cancel a running command, the task keeps running and says so instead of showing Cancelled, and a cancel request the driver does not accept is reported instead of waiting silently. Other query runs (such as Plan Analyze and script runs) are not part of this change and still cancel immediately (#1430).
* **A replaced sidebar listing reads Cancelled only once it stopped** — Refreshing a root section (such as S3 buckets) while its listing is still loading, refreshing a table's details after a reconnect, or clearing a profile's root sections now shows the abandoned task as **Cancelling…** until its driver call returns, then Cancelled, instead of Cancelled while the call is still running. Its late result is discarded and never replaces the newer listing (#1442).
* **Cancelling a sign-in cancels the connection** — Pressing Cancel in the sign-in dialog, closing it, or letting it time out now cancels the connection waiting on it, and the verification URL no longer reopens the dialog. Cancelling a Connect task in the background tasks panel now stops the connection: before, the task showed Cancelled while the connection kept waiting for the sign-in, and it opened later when another connection signed in to the same SSO session. A cancelled AWS SSO sign-in stops `aws sso login`, and a cancel that arrives while the driver connects closes that connection instead of registering it (#1428).
* **SQL Server `sql_variant` columns no longer crash the app** — A query that returns a `sql_variant` column, such as `sys.server_event_session_fields.value`, now shows each row's value with its own type (an `int` as a number, an `nvarchar` as text) instead of closing DBFlux. The SQL Server client library moves to tiberius 0.13. Queries still have no time limit, and an ADO or JDBC connection string without `Encrypt` still connects with encryption off. Connecting now gives up when the login handshake takes more than 15 seconds, and a `required`-mode CA certificate is trusted in addition to the system trust store instead of replacing it. See `crates/dbflux_driver_mssql/README.md` (#1434).
* **Windows on X11 use server-side decorations** — On GNOME X11, every DBFlux window asked for client-side decorations and therefore carried a transparent ARGB shadow margin. The desktop, or the window behind, showed through that margin, and Mutter moved the frame by its extents when focus changed, so the content appeared to overlap itself or jump. Client-side decorations are now requested only on Wayland; X11 windows keep the window manager's frame.
* **Keys moved to a letter no longer take it from a text field in Results, Audit and Inspector** — A binding you assign to a bare printable key (a letter, digit, symbol or Space) in a context that holds text fields now applies only while no text field has focus, as the shipped bindings of those contexts already did. Before, a key assigned to an unbound command such as Copy as Markdown, or a default such as Copy cell moved to a letter, also ran inside a filter, sort or search field and the letter was never typed there. Chords with Ctrl, Alt or Cmd, and bindings whose context you set yourself, are unchanged.
* **Data grid numeric alignment** — Numeric alignment in the data grid no longer applies to point, interval, ranges and arrays, and `money` and `smallmoney` columns are now right-aligned like other numbers (#1408).
* **Column types are classified by whole type name** — The type-based guess of a column's kind (used for the export wizard's Markdown right-alignment) matched fragments of the name, so `point`, `interval`, `int4range`, arrays such as `int[]`, `numeric[]` or `_int4`, and ClickHouse `Array(..)`/`Map(..)`/`Tuple(..)` were taken for numbers, text or timestamps. It now matches the type itself (`numeric(10,2)`, `int unsigned`, `double precision` and `timestamp with time zone` keep their kinds) and leaves those types unclassified (#1408).
* **Copy from the export menu respects the selection** — The **Copy** rows of the results export menu (`Ctrl+E`) copied every loaded row whatever the grid selection. With a range of more than one cell selected in the table view they now copy only those rows and columns, in grid order and as the grid shows them, unsaved edits and pending inserts included; a single selected cell is the cursor and still copies every loaded row. See `docs/RESULTS.md` § Exporting (#1408).
* **CUA clipboard shortcuts in text fields** — On Linux and Windows, `Ctrl+Insert` copies the selection and `Shift+Insert` pastes in every text field and the editor, and `Shift+Delete` cuts the selection instead of deleting it. With nothing selected, or in a password field, `Shift+Delete` still deletes as before. ([#1407](https://github.com/0xErwin1/dbflux/issues/1407))
* **Copy a secret's ARN from the details pane** — The ARN row of a secret store's details pane has the Copy ARN button its design shows, the same one the secret's tab draws, so the ARN no longer needs the secret opened in a tab to be copied.
* **MCP approvals update on their own** — An open MCP approvals tab now shows requests from the standalone MCP server, and drops decided ones, within about two seconds, instead of waiting for Refresh or for the tab to be opened again.
* **MCP tool list no longer clipped** — The effective "Tools:" line in a connection's MCP tab wraps instead of running off the panel.
* **Files and folders open on your own GPU on Linux** — Opening a file with the system handler, or revealing it in a folder when no file manager portal answers, started `xdg-open` (or the desktop's other opener) with the Vulkan driver DBFlux selected for itself at launch, so the program it opened stayed on the boot GPU. Those launchers now drop that selection, like every other program DBFlux starts.

* **Escape keeps the keyboard where you were working** — With Vim mode on, pressing Escape to drop a half-typed command such as `d`, a count, `g`, `f`, `m` or a text object moved the keyboard out of the editor; it now only cancels the command and the editor keeps focus. An Escape nothing else handled parked the keyboard on the window itself, so the open document stopped answering keys until you clicked it; inside a document the keyboard now stays where it was, or returns to the document when it was nowhere, on the window or in a text field the document does not close itself (a collection's query fields, the docked console). A second Escape no longer puts you back in the text of a CSV, spreadsheet or object editor.
* **MongoDB scripts with `runCommand` ask for admin confirmation** — MongoDB scripts calling `runCommand` failed after confirming the prompt because the confirmed ceiling stopped at `Destructive`. Scripts containing `runCommand` now always prompt for admin confirmation and run with an `AdminDestructive` ceiling (and require `AdminDestructive` over MCP), while other scripts stay at `Destructive` (#1356).
* **NULL and modifier keywords take the keyword color** — In the SQL editor, `NULL` was colored as a string after `=` and as a type after `IS`, and the data grid and row inspector painted NULL values in the number color. NULL now takes the keyword color everywhere, and the editor colors `ASC`, `DESC`, `NULLS FIRST/LAST`, `DEFAULT`, `COLLATE` and similar modifier keywords like `SELECT` instead of the editor's default attribute blue (#987).
* **The Welcome dialog fits short windows** — In a window about 500 px tall, the usage-statistics cards of the Welcome dialog ran over the privacy note and the footer. The update preferences and usage statistics now scroll inside their column when the window is too short to show them whole.
* **Set to default writes the column default** — **Set to default** in the cell menu staged the column's default as text, so saving a column whose default is a function, such as `DEFAULT gen_random_uuid()` or `DEFAULT now()`, failed with an invalid input error. It now stages the default as an expression, so the database evaluates it (#1358).
* **SQLite text with a NUL byte is written intact** — A text value that contains a NUL byte was written as a quoted literal holding the raw byte, which SQLite reads as the end of the statement. It is now written as its quoted segments joined with `char(0)`, so SQL export and import keep every byte and the text type in UTF-8, UTF-16LE and UTF-16BE databases. A long run of NUL bytes is grouped in parentheses so the expression stays within SQLite's depth limit; text without a NUL is written as before (#805).
* **A failed configuration read no longer deletes saved connection data** — When reading a connection's hooks, value references, settings or governance from `dbflux.db` failed at startup, the connection loaded without them and the next edit to any connection deleted them from storage; a failed read of the auth profiles let the next auth profile edit delete every stored auth profile. A connection or SSH tunnel whose stored rows cannot be read is now left out and logged, with its rows untouched. A failed read of the connection, auth profile, proxy, SSH tunnel or RPC service list, of an auth profile's fields, of a proxy's credentials or of a service's arguments or environment, stops startup instead of continuing with an empty list: the error names the list and is printed on stderr, shown in an error dialog and written to the audit log when the audit store can still be opened. A failed reload of the RPC services in Settings is reported as an error and blocks adding, editing and deleting services until DBFlux is restarted, so the stored services are not overwritten.
* **A deleted proxy or SSH tunnel stays deleted** — Deleting a proxy or an SSH tunnel in Settings removed it only from memory, so it came back the next time DBFlux started. The row is now deleted from `dbflux.db`, and every connection that used it is switched to a direct connection at once, so it no longer fails with a "was not found" error and its next save is not rejected.
* **The headless secret store detects tampering and rollback** — The store file moves to format 3: a sealed header binds the record region's SHA-256 and a generation counter, so a spliced, reordered, truncated or relabelled record and an older copy of the file are refused while the daemon runs, for every store it has seen in that run (up to 16). Formats 1 and 2 were never released and are refused. A profile may reference only literals, its own store entries and files under the credentials directory (symlinks out of it are refused), the unlock key derivation defaults to Argon2id with 64 MiB, t=3, p=1 with a 1 GiB cap checked before allocation, the store's directory is synced after each write, and reading an unreachable store returns its I/O error instead of reporting a missing entry. A store written in format 1 or 2 is not converted: move it aside, run `store init` and set the entries again, as `docs/HEADLESS_SERVER.md` § Secret store describes. A write whose directory sync fails after the file was replaced reports that the new content is in place but unconfirmed durable, the generation floor already counts it, and the directories a first `store init` creates are synced too. A credentials-directory path containing `..` is refused at startup, and a key-derivation workspace the allocator refuses is an error instead of an abort (#1521).
* **Headless server: key material is locked in memory** — The derived store keys, the passphrase and the plaintext of each decrypted entry now live in pages the daemon `mlock`s, excludes from core dumps and clears when it releases them, so swap no longer holds them. A lock that fails (a `RLIMIT_MEMLOCK` too low) logs one warning that names the remedy and is counted; it never stops the daemon, and the daemon tries one lock at startup so the warning is not first seen at an unlock. The Argon2 workspace, the buffers a passphrase passes through and the secret a driver is handed are not locked; `docs/HEADLESS_SERVER.md` § Swap and locked memory says what to do about them.
* **Headless server: refused protocol violations are audited** — A replayed or skipped sequence, a missing, empty or foreign session nonce, a second hello, an operation before the hello and a frame that is not a request now write an `operator_protocol_violation` audit row (uid, connection and rule, never the frame) before the refusal is sent. Each uid writes at most 5 rows per rule per 60 seconds, and the rest are written as one aggregated row, so a peer that reconnects in a loop cannot flood the trail.
* **Headless server: a statement whose audit row failed says so** — When a statement or driver request ran and its audit row could not be written, the reply still carries its result (or its own error) and now also an `audit_unavailable` key with a message saying the action ran and is not in the audit trail. It was logged and reported as plain success. The key is absent when the row was written; a client that predates it ignores the key.
* **Headless server: `driver_unavailable` names only routes that work** — The refusal of a driver without a verified-TLS gate no longer suggests the SSH tunnel to the bastion's loopback for a driver, such as Redis, that cannot run over a provided stream and would be refused there; it says that no route serves the driver in this build.
* **Headless server: no app-control client in daemon mode** — The MCP server's client of the GUI's app-control socket, which reads a token from the data directory and dials an abstract-namespace socket, is no longer built for a daemon's state: the state's governance middleware gets a client with no transport, so a token file in `/var/lib/dbflux` cannot make the daemon talk to a GUI-side socket. The desktop and `dbflux mcp` keep it.

### Security

* **The dangerous-query confirmation sees through comments, CTEs and `EXPLAIN ANALYZE`** — A SQL `DELETE` or `UPDATE` of every row ran without the confirmation when the word `WHERE` appeared only in a comment or in another query of the statement (a subquery or a CTE), and so did a write inside a CTE (`WITH gone AS (DELETE FROM users RETURNING *) SELECT …`), in parentheses, after a byte order mark or a nested comment, or run by `EXPLAIN ANALYZE`. The check now reads the statement with the same tokenizer as the read-only check, and each `DELETE` or `UPDATE` needs its own `WHERE`. The editor, the console and `dbflux` on the command line may therefore ask to confirm statements they ran without asking before; a plain `EXPLAIN` still does not ask.
* **Headless server: sensitive values in an approval's detail and in the audit log** — The detail of a pending approval showed `{"set": {"db_password": …}}`, `{"where": {"api_token": …}}` and a raw `execute_query` text such as `ALTER USER … WITH PASSWORD '…'` in clear, because the audit redaction matched whole key names only. One rule now covers the arguments, the planned statement text and the sample: a key or column is sensitive when its name contains a fragment (`password`, `pwd`, `token`, `api_key`, `credential`, `authorization` and the like, any case or separators), and text loses the literal after `PASSWORD` or `IDENTIFIED BY`, `key = 'value'` pairs, `--password value` flags, connection-string passwords and URL credentials; strings inside arrays are redacted as text and each replacement is counted once. The audit log uses the same rule, so its `details_json` and error messages redact compound names and these literals too; the row format is unchanged. A decided execution no longer opens a database read for its detail (`pending_not_found`), and `store_status` counts a profile that names a proxy while the store is locked.
* **Daemon mode refuses what it cannot make safe** — The daemon requires verified TLS for PostgreSQL, MySQL and MariaDB: those profiles are forced into strict mode and refused unless they verify the server. Any other driver is unavailable unless it goes through an SSH tunnel to the bastion's own loopback with the explicit flag and dials nothing else (no URI or host list; Redis is never eligible, because a cluster advertises nodes outside the tunnel); that exception protects the hop with the tunnel but does not verify TLS, so such a profile may connect to its database without TLS. Operator statements obey the environment rules and the dangerous-query check and are refused with `confirmation_required` when they need a confirmation the channel cannot carry (for SQL before any connection is made; for other languages after the driver's language service judges the statement). The daemon will not start as root, with one group for both sockets, or with an RPC auth or secret provider enabled. The operator socket caps sessions (8 per connection, 16 per uid) and requests (100 burst, 50 per second per uid), unlock attempts back off after three failures, and a copy or unlock whose audit row cannot be written is undone and reported as failed, while an approve or reject stays applied and its reply says it was not audited. Statement audit rows are best effort. See `docs/HEADLESS_SERVER.md` § Daemon mode.
* **The AWS SDK uses the current TLS stack** — The AWS SDK crates (SSO, STS, Secrets Manager, SSM, EC2, DynamoDB, CloudWatch, S3) now use the SDK's current HTTPS client (hyper 1 with rustls 0.23) instead of the legacy client that pulled in rustls 0.21, which had no patched release for the advisories GHSA-w44r-93j7-qv28, GHSA-c8m5-c952-6cm4 and GHSA-h2v8-394m-p7vv. rustls 0.21 and hyper 0.14 leave `Cargo.lock`; AWS sign-in, credential process and SSO behave as before.
* **Charts only run a single read, and Explain never runs the buffer** — A chart runs its query when it opens, on every refresh (manual or on an interval) and when the time range changes. Each run now checks the text that is sent: a statement the classifier does not rate as a read of data or metadata, and a buffer with more than one `;`-separated statement, are refused on every profile, read-only or not, and the chart shows the reason in its error state instead of sending the text. The check reads text only, so a function called from a `SELECT` is not inspected and a dialect that separates statements without `;` can pass several as one: the database role stays the boundary. Explain asks the driver for the plan of one statement (the selection or the statement under the cursor) and never builds `EXPLAIN <text>` from the buffer, so a statement behind the first one, or an `EXPLAIN` that SQL Server reads as a procedure call, no longer runs. See `docs/CHARTS.md` § Chart button in the query editor and `docs/QUERY_PLANS.md`.
* **The read-only check rates SQL Server and InfluxDB writes as writes** — On SQL Server, a batch without `;` could hide a statement behind a `SELECT` (`SELECT 1 EXEC(...)`, `SELECT 1DELETE ...`, a comment ended by a lone carriage return) or behind `EXPLAIN`, `DESC`, `DESCRIBE` or `SHOW`, which are not T-SQL, and a read-only profile or MCP `read_query` ran it. SQL Server now has its own lexical check: a batch is a read only when it is a single `SELECT` or `WITH` statement with no other statement keyword, `INTO` clause or side-effect function outside comments, strings and quoted names. On InfluxDB, `SELECT ... INTO`, a write or destructive statement after `;`, Flux `to()` (also aliased, namespaced or reached as `influxdb["to"]`), a `host:` argument and Flux imports outside a short list of pure packages are no longer rated as reads, so they are refused on read-only profiles and by `read_query`. The check is lexical, not a parser, and refuses some harmless text; the database role remains the boundary. See `docs/MCP_AI_INTEGRATION.md`.
* **Importing a connection bundle no longer runs hooks or reads local values unseen** — Hooks restored from a bundle are always imported disabled, whatever the bundle says, and you enable each one in the connection's Hooks tab. The import preview now lists, per connection, every hook (phase and the command and arguments, or the script or Lua source) and every value reference (the field, the source — environment variable, dotenv, file, Secrets Manager, Parameter Store, auth session or literal — and what it reads), shows the host the connection will use (a `host` value reference overrides the bundle's host field), keeps each command argument's boundary visible, escapes invisible and line-separator characters, and states that the listed references are read on this machine and that the one that fills the password is sent to the host the connection uses. See `docs/CONNECTIONS.md` § Importing a connection bundle.
* **Grid edits no longer place values inside quoted names** — Saving a change from the data grid or the query builder put a cell value wherever a `?`, `$1` or `@p1` appeared, including inside a quoted table or column name such as `"id?"`. A value written into a name could change which rows an `UPDATE` or `DELETE` touched. Placeholders inside quoted names and string literals are now left as they are.
* **MySQL stored-routine names are quoted through the same helper** — Reading a function's or procedure's definition now builds `SHOW CREATE` through the driver's one identifier quoting, and the routine names in its "not found" notes stay on one comment line. A test fails the build if driver source writes backticks around a `{}` placeholder, so a name cannot reach SQL unquoted again.
* **MySQL database and table names with a backtick are escaped** — Switching database and reading a table's indexes put the name between backticks without escaping a backtick inside it, so a database or table whose name contains one could run extra SQL when its schema was expanded. The name is now escaped.
* **MCP schema changes validate column types and CHECK conditions** — The type of an added, altered or created column must now be a column type (`numeric(10,2)`, `timestamp with time zone`, `text[]`, `Array(Nullable(String))`, `varchar(10) CHARACTER SET utf8mb4`, MySQL `SET('a','b')` and `enum('a,b','c')`, …), so a value such as `int, DROP COLUMN x` no longer runs a second action under an `admin_safe` change, and a `CHECK` condition can no longer close its parentheses to add actions (backslashes, PostgreSQL dollar quotes and, off SQL Server, brackets cannot hide a closing parenthesis; SQL Server `[bracketed]` identifiers are read as quoted text, and a MySQL `#` comment is rejected). Column types also accept DuckDB `UNION(a INT, b VARCHAR)`, signed dimensions such as `numeric(+10,2)`, MySQL labels with a doubled apostrophe (`enum('O''Brien')`) and SQL Server bracket-quoted alias types (`[dbo].[Order Code]`), and a `CHECK` condition may use a PostgreSQL `ARRAY[a, b]` constructor. String `DEFAULT` values follow the dialect's quoting, so a backslash can no longer end a MySQL string early, and MySQL string literals written in hex carry a `_utf8mb4` introducer so non-ASCII text is stored correctly in non-UTF-8 columns. SQLite and Turso can still add or create a column that has no declared type by sending an empty `type`. `RENAME COLUMN` is classified `admin`, as documented.
* **An approved MCP script cannot be swapped** — An `execute_script` approval is bound to the SHA-256 of the script's content, so rewriting the file after approval needs a new approval. `create_script` and `update_script` accept only query-language extensions (`sql`, `js`, `redis`, …), so an agent can no longer leave a Lua, Python or shell script for a person to run.
* **MCP refuses scripts and root-section actions before connecting when the client or the connection does not allow them** — `execute_script` and `run_root_section_action` check the client, the connection's MCP setting and whether the policy denies every class the tool may have before connecting. A call refused at that point runs no connection hooks and reads no stored secrets, and it is recorded in the audit log. When the policy allows some of those classes but denies the exact one, a query-language script or a root-section action is refused only after the connection opens, so its connection hooks run and its stored secrets are read first. The audit event of a script records its path and content hash, and that of a root-section action its section, item and action.
* **MCP results are bounded** — `aggregate_data` returns 100 rows by default and caps its limit like the browse tools, and a script returns at most as many rows per result set.
* **MCP clients read only their own audit events** — `query_audit_logs`, `get_audit_entry` and `export_audit_logs` return the calling client's events only, 100 by default and at most 1000.
* **The MCP approval queue is bounded** — A request identical to a pending one returns the pending request, and an agent can have at most 20 pending approvals; the next one is refused. The cap and the deduplication are not atomic across processes: when the app and `dbflux mcp` share `dbflux.db`, an agent can briefly exceed 20 pending approvals or hold a duplicate. A call the policy routes to approval is audited as a failed `mcp_authorize` event with `pending_approval_limit_reached`; an explicit `request_execution` call is audited as a failed tool call (`handler_error`) whose error text names the limit. `SECURITY.md` now states that approvals, policies and trusted clients in `dbflux.db` are not protected against a process with shell access.
* **MCP plan previews can no longer run the statement** — On a driver without a query planner, `explain_query` and `preview_mutation` passed the text straight to the driver's `EXPLAIN`, so `ANALYZE DELETE FROM t` deleted rows for a read-only client. Text that would make the plan statement execute (`ANALYZE`, a nested `EXPLAIN`, a second statement) and Admin-class text are now refused; a plain mutation can still be previewed. DuckDB runs `EXPLAIN` in a read-only transaction, so it previews only `SELECT` statements.
* **The SQL classifier rates dynamic SQL, procedure calls, file access and side-effect functions higher** — `DO` blocks, `EXEC` / `EXECUTE` (also after another statement in a T-SQL batch without `;`), a bare procedure call such as `xp_cmdshell 'whoami'`, `COPY … TO`, `COPY … FROM PROGRAM`, `SELECT … INTO OUTFILE`, `EXPORT DATABASE`, `VACUUM INTO` and DuckDB `INSTALL` / `LOAD` are now `admin`, and so is any statement that calls a function with server or file side effects such as `dblink_exec`, `pg_terminate_backend`, `lo_export`, `load_file` or `OPENROWSET`, quoted or not. `setval` and `nextval` are `write`. An unquoted column named `exec`, `execute` or `export` is now over-classified as `admin`.
* **SQL Server connections no longer log a password fingerprint** — The debug log of a SQL Server connection recorded the password's length and a SHA-256 fingerprint of it. It now records neither.

## [0.10.2] - 2026-11-19

### Fixed

* **MCP script tools follow the client's connection roles** — Tools that take no connection, such as `create_script`, `update_script` and `delete_script`, were always evaluated as `builtin/read-only`, so an agent assigned Write or Admin on its connections got "tool denied by policy" when creating a script. The scope with no connection now grants each trusted client `builtin/read-only` plus every role and policy it holds on any MCP-enabled connection; a client without connection assignments stays read-only. `list_pending_executions` and `get_pending_execution` now return only the calling client's own executions, so one agent cannot read the arguments another agent queued. After governance was saved in Settings, the MCP server also loaded the built-in Read Only, Write and Admin roles without their policies, so they granted nothing; they now keep their built-in policies. See `docs/MCP_AI_INTEGRATION.md` § Governance Model (#1367).
* **MCP disconnect answers on an open PostgreSQL or Redshift connection** — Disconnecting an open PostgreSQL or Redshift connection over MCP now responds: the client is closed on its own thread outside the Tokio runtime instead of blocking it (#1366).
* **The Linux file picker finds an installed XDG portal** — On a Linux desktop with `xdg-desktop-portal` installed but neither `zenity` nor `kdialog`, file pickers failed with "No file picker is available on this platform" and exports were written straight to the fallback exports folder, because the portal binary is usually outside `PATH` and its process name is cut short by the kernel. DBFlux now looks for the portal's D-Bus session service file instead, and counts the portal only when an installed backend implements FileChooser, so the picker opens through the portal on Arch, NixOS and similar setups (#1361).
* **The AWS SSO wizard shows why the login failed** — When account discovery in the AWS SSO wizard fails because the SSO login failed (for example the AWS CLI is missing or the device authorization timed out), the wizard now shows the login error instead of a generic "login required" message from the account listing. A login that fails while a cached token still lists the accounts is logged and discovery continues as before (#1327).
* **Tab wraps around the Proxies and Services settings forms** — Tab on the last field of the Proxies or Services form now moves to the first field, and Shift+Tab on the first field moves to the last, as in every other settings form. Before, both keys stopped at the ends of these two forms (#1329).
* **A rejected custom time range says why** — Applying a custom time range in a data grid's chart source or in the query editor's context bar did nothing when the range was invalid, for example a start after its end. It now shows the validation error, as the chart document already did (#1339).
* **Filter by value keeps a relaxed-JSON collection filter** — On a document collection, **Filter by value** read the current filter as strict JSON, so a filter typed the way the filter bar accepts it, such as `{status: "open"}`, was silently replaced by the new condition. The current filter is now read the same way the filter bar reads it and the new condition is added to it; a filter that does not parse is reported and left as typed (#1341).
* **Turso writes text with a NUL byte intact and stops charting TIME columns** — A text value holding a NUL byte is now written as its quoted segments joined with `char(0)` instead of a literal that ends the statement at the NUL, as SQLite already does. A `TIME` column is reported as an unknown kind, so the chart engine no longer offers a time of day as an x-axis (#1333).
* **A cancelled export lists its tables** — After cancelling an export, the Done screen only said "Export cancelled". It now lists each table, as import and migrate do: which tables were written, how many rows the cancel left in the table it stopped, and which were never started (#1345).
* **Connection URIs with IPv6 hosts, encoded database names or a password fill the form correctly** — Switching a PostgreSQL, MySQL/MariaDB, SQL Server or MongoDB connection from URI to form fields now reads a bracketed IPv6 host (`[::1]`) without its brackets, percent-decodes the database name and keeps the URI's password, as SQL Server already did. Switching back writes the IPv6 host in brackets and percent-encodes the database name, so the URI parses again (#1337).

## [0.10.1] - 2026-11-14

### Fixed

* **The command palette opens again, and shortcuts keep working after it** — `Ctrl+Shift+P` and a click on the search bar now show the command palette. In 0.10.0 the palette opened below the bottom edge of the window, out of view, while it still held focus and its key context, so no global shortcut ran until the app was restarted. The palette overlay covers the window again, as it did in 0.9.0 (#1314).
* **A numeric edit that only changes the type is no longer dropped** — Editing a document field from `1` to `1.0`, or any other change between two numeric representations of the same value, now reaches the store instead of being read as unchanged and discarded. `Value` carried two definitions of equality: `==` compared floats as IEEE 754 while ordering promoted an integer and a float numerically, so a `NaN` was not equal to itself and the same pair could be unchanged on one path and changed on another. Equality is now exactly "orders equal", the promotion between `i64` and `f64` is exact above 2^53, and the paths that decide whether an edit is a change compare representation as well as value, so a typed edit is kept and a real change of representation is still a change (#1311).
* **SQLite completion no longer offers `public.<table>` after a query runs** — Running a query no longer leaves a schema-qualified copy of each table it reads in the completion list of a SQLite or Turso connection, so completion offers `users` and never `public.users`, which SQLite rejects with `no such table`. When neither the query, the cached table nor the editor names a schema, the check that runs before a query now lets the driver use its own default schema instead of `public`, so a SQL Server or DuckDB table it reads is looked up in `dbo` or `main` (#1029).
* **DuckDB keeps the Init SQL catalog after a reconnect** — A `USE` in a DuckDB connection's Init SQL applied only to the first connection: after a refresh reconnected while an editor session still held the instance, queries ran against `memory` and failed with "schema ... does not exist". Every connection to the instance now switches to the catalog and schema the startup SQL left it in (#1188).

## [0.10.0] - 2026-11-12

### Added

* **Copy a column name** — A column in the sidebar schema tree now opens a context menu (right click or `m`) with Copy column name, and a collection field one with Copy field name; both copy the bare name, without the table or collection. The data grid's column header menu lists Copy column name first, above the ordering entries, and the table menu (`m`) offers it for the active cell's column, so the keyboard reaches it too.
* **A secret stays consistent across its tab and the listing's pane** — A write made in one view (save, roll back, rotation, tags) now makes the other drop the value it had retrieved: it goes back to Value not loaded and reads again on demand through the audited retrieval. An editor holding unsaved text in the other view keeps it, says the secret changed elsewhere and still saves a new version through the usual checks; a clean editor closes. The dirty editor also drops the value it was opened from, so Discard returns to Value not loaded and Copy value waits for a new audited retrieval. A re-read after a session change is not a write and no longer makes the other view drop its value. A tab on another region than the connection's now disables every entry of its actions menu, and nothing it would run raises an error or a toast. Find in the value editor no longer carries the selected text into the accessibility tree.
* **The secret tab follows its design** — The tab of a secret lays its sections out as two columns of bordered cards, each with an uppercase title row and its actions on the right: the value card (Reveal all, Copy JSON and Edit value in the title row, the Key/value | Plaintext switch and the retrieval time below) and the Versions card (a labelled Roll back button per earlier version) on the left, and the Rotation, Details (the ARN with a copy button, Edit description) and Tags cards in a fixed 470 px column on the right. The header badge reads Rotation on or Rotation off, and the footer hints list reveal, copy ARN, edit and roll back with the keymap's own bindings. While a value is edited the tab is one header row (name, type, where it lives, modified, Formatted | Raw, Find, Discard, Save as new version), the editor filling the rest, and a status bar with the type, encoding, size, version and its labels, the changed lines, what saving does and the caret. Keys stay masked until revealed.
* **Edit a secret's value in its own tab** — Edit value in the details pane (the bottom bar, the row menu, the pane actions menu and `e`) no longer opens an editor in the side pane: it opens the secret's tab, or focuses the one that exists, with the editor active, the way an S3 object opens in its editor tab. A value that is not loaded is retrieved there through the audited path first and the editor opens when it lands, so the button never only reveals. Save as new version, the prompt for unsaved text and the session pin are the view's own and run in the tab unchanged. The details pane is resizable by dragging its left edge. Its header now carries the name, Copy name, open in a tab and Close, with no delete beside Close, and no action is drawn twice: the pane's bottom bar owns Edit value, Rotate now and Delete, the tab's header owns Delete and its sections own Edit value and Rotate immediately. The Details and Tags buttons read Edit description and Edit tags.
* **A secret in its own tab** — The expand button of the details pane and the row menu's Open in tab (first entry of the menu, also in the pane actions menu) open the selected secret in a tab of its own, or focus the tab that already shows it: one tab per connection, store, name, version and region, because names are region-scoped. The tab lays the secret out as the design draws it: the name, where it lives and the rotation chip in the header with Copy ARN, Refresh and Delete, the value and the Versions or History list in one column, the details, rotation and tags in the other, the bottom action bar, and, while a value is edited, the editor alone. It is the details pane's own view, not a second implementation, so Retrieve value is audited and the value stays masked until then, and every write goes through the same governed path with the same confirmation dialogs, the same session pin and the same prompt for unsaved text. A tab whose region differs from the one the connection is on starts no read or write and says so in the tab, without a toast, until the connection is back on its region; a save already in flight is not cancelled and may still land on the previous region, which the tab then reports. A secret deleted from the listing says so in its open tab, which offers to close and writes nothing; a delete or a write made in the tab is reflected in the listing.
* **Create secrets and parameters** — The toolbar of a secret store document has New secret, or New parameter on a hierarchical store. The dialog asks for the name (a parameter's name starts at the path being listed), the value, a description, tags, the encryption key and, for a store whose values are typed, the type (String, StringList or SecureString) and the tier. The value is typed into the redacted text area the value editor uses, so it never reaches an element id, the accessibility tree or a rendered frame. A name the listing already holds is refused before anything is sent, a name only the store knows is refused by the store, and creating never overwrites. It goes through the governed write path, reports a refusal or a failure once, and selects the new secret with its details.
* **Edit the tags and the description of a secret** — The Tags section has an Edit button and the row menu has Edit tags. The dialog lists the tags as key and value rows with a remove button each and an Add tag button, and saving sends only the tags that are new or changed and the keys that are gone. The limits the services share (key and value length, characters, the reserved `aws:` prefix, the quota of 50 tags, a key in two rows) show under the rows from the write path's own validation, and nothing is sent until the request passes. The description is edited from the Details section on a store that changes it alone, and from the bottom bar's Edit description on a store that can change it only by writing the value again; that dialog says so before it is confirmed and the confirmation reports the version it created. Both go through the governed write path and report a refusal or a failure once.
* **Rotate now and Edit rotation for secrets** — The Rotation section of a secret has Edit rotation and Rotate immediately, the bottom bar and the row menu have Rotate now. Rotate now goes through the governed write path; a secret whose rotation is off is refused with the reason before anything is sent. Edit rotation opens a dialog on the secret's settings: automatic rotation on or off, the schedule, the window and the function. The dialog shows the write path's own validation message under the fields (an invalid schedule, a window longer than the interval, a function that is not a Lambda ARN) and sends nothing until the request passes. Turning rotation off after a rotation that never finished shows a warning that names the version still holding the pending stage, in a toast and in the Rotation section.
* **Delete and restore secrets, and the details pane's action bar** — The details pane of a secret has a bar at the bottom with Edit value and Delete, a Delete button in its header, and a Delete entry (`x`) in the row menu. A store with a recovery window (Secrets Manager) opens a dialog that asks for the secret name and a recovery window of 7, 14 or 30 days (30 by default) and never offers deleting without recovery; a store without one (Parameter Store) says the deletion cannot be undone and keeps Delete disabled until the exact name is typed. Both go through the governed write path, which refuses a read-only connection, audits every attempt once and reports a failure once with its correlation id. A secret scheduled for deletion shows the date the deletion takes effect, and the moment it was requested with the window only when the store reports them, and a Restore secret button that cancels the deletion. Edit value in the bar retrieves the value first when it is not loaded, then opens the editor.
* **Roll back a secret to an earlier version** — The Versions section of a store with staging labels draws a Roll back button on every version that is not current, with a footnote saying that no value is rewritten. The button, the pane actions menu and the `b` key (the most recent earlier version) open a confirmation that names the version; confirming makes it the current version through the governed write path (policy, capability gate, one audit event) and reads the details, the history and the listing again. A refusal or a failure is reported once, with its correlation id, and keeps the dialog open; a secret another service manages, or one whose deletion is scheduled, refuses it.
* **Version history and per-version retrieval in the secret store details pane** — The details pane of an AWS Secrets Manager or Parameter Store document lists the versions of the selected secret. A store with staging labels (Secrets Manager) shows a Versions table with the version id truncated, its staging labels as chips (or "no labels"), the creation date and a "N versions" count; a store without them (Parameter Store) shows a History list with `vN`, who modified it and the date. The history loads off the foreground thread apart from the details, so a refused or slow history says why and never hides them, a response for a secret the selection already left is dropped, and a store that does not advertise versions shows no section and is never asked. Clicking a version row, or choosing it from the pane actions menu, retrieves that version's value through the same audited retrieval Retrieve value uses, passing the version id; the value section then says which version it shows with a Back to current button that returns to the current value in one action, and the retrieval's audit event names the version and never the value. A version's value reaches neither the accessibility tree nor the rendered frame, exactly like the current one. The Roll back buttons of the design are not part of this change. The single "Versions" row of the Details section is replaced by the new section. The history stays honest around other changes: a row always retrieves the version it names, even if the current version rotated since the list loaded; the section keeps showing while the details load or fail; picking a version, or Back to current, is refused while the editor holds unsaved text; Back to current waits for a retrieval in flight; a replaced connection lists the history again and its old ids are never retrieved against the new session; and a landed save clears the shown version and lists the history again, so the new current version appears. Which version is current comes from the store itself (`SecretVersionInfo::is_current`: the `AWSCURRENT` version in Secrets Manager, the highest number in Parameter Store), so the pane no longer knows any provider's label. A history failure is reported only if it still applies when it lands, never for a request the selection already left; the history is listed again when a connection returns after a disconnect; the pane never guesses the current version from the newest row or the listing; a version that was current when retrieved keeps its version label and Back to current once the store rotates; and Back to current stays in the pane actions menu while the history loads or fails. A history retry that finds no connection is reported instead of failing silently, and a failed retrieval of an older version shows its error without the older-version banner or Back to current. A lost connection is reported once: when the editor found it first, the history retry it triggers does not add a second report.
* **Line numbers, change markers and a Formatted / Raw view in the value editor** — The editor of a plaintext value now matches its design. A line-number gutter sits beside the text, one right-aligned number per line, following the text as you type and scroll, with a bar and a row tint on every line that differs from the stored text (a line-based diff, so an inserted line marks only itself); the gutter holds digits only and is hidden from the accessibility tree. Long lines no longer wrap, so each number stays beside its line. The header row holds a "modified" chip while the edit differs, a Formatted / Raw switch for a value stored as JSON, Find (the editor component's find panel, also Ctrl F), Discard and Save as new version with its Ctrl S keycap. A footer shows the encoding, the size Save would write, the version being edited, the number of changed lines and the caret as `Ln X, Col Y`, never the text. A JSON value opens Formatted, indented for editing; Raw shows the stored text verbatim. Save writes the text of the mode being edited: Raw saves verbatim, and Formatted puts a value stored on one line back on one line by removing only the whitespace between tokens, or writes the text as edited when the stored value already spanned lines. Strings and numbers are never re-parsed, so key order, `2.50` and escapes are untouched. A value you did not change saves as a no-op in either mode, switching modes re-lays the text out only when it parses, and the JSON validity check applies in both modes. Plaintext that is not JSON shows no switch. The editor element stays redacted and hidden from the accessibility tree and the rendered frame in both modes. The switch has no chord of its own, because the editor keeps the keyboard like a text buffer; the pane actions menu reaches it. See the AWS Secrets driver page.
* **Edit a plaintext secret value and save it as a new version** — The details pane of an AWS Secrets Manager or Parameter Store document gains Edit value for a plaintext value: the stored text opens in a multi-line editor in the pane, with Save as new version and Discard, and the row's right-click menu offers Edit value for a value that can be edited, opening the same editor. Save runs through the governed write seam — it classifies the write, resolves the connection's mutation policy and refuses a read-only or approval-required profile, and a store that does not accept writes, before the store is called — and records one audit event per attempt that never carries the value. A landed write makes the version the seam returned current, refreshes the details so the version the pane reports is the one the store now holds, and masks the value again; a save whose text is unchanged writes nothing. The text is written back exactly as edited, so a compact JSON secret stays compact and an indented one keeps its indentation, and an edit of a value the store kept as JSON must still parse as JSON or the save is refused with the parse error and nothing is written. A failed write is reported with the correlation id its audit event carries, so the toast points at the row, and is audited exactly once — the report the seam already audited does not go through the error seam's own audit bridge row; a landed write whose audit row was lost is reported as an audit problem that says the write stands, not as a failure to retry. The save is pinned to the connection session the value came from, so a region switch, reconnect or credentials refresh under the open editor refuses the save instead of writing to a connection the user did not see, and the secret's latest details are re-checked at save time, so a secret that has meanwhile become managed or deletion-pending refuses with the same wording the uneditable cases use. Unsaved edits are hard to lose: selecting another secret, refreshing or navigating refuses while unsaved text exists and says why, the tab shows the dirty dot and the workspace asks before a close discards it, text typed while a save is in flight survives the landing with the saved text as its new baseline, and Discard sits out while a save is in flight. The editor element itself is marked redacted, so the edited text reaches neither the accessibility tree nor the rendered frame the UI automation reads — no node of either surface carries it, while it is edited and after it is saved. Binary values, secrets managed by another service, secrets scheduled for deletion and stores without write capability keep their read-only presentation, and approval-required connections refuse the write for now because no approval surface exists for secret values yet. Pressing `e` in the secret list opens the value editor for the selected secret once its value has been retrieved and only when it can be edited, says so when the connection is gone, and the row menu's Edit value entry shows the key. See the AWS Secrets driver page.
* **A menu on secret and parameter rows** — Right clicking a secret, a parameter or a Parameter Store path in the AWS Secrets document selects the row and opens a menu: Retrieve value, Copy name and Copy ARN for a secret, Copy name and Retrieve value for a parameter, Copy path and Refresh for a path. An entry that cannot run says why under its label instead of doing nothing — Copy ARN waits for the details the click already requested, and Retrieve value refuses a secret scheduled for deletion — and Escape, a click outside or choosing an entry closes the menu. Only read-only entries ship: editing a value waits for the write path.
* **Multi-line secret values open in a readable viewer** — A plaintext secret that holds line breaks, such as a `.env` stored in Secrets Manager, was drawn in a single-line field that glued its lines together. It now opens in a read-only monospace box in the details pane, with a line-number gutter, every stored line break kept, long lines wrapped at the pane width and the box bounded to fourteen lines before it scrolls, so the sections below it keep their place. JSON that does not open as key/value is drawn with two-space indentation; the view is presentation only, so Copy value still copies the stored text exactly. A hidden value masks one line per stored line, and the drawn lines are kept out of the accessibility tree and the rendered frame. Single-line plaintext, key/value and binary secrets render as before. Editing a value and opening it in an editor tab are not part of this change, because the secret store seam is read only. See the AWS Secrets driver page.
* **Driver icons in the connection selector** — The connection selector in a query document's context bar now lists each open connection with its driver's logo, in the driver's own color, before the profile name, so two profiles of different engines are told apart without reading every label; the logo is the one the trigger and the sidebar already draw. `Dropdown` in the design system gains `DropdownItem::icon(..)` and `DropdownItem::icon_tone(..)`, drawn before a row's label with the icon leading the text and the tone resolved against the theme as the row draws, so a light and dark switch recolors a menu that is already built. A row that carries no icon draws exactly as it did before, so the other menus are unchanged.
* **Disabled segments and locked form field rows in Bolt** — A segmented control can now draw an option it cannot offer: `SegmentedItem::disabled(true)` fades the segment at the disabled opacity, stops it being clicked or selected, makes the arrow keys count only the enabled segments as they step through the control (`stepped_enabled_segment`), and reports it as disabled to assistive technology; `SegmentedItem::disabled_reason(text)` does the same and shows `text` in a tooltip on hover, so a choice that does not apply says why instead of being left out. A whole control takes `.disabled(true)` to fade every segment and ignore clicks, and a segment that carries a reason still says it on hover. A form field row is built with `FieldRow::new(label, control)`, which covers the shapes the free functions draw and takes `.disabled(true)` to draw the row dimmed with the pointer taken out of it, for a control that cannot accept input while the app works. Both are off by default, so nothing changes until a call site asks for them. See the design system.
* **Option groups and inline field errors in the design system** — Bolt gains an `OptionGroup`: a vertical list of options where exactly one is chosen, each drawn as a radio indicator like the checkbox, a label and an optional one-line description under it. Up and Down (and Left and Right) move the choice through the enabled options, Space and Enter report the current one, and while nothing is chosen yet the first arrow key takes the first enabled option so the keyboard can make that choice; an option can be disabled, and the group is announced as a radio group of radio buttons that carry their own description, with ids derived from the group name and escaped so no two can collide. `Input` gains `.error(..)`, which frames the field in the danger color and draws the message as an alert under it, with the element id `<input id>-error`. No screen changes yet: the settings form keeps its hand-rolled error caption until it adopts the new option.
* **Delete S3 buckets from the sidebar** — An S3 bucket's context menu in the sidebar has Delete bucket. It asks for confirmation, writes an audit log entry for each attempt, and refreshes the bucket list, and an open buckets table, once the bucket is gone; a failure is reported with its error. If the audit entry cannot be written, the deletion still stands and the audit failure is reported separately, so that attempt has no audit record. Only an empty bucket can be deleted: S3 rejects the request for a bucket that still holds objects. A read-only or approval-required profile refuses the action before asking for confirmation, and a confirmation is refused if the connection was replaced while it was open. The rest of the S3 sidebar looks and behaves as before. Driver protocol 1.9 lets external RPC drivers declare sidebar sections, but the sections they can declare today need object storage access that RPC does not provide yet, so they are not shown. See the Driver RPC Protocol (#1085).
* **Cycle completions with Tab and Shift+Tab** — While the completion menu is open in a code editor, `Tab` writes the highlighted suggestion in place of the word being completed, and each further `Tab` / `Shift+Tab` replaces it with the next / previous suggestion, wrapping at either end. Once `Tab` has inserted a suggestion the arrow keys update the text too. `Enter`, or typing any other character, keeps the inserted suggestion and closes the menu; `Escape` restores the word that was typed. The inserted text is the one `Enter` inserts, including the automatic table alias, and the whole cycle is one undo step. With the menu closed, `Tab` and `Shift+Tab` still indent and outdent, and without `Tab` the arrows and `Enter` behave as before. See Keyboard Shortcuts (#1209).
* **Bolt: a closed search field, a read-only value field and an embeddable code view** — `SearchField` gains a closed state, `SearchTrigger::new(id, placeholder)`, drawn with the field's own frame, icon and metrics: the placeholder, an optional `.shortcut("Ctrl F")` keycap, and `.on_open(..)` for the click that opens the field, with no input state while it is closed. `ValueField::new(value)` draws a value in the frame of a text field — cut 6, ground fill, line, `Fields::HEIGHT` — without an `InputState` per value, in the interface face or `.mono(true)` in the editor face, so a settings page can show many effective values, always on one line: a break in the value reads as a space. `CodeView` draws read-only code with `ModalCode`'s 20 px line rows, right-aligned gutter, per-line `<id>-line-<n>` nodes, sideways scrolling code column, `bolt::syntax` highlighting with the caller's ranges sorted and merged before they reach the text, outside a dialog, and `FieldWell` is the framed, filled area it sits in; `ModalCode` now draws the same `CodeView`, so a block in a dialog and code in a page are one implementation. Every existing component, id and API keeps its behavior. See the design system guide.
* **Scrollbars in every Settings pane, and a Show scrollbars setting** — The Settings section list, the list column of master-detail pages (Hooks, Proxies, SSH tunnels, Auth profiles, Services, Drivers) and the MCP detail pane now show a vertical scrollbar like the other panes. Settings → General → Appearance has a new **Show scrollbars** option with While scrolling (the previous behavior and the default), On hover and Always; it applies to every window at once and is kept across theme changes. See Settings (#1210).
* **Switch the AWS region of a live Secrets Manager connection** — An AWS Secrets connection moves to another region from the Secrets Manager and Parameter Store documents, without editing the profile and reconnecting by hand. The control sits in the document breadcrumb, next to the connection and the store it belongs to, and shows the region the connection is using; the regions it offers are the ones EC2 `DescribeRegions` reports for the connection's own credentials, fetched once per connection. Choosing one reconnects on a background task and replaces the live connection in place: the profile saved on disk keeps the region it was saved with, the sidebar and the other open documents of that connection re-render, and the listing reloads its first page in the new region with the previous selection, details and retrieved value dropped. Picking the region already in use, or picking a second region while a switch is in flight, is ignored. A reconnect that fails leaves the current connection, its stores, the listing and the selected region untouched, and reports the error naming the region. The switch re-resolves the profile's password from its saved sources (literal, environment variable, dotenv file or keyring); a password that comes from an external secret provider or an auth-profile reference cannot be resolved on this path, so the switch fails explicitly instead of connecting without credentials — and so does a failed keyring read, which used to fall back to connecting through the default credential chain as whatever identity it found. The switch needs `ec2:DescribeRegions` on the credentials: without it the document shows the denial with Retry and no picker, instead of an empty list. S3 and the other AWS drivers are unchanged. See the AWS Secrets driver page.
* **The shared grid scrolls sideways in a narrow pane** — `bolt::components::grid` has a `GridOverflow` that puts a grid's header row and its rows in one horizontal viewport: the two scroll together on the host's handle, the rows end one `GridMetrics::SCROLLBAR_WIDTH` above the viewport edge while the columns overflow so the horizontal scrollbar covers no row, a grid that fits fills its pane at full height exactly as it did before, and column resize keeps working while scrolled. It is opt-in and changes no existing grid.
* **The shared grid also works in a page that takes its content's height** — `GridOverflow` gains `.content_height()`, for a settings page, a form section or a document that scrolls as a whole, where the default viewport has no pane to fill and would lay out 0 px tall with its rows clipped away. In that mode the viewport takes the height of its header and rows, still scrolls them sideways together on the host's handle with the bar and its reserved strip only while the columns overflow, and lets a vertical wheel scroll the page around it. A grid that fits draws exactly as it does without the wrapper. The default mode is unchanged, so no existing grid moves; a product that keeps its own sideways viewport around a table in such a page replaces it with `GridOverflow::new(..).header(..).rows(..).content_height()`. See the design system.

* **Homebrew tap for macOS and Linux** — DBFlux installs with `brew install --cask 0xErwin1/dbflux/dbflux` and upgrades with `brew upgrade --cask dbflux`. On macOS the cask installs `DBFlux.app` into `/Applications` and removes its `com.apple.quarantine` attribute, because the app is not notarized and Gatekeeper would otherwise block it; on Linux it links the `dbflux` binary into Homebrew's `bin`. The tap is updated on every stable release; RC and nightly builds are not published there. See Installing DBFlux.
* **Toggle full screen command** — A new Toggle full screen command enters and leaves full screen for the focused window. It is bound to `Ctrl+Cmd+F` on macOS and `F11` on Linux and Windows by default, can be rebound like any other command, and is available from the command palette. It also works while typing in the sidebar search or the execution context bar: a global shortcut that starts with a function key now reaches those fields, as one holding `Ctrl` or `Cmd` already did, so a command rebound to a function key keeps working there too. See Keyboard Shortcuts.
* **Markdown documents and count histograms in Bolt** — `bolt::primitives::MarkdownView` renders a markdown document in the interface typography: headings that step down the token scale, prose on the interface face, code in mono on the raised fill, links in the link role and `MarkdownMetrics` between the blocks, selectable by default so a reader copies the text it draws rather than the source, on the pane's ground or inside a well. `bolt::primitives::TimelineHistogram` draws per-bucket counts as bars sized by their share of the busiest bucket, with the highlighted part stacked over the rest of its bucket and an optional swatch legend, in `DocumentMetrics::TIMELINE_*` sizes. Both are additions to the design system: no existing component changes behavior.
* **Zoom the whole interface from the keyboard** — `Ctrl+=` / `Cmd+=` makes the interface, editor and data grid text one step larger, `Ctrl+-` / `Cmd+-` one step smaller, and `Ctrl+0` / `Cmd+0` restores the default sizes; `Ctrl+Shift+=` and `Ctrl++` also make it larger. Each step moves the three font sizes from Settings → General by 1 px, keeping their relative sizes, and a size already at 8 or 32 px stays there while the others keep moving. The new sizes are saved like any other setting, so they survive a restart, and every window rescales at once. An open Settings window shows them in every font size field you have not edited, and its Save no longer writes the previous sizes back. The shortcuts work in the workspace window, including in text fields and the schema diagram, are listed in the command palette, and can be rebound in Keybindings. See Keyboard Shortcuts and Settings.
* **External secret providers over RPC** — Settings → RPC services has a third kind, Secret provider, for an external process that resolves secret references without copying them into the system keyring. DBFlux launches the provider when the service has a command, or connects to one that is already running, then negotiates the `secret_provider_rpc` 1.0 contract and checks its manifest: a provider with an unknown contract, an invalid manifest, no `GetSecret` capability, an unsupported protocol version or an id that is taken (including `aws-secrets-manager` and `aws-ssm`) is not registered, and drivers, auth providers and other secret providers keep working. A registered provider appears in the connection manager's value source picker under its own name; choosing it stores a `secret` reference with a locator and an optional JSON key. The provider can ask for the credentials of the connection's auth profile, and each request has a timeout of 15 s by default that the provider can lower or raise up to 60 s. Values are cached for the connection attempt for at most 300 s, or not at all when the provider asks, and a failed request drops that provider's cached values, so a provider that was locked again is asked on the next resolution. Values are never logged, audited, stored or exported. Provider error messages have control characters stripped and are cut at 512 characters, and each failure carries a correlation id; a provider must not put a secret in an error message, because DBFlux cannot detect one there. AWS Secrets Manager and SSM references are unchanged. See the Secret Provider RPC Protocol.
* **A form popover in the design system** — Bolt gains `composites::Popover`: a floating surface with a title, a body of fields and a footer of buttons, anchored to an element's bounds or to any rectangle in window coordinates such as a range of text inside a field. It flips above its anchor or snaps inside the window when there is no room, closes on Escape or on a click away and gives focus back to where it came from, can open on hover after 400 ms and close 120 ms after the pointer leaves it, and treats a click in a dropdown list opened from inside it as a click inside. Additive: no existing component changes behavior.
* **Secret files as a value source** — Any connection field whose source selector offers Environment Variable now also offers Secret File: the field holds `path` or `path#json_key`, for example `/run/secrets/db_password` or `~/.config/dbflux/db.json#password`, and DBFlux reads the file on every connect, so a file rotated by an atomic rename or a symlink swap applies on the next connection; switching database on an open connection reads only the password field's file again, and other file-backed fields keep the value resolved on connect. Only the reference is saved, never the file's content. Without a key the value is the whole file minus one trailing newline; with a key the file must be a JSON object and the top-level field a string, number or boolean. The path must be absolute or start with `~/`, and the file must be a regular UTF-8 file of at most 64 KiB, readable and writable only by its owner on Linux and macOS (`0400` or `0600`), and owned by the user DBFlux runs as; this owner rule applies to dotenv files too. A missing, locked or denied file fails the connection with an error that names the file and key but never its content, and DBFlux never falls back to a keyring password for that field. Files provisioned by sops-nix, secretspec or systemd credentials work as long as DBFlux can read them; those tools own and decrypt the files. See Connecting to a Database — Advanced Setup (#811).
* **Dotenv files as a value source, and clearer environment variable errors** — Any connection field whose source selector offers Environment Variable now also offers Dotenv File: the field holds `path#KEY`, for example `~/.config/dbflux/prod.env#DB_PASSWORD`, and DBFlux reads that key from the file each time it connects, so a rotated file applies on the next connection. Only the reference is saved, never the value. The path must be absolute or start with `~/`, and the file must be a regular file of at most 64 KiB and 1024 entries, readable and writable only by its owner on Linux and macOS (`chmod 600`). A missing file, a denied read, a file open to other users, a malformed line (reported by number), a missing key and an empty value each fail the connection with their own error, which names the file and key but never a value, and DBFlux never falls back to a keyring password for that field. An environment variable source now fails when the variable is set to an empty string, where it used to pass an empty value, and reports a non-Unicode value as such instead of as not set. The source selector shows where an environment or dotenv value is read from under the password field. See Connecting to a Database — Advanced Setup.
* **Custom endpoint for AWS Secrets Manager and SSM value sources** — AWS SSO and AWS Shared Credentials auth profiles have an optional Endpoint URL, so `${secretsmanager:...}` and `${ssm:...}` value sources can reach LocalStack or a VPC endpoint. DBFlux writes it to a `[services]` section of `~/.aws/config` that the profile references, so only Secrets Manager and SSM use it: DynamoDB, S3, CloudWatch and other services keep their default endpoints. A `[services]` section that other profiles also reference is left untouched and the profile gets its own copy. Clearing the field removes the endpoint. Editing a profile in Settings no longer flattens indented sub-properties in its `~/.aws/config` section. See Connecting to a Database — Advanced Setup.
* **AWS Secrets Manager and Parameter Store browser** — A new AWS Secrets connection, authenticated with an AWS profile or SSO auth profile or with static keys, shows Secrets Manager and Parameter Store in the sidebar. Each store opens a listing paged on the server side, with search by name, and Parameter Store paths such as `/app/prod/db` are browsed one level at a time or as a flat list. Selecting a secret shows its details: name, ARN, description, KMS key, type and tier, dates, rotation, versions and tags. Listing and details never read a value. Retrieve value (`v`) reads it on request and records an audit event that holds the version but never the value; key/value JSON secrets show as a table, other text as plaintext and binary secrets as base64, each value masked until revealed and copyable. Secrets owned by another service, such as RDS-managed passwords, are marked read only and say why, a secret scheduled for deletion shows its deletion date, and a missing `kms:Decrypt` permission is reported as an error, never as an empty value. This release is read only: creating, editing, deleting, restoring, versions and rotation come later. See the AWS Secrets driver page.
* **Foreign-key labels and referenced-row navigation in the data grid** — The row inspector lists a row's foreign keys in both directions under References. An outgoing single-column foreign key names the table it points at and that row, by its readable label once resolved ("María López · #8"), or by its key until then; clicking it opens the referenced table on that row: DBFlux reuses the table's existing tab — opening one if none is open, and opening a new one instead when that tab runs a query applied from the query builder, which keeps its query — and replaces its filter with a primary-key equality, so the referenced row is the one in view, and **Go to referenced row** in the inspector's Toolbar entry does the same for the grid cursor's cell. Incoming entries name the tables that hold foreign keys pointing at the inspected row and count how many of their rows reference it; they are informational. Foreign-key cells can show the same referenced-row label next to the id with **Show referenced-row labels in foreign-key cells** in Settings → General → Data grid, which applies to pages loaded after it is saved; the row inspector resolves references regardless of it. Labels are fetched in batches, one `IN (...)` lookup per chunk of 100 keys on SQLite, PostgreSQL, MySQL/MariaDB, SQL Server and Turso, and applied to the grid in a single pass per round. See Working with Results.
* **Read-only profiles also cover the SQL editor and MCP** — On a connection whose profile is set to read-only, the SQL editor refuses a statement that would change data or schema, with an error that names the setting, before any dangerous-query confirmation. MCP calls above the `read` class are denied with the error code `connection_read_only` before policies are evaluated, so no policy, role or approval allows them, `request_execution` is refused, and the denial is audited. Read statements and read tools still run. The editor classifies statements from their text, so functions with side effects called from a `SELECT` are not caught. The MCP server reads the setting on every call, so a change applies without restarting it, and a connection whose setting cannot be read is treated as read-only. In the app, switching the setting on applies at once to an open connection, and a save made while a connection is being opened applies to that connection; switching it off takes effect after reconnecting. See Connecting to a Database — Advanced Setup and the MCP integration guide.

### Fixed

* **SQL Server: opening a table after the session dropped no longer fails with a broken pipe** — When the server, a NAT gateway or a firewall closed an idle SQL Server session, the next action failed with `I/O broken pipe` ("Failed to load the table details") and kept failing until you reconnected by hand. The driver now enables TCP keepalive on the session so idle connections stay open, recognizes a dropped session, and opens a new one on the next use with the active database restored. Metadata reads (databases, tables, views, table and view details, schema types, indexes, foreign keys and routines) retry once on the new session, so the table opens, and row edits, browsing and counting open the new session before they run once a previous call has detected the drop (if nothing detected it yet, the first operation fails and is not replayed); recovery is serialized so concurrent callers share one session. A query you run is never retried, because the server may already have run it: its error is shown and the next query reconnects. Any open transaction, temp table or `SET` option of the dropped session is gone. See the SQL Server driver page (#1302).
* **Secret store: a confirmed delete or restore ends only when the listing and the describe both agree** — A scheduled delete that the store answered without a date is now confirmed too. The confirmation no longer ends on the first read that agrees, so a stale listing after an agreeing describe (or the reverse after a restore) cannot re-enable retrieval and writes or hide Restore. The rows the view keeps, the selected row included, are conformed to the confirmed state, a confirmation is dropped when the profile's connection session changes, and a retrieval that finds the connection gone reports it without recording an audit event against an empty driver id.
* **Secret store: only the rows the listing keeps count for a confirmed deletion** — A listing page that repeated a secret with a different deletion state was observed with the discarded duplicate, so an agreeing describe could end the override on the wrong state. The override now sees the rows the listing retained.
* **Secret store: the confirmed deletion follows each source's latest read** — The listing and the describe each count by their latest read of a confirmed secret, so a read that disagrees after an agreeing one takes the agreement back, and only a read issued after the write counts: the copy of a row the selection brings along and the rows a failed reload retained are no longer read as the listing agreeing. A session change also drops the row and the cached summary that were conformed to the dropped confirmation, so the previous account's deletion date does not outlive it. A scheduled delete the store answers without a date toasts that the deletion is scheduled instead of that the secret was deleted.
* **Secret store: a delete or restore the view confirmed outranks lagging reads** — The services' reads are eventually consistent, so a listing or describe taken right after a delete can still say active, and one taken right after a restore can still say scheduled. The deletion state a write confirmed in the view now stands for that secret (blocks, Restore, history) until a read agrees with it or the user refreshes, which believes the store. A restore or a scheduled delete whose only loss is its audit row counts as confirmed; a delete in that case shows "Deletion scheduled" with no date. An active listing row also reconciles stale details for a store without a version history. Retrieve value stays disabled without a connection, but the command and the menu entry now say the connection is unavailable.
* **Secret store: a scheduled deletion shows only what the store knows** — Secrets Manager reports one date for a scheduled deletion, the day it takes effect. The banner and the details no longer read it as the moment the deletion was requested: a secret deleted with a 7-day window showed "deleted on" the effective date with a "0 day recovery window". They now show that date as "Deletes on" and add the deletion moment and the window only for a store that reports them.
* **Secret store: a disconnect drops the retrieved value, and the shared view keeps its state honest** — A retrieved value is dropped when the profile disconnects, and a retrieval that lands after the disconnect leaves no value; a stale retrieval that is discarded redraws the section instead of leaving it on "retrieving". The retrieval's audit event names the driver of the session that was read. The Versions table highlights the version of the value on display, a store without a version history keeps saying so for a secret scheduled for deletion, and a confirmed restore, or a listing that shows the secret active, lifts the deletion from the guards at once so Retrieve value, the writes and the history resume without waiting for a read that may fail.
* **Secret store: a retrieved value belongs to the session it came from** — A value, and the editor built on it, are accepted only for the connection session they were read from. A retrieval that lands after the connection was replaced is dropped instead of shown, a loaded value is dropped when the session changes (unsaved editor text stays, still bound to its own session, and cannot be saved into the new one), and Edit value no longer binds the editor to whichever session is live. A save that completes on a replaced session leaves the new session's value and the editor's text alone and says where the write went. The editor's save also waits for a region switch before it reads the connection. A value retrieved as current keeps the version the store served, so a later rotation shows it as the older version with its banner and Back to current.
* **Secret store: reopening New secret in the same update keeps the form** — Closing the New secret dialog and opening it again before the first close was delivered cleared the new form and left an open dialog with no modal drawn. A close now only clears the form it belongs to.
* **Secret store: the tag and rotation dialogs keep their fields while a save is in flight** — The fields, the Add and Remove buttons and the rotation switch are locked from the moment Save is pressed until the store answers, so an edit made during a slow save is no longer discarded when the landing closes the dialog.
* **Secret store: the history follows the deletion state the store reports** — Scheduling a deletion no longer asks for the secret's history with the row the write outdated, and a describe that shows the secret active again (a restore whose listing reload failed) brings the history back. A scheduled secret selected with no connection reports the missing connection like the other paths. A history failure still shows inside the Versions section with no toast, and is now recorded in the notification center, the error badge and the audit trail like any other failure.
* **Secret store: a secret scheduled for deletion does not load its history** — Selecting a secret whose deletion is scheduled asked the service for its version history, which the service refuses, and the failure toast covered the Restore button. The Versions section now says the secret is scheduled for deletion and that restoring it brings the versions back, and the history is listed again once the restore reaches the listing. A history that fails for any other reason shows in the section instead of raising a toast.
* **Secret store: a rotation follow-up is forgotten once it finishes** — The document kept one entry per rotated secret for as long as it stayed open. A follow-up now removes its entry when its schedule ends, unless a newer rotation of the same secret already replaced it.
* **Secret store: a rotation follow-up is only superseded by the same secret** — After Rotate now, the pane reads the secret again a few times while it stays selected. The schedule was shared by the whole document, so rotating a second secret cancelled the first one's pending reads, and reselecting the first left its rotation status and history stale. Schedules are now kept per secret (store and name), and only a newer rotation of the same secret takes over.
* **Secret store: second review round for the write UI** — A second editor save is refused while one is pending, even from a new editor opened after the first was cleared, so the first answer cannot release the guard under it. A store that declares tiers but no value types shows no empty type group and sends no value type. `b` follows the history's newest-first order when versions have no dates. Overlapping rotations share one follow-up schedule, the latest one, instead of reading the secret and its listing twice as often. The documentation now says that the row menu offers Retrieve value, not Edit value, while a value is not loaded.
* **Secret store: review follow-ups for the write UI (editor, rollback, create, docs)** — An editor save that is still in flight keeps blocking action writes after a refresh or a reselection cleared the editor, and releases them only when the store answers, so a description rewrite cannot race the save and restore the old value. A write whose connection has no such store is recorded as a failed attempt of that operation, with the secret and the connection, and the error points at that row. `b` rolls back to the most recent version created before the current one, so after V3 → V1 → V2 it names V1, never the newer V3. Confirming Edit tags no longer closes an unchanged value editor, so a rejected tag write leaves it open; the operations that may rewrite the value still close it. A create that finishes after the user navigated or selected something else refreshes the listing and leaves the newer selection, its details and its value alone, and does not select a secret outside the listing in view. A live connection with no loaded details session reloads the selection's details, unless a write is in flight. A parameter created from the root in Tree mode below the top level moves to its parent path, so its row shows. A started rotation whose audit event was lost is read again at 3, 10 and 30 seconds like any other. The create dialog's types and tiers come from the store's declaration (`SecretStoreDescriptor::create_choices`) instead of constants in the interface: Parameter Store declares the same types, tiers and defaults as before and Secrets Manager declares none. The documentation now says that Edit value and a version in the history also read a value, that confirming a Parameter Store description edit reads it again inside the driver, that a write has an audit record only while auditing is on and recording succeeds, and that a secret scheduled for deletion refuses every write except Restore.
* **Secret store: roll back skips a version staged by an unfinished rotation** — Version history rows carry `is_pending` (set by the Secrets Manager driver for a version holding the pending stage). That row's Roll back button is disabled with the reason in its tooltip and accessible name, `b` picks the newest version that can be rolled back to and says why when none can, and the keyboard documentation now says `e` retrieves the value first when it is not loaded.
* **Secret store: review fixes for the write UI** — A created secret shows up selected even when the name filter or the listed level would hide it (creating clears the filter and moves a parameter's path to its level), and the create form is locked while it is sent. Edit rotation waits for loaded details. A refused menu write returns the keyboard to the document, and the menu's highlight stays on a real row when its entries shrink. `e` on a value that is not loaded retrieves it and opens the editor, like the pane action. A started rotation is read again at 3, 10 and 30 seconds while it stays selected. A failed reload no longer asks for the old next page, and the selected secret's pane survives a reload whose pages do not hold its row.
* **Secret store: writes follow the session and the editor** — A write that finishes after the connection was replaced reports its outcome and clears the in-flight state without touching the document. A write dialog about an existing secret opens only over details read from the live session; after a same-region reconnect the document reads the selection again on its own, so Restore and the dialogs do not keep refusing. Edit value neither opens nor saves while an action write is in flight, an action write waits for an editor save, and an unchanged editor closes when an action write starts, so a description rewrite cannot race a value save or discard a draft. A write whose connection has no such store is recorded as a failed attempt of that operation on that secret, and the error the user sees points at that audit row.
* **Secret store: restore and the editor follow the session and region guards** — Restore is refused, with the connection-replaced message, when the details it acts on were loaded from another session, and Edit value does not open while a region switch is reconnecting. The documentation now says the value editor's Save is a button, not a dialog.
* **Secret store: roll back waits for a write and for the history** — Roll back no longer opens while another write is in flight, and `b` while the version history is still loading says it is loading instead of claiming there is no earlier version.
* **Secret store: Rotate now asks first** — Rotate now wrote on one click and moved the live credential. It now opens a confirmation that names the secret and says the rotation function runs now and creates a new version that becomes current when the rotation finishes. Restore, which only cancels a scheduled deletion, stays one click, and so does the value editor's Save, which is a button; the documentation now says that every other write asks first.
* **Secret store: the details pane scrolls above its action bar** — At the default window height the details pane did not scroll and the bottom action bar covered the end of it, leaving Edit rotation, Rotate immediately and Edit tags unreachable by mouse. The sections now scroll inside a viewport that ends where the bar begins, with their own scrollbar, and the position resets when another secret is selected.
* **Secret store: a write dialog is pinned to the session and secret it was opened on** — The delete, tags, description, rotation and create dialogs kept working after the connection was replaced (a region switch or a reconnect), so confirming wrote to the new session. A confirm now refuses when the connection is not the one the dialog opened on, writes nothing, closes the dialog and reports it once. Moving to another secret, or reloading the listing, closes an open dialog, so a dialog can never act on a secret other than the one it names.
* **Secret store: write dialogs and the versions table at the default width** — The Versions table no longer wraps its Staging labels header or lets the label chips run over the Created date at the default pane width: Roll back is an icon button named by its tooltip, and the chips stay inside their column. Rotate now is drawn disabled, with the reason in its tooltip and accessible name, while a secret's rotation is off, instead of refusing after the click. The delete confirmation's placeholder is a short hint instead of the secret's name, which read as pre-filled text, and the roll back dialog's effect line wraps inside the dialog.
* **Secret store: a padding-only dotenv line keeps the value a dotenv** — A multi-line value such as `A=1` followed by `PAD==` read as text, because a line whose value is only `=` characters was taken for a split base64 token. Only a value that is one bare token (`YWJj==`) reads as base64 now; among other lines such a line is an assignment, so the value shows its dotenv chip.
* **Secret store: a write reloads every page of the listing** — The listing reload that follows a roll back, delete, rotation, tag, description or create edit kept only the first page of a paged store, because the follow-up pages were counted against the rows it replaced. It now loads every page, as the first load does.
* **The seam between the sidebar and the document resizes the sidebar** — The sidebar's resize handle was a 7 px strip inside the sidebar island, so only its last few pixels started a drag and the desk gutter next to the document did nothing. The handle now covers the island's last 13 px and the gutter after it, and a thin line marks it while the pointer is over it or a drag is running. Rows in the tree outside that band behave as before. Closes #1269.
* **A double click on a connection connects once** — Double-clicking a connection in the sidebar could start a second connect while the first was still in flight, and the second one raised the error toast "Connection already pending". A connect requested for a profile that is already connecting, from a double click, a repeated Enter or a menu, is now treated as already connecting: no second attempt and no error toast.
* **Secret store: review fixes for the editor and the footer** — A history reload that follows a save no longer reports a lost connection the editor already reported. While the current version is unknown, a retrieved version is named with Back to current but is no longer called "not the current version". A region list that loads empty keeps the configured region as a plain chip. The footer's key hints are measured again when the interface font size changes, so a hint dropped at a large font returns at a smaller one.
* **Secret store: the editor footer shows a short version id** — The value editor's footer printed the full version id of a secret, which wrapped the footer onto a second line that began with a stray separator. It now shows the short form the versions table uses (the first 8 characters and an ellipsis, `v3` for a numeric version) with the full id in the tooltip and the accessible name, and the footer wraps between groups, so no line starts with a separator.
* **Secret store: the footer key hints no longer overflow a narrow listing** — At the narrowest document width the footer's key hints ran past the listing's right edge. They now give way by priority as the footer narrows: filter first, then copy ARN, then up, and never open or retrieve, and a hint is dropped whole instead of being cut mid-chord. A dropped hint stays reachable from the pane actions menu.
* **Secret store: the identity and footer summary stay visible at the minimum width** — At the narrowest document width the connection and store name in the header, and the summary in the footer, shrank to nothing, so their text and tooltips were unreachable. Each now keeps its icon and a few characters before the ellipsis, and the full text shows on hover. The shrink order is unchanged: search first, then the path, then the identity down to that minimum, with Refresh and the region chip in view.
* **Secret store: refresh, region and copy guards** — Pressing the Copy ARN shortcut while a parameter's details are loading, after they failed, or when the store reports no identifier now says why it cannot copy, in the words the row menu uses, instead of doing nothing. Refresh stops before it asks for the regions again when the value editor holds unsaved text, so it no longer starts a discovery it cannot follow with a listing. The Region pane action is enabled only when the connection listed at least one region. The documentation now says that each failed region discovery logs a warning, not that the denial is logged once.
* **Secret store: editor gutter while scrolling and the version banner without a known current** — In the value editor, scrolling a long value no longer moves the line numbers and the changed-line tint away from their text lines (the gutter took the scrolled text origin as its own offset and shifted twice), and the first frame, before the textarea reports its bounds, puts them at the textarea's padded text origin instead of its top edge. In the details pane, an older version loaded while the current version is unknown, for example after a connection change left the history unlisted, still names its version in the banner and keeps Back to current. A history reload the document runs on its own after a connection change no longer reports a missing connection the editor action already reported, while a listing the user asks for still does.
* **The secret list matches its design, and a missing region list stays quiet** — Opening a Secrets Manager or Parameter Store document on a store that cannot list regions (LocalStack without EC2, or an IAM user without `ec2:DescribeRegions`) no longer raises an error toast or puts red text in the header: the document shows the configured region as a plain chip and offers the dropdown only when a region list is available. Each failed discovery attempt logs a warning, including the ones Refresh starts, and Refresh asks for the regions again, so granting `ec2:DescribeRegions` brings the dropdown back without reopening the document. The Rotation column shows chips ("Every 30 days" in the success tone, a neutral "Off"), Last changed reads "Oct 1, 03:12" with the year only outside the current year, the footer hints name what Ctrl+C does (copy ARN) and a Parameter Store footer counts "2 paths · 7 parameters loaded under /app/prod/shop/" (page counts, not totals). As the header narrows, the search field shrinks first, then the path (clipped, with the full path in its tooltip); Refresh, the region chip and the store name keep their width. The status bar uses the same counts and nouns as the footer, and a Parameter Store version reads "v3".
* **The secret details pane matches its design** — The pane has a header with the secret name and its Copy name and Close buttons (open in a tab comes with the document per secret). A value that is not loaded is a card with a lock, an explanation and a compact Retrieve value button instead of a full-width bar. A value that is not a one-level JSON object shows the two-tab Key/value | Plaintext control with Key/value muted and the reason in its tooltip, replacing the disabled bar and the paragraph. A chip beside VALUE names the kind of a retrieved value from its content (`dotenv · 9 lines`, `JSON · 6 keys`, `text · 1 line`) and never holds the value. Tags are `key=value` chips in a wrapping row, and the Version row of a numbered version reads `v3`. The JSON key/value view still masks every key. Last retrieved is a date, because AWS reports it rounded down to the day and a local time of day could read earlier than Created, and Reveal all, Copy and Edit value share one row at the default pane width. Closing the pane while the value editor holds focus hands focus back to the document, and a dotenv value that starts with `=` (`PASSWORD==secret`) still reads as dotenv.
* **Value editor review fixes** — Ctrl+S keeps saving while focus is in the editor's Find input, and Ctrl+F (Cmd+F on macOS) opens the value's Find instead of the secret-name search while the editor has the keyboard. The modified chip, the change markers and the changed-line count follow what Save would write, so indentation that Formatted added is not a change; separate edits are counted separately. The gutter and the change tint follow the text when the Find panel pushes it down, and draw only the visible rows and are clipped to the editor, so a long value no longer slows typing or paints over the footer, and the first frame uses the textarea's rounded line height. The Formatted hint describes both stored layouts, and the driver documentation qualifies the audit guarantee and the Raw and Formatted save rules and uses the localized control names.
* **JSON key/value secrets can be edited** — Edit value was missing for the most common Secrets Manager value, a JSON object of credentials, in both the Key/value and Plaintext views. It is now offered there like for any plaintext value (button, row menu, `e` and the pane action): the editor opens on the stored text in Formatted, the JSON validity check applies, Save writes the text of the mode being edited (Raw verbatim; Formatted puts a value stored on one line back on one line and writes a multi-line value as edited), and after a save the Key/value view shows the new pairs, masked again. Binary values, secrets managed by another service and secrets scheduled for deletion stay read only.
* **The value editor keeps the keyboard when focus returns** — After Escape left the secret value editor, clicking back into it did not restore its key context until the next keystroke, so Ctrl+S in that window did nothing. The context now follows the editor's focus, so a click or any focus change brings Save's chord back at once. The caret column in the footer counts characters (Unicode scalar values), so `ñ` and an emoji each take one column; a letter written with a combining accent counts as two.
* **Ctrl+S saves the value editor** — Save as new version never answered Ctrl+S (Cmd+S on macOS) since the editor was added: while editing, the document reported the results key context, where the chord is unbound, so the key did nothing. The document now reports the text-input context while the editor holds the keyboard, where Save is bound, so Ctrl+S saves, bare letters such as `e`, `j` and `k` type into the text instead of triggering row commands, and Escape still leaves the editor.
* **Scrolling an open dropdown no longer drags the highlighted row** — The wheel over an open `Dropdown` menu scrolled the list, moved the highlight one row and re-anchored that row to the viewport edge, all at once, so the highlight appeared pinned while the rows streamed past, and on a trackpad it moved against the scroll. The wheel now scrolls the menu only; the highlight moves with the arrow keys, Page Up/Down and the pointer, as in `MultiSelect`. About sixty call sites share the control. See Keyboard Shortcuts.
* **A focused field keeps the panel shortcuts' letters** — The results, audit and inspector contexts bound bare printable keys at the window root, and a text input binds no printable key of its own, so the character was taken before the field saw it whenever the panel did not route that field to its text-input context: `r` renamed a row and `t` cycled the view in a query builder rail row, whose focus events are deliberately ignored, and in the aggregate pipeline editor, which only subscribes to changes. A binding on a bare printable character or on Space now also requires `!Input` in those three contexts, decided where the layer's predicate is resolved, so a binding added later is covered without repeating the gate. Everything a field does not consume keeps working from it — F5, the arrows, Enter, the function keys, Alt+H / Alt+L and the Ctrl chords, except the ones the input claims for itself such as Ctrl+J, Ctrl+K and Ctrl+Z. The four query bar slots of a document collection keep working as they do since #1234, and the panel shortcuts return as soon as the field loses focus (#1266).
* **Secrets Manager search finds a word anywhere in the name** — The store search sent the typed text to `ListSecrets` as a `name` filter, which matches only the beginning of the full secret name and is case sensitive, so `/team/b2back/stage/env` was not found by `b2back` or `STAGE`. The search now uses the `all` filter: Secrets Manager splits names, descriptions and tags into words and matches each word by prefix, ignoring case, so a word in the middle of a path finds the secret, and a typed prefix still matches as before. A fragment inside a word is still not matched: the service has no substring filter, and DBFlux does not download the whole listing to filter it on the client. An endpoint that does not implement the word filter, such as LocalStack, matches a name prefix instead, so search there works as it did before; and a search that matches nothing is asked once more with the old name filter, so an endpoint that ignores the word filter altogether still narrows a search rather than showing nothing. See the AWS Secrets driver page.
* **The Linux AppImage starts on distributions newer than Ubuntu 22.04** — Since 0.9.0 the AppImage shipped its own copy of the C++ runtime (`libstdc++`, `libgcc_s`) from Ubuntu 22.04 and loaded it ahead of the system's. The system's Mesa Vulkan driver loads that same runtime, and on a distribution whose Mesa was built with a newer GCC, such as Fedora 45, the driver failed to initialize, no GPU was found and DBFlux panicked at startup. The AppImage now uses the system's C++ runtime, like it already does for glibc and the GPU libraries, and its build fails if either library is bundled again. When the main window cannot be opened, DBFlux now prints the error and a hint to check the Vulkan driver, and exits, instead of panicking (#1248).
* **A locked system keyring is reported instead of hiding saved passwords** — When the system keyring was locked, reading a saved connection password failed and DBFlux treated it as if no password was saved: the edit dialog showed an empty password field, connecting tried to authenticate without a password, and duplicating a connection produced a copy without its password. A keyring read failure is now an error. Editing the connection reports it and the password field says the saved password could not be read, connecting fails with the keyring error, and duplicating the connection is refused. Saving the edit dialog after a failed read never deletes the saved password, so unchecking Save or changing the password source cannot remove an entry the dialog never saw. The edit dialog also reads the keyring in the background, so it opens without waiting for a locked keyring and the password field fills in once the read completes. SSH secrets in the edit dialog get the same handling: the inline tunnel's secret and the selected SSH tunnel profile's secret are read in the background, a failed read is reported once, and saving never deletes an SSH secret the dialog has not read. Save and Test Connection pressed while those reads are pending wait for them and then run, and the saved password never fills a field the user edited meanwhile or a password field whose source is no longer Literal (#1251).
* **Bolt: Escape closes a popover the host binds, and dropdown rows have ids** — A `Popover` closed on Escape only through a key listener on its own frame, so a host keymap that binds Escape to one of its actions — a text field's cancel, a shell-wide cancel — had the action dispatched first and the popover stayed open. The frame now answers the product's cancel action where it sits on the dispatch path, the way a `Dropdown` does, and catches a raw Escape before anything inside the body sees it; closing hands focus back to the trigger even when the body focused a field of its own. Each row of an open `Dropdown` menu carries an id derived from the dropdown's id and the row index (`<id>-item-<n>`, with `<id>-menu` and `<id>-menu-rows` for the list), so a test or automation picks a row by name instead of by position. See the design system guide.
* **Typing in a document collection's query bar enters text** — Clicking into the filter, project, sort or limit field of a document collection's query bar left the grid's single-key shortcuts active, so each letter ran a shortcut instead of reaching the field. The first click into the document area after using the sidebar refocused the document container and took the keyboard back from the field it had just focused, which left the filter, the field most users click first, impossible to type into. A focused query bar field now keeps the keyboard however it got focus, and the grid shortcuts return once it loses focus (#1234).
* **The row inspector keeps its width across restarts** — Resizing the row inspector kept the new width only until DBFlux quit, because the width was never written to the settings database. It is now saved with the general settings, so the inspector opens at the width it was last resized to (#1228).
* **Saving general settings no longer blocks the window** — Settings → General Save, the interface size shortcuts and resizing the row inspector wrote the settings database on the UI thread, so a busy database could freeze input and drawing for up to 5 seconds, and holding `Ctrl+=` wrote once per key repeat. Changes now apply at once and are written in the background by a single writer that keeps only the latest pending change, so holding a shortcut costs a few writes and an older value never lands after a newer one. Save shows its success message once the change is on disk. A failed write is reported, and the change stays applied until DBFlux quits instead of being dropped from the session; save again to keep it. A change still pending when DBFlux quits is written before it exits, and a failure there is still recorded in the audit log. See Settings (#1226).
* **Grid export says it writes the loaded rows, and tables and collections can export every row** — Export and copy from the data grid wrote only the rows currently loaded, under labels that did not say so. They now read Save loaded rows as file and Copy loaded rows to clipboard, and the toast gives the row count. A table or collection also offers Export all rows to file (CSV or one JSON object per line), which reads it again page by page with the grid's filter, sort and column selection and streams it into one file as a cancellable task. A table shown through the query builder or a relational filter pages that same query, within the query's own offset and limit. A document collection exported as JSON keeps every field of every document; as CSV it keeps the columns of its first page and warns about fields that only later pages carry. Query results and nearest-neighbor searches keep the loaded-rows export only.
* **Max concurrent background tasks describes what it limits** — The setting was described as a cap on all background work. Only connection and schema tasks count toward it (connects, disconnects, connection hooks, database switches, schema loads, refreshes and drops, and key-value scans), and at the cap only new connects, database switches, schema and table-detail loads and key-value pages are refused; queries, data-grid loads, exports, dashboards and mutations never checked it. Settings → General now says so under the field, and the settings documentation states the real scope.
* **Closing the last tab keeps the keyboard working** — Closing the only open tab, for example with `Cmd+W` or `Ctrl+W`, left keyboard focus nowhere, so sidebar navigation and shortcuts stopped responding until something was clicked. Focus now moves to the sidebar when the last tab closes from a focused document. A tab that closes while focus is elsewhere, such as a save-and-close that finishes while the tasks panel is focused, leaves focus where it is.
* **Foreign-key labels distinguish referenced columns** — Foreign keys into different columns of the same table no longer share a cached label when their key values match. The grid and row inspector resolve each reference independently, while copying and editing retain the original key value.
* **No false syntax error on `ON CONFLICT` targets** — The SQL editor marked the conflict target of a PostgreSQL `INSERT ... ON CONFLICT`, such as `ON CONFLICT (id) DO NOTHING`, as `Unexpected: (id)`, although the statement is valid. A column list, an index expression, an index predicate and `ON CONSTRAINT name` between `ON CONFLICT` and `DO` are now accepted. An `ON CONFLICT` without a `DO` action, or with a target that is neither parenthesized nor `ON CONSTRAINT name`, is still reported. A backslash-escaped quote inside a PostgreSQL `E'...'` string no longer ends the string for the editor's checks.
* **Cancelling a query from Background tasks releases the editor** — A query cancelled from the Background tasks panel stayed shown as running in its SQL editor until the database answered, which for a statement waiting on a lock could be never. The editor now leaves the running state as soon as the task is cancelled, as cancelling from the editor already did, and the cancellation is still recorded in the audit log when the driver call returns. A query cancelled before it was sent to the database is no longer sent.

## [0.9.1] - 2026-11-15

### Fixed

* **Grid export says it writes the loaded rows, and tables can export every row** — Export and copy from the data grid wrote only the rows currently loaded, under labels that did not say so. They now read Save loaded rows as file and Copy loaded rows to clipboard, and the toast gives the row count. A table also offers Export all rows to file (CSV or one JSON object per line), which reads the table again page by page with the grid's filter and sort and streams it into one file as a cancellable task. Query results, collections and tables shown through the query builder, a relational filter or a nearest-neighbor search keep the loaded-rows export only.
* **Closing the last tab keeps the keyboard working** — Closing the only open tab, for example with `Cmd+W` or `Ctrl+W`, left keyboard focus nowhere, so sidebar navigation and shortcuts stopped responding until something was clicked. Focus now moves to the sidebar when the last tab closes from a focused document. A tab that closes while focus is elsewhere, such as a save-and-close that finishes while the tasks panel is focused, leaves focus where it is.
* **No false syntax error on `ON CONFLICT` targets** — The SQL editor marked the conflict target of a PostgreSQL `INSERT ... ON CONFLICT`, such as `ON CONFLICT (id) DO NOTHING`, as `Unexpected: (id)`, although the statement is valid. A column list, an index expression, an index predicate and `ON CONSTRAINT name` between `ON CONFLICT` and `DO` are now accepted. An `ON CONFLICT` without a `DO` action, or with a target that is neither parenthesized nor `ON CONSTRAINT name`, is still reported. A backslash-escaped quote inside a PostgreSQL `E'...'` string no longer ends the string for the editor's checks.
* **Cancelling a query from Background tasks releases the editor** — A query cancelled from the Background tasks panel stayed shown as running in its SQL editor until the database answered, which for a statement waiting on a lock could be never. The editor now leaves the running state as soon as the task is cancelled, as cancelling from the editor already did, and the cancellation is still recorded in the audit log when the driver call returns. A query cancelled before it was sent to the database is no longer sent.
* **A Wayland window keeps drawing when the compositor withholds frame callbacks** — On Hyprland, a window on a hidden workspace or behind the lock screen stopped laying out, painting and updating its accessibility tree, and could show a stale frame after unlock. The window now keeps rendering on a timer while frame callbacks are withheld, skips presenting until the compositor repaints it, and redraws as soon as it does (#1242).
* **A double click on a connection connects once** — Double-clicking a connection in the sidebar could start a second connect while the first was still in flight, and the second one raised the error toast "Connection already pending". A connect requested for a profile that is already connecting, from a double click, a repeated Enter or a menu, is now treated as already connecting: no second attempt and no error toast.
* **SQLite completion no longer offers `public.<table>` after a query runs** — Running a query no longer leaves a schema-qualified copy of each table it reads in the completion list of a SQLite or Turso connection, so completion offers `users` and never `public.users`, which SQLite rejects with `no such table`. When neither the query, the cached table nor the editor names a schema, the check that runs before a query now lets the driver use its own default schema instead of `public`, so a SQL Server or DuckDB table it reads is looked up in `dbo` or `main` (#1029).
* **DuckDB keeps the Init SQL catalog after a reconnect** — A `USE` in a DuckDB connection's Init SQL applied only to the first connection: after a refresh reconnected while an editor session still held the instance, queries ran against `memory` and failed with "schema ... does not exist". Every connection to the instance now switches to the catalog and schema the startup SQL left it in (#1188).

## [0.9.0] - 2026-10-27

### Added
* **JSON columns as documents on PostgreSQL** — A PostgreSQL table with a `json` or `jsonb` column offers a Document view next to the grid (the view switch in the filter row): each row opens as a document with its JSON values expanded into nested fields. The tree is read-only, and edits go through the grid.
* **TimescaleDB hypertables open as time series** — A PostgreSQL table that TimescaleDB made a hypertable opens with a chart over its time dimension next to the rows, the way an InfluxDB measurement does. On a server without TimescaleDB nothing changes.
* **Find similar rows on PostgreSQL vector columns** — A PostgreSQL table with a pgvector `vector` column offers Find similar rows (`Shift+S`, or the row menu) on the selected row: the grid shows the 10 rows nearest to it by that column, under the selected row pinned on top, ranked, with their distance in the first column. A bar in place of the filter row switches between L2, cosine and inner product, changes K and the vector column, and Back to table or `Esc` returns to the table page with its filter. Inner product shows the product itself, highest first, and a distance that is not a number shows a dash. The header and footer count the neighbors on screen. The selected row is left out by its primary key, rows without a vector are not listed, and the results are read-only. `halfvec` and `sparsevec` columns are not offered yet. See Keyboard.
* **PostgreSQL notices and warnings in query results** — Notices and warnings the server sends while a query runs, such as `WARNING: there is no transaction in progress` after a `COMMIT` outside a transaction or the output of `RAISE NOTICE`, now show with the result in the query editor: under the statement line of a result without rows, or in the footer of a result with rows. They were only written to the log before. They are not recorded in the audit log, since they can carry row values, and a failed query does not show them. See Running Queries.
* **Row limit for external RPC drivers** — Driver RPC 1.6 carries the editor row limit to an external driver that declares `REQUEST_ROW_LIMIT`, and the driver reports back whether it dropped rows, so editor queries and console commands on that driver keep at most the Editor row limit and the footer says when rows were left out. A driver that does not declare it, or a session that negotiated an older version, still runs the query without a limit. Only the primary result set crosses the wire. See the Driver RPC Protocol.
* **Every result set from external RPC drivers** — Driver RPC 1.7 returns all the result sets a statement batch or stored procedure produces on an external driver, not only the first, for editor queries, table and collection browsing, Explain and Describe. Each result set carries its own flag for rows the driver dropped. A driver or DBFlux build that negotiates 1.6 or older keeps the previous responses and the first result set only. See the Driver RPC Protocol.
* **Columns view for CSV and TSV files** — A delimited file gets a Columns view: one row per column with its inferred type (Integer, Decimal, Boolean, Date, Timestamp or Text), distinct values, share of empty values, and its range or most common values, from the rows already loaded. Profile whole file reads the whole file in the background, with its progress, and shows the figures for all rows. See CSV Files.
* **Columns and Partitions views for columnar tables** — A ClickHouse, DuckDB, Redshift or PostgreSQL table opens with a Data / Columns switch in its header, plus Partitions on ClickHouse (`Alt+L` / `Alt+H` step through them). Columns lists every column with its codec, size on disk, compression ratio, distinct values, nulls and range, as far as the source knows them, with sort, partition and distribution key badges, and a strip with the table's engine, keys, TTL, parts, rows and size. Every figure names its source and when it was read, and opening a table reads no more rows than before: Profile the first 1 000 000 rows (ClickHouse, DuckDB) reads data only on request and is recorded in the audit log. The Data view gets an N of M columns picker that queries only the chosen columns, keeping the primary key of an editable table, and on ClickHouse an estimate of what the next read costs, from `EXPLAIN ESTIMATE`. The column headers show the same badges, ratio and nulls. See Columns and Partitions.
* **DuckDB and DuckLake** — A new DuckDB connection opens a `.duckdb` file, or an in-memory database when the path is left empty, and can attach a DuckLake catalog (a local `.ducklake` file or a PostgreSQL, SQLite or MySQL catalog, with data on disk or in S3) that becomes the default database. Init SQL runs once when the database opens, for extensions, `CREATE SECRET` and settings. Every attached catalog is a database in the sidebar with its schemas, tables and views. Queries support parameters, several statements, the editor row limit and cancellation, grid rows can be edited, and MCP reads run in a read-only transaction that DuckDB enforces and may not read files or URLs through table functions named in the query (views and macros created earlier, and scalar functions added by extensions, are not checked). Table details show indexes, foreign keys and check and unique constraints. Within the app, tabs, the sidebar and the built-in MCP share one DuckDB instance per file, so DuckDB's file lock does not get in the way, and each editor tab runs in its own session, so an open transaction does not hold up the grid or MCP. See the DuckDB driver page.
* **Other occurrences of the selection are highlighted** — In the code editor, selecting text on one line paints every other occurrence of the same text on the visible lines with a dimmed selection color, as DBeaver and VS Code do. Matching is exact and case-sensitive. Whitespace-only and multi-line selections highlight nothing, and the highlight is off while the editor is not focused, while the find panel is open, and in masked inputs.
* **Vim text objects, line motions and repeat** — With Vim mode on, `d`, `c` and `y` take text objects: `iw` / `aw` and `iW` / `aW` for words, `i"` / `a"`, `i'` / `a'` and `` i` `` / `` a` `` for quoted text on the line, and `i(` / `a(`, `i[`, `i{` and `i<` for brackets, across lines and with a count (`ciw`, `ci"`, `d2i(`); Visual mode selects them too. New motions, also usable after an operator: `$`, `^`, `f` / `t` / `F` / `T` with `;` and `,`, `%`, and `{` / `}`; `0` now works after an operator (`d0`). `D`, `C`, `s`, `S`, `J` and `~` are added. In Visual and Visual Line mode, `p` replaces the selection with the clipboard and puts the replaced text on the clipboard, and `P` keeps the clipboard. `.` repeats the last change, including the text typed after it; `Ctrl+R` redoes; `Ctrl+D` / `Ctrl+U` move half the visible lines; `*` / `#` search the word under the cursor; `?` opens the find panel searching backward. See Keyboard.
* **Select an SSH tunnel host from your SSH config** — An SSH tunnel can reference a host from your `~/.ssh/config` by its alias instead of repeating the host, port and user by hand. The picker lists every `Host` with the user, host name and port it resolves to, and stores the alias rather than those values, so a later edit to your SSH config applies to the next connection without touching the profile. `Include`, `Match` and the `%h`, `%r` and `%d` tokens inside an `IdentityFile` resolve the way OpenSSH resolves them, and a key path left empty takes the key the host names. A host whose config needs `ProxyJump` or `ProxyCommand` is listed and reported rather than dialed around, and host keys keep being verified against DBFlux's own store, so the first connection to a referenced host still asks you to confirm its key. See Connecting to a Database — Advanced Setup.
* **Table aliases from SQL completion** — Accepting a table, view or CTE from SQL completion after `FROM` or `JOIN` inserts it with an alias built from the initials of its name, as DBeaver does: `access_control` becomes `access_control ac`. An alias already used in the statement, a reserved word or the name of a known table gets a number (`ac2`), a schema-qualified table is aliased by its table name, and no alias is added when one already follows the cursor or after `INSERT INTO`. The target of `UPDATE` and `DELETE FROM` gets an alias on PostgreSQL and DuckDB, and an `AS` alias on SQLite and Turso, the only form they accept; it stays bare on other databases. Column completion then offers `ac.` columns as for any alias. Settings → General → Editor turns it off or writes the alias with `AS`. See Settings.
* **Schema-first table completion** — On connections with schemas (PostgreSQL, SQL Server, Redshift, DuckDB), the SQL editor completes a table reference in two steps. After `FROM` or `JOIN`, typing `ra` offers the schema `raw` instead of every `raw.` table, and typing `.` after it lists that schema's tables. When the editor has a schema selected, its tables are also offered without a prefix, next to the schema names. Connections without schemas still list table names directly.
* **Show all databases per connection** — A Show all databases checkbox next to the Database field of the connection manager decides whether the sidebar lists every database on the server or only the one in the field. It is on by default, so existing connections keep listing every database. See Browsing the Schema.
* **Compact and Simple sidebar layouts per connection** — The connection manager's Main tab has a Navigator view choice for databases with schemas. Compact hides intermediate folders: the databases sit directly under the connection, and each schema lists its tables, views, routines and data types directly, while the instance views are grouped under one Instance folder. Simple shows only the databases, their schemas and each schema's tables and views, as DBeaver's simple view does. Advanced, the default, keeps the Tables and Views folders and the schema's types, indexes, foreign keys and routines. See Browsing the Schema.
* **SQL highlighting tells schemas, columns and aliases apart** — The SQL editor colors schema names, column names, table aliases and column aliases with roles of their own, in both themes. Keywords and functions are bold, and table and column aliases are italic.
* **Run the statement under the cursor** — `Ctrl+Enter` without a selection now runs only the statement under the cursor when the editor holds several `;`-separated statements, as in DBeaver. A cursor after a statement's `;` or in the blank lines below it runs that statement. Before, the whole buffer ran, after a confirmation, and running one statement needed a selection. To run every statement, select all (`Ctrl+A`) and press `Ctrl+Enter`. A buffer with a compound block, such as a procedure's `BEGIN ... END` body, still runs whole, so a statement inside the body never runs on its own. When the statement under the cursor only opens or ends a transaction (`BEGIN`, `START TRANSACTION`, `COMMIT`, `END`, `ROLLBACK`, `ABORT`) and the buffer holds other statements, the editor asks whether to run the entire script or only that statement, so a script wrapped in `BEGIN` / `COMMIT` no longer runs as a lone `COMMIT`, or leaves a transaction open behind a lone `BEGIN`. See Running Queries.
* **Fuzzy SQL completion** — The SQL editor's completion also offers tables, views, columns and keywords that contain the typed letters in order, not only those that start with them, so `messa` offers `alarm_message`. Fuzzy matches start once three characters are typed and are limited to the 50 best. Names that start with the typed text stay first and are not limited, and the matched letters are highlighted in the menu.
* **Toast timeout and a bounded notification stack** — Settings → General → Notifications sets how long a toast stays. Success and Info toasts close after it and Warning toasts after twice it, while an Error toast, and a toast with an action button or a progress bar, stays until it is dismissed; *Keep until dismissed* turns automatic closing off for every toast. Pointing at a toast holds its timer, which resumes when the pointer leaves. Toasts stack in the top-right corner of the document area and at most four show at once; older ones fold into an *N more* entry that expands or dismisses them together.
* **Font family and size settings** — Settings → General → Appearance can change the interface font and size, the editor font and size, and the data grid font and size. The interface size scales all interface text together with the rows, controls, icons and text fields that hold it, so larger text is not clipped. The editor size sets the editor line height, and the grid size sets row height, header height and automatic column widths, while columns resized by hand keep their width. The editor font also sets the monospace text in the interface, such as metadata, key hints and the console, and the grid uses the editor font unless it has its own. Families are picked from a searchable list of installed fonts. A saved font that is no longer installed stays selected in Settings: the interface and editor fonts fall back to the bundled fonts, and the grid falls back to the editor font. Sizes go from 8 to 32 px, and changes apply to every open window when saved, without a restart. See Settings.
* **Brazilian Portuguese interface** — DBFlux can be used in Brazilian Portuguese. It is picked automatically when the system language is Portuguese, and Language in Settings → General lists it as Português (Brasil). Anything not yet translated shows in English.
* **External scripts folders** — The Scripts view can list scripts from folders outside DBFlux's own scripts folder, such as a repository of SQL files shared across projects, without copying them. Add one with Add external folder in the Scripts view's + menu or Add external scripts folder… in the command palette. Scripts open and save in place, and creating, renaming, moving and deleting inside the folder work as in DBFlux's own folder. Press R on the folder to pick up changes made outside DBFlux; a folder that is moved or unmounted stays listed as unavailable, and Remove from sidebar forgets it without touching its files. See Browsing the Schema.
* **Native console** — PostgreSQL, MySQL, MariaDB, SQL Server, SQLite, Redshift, ClickHouse, Turso, MongoDB and Redis offer a console that runs one native command at a time and prints the result as text. It is docked under tables, document collections and the key-value browser (Ctrl+` shows or hides it), and Open console in a database's sidebar menu opens one in its own tab. Commands go through the editor's validation and dangerous-query confirmation, are recorded in the audit log, join the query history (Up and Down walk it) and complete like the editor. Drivers that enforce a row limit apply the editor row limit to console commands. See the new Console page of the documentation.
* **MCP `connect` reports the database context** — The `connect` tool now returns `current_database`, the database the session is on, and `databases`, the names of the databases available on the server. An AI client whose connection lands on a default or maintenance database can see that at once and pass `database` to the other tools, instead of querying a table that lives elsewhere and getting a "does not exist" error. Drivers without databases omit both fields.
* **MCP `list_tables` and `list_collections` can return names only** — Both tools accept `names_only: true` and then return `tables` as a list of name strings instead of one object per table, view or collection. An AI client that only needs the names gets a much smaller response on a database with many tables. Without the parameter the response is unchanged.
* **MCP read tools suggest names for tables and columns that are not listed** — When the driver fails a `select_data`, `count_records`, `aggregate_data` or `describe_object` call and the table or collection is not listed in the schema metadata of the database that was queried, the error now says where the name was looked up and lists the closest names ("Did you mean: users?"). It says "not listed" rather than "does not exist", because the connection may simply not have access to the table. If the call did not pass `database` and the server lists several databases, it also says the table may be in another one. On tables, a failed `count_records` or `aggregate_data` call with a misspelled column in `where` or `order_by` gets the closest column names, with the list of available columns when the table has 20 or fewer. On SQLite and Turso, which read an unknown quoted identifier as a string and so return no rows rather than an error for a misspelled column, `select_data` checks every column it names in `columns`, `where` and `order_by` against the table's column metadata before it runs, comparing names the way SQLite does (ASCII case folding only, views and generated columns included), and refuses an unlisted one with the same hint instead of running the query. Engines that fail on an unknown column run the call and get the hint after the failure. A pseudo-column the driver declares for the table, such as SQLite's `rowid`, MySQL's `_rowid` or PostgreSQL's `ctid` and `xmin`, counts as listed. A call without `joins` whose `columns` names one runs as a generated SELECT, the way a join does, so the value is returned (PostgreSQL system columns now decode instead of showing their type name); that SELECT accepts only the `where` operators a join accepts, plain ASCII identifiers, each column once and `asc` or `desc` as the sort direction. Without `describe_object` the refusal names no other column, and the check is skipped when the driver has no column metadata for the table. The hint is built from the schema metadata the driver exposes, so drivers that do not expose it return the original error, and it only includes names the client is allowed to list (`list_tables`, `describe_object`, `list_databases`). The engine's own error text is kept at the end.
* **MCP `select_data` joins tables** — `select_data` now runs the `joins` parameter it already advertised instead of rejecting it, so an AI client can read across related tables in one call: `inner`, `left`, `right` and `full` joins, with `where`, `order_by`, `limit` and `columns` able to name a column of any joined table as `table.column` or `alias.column`. It runs on connections whose driver declares join support and renders structured SELECT queries, and is tested on SQLite. Document, key-value and other drivers that do not declare it return an explicit error. The call is still a read under the same policies: the join condition accepts only column comparisons joined by `AND`, names must be plain identifiers, values are sent as literals, the generated query runs only if it classifies as a read, and it is recorded in the audit log. With joins, `where` accepts the comparison operators, `$in`, `$like`, null tests, `$and` and `$or`, and `$ilike` on drivers that declare it. A schema-qualified table is refused on connections that drop the schema from generated queries (SQLite, Turso) instead of reading another table, and an `order_by` direction other than `asc` or `desc` is refused. SQL Server runs joins too, with its row limit rendered as `OFFSET … FETCH`; the join tests run on SQLite. A call without `joins` behaves as before, unless `columns` names a pseudo-column such as `rowid`, which runs the same generated query.
* **CSV and TSV files** — A `.csv` or `.tsv` file opens as a table, from Ctrl+O (whose dialog gains a CSV / TSV filter), recent files, the Scripts view or `dbflux <file>`, and an object of that type opens from Open in editor in the object browser, whatever its size. The delimiter, quote, header row and encoding are detected and can be changed from the toolbar. The file is read 500 records at a time (] or Load more). T switches to a text view of the same records, and Shift+T switches that view between Raw, which can be edited, and Aligned, which lines the columns up for reading. Cells, rows and column names can be edited, rows inserted and deleted, and a column added once the whole file is loaded. A save rewrites only the records that changed and copies every other byte of the file as it was, and it is refused when the file changed elsewhere since it was opened. See the new CSV and TSV Files page of the documentation.
* **Parquet files** — A `.parquet` file opens read-only as a table, from the open-file dialog (which gains a Parquet filter), recent files or the Scripts view. The rows are read 500 at a time with Load more, and before each batch DBFlux checks that the file was not changed since it was opened; if it was, no more rows are read and Reload from file opens it again. A wide file opens with its leading columns: the first always, then as many as keep one batch within 16 MiB, up to 32, and the footer says how many of the file's columns are shown. Each column header shows its type and, from the file's footer, its compression ratio, size on disk and share of nulls. Binary values show a hex preview of their first bytes, and lists, structs and maps show as JSON. A header above the table gives the file's column count, row count and size on disk. The "N of M columns" button in the toolbar (F) chooses the columns to read: tick them, search by name or type, and Apply reads the file again from its first row with them. A strip under the toolbar says what the next batch will read, in bytes and row groups, and which columns take most of it. T switches to the Columns view, one row per column with its codec, size on disk, compression ratio, share of the file, nulls and value range from the footer; its eye toggles add or drop a column at once, Shift+T cycles its sort (table order, size, name) and / filters it. The button and the Columns view always show the same columns. Rows cannot be edited or sorted. Encrypted files and files compressed with Brotli or LZO are refused with a message that names the codec. A `.parquet` object in object storage opens the same way. From S3, whose objects can be read in parts, only the bytes each batch needs are read, and the object is checked for changes before each batch. Other object stores cannot read part of an object, so DBFlux first asks whether to download the whole object, naming its size; declining closes the tab. The object is downloaded once, into memory up to 64 MiB and into a temporary file above that, which is removed when the tab closes, and every batch is read from that copy. Reload from file then checks whether the object changed: if it did not, a notice says so, and if it did, DBFlux asks again before downloading it. The header says whether the object is read by range or was downloaded whole. A local Parquet tab is open again after a restart, showing the default columns; Parquet objects are not reopened, because they need their connection.
* **More Vim commands in editors** — With Vim mode on, `o` and `O` open a line below or above the cursor with the same indentation and enter Insert mode; the new line and the text typed there undo as one step. `p` and `P` put the clipboard after or before the cursor and accept a count (`3p`). Text that Vim yanked or deleted as whole lines puts as whole lines; text copied elsewhere puts as whole lines when it ends with a line break. `Ctrl+Shift+V` pastes the clipboard: before the cursor in Normal mode, as `P` does, and at the cursor in Insert and Replace mode. `Ctrl+V` keeps its meaning. Read-only editors do not change. See Keyboard.
* **Spreadsheet files** — An `.xlsx`, `.xlsm`, `.xls` or `.ods` file opens from the open-file dialog (which gains a Spreadsheet Files filter), recent files or the Scripts view. Its sheets are tabs under the table: Alt+L and Alt+H step through them, a hidden sheet is marked, and a chart sheet is listed but cannot be opened. Columns are lettered A, B, C as in a spreadsheet and the first row is shown as data. A bar above the table shows the selected cell's formula (`=B2*2` for xlsx, OpenFormula for ods), or says it has none; `.xls` files do not expose formula text, so it says the formula is not available. A Table | Text switch (`t`) shows the sheet's values as read-only CSV, pending edits included, to select, copy and search with the editor's find; a sheet whose text would pass 8 MiB or 50,000 lines shows its first rows and says how many of the sheet's rows that is. The whole sheet is read into memory, one sheet at a time, and a sheet larger than 10,000,000 cells is refused with its size. Cells of `.xlsx`, `.xlsm` and `.ods` files can be edited, and Append row (`a a`) adds rows at the end of a sheet; rows inside a sheet cannot be inserted or deleted, so formulas and charts keep pointing at the right cells. A typed value starting with `=` is a formula (OpenFormula such as `[.B2]*2` in `.ods`), one starting with `'` is text, `true` or `false` stays a boolean in a boolean cell, a number becomes a number, and an ISO date typed into a date cell becomes a date. Edits on several sheets are kept across sheet switches, a dot marks each edited sheet, and a warning counts the formula cells a value will replace. Save (Ctrl+S) patches the file in place: only the edited sheets and the parts that must follow them are rewritten, and charts, images, comments, tables and macros are kept byte for byte. A file changed elsewhere or a cell the file cannot store is refused with the cell named, and nothing is written. Closing or quitting with unsaved edits asks first, and a small local file is saved on quit. `.xls` files stay read-only; Save as .xlsx (Ctrl+S, the read-only banner or the pane actions) first says what the new file does not keep (formulas become their values, and formatting, number formats other than dates, merged cells, column widths, charts, images and macros are dropped), then writes the values of every worksheet into a new `.xlsx` file chosen in the save dialog (on this computer, also for an object), refuses to replace the original `.xls`, and opens the new file in a tab where it can be edited. A local spreadsheet tab is restored with the session on its first sheet, without pending edits, and a file gone at startup is skipped. A spreadsheet in object storage opens from the object browser: it is read by range when the storage service supports it, and otherwise DBFlux names its size and asks before downloading it whole. Saving it uploads the patched workbook after checking that the object has not changed since it was opened, refuses the save when it has, and records the save in the audit log; quitting with unsaved edits to an object always asks first.
* **Results beside the editor** — A query tab can show its results to the right of the editor instead of below it, which suits wide screens. Switch with the panel button in the results header, the pane actions, or **Move results beside or below the editor** in the command palette; drag the divider to resize. New query tabs open with the position chosen last. `Ctrl+j` and `Ctrl+k` move between the editor and the results in either position. See Working with Results.
* **Row limit shown in the result footer, with Count rows and Load all rows** — A query result the editor row limit cut short no longer raises a "Rows omitted" warning toast and banner. Its footer reads "First 10,000 rows loaded" instead. For a single statement that only reads, **Count rows** runs it inside `SELECT COUNT(*)` without fetching the rows and the footer shows "10,000/52,310 rows loaded" (SQL connections), and **Load all rows** runs it again without the limit in the same tab. Both are also in the table menu (`m`). Row counts in the footer and the result tabs use thousands separators. See Settings.
* **Next rows load while scrolling a limited result** — When the last loaded row of a result the editor row limit cut short comes into view, by scrolling or by moving the cursor onto it, the next rows of that statement are fetched, as many as the limit, and appended, until the statement has no more rows. The footer reads "Loading more rows…" meanwhile. While a column is sorted in the grid, the next rows are not fetched. See Settings.
* **Authenticode-signed Windows releases** — Stable and release-candidate Windows builds are signed through SignPath: `dbflux.exe` in the portable ZIP and in the installer, and the setup executable itself. Until SignPath Foundation issues the production certificate they are signed with the project's test certificate, which Windows does not trust, so SmartScreen and the installer still show an unknown publisher. Nightly builds are not Authenticode-signed. GPG signatures and SHA256 checksums cover the signed files.

### Changed

* **The toast close button is named in your language** — Its accessible name was a fixed English "Dismiss" and now comes from the translation catalogue, so a screen reader announces it in the interface language. Nothing visible changes.
* **Query editor actions in a strip beside the editor** — The toolbar row above the query editor is gone. Run, Run in new tab, Save, Format, History, Explain and Chart sit in a narrow column on the editor's left edge, each named in a tooltip (Run also with its shortcut), so the context bar is the only row above the editor and its results. The statement count and last run time moved into the context bar, before the file path, and a long path is truncated instead of wrapping onto a row of its own. Refresh and the auto-refresh interval moved into the results header, and the pane actions menu (`Shift+F10`) lists them while results are shown. See Running Queries.
* **Active statement highlighted in the gutter only** — The statement under the cursor in the code editor is now marked only in the gutter, with its bar, fill and bold line numbers. The text area behind it keeps the editor background, so the line you are editing is no longer tinted; the cursor line shows the theme's regular active-line color.

### Fixed
* **Table details load on MySQL 5.7** — Opening a table's details on MySQL before 8.0.16 or MariaDB before 10.2.22 failed with `Unknown table 'CHECK_CONSTRAINTS' in information_schema`, so no columns, indexes or foreign keys were shown. Table details now load on those servers. MySQL 5.7 does not store check constraints, so none are listed; older MariaDB lists them without their clause. Resolves #1181.
* **`GROUP BY ALL` no longer shows as a syntax error** — The SQL editor flagged the clause after a bare `GROUP BY ALL`, such as `ORDER BY`, `HAVING` or `LIMIT`, with "Unexpected: …", although the query ran on DuckDB and other databases that support it. The editor now accepts a bare `GROUP BY ALL` on every SQL connection, including PostgreSQL and MySQL, which reject it when the query runs. `GROUP BY ALL` followed by grouping expressions is checked as before.
* **MCP connects time out and name the stage that stalled** — An MCP `connect`, or any tool that needs a connection, waited for as long as the OS or driver took when a host was unreachable or a stage hung, including an SSO login or an SSM tunnel. Each connect stage now has a budget of 30 seconds (5 minutes while waiting for an SSO login) that restarts when the connect moves to the next stage, and the driver connect has 60 seconds. When one runs out, the call fails with `Connection timed out after <budget> while <stage>`, the pipeline is cancelled, and a connection that arrives late is closed.
* **A partly failed bulk delete leaves the grid accurate** — Deleting several marked rows stops at the first row the database refuses, such as one a foreign key still references. The rows deleted before it kept their delete mark, so saving again tried to delete rows that no longer existed. They now lose the mark and leave the grid on the reload that follows, while the rows that were not deleted stay marked. Marked rows whose primary key or `_id` could not be read were skipped with only a log line and left out of the "N deleted" toast; the toast now says how many were not deleted, they stay marked, and closing the tab after the save keeps it open over them.

* **MySQL and PostgreSQL report the real error in prefer TLS mode** — With SSL mode `PREFERRED` (MySQL, MariaDB) or `prefer` (PostgreSQL), a failed TLS attempt was always retried without TLS, so a wrong password or a missing privilege triggered a second login in plaintext and the error shown was the one from that attempt. The plaintext retry now runs only when the server does not offer TLS or the TLS handshake fails, and any other error is reported as it is. Unlike libpq, PostgreSQL `prefer` no longer retries in plaintext after an authentication failure over TLS, so a server whose `pg_hba.conf` accepts the user only through a `hostnossl` rule now needs SSL mode `disable`, or a matching `host` or `hostssl` rule.
* **AWS SSM access names a missing field instead of using defaults** — A profile with AWS SSM managed access and an empty instance ID, region or remote port connected with an empty instance, region `us-east-1` or port 0, and failed later with an AWS error that did not name the problem. The connection now stops before any AWS call with an error naming the missing field, or the invalid port, in the app and in the MCP server.
* **Drop table lists dependents on MySQL, MariaDB, SQL Server and DuckDB** — The drop-table confirmation listed no dependent views or foreign-key child tables on these databases, so a referenced table could be dropped without a warning. It now lists them as it does on PostgreSQL, SQLite and Turso. On MariaDB, dependent views are found by searching view definitions for the table name, so a view that reads the table only through another view is not listed, and DuckDB lists foreign-key child tables only, because it records no dependency between a view and its tables.
* **Detached pre-connect hooks no longer probe the wrong address behind an SSH tunnel or a connection pipeline** — After a detached pre-connect hook reported ready, the app checked that the profile's host and port accepted connections, even when an SSH tunnel or the connection pipeline (auth profile, value references, access method) decides the address the driver dials. A database host reachable only from the bastion failed that check after 15 seconds and the connection was aborted. The check now runs only for profiles that dial their host and port directly, in the app as in the MCP server, and hooks still receive the profile's host and port.
* **MCP shutdown cleans up connections after a hook times out** — Connections already removed from the cache keep their session cleanup pending until it is dispatched, and later connections are drained without rerunning hooks after the shutdown deadline. Each connection's synchronous driver session cleanup runs on its own best-effort thread outside the Tokio runtime, so a blocked driver close neither delays its sibling database connections nor holds up runtime exit.
* **Connection profiles can be marked read-only** — The read-only setting a profile was documented to have could not be set and was never stored. The connection manager's Main tab now has a Read-only checkbox, saved with the profile. A read-only profile blocks data-grid edits, mutations from the visual query builder and schema-diff apply; statements run from the SQL editor and MCP calls are not blocked. Switching databases on a read-only connection no longer makes it writable. See Connecting to a Database — Advanced Setup.
* **SQL Server validates the server certificate against a private CA** — SSL mode `required` could only validate the server certificate against the system trust store, so a server signed by a private CA could only be reached with `on`, which trusts any certificate. Selecting `required` now shows a CA certificate field, and when it is set the chain is validated against that certificate. Through an SSH tunnel the name checked is `127.0.0.1`, so a certificate issued for the real host name still fails. See the SQL Server driver page.
* **PostgreSQL uses the TLS certificate files from the connection form** — The root certificate, client certificate and client key picked in the connection manager were ignored, so a server signed by a private CA, or one that requires a client certificate, could not be reached. The root certificate is now trusted with `verify-ca` and `verify-full`, and the client certificate and key are presented in every mode except `disable`. A connection URI accepts the libpq parameters `sslrootcert`, `sslcert` and `sslkey`, which were rejected as unknown options. A missing or invalid file fails the connection, before it is attempted, with an error that names the file. See the PostgreSQL driver page.
* **S3 rejects a profile combined with static access keys** — An S3 connection with both an AWS profile and an Access Key ID used the profile and silently ignored the keys, so buckets were listed from another account. The two are now alternatives: saving a connection with both is refused with an error that names both fields, and a saved connection that still has both fails to connect until one is cleared. The connection manager also shows a driver's configuration error in the form, where saving used to fail without a message.
* **Chart tabs and instance inspectors follow the auto-refresh settings** — A chart opened in its own tab, or an instance inspector, kept refreshing while hidden and kept retrying after its query failed, ignoring Only refresh visible tabs and Pause on error. Both now follow these settings as the data grid and the editor do, and a dashboard, including the charts and inspectors on it, stops refreshing while its tab is hidden when Only refresh visible tabs is on.
* **`verify-ca` no longer checks the hostname on PostgreSQL and Redshift** — With SSL mode `verify-ca`, both drivers also checked that the server certificate named the host, so connecting by IP address or through an SSH tunnel failed with a hostname mismatch. `verify-ca` now validates the certificate chain only, as libpq does, and `verify-full` still checks the hostname too. On PostgreSQL, a connection URI with `sslmode=verify-ca`, `verify-full` or `allow` (in any case) no longer fails to parse, and `require`, `verify-ca` and `verify-full` from the connection form now refuse a server that declines TLS instead of connecting without it.
* **AWS secrets and parameters follow `AWS_REGION` and the profile region** — An auth profile without a region looked up Secrets Manager secrets and SSM parameters in us-east-1, ignoring `AWS_REGION` and the `region` of the AWS profile in `~/.aws/config`, so a value stored in another region was not found. A blank region now counts as unset, the AWS default region chain decides when the auth profile has none, and us-east-1 is used only when no source names a region.
* **Reopen last connections works without restoring the session** — Settings → General → Reopen last connections only took effect when Restore session on startup was also on, and then only reconnected the connections the restored tabs used. DBFlux now records the connections open when you quit and reconnects them at the next launch whether or not the session is restored, together with the connections of any restored tabs. Connections that were deleted or are already connected are skipped. See Settings.
* **`q` in the sidebar goes back a tab** — In the sidebar, `q` and `e` both moved to the next tab, so going back from Dashboards to Scripts took two presses of either. `q` now moves to the previous tab and `e` to the next, across Connections, Scripts and Dashboards, wrapping at either end. See Keyboard.
* **No empty Source section in the chart Stats panel** — The Stats panel of a chart showed a Source section whose Measurement, Field, Host and Region always read "unavailable", since no driver provides those values. The section is gone, and the panel shows the series statistics and the time window only.
* **Save File As and Open Script File work from the command palette** — Both palette entries did nothing and only wrote a warning to the log. They now run the same action as their key bindings.
* **Create Folder no longer swallows `Shift+N` on the Dashboards tab** — Dashboards have no folders, but pressing `Shift+N` on the sidebar's Dashboards tab did nothing and kept the key from reaching anything else. The key is now left unhandled there. The Connections and Scripts tabs still create a folder.
* **SSM connections find the AWS CLI when DBFlux is opened outside a terminal** — Opened from Finder, the Dock or a desktop entry, DBFlux inherited the system's minimal `PATH`, so an SSM Port Forwarding connection failed with "No such file or directory" when the AWS CLI or the Session Manager plugin was installed with Homebrew or added in the shell configuration. On macOS and Linux, DBFlux now reads the `PATH` from your login shell at startup, which also reaches hooks and `credential_process` entries. A shell that takes longer than five seconds to start leaves the inherited `PATH` in place and logs a warning, and an SSM error for a missing `aws` names the `PATH` that was searched. See Connecting to a Database.
* **MCP now runs connection hooks** — Inline hooks and reusable hook bindings run at all four lifecycle phases for direct and pipeline connections; for each phase, configured bindings replace inline hooks. Detached PreConnect hooks must emit their ready signal, and direct connections wait for the configured endpoint before connecting. Detached processes stop on connection failure, disconnect and server shutdown, and cached connections run disconnect hooks when the server exits. Enabled Lua hooks fail with the phase and hook index because the standalone server has no Lua executor. Outcomes are recorded without command details. Resolves #1109.
* **A command no part of the window handles no longer stops DBFlux** — The workspace stopped the app if it received a command none of its handlers routed. Load more and Edit expiry of the key-value browser, and Copy of the SQL preview, were such commands. They now reach the open document or the preview, and any command left unhandled is logged and ignored.
* **The test suite no longer writes to your scripts folder** — Running the DBFlux tests created a new query file in `~/.local/share/dbflux/scripts` (or the platform's data directory) on every run, because the test app state opened the real scripts folder. Tests now keep their scripts in the temporary directory they already use for their database, which is removed when they finish.
* **SQLite `TIME` columns are no longer offered as a chart time axis** — A SQLite column declared `TIME` was treated as a timestamp, so the chart view picked a time of day as its time axis. It is now left out of chart auto-detection, as on PostgreSQL, MySQL and SQL Server. `DATE`, `DATETIME` and `TIMESTAMP` columns are unchanged.
* **The DynamoDB cancellation error no longer mentions an internal planning phase** — Cancelling a DynamoDB query reported "Query cancellation is not supported for DynamoDB in Phase 4", leaking an internal planning term to the user. The message now reads "Query cancellation is not supported for DynamoDB". The limitation itself is unchanged: the driver still returns `NotSupported` for cancel requests. See the DynamoDB driver page.
* **DECIMAL values from MySQL keep their exact digits** — A `DECIMAL` value read through the MySQL driver was decoded as a floating-point number, so anything past about 15 significant digits was rounded (`12345678901234567.89` showed as `12345678901234568`), and editing the row could write the rounded value back. DECIMAL values are now kept exact, as PostgreSQL `NUMERIC` values already were.
* **A reloaded InfluxDB bucket keeps its measurements** — A database the sidebar reloaded after it was dropped from the cache showed a relational Tables folder for InfluxDB buckets and CloudWatch log groups. It now shows the same Measurements or Log Groups folder as when it first loaded.
* **Connecting asks for a password that is not saved** — A connection whose password was not saved in the keyring and not taken from a value source connected with no password at all, so a server that needs one rejected it, and the only way in was to save the password. DBFlux now asks for the password before connecting. The field may be left empty for servers that need no password, and Cancel leaves the connection closed without an error. The password serves every database that connection opens, including database switches, until you disconnect; **Remember until DBFlux closes** keeps it in memory so later connects do not ask again, and it is never written to the keyring. A connection that fails forgets the remembered password, so the next attempt asks for it again. Connections with a saved password or a value source are not asked. See Connecting to a Database — Advanced Setup.
* **Shortcuts with Shift work on the first press after leaving a text field on Wayland** — With an input method such as fcitx5 running, the first Shift shortcut on a digit or symbol key after focus left the SQL editor or another text field lost its Shift, so `Ctrl+Shift+6` arrived as `Ctrl+6` and had to be pressed again. The window now keeps the held modifiers when the compositor switches keyboard layouts.
* **Key scans can be cancelled, and the Tasks panel only offers a cancel that stops the work** — A key-value scan had no cancel button, and `Escape` or a refresh only discarded its result while the driver kept scanning. A scan now shows **Cancel task** again and stops when cancelled: Redis checks between `SCAN` round trips, and other drivers, including external RPC drivers, stop before the next page. Writes already sent to the server, such as saving a row or a document field, key reads, and single metadata requests (CloudWatch namespaces and metrics, bucket lists, event streams) no longer show a cancel button they could not honor. A visual UPDATE or DELETE that runs in chunks keeps its cancel. Refs #808.
* **A click in Vim Visual mode returns to Normal mode** — A plain left click in the editor while in Visual, Visual Line or Visual Block mode cleared the selection but left Vim in Visual mode, so the next motion jumped back to the old selection and selected again. A plain left click now leaves Visual mode for Normal mode with the cursor where you clicked, as in Vim; a double click, triple click or Shift+click still keeps Visual mode.
* **A statement that returns no rows says it ran** — In the query editor, a statement without a result set, such as `UPDATE`, `BEGIN` or `COMMIT`, showed an empty grid reading "No data" and a footer reading "0 rows", even when it changed rows. The result now reads "Statement executed" with the number of rows the statement affected when the driver reports it, and the footer shows the affected rows.
* **Filtered collections and document edits work for external drivers over RPC** — Two `postcard` framing defects made parts of the driver RPC protocol undecodable: fields holding JSON documents (collection filters, projections and sorts, insert and update documents, CRUD metadata) could be sent but never received; and fields marked `skip_serializing_if` were dropped on encode while the decoder still read them, truncating unfiltered browse and count requests and `SchemaColumns` and `CrudResult` responses. JSON payloads now cross the protocol boundary as JSON text, every field that crosses the wire always encodes, and the driver RPC protocol is bumped to 1.8. External drivers get filtered browse and count and grid document editing.
* **Editor queries run on every driver, and the editor row limit applies to every built-in one** — The row limit is a budget the driver enforces, and a driver that could not enforce it refused the query instead of running it, so no editor query ran at all on MongoDB, Redis, Turso, InfluxDB, ClickHouse, Redshift, CloudWatch, DynamoDB, or an external RPC driver. Those eight drivers now enforce the limit, like PostgreSQL, MySQL/MariaDB, SQL Server, SQLite and DuckDB: editor queries and console commands keep at most the Editor row limit, and the footer reports when rows were left out. Some of them read the whole response before cutting it; each driver page lists its limits. DynamoDB SELECT results are also no longer cut short by DynamoDB's own `Limit`, which counted evaluated items rather than returned ones. An external RPC driver still cannot enforce a limit: its adapter refuses a request carrying one, and now also stops advertising that it enforces one, so the editor sends its query without a limit instead of having it turned away. Such a result reports every row it holds and offers neither Count rows nor Load all rows, and a statement that may return a large result wants its own `LIMIT` or `.limit()`. See Settings.
* **ClickHouse and CloudWatch row-limited queries no longer fail or hide dropped rows** — A row-limited ClickHouse query now streams its result and stops reading one row past the limit, so a large result comes back truncated instead of failing on the 128 MiB response cap, and the server stops a read-only query when DBFlux closes the connection. A CloudWatch Logs Insights query with a row limit asks for one result more than the limit, up to 10,000, and the footer reports truncation when the limit dropped rows or when a full page came back while Logs Insights matched more records than it returned; a limit above 1000 is no longer silently capped at 1000.
* **Editor queries run on every driver, and the editor row limit applies to every built-in one** — The row limit is a budget the driver enforces, and a driver that could not enforce it refused the query instead of running it, so no editor query ran at all on MongoDB, Redis, Turso, InfluxDB, ClickHouse, Redshift, CloudWatch, DynamoDB, or an external RPC driver. Those eight drivers now enforce the limit, like PostgreSQL, MySQL/MariaDB, SQL Server, SQLite and DuckDB: editor queries and console commands keep at most the Editor row limit, and the footer reports when rows were left out. Some of them read the whole response before cutting it; each driver page lists its limits. DynamoDB SELECT results are also no longer cut short by DynamoDB's own `Limit`, which counted evaluated items rather than returned ones. An external RPC driver that cannot enforce a limit no longer advertises one, so the editor sends its query without a limit instead of having it turned away; driver RPC 1.6 lets a remote driver enforce it (see Added). Such an unlimited result reports every row it holds and offers neither Count rows nor Load all rows, and a statement that may return a large result wants its own `LIMIT` or `.limit()`. See Settings.
* **Turso scripts with several statements run from the editor** — A Turso editor tab refused a script of two or more statements with "unsupported or multiple transaction-control statements in the editor", even when none of them was `BEGIN`, `COMMIT` or `ROLLBACK`. Such a script now runs; a script that mixes other statements with transaction control is still refused.

### Security

* **Creating, importing, renaming or moving a script could write past an external folder through a link** — Inside a registered external scripts folder, a name that already exists as a symlink is now treated as taken: a dangling link is refused with the same "already exists" message as any other name, instead of the new file being written where the link points. A write that a folder swapped for a link sends outside the folder is detected and undone, and the operation reports the folder's "resolves outside the scripts folder" error. A symlink the user placed in DBFlux's own folder keeps working, the files an external folder already holds are unchanged, and the messages for an existing file or folder are the same. A full fix still needs an `openat`-with-`O_NOFOLLOW` walk of every path component, which this change does not add. See Browsing the Schema.

## [0.8.13] - 2026-10-24

### Fixed

* **SQLite `TIME` columns are no longer offered as a chart time axis** — A SQLite column declared `TIME` was treated as a timestamp, so the chart view picked a time of day as its time axis. It is now left out of chart auto-detection, as on PostgreSQL, MySQL and SQL Server. `DATE`, `DATETIME` and `TIMESTAMP` columns are unchanged.
* **A command no part of the window handles no longer stops DBFlux** — The workspace stopped the app if it received a command none of its handlers routed. Load more and Edit expiry of the key-value browser, and Copy of the SQL preview, were such commands. They now reach the open document or the preview, and any command left unhandled is logged and ignored.
* **SSM connections find the AWS CLI when DBFlux is opened outside a terminal** — Opened from Finder, the Dock or a desktop entry, DBFlux inherited the system's minimal `PATH`, so an SSM Port Forwarding connection failed with "No such file or directory" when the AWS CLI or the Session Manager plugin was installed with Homebrew or added in the shell configuration. On macOS and Linux, DBFlux now reads the `PATH` from your login shell at startup, which also reaches hooks and `credential_process` entries. A shell that takes longer than five seconds to start leaves the inherited `PATH` in place and logs a warning, and an SSM error for a missing `aws` names the `PATH` that was searched. See Connecting to a Database.
* **Create Folder no longer swallows `Shift+N` on the Dashboards tab** — Dashboards have no folders, but pressing `Shift+N` on the sidebar's Dashboards tab did nothing and kept the key from reaching anything else. The key is now left unhandled there. The Connections and Scripts tabs still create a folder.
* **Save File As and Open Script File work from the command palette** — Both palette entries did nothing and only wrote a warning to the log. They now run the same action as their key bindings.
* **No empty Source section in the chart Stats panel** — The Stats panel of a chart showed a Source section whose Measurement, Field, Host and Region always read "unavailable", since no driver provides those values. The section is gone, and the panel shows the series statistics and the time window only.
* **`q` in the sidebar goes back a tab** — In the sidebar, `q` and `e` both moved to the next tab, so going back from Dashboards to Scripts took two presses of either. `q` now moves to the previous tab and `e` to the next, across Connections, Scripts and Dashboards, wrapping at either end. See Keyboard.
* **Reopen last connections works without restoring the session** — Settings → General → Reopen last connections only took effect when Restore session on startup was also on, and then only reconnected the connections the restored tabs used. DBFlux now records the connections open when you quit and reconnects them at the next launch whether or not the session is restored, together with the connections of any restored tabs. Connections that were deleted or are already connected are skipped. See Settings.
* **AWS secrets and parameters follow `AWS_REGION` and the profile region** — An auth profile without a region looked up Secrets Manager secrets and SSM parameters in us-east-1, ignoring `AWS_REGION` and the `region` of the AWS profile in `~/.aws/config`, so a value stored in another region was not found. A blank region now counts as unset, the AWS default region chain decides when the auth profile has none, and us-east-1 is used only when no source names a region.
* **`verify-ca` no longer checks the hostname on PostgreSQL and Redshift** — With SSL mode `verify-ca`, both drivers also checked that the server certificate named the host, so connecting by IP address or through an SSH tunnel failed with a hostname mismatch. `verify-ca` now validates the certificate chain only, as libpq does, and `verify-full` still checks the hostname too. On PostgreSQL, a connection URI with `sslmode=verify-ca`, `verify-full` or `allow` (in any case) no longer fails to parse, and `require`, `verify-ca` and `verify-full` from the connection form now refuse a server that declines TLS instead of connecting without it.
* **Chart tabs and instance inspectors follow the auto-refresh settings** — A chart opened in its own tab, or an instance inspector, kept refreshing while hidden and kept retrying after its query failed, ignoring Only refresh visible tabs and Pause on error. Both now follow these settings as the data grid and the editor do, and a dashboard, including the charts and inspectors on it, stops refreshing while its tab is hidden when Only refresh visible tabs is on.
* **S3 rejects a profile combined with static access keys** — An S3 connection with both an AWS profile and an Access Key ID used the profile and silently ignored the keys, so buckets were listed from another account. The two are now alternatives: saving a connection with both is refused with an error that names both fields, and a saved connection that still has both fails to connect until one is cleared. The connection manager also shows a driver's configuration error in the form, where saving used to fail without a message.
* **PostgreSQL uses the TLS certificate files from the connection form** — The root certificate, client certificate and client key picked in the connection manager were ignored, so a server signed by a private CA, or one that requires a client certificate, could not be reached. The root certificate is now trusted with `verify-ca` and `verify-full`, and the client certificate and key are presented in every mode except `disable`. A connection URI accepts the libpq parameters `sslrootcert`, `sslcert` and `sslkey`, which were rejected as unknown options. A missing or invalid file fails the connection, before it is attempted, with an error that names the file. See the PostgreSQL driver page.
* **SQL Server validates the server certificate against a private CA** — SSL mode `required` could only validate the server certificate against the system trust store, so a server signed by a private CA could only be reached with `on`, which trusts any certificate. Selecting `required` now shows a CA certificate field, and when it is set the chain is validated against that certificate. Through an SSH tunnel the name checked is `127.0.0.1`, so a certificate issued for the real host name still fails. See the SQL Server driver page.
* **AWS SSM access names a missing field instead of using defaults** — A profile with AWS SSM managed access and an empty instance ID, region or remote port connected with an empty instance, region `us-east-1` or port 0, and failed later with an AWS error that did not name the problem. The connection now stops before any AWS call with an error naming the missing field, or the invalid port, in the app and in the MCP server.
* **MySQL and PostgreSQL report the real error in prefer TLS mode** — With SSL mode `PREFERRED` (MySQL, MariaDB) or `prefer` (PostgreSQL), a failed TLS attempt was always retried without TLS, so a wrong password or a missing privilege triggered a second login in plaintext and the error shown was the one from that attempt. The plaintext retry now runs only when the server does not offer TLS or the TLS handshake fails, and any other error is reported as it is. Unlike libpq, PostgreSQL `prefer` no longer retries in plaintext after an authentication failure over TLS, so a server whose `pg_hba.conf` accepts the user only through a `hostnossl` rule now needs SSL mode `disable`, or a matching `host` or `hostssl` rule.
* **A partly failed bulk delete leaves the grid accurate** — Deleting several marked rows stops at the first row the database refuses, such as one a foreign key still references. The rows deleted before it kept their delete mark, so saving again tried to delete rows that no longer existed. They now lose the mark and leave the grid on the reload that follows, while the rows that were not deleted stay marked. Marked rows whose primary key or `_id` could not be read were skipped with only a log line and left out of the "N deleted" toast; the toast now says how many were not deleted, they stay marked, and closing the tab after the save keeps it open over them.

## [0.8.12] - 2026-10-16

### Fixed

* **A sidebar row being renamed announced the row menu's glyph** — While the inline editor stood in for a row's label, the row was announced as `⋯` and nothing else, and once the rename settled the glyph was part of the name (`new_folderreports ⋯`). A row now names itself after the item it stands for — the connection, folder, database, table or script — so the editor cannot take the name away and the glyph never joins it. See Contributing.
* **A checkbox that enables an override shared its name with the field it overrides** — The refresh policy and refresh interval checkboxes of the connection manager's Settings tab, and the same two in the driver settings, took the plain field label as their accessible name, the same words the row draws beside the box — and on the refresh interval rows the same name the field itself carries — so a screen reader could not tell the checkbox from the field it overrides. Each one now names what it overrides ("Override refresh policy", "Override refresh interval"), in every language, and the field keeps its label. See Contributing.
* **MCP `truncate_table` and `drop_index` no longer kill the request on drivers without the operation** — On a ClickHouse, Redshift, InfluxDB, CloudWatch or external RPC/S3 driver connection, calling `truncate_table` or `drop_index` panicked inside the server and the AI client never received an answer. Both tools now return a tool error that names the operation and the driver, and nothing is executed on the connection. The `get_connection_info` call likewise keeps every other field on a driver without a version probe (ClickHouse, Redshift, InfluxDB, external RPC/S3 drivers) and simply omits the version.
* **Typing in the keyboard shortcuts filter no longer runs page commands, and the first characters no longer lag** — Clicking into the filter did not count as typing, so a letter ran the page's single-key command: `c` moved focus to the context dropdown, and `d`, `r` or Backspace removed or reset the selected binding. The field now keeps its keys while it has focus. The list also drew every matching row, so a one-letter filter (about 1200 rows) lagged; it now draws only the visible rows, and the page no longer recomputes every binding conflict on each keystroke. See Settings.
* **Unreadable rows in DBFlux storage are no longer dropped without a trace** — The lists of saved charts, dashboards, saved queries and audit filters still leave out an entry whose row cannot be read, so one damaged entry does not hide the others, but a warning in the log now names the table it came from. Everything else now fails to load instead of loading incomplete: opening a saved chart, dashboard or saved query with a series, panel, column, sort or join that cannot be read, which a later save would have deleted for good; looking a chart or dashboard up by id, which reported a damaged record as missing; the dashboards that use a chart, counted before it is deleted; schema snapshots, where a missing table or snapshot would compare as dropped or older; and MCP tool policies. A dashboard with a panel that cannot be read still opens, but adding, moving, resizing, retitling or removing its panels, or duplicating it, is refused, because each of those writes the whole panel set and would delete the unread panels.
* **SQLite foreign keys that name only the parent table are shown** — A foreign key declared as `REFERENCES parents`, without a column list, targets the parent's primary key, and SQLite reports no target column for it, so DBFlux left it out of the table's foreign keys and of the schema-wide foreign key list. It now appears with the parent's primary key columns. A schema read that fails on SQLite now reports the error instead of returning the tables, columns, indexes or foreign keys it could read.
* **Sidebar no longer keeps a schema error after reconnecting** — When loading a connection's database list, a database's schema or a table's details failed, the sidebar kept showing the error with its click-to-retry row after you disconnected and connected again, and the first expand did not try again. A new connection now starts without the previous connection's errors and loads again on first expand. Within one connection, a failed load still waits for you to retry it.
* **Every InfluxDB bucket can be expanded** — On an InfluxDB connection, only the profile's default bucket (or default database on v1) listed its measurements in the sidebar: expanding any other bucket did nothing, so a connection without a default bucket showed none. Each bucket now lists its measurements when expanded. A rejected token now reports an authentication error when the sidebar lists buckets or measurements, instead of "missing 'buckets' field" or an empty bucket.
* **InfluxDB timestamps show as dates** — In an InfluxDB measurement's data grid and in InfluxQL query results, the `time` column showed epoch milliseconds such as `1790267965000`. It now shows the date and time, and charts still use it as their time axis.
* **A close no longer races a save that is already running** — Closing a tab whose edits were already being applied, or closing while a **Save all** was still running, could start the next queued row at the same time and let the tab close before that row reached the database. The close now waits for the operation in flight, which chains the rest.
* **A batch of row inserts no longer skips one** — Applying or closing a table with several pending inserts saved only the first: each landed insert is removed from the edit buffer, which shifts the indices the batch still holds, so the next queued insert pointed at the wrong row or past the end and was dropped (a close then took the tab away with it). The batch now renumbers the rows it still holds after each insert lands.
* **Completion menus fit long table names while typing** — Query editor suggestions now size to their widest entry using the editor's font and spacing, up to 640 px and the available window space. Filtering suggestions by typing a table-name prefix no longer makes long names get clipped in a narrow menu, and short suggestion lists stay compact.
* **Schema snapshots of tables with indexes are saved again** — Capturing a schema snapshot failed with `serialize table detail: cannot serialize tagged newtype variant IndexData::Relational containing a sequence` as soon as a table or collection had its indexes loaded, on every relational driver and on MongoDB. Index metadata is now stored in a format that can hold a list, and existing snapshots stay readable, since no snapshot with indexes could have been saved before. The same change lets table details with indexes cross the driver RPC connection, which closed the connection before.
* **Ctrl+Shift+digit shortcuts work on Linux** — On Linux, `Ctrl+Shift+1` .. `Ctrl+Shift+4` (focus the sidebar, editor, results or tasks) and `Ctrl+Shift+5` .. `Ctrl+Shift+7` (show the Connections, Scripts or Dashboards view) did nothing, on X11 and Wayland alike. They now work when the active keyboard layout is US. On other layouts they still do nothing, because the same symbol can come from a different digit there and matching it would run another shortcut. The keymap follows keyboard layout changes while DBFlux runs.

## [0.8.11] - 2026-10-13

### Fixed

* **Editor queries run on drivers that cannot enforce the editor row limit** — The row limit is a budget the driver enforces, so a driver that cannot enforce one refused the query instead of running it, and no editor query ran at all on MongoDB, Redis, Turso, InfluxDB, ClickHouse, Redshift, CloudWatch, DynamoDB, or an external RPC driver. The editor now sends the limit only to a driver that enforces it (PostgreSQL, MySQL/MariaDB, SQL Server, SQLite) and runs the query without one on the others; a statement that may return a large result wants its own `LIMIT` or `.limit()`. An external RPC driver's adapter also stops advertising that it enforces a limit, so the editor's query reaches the driver instead of being turned away. See Settings.
* **SQL Server tables in another database read their rows again** — Opening a table that lives in a database other than the one the connection opened on failed with `Invalid object name 'dbo.<table>'` (SQL Server error 208) and showed no rows, even though the sidebar listed the table and its metadata. Browsing named the table as `dbo.<table>` and left the session's database to resolve it, so only tables in that database could be read. A browse now names the table in full, `[database].[schema].[table]`, which leaves the session's database untouched: reading a table no longer depends on, or changes, which database the session is on. The row count and the lookup that follows an edit use the same form, so a table in another database can be counted and saved as well.
* **Relationship diagrams open for a database without a database name** — "View relationships" on a table of a single-file database such as SQLite failed with "No database specified" before loading anything. The diagram now resolves the database from the table's schema, as the rest of the sidebar does.
* **No false "no primary key" banner** — Opening a table whose primary key was not cached yet flashed the yellow "no primary key" banner, and left the grid read-only, until the table was read again in key order. The banner and the read-only state now wait for that read.
* **Closed windows release their graphics memory on macOS** — Every window opened and closed on macOS kept its renderer and textures: after using the connection manager and the settings window, the process held hundreds of megabytes of graphics memory with only the main window open. A closed window now frees them.
* **Shift+Up and Shift+Down keep the cursor column** — In the code editor, extending a selection up or down now lands on the same column of the neighbouring line, as plain Up and Down do, and stops on an empty line instead of skipping it. Before, the selection jumped to the end of the previous line or the start of the next one. On the first or last line the selection extends to the start or end of the text.
* **Showing the results pane no longer flashes a narrow split** — Running a query with the results pane hidden showed the editor and the results at 200 px each for one frame, the rest of the area empty, before the split filled the document. The split now fills it from the first frame. The same applies to every split whose panels all start from a set size.

## [0.8.10] - 2026-10-11

### Fixed

* **Edits in the data grid that were not saved** — An edit that only swapped whitespace in a value, such as a space for a tab or a line break, or that only changed text past the value's 200th character, is now saved; before, it was dropped without a message. Set NULL on a cell holding the text `NULL`, and Unset field on a document field holding the text `missing`, now take effect. Committing a decimal value such as `1.0` without changing it no longer saves it again. Pasting a cell's copied value back onto the same cell no longer stages a change; before, a NULL cell was set to an empty string, and a long value, or one with Windows line breaks, could be overwritten by its copy, in which tabs and line breaks are spaces. A row whose delete is undone keeps its cell edits, so Save all saves them. Undo and redo no longer change a table that cannot be edited.
* **Saved rows keep their values in the right columns** — After saving an edit in a grid that shows only some of a table's columns, such as a builder query that leaves columns out, the row showed values from other columns: the database returns the whole row, and the grid laid it over its own columns by position, so the cell after a left-out column showed that column's value. The saved data was correct. The grid now places the returned row only when it has the grid's columns, and otherwise keeps the values you saved.
* **Quitting no longer hangs on an unreachable database** — Closing DBFlux while a connection's host could not be reached, for example after switching networks or VPNs, left the window on "Closing connections…" until the operating system gave up on the connection, about 15 minutes on Linux. Shutdown now waits at most three seconds for connections to close and then quits.
* **SQL completion in a secondary PostgreSQL database** — After switching a query tab to another database of the same PostgreSQL connection, completion only offered SQL keywords: `SELECT * FROM ot` showed `OTHERS` but not the table `other_users`. Completion now offers the tables and schemas of the database selected in the tab, without tables from the connection's initial database.
* **File pickers report a missing system file dialog** — Import Script in the Scripts view, Open Script File, the SSH key, SSL certificate, SSL key and database file pickers in the connection manager, and the SSH key picker in the SSH tunnel settings now show an error when the system has no native file dialog. Before, the click did nothing.
* **Controls a screen reader could not name** — A control that draws no text of its own was announced as a bare button, checkbox or switch, and UI automation could find it only by its element id. An icon-only button now takes its name from its label or tooltip, and the SQL preview dialog's options, the schema diagram's Types and Indexes switches (with their on/off state), the schema diff's selection boxes (with their selected state), the close button of every tab and dialog, the pager arrows of a result footer, the sidebar's expand arrows (with their expanded state) and the checkboxes of a multi-select and of the unsaved-changes dialog are each named after the text shown next to them. See Contributing.
* **The controls a screen reader could not name, and the state it could not read** — The passphrase visibility toggle of the import and export dialogs, a dropdown whose trigger draws only a chevron (the SQL toolbar's auto-refresh interval), and the `⋯` menu button of a sidebar row were announced without a name; each one now names the action it performs, including the field or row it acts on. The chart toolbar's statistics button says whether the statistics rail is on, and the rows of a menu are announced as menu items. See Contributing.

## [0.8.9] - 2026-10-08

### Fixed

* **SQL numbers and keywords highlighted** — Numbers in the SQL editor were colored as strings, `CASE`, `WHEN`, `THEN` and `ELSE` were not colored at all, and modifier keywords such as `UNIQUE`, `CASCADE`, `RESTRICT` and `CHECK` used the type color. Numbers now use the number color, also in exponent form such as `1e3`, and those keywords the keyword color.
* **Completion after a schema name** — Typing a schema name and a dot in the SQL editor, such as `raw.`, now lists the tables and views of that schema, filtered by what follows the dot. Before, the completion menu closed, so a schema-qualified table name had to be typed by hand.
* **Document tabs past the window edge** — The tab row now scrolls sideways when more tabs are open than fit, so a tab that sits past the window edge can be reached with the mouse wheel or a trackpad. Before, those tabs were clipped and had no way to be shown.

### Security

* **Writes hidden in read queries are classified as writes** — The SQL classifier that decides whether an MCP `execute_script` call is governed as a read, and whether an editor query may auto-refresh, now classifies these statements as writes: a data-modifying CTE such as `WITH d AS (DELETE … RETURNING *) SELECT * FROM d`, `EXPLAIN ANALYZE` of a write, `SELECT … INTO` a new table, `OUTFILE` or `DUMPFILE`, locking reads such as `SELECT … FOR UPDATE`, and a write in any later statement of a batch. Before, a statement was classified by its first keyword, so an MCP role allowed only to read could run these writes and auto-refresh could repeat them on a timer. The classifier does not detect functions with side effects.
* **Read scripts run in a read-only mode the database enforces** — An MCP `execute_script` call classified as a read or metadata now runs in a session where the database rejects data modification: `BEGIN READ ONLY` on PostgreSQL and Redshift, `START TRANSACTION READ ONLY` on MySQL and MariaDB, `PRAGMA query_only` on SQLite and `readonly = 2` on ClickHouse, rolled back or restored afterward. PostgreSQL, MySQL and MariaDB still allow writes to temporary tables inside a read-only transaction. On drivers that cannot enforce read-only (SQL Server, Turso, external IPC drivers, Redis Cluster, DynamoDB, CloudWatch and InfluxDB), MCP now governs read scripts as writes, so a read-only role is denied there and a policy that asks for approval on writes asks. The same happens when PostgreSQL, MySQL, MariaDB or SQLite refuse read-only enforcement because the session already has an open transaction. On MySQL and MariaDB, a read script that contains an executable comment (`/*! */`, `/*M! */`) or `INTO`, or that runs while a transaction or `LOCK TABLES` may be open, does not run read-only and is governed as a write instead. Editor auto-refresh runs with the same enforcement. It switches back to Manual when the driver cannot enforce read-only or refuses it, and when the query would need a dangerous-query confirmation, which an unattended run never asks for. It now checks the text that actually runs, the selection when there is one, instead of the whole buffer. Database-enforced read-only does not stop functions with external effects, such as PostgreSQL `dblink_exec`, `COPY … TO PROGRAM` or `pg_terminate_backend`, so least-privilege database credentials remain the boundary. MongoDB has no read-only session, so DBFlux enforces it per operation instead of the server: each operation of a script or statement is checked against a Read ceiling before it is sent, and unknown operations, aggregations with `$out`, `$merge` or `$changeStream` at any depth, and `runCommand` are refused. Redis has no read-only session either, so DBFlux checks the single command a script sends against the flags the server reports in `COMMAND INFO` before sending it: it runs only when the server marks it read-only and gives it no other risky flag, and transactions, `EVAL` and its read-only variants, `SELECT`, subscriptions, `MONITOR`, `PFCOUNT`, module commands and negative-count random-member reads are refused. Read-only mode protects data, not availability: expensive reads such as `KEYS *` still run, and DBFlux sets no Redis read timeout. See the AI and MCP integration guide.
* **MongoDB writes hidden in aggregations and single statements** — An aggregation with a `$out` or `$merge` stage at any depth, including under a computed key, is now classified as a write. A single shell statement is now checked against the authorized ceiling when read-only is requested, as scripts already were. An MCP script that the ceiling stops partway through is now reported as a tool error instead of a partial success.

### Changed

* **PostgreSQL editor queries stop at the row limit** — A query run from the editor now stops reading rows from the server once the editor row limit is reached, instead of downloading the whole result and keeping only the first rows. `SELECT * FROM` a large table returns as soon as its first page arrives. An error the query would raise in a later row is no longer reported. `CALL` and queries inside a transaction you opened with `BEGIN` still read the whole result. See the PostgreSQL driver page.

## [0.8.8] - 2026-10-06

### Fixed

* **Focus editor jumped to the context bar** — Ctrl+Shift+2 now takes you to the query text instead of the dropdowns above it.
* **Focus editor typed into a hidden editor** — With the results maximized, Ctrl+Shift+2, or moving up out of the results, now restores the split and shows the query text it focuses. Before, the results stayed maximized and the keys went to the hidden editor, changing the query without showing it.

## [0.8.7] - 2026-10-05

### Fixed

* **Values typed into a data grid cell were lost when its tab closed** — A value typed into a cell, or edited in the cell editor dialog, and not yet confirmed with Enter or Save, is now kept when its tab is closed, whether by the close button, a middle-click, the tab menu, the close-tab shortcut or closing several tabs at once. It becomes a pending change, and the unsaved-changes prompt asks whether to save or discard it; before, the tab closed and the value was dropped without a word. A JSON value that does not parse keeps the tab open with the dialog showing the error. Right-clicking a tab now confirms a value typed into a cell of the active tab, because every item of the tab menu closes tabs; clicking outside the table anywhere else still cancels it, as before.
* **Cancelling a query could cancel the next one** — Cancelling a PostgreSQL or Redshift query now sends a single cancel request, and only while a query is running on the connection; a ping or schema load holding the connection is no longer cancelled instead. Before, each cancel sent two requests, or one even when the connection was idle, and a late request could stop the next query run on the same connection. A query that finishes just as the cancel is sent can still leave a request that stops the next statement, but the window is much shorter. Cancelling a running instance inspector query still stops it.
* **Audit log showed queries from the app as run by an unknown actor** — Queries run from the editor or the console, and other actions recorded from the app without a named actor, now show the actor `local` in the audit log, as connection and settings events already did. Before, they showed `unknown (User)`, and filtering the audit log by the actor `local` left them out. Events recorded for MCP clients, hooks, scripts and the system are unchanged.
* **Audit log search did not find events by driver or database** — The audit log's search box now also matches an event's driver, database, connection id and object, so searching for `postgres` finds the queries run on PostgreSQL connections. Before, it only matched the summary, action, error message and details, and query events, whose query text is stored as a fingerprint, were not found by their driver or database. Searching by a connection's name is not supported yet.
* **Chart time axis on monthly and yearly data** — When a chart's time axis spans more than a week per tick, its ticks now fall on the first day of a month, every one, three or six months and labelled like `2025-03`, or on the first day of a year, labelled like `2025`. Before, they were placed every 30 days counted from 1970, so twelve monthly points showed ticks such as `2025-01-12` and `2025-02-11` that matched none of the points.
* **Whole numbers in chart tooltips** — The chart tooltip and the point inspector no longer pad values with zeros: a count of 21 reads `21` instead of `21.000`, zero reads `0`, and 1.5 reads `1.5`. Values keep up to three decimals.
* **Chart tooltip names the hovered point** — The tooltip that follows the pointer over a time chart now opens with the time of the point being read: a date such as `2025-03-01` for daily or monthly data, the date and time of day when a chart spanning several days has points within the day, and the time of day alone on charts shorter than a day. Before, it showed the time of day under the pointer followed by the minutes since the start of the chart, so monthly data read `00:00 UTC · t+172800m`.
* **Point inspector while hovering a chart** — While the pointer is over a chart point, the point inspector's Time now shows that point's time and its Series names the series whose value it shows. Before, Time showed the pointer's position between points, such as `2025-05-03 22:11:54`, and Series could name another series than the one the pointer was on, because it only followed the keyboard.
* **Chart Y-axis picker stays open** — Clicking a column in the Y-axis picker of a chart, in a result, a chart tab or a dashboard panel's configuration, now leaves the picker open so several columns can be checked or unchecked in a row, as Space already did from the keyboard. Before, it closed after every click.
* **Sorted set scores with decimals were not grouped by thousands** — The score column of a sorted set in the key-value browser now groups the digits of decimal scores the same way as whole ones, so 48210.5 shows as 48,210.5 next to 41,875. Before, only whole-number scores were grouped.
* **Multi-select lists ignored mouse clicks on their items** — Clicking an item in a multi-select list, such as the Category, Level and Outcome filters of the audit viewer, now toggles it and keeps the list open. Before, pressing the mouse button on an item closed the list before the click registered, so items could only be toggled with the keyboard.
* **Settings errors and hints in Settings → General** — An invalid number entered in Settings → General is now reported under its field in the Settings window, and saving moves to that field and scrolls it into view; before, the error appeared only as a notification in the main window, so nothing seemed to happen. The hints for Object preview limit and Key-value size limit now sit under their fields instead of beside them.
* **Chart point inspector called every result row a document** — The section of the chart point inspector that lists the fields of the result row behind a point is now titled Source row, instead of Source doc, so it reads correctly for tables as well as document collections. The label changed in every interface language.
* **Nix overlay packages built with the system's nixpkgs** — `pkgs.dbflux`, `pkgs.dbflux-bin`, `pkgs.dbflux-nightly` and `pkgs.dbflux-source` from `dbflux.overlays.default` are now built with the nixpkgs of the system that applies the overlay, instead of the nixpkgs pinned in DBFlux's `flake.lock`. Before, the prebuilt binary was patched against that older glibc, so on a NixOS system whose graphics drivers were built with a newer glibc, the Mesa driver failed to load and DBFlux stopped at startup with a panic in `khronos-egl`. The flake's own outputs (`nix run`, `nix profile install`, `packages.<system>.*`) are unchanged. See Install.

### Security

* **MCP script tools stay inside the scripts folder** — The MCP `get_script`, `update_script`, `delete_script`, `create_script`, `list_scripts` and `execute_script` tools now refuse a path that leads out of DBFlux's scripts folder, whether through `..`, an absolute path or a symlink that points elsewhere, and `create_script` refuses a name or extension that contains a path separator. Before, an MCP client allowed to use these tools could read, overwrite or delete files outside the scripts folder by passing a path such as `../../.ssh/config`.

## [0.8.6] - 2026-10-02

### Added

* **Application menu on macOS** — The menu bar now carries the application menu every Mac app has, instead of an app name that opened nothing: About DBFlux (opens Settings → About), Services, Hide DBFlux (Cmd+H), Hide Others (Cmd+Option+H), Show All and Quit DBFlux (Cmd+Q), followed by a Window menu that lists the open windows with Minimize, Zoom and Enter Full Screen. Quit is a command like the others — Cmd+Q on macOS, Ctrl+Q on Linux and Windows — so it is listed and rebindable in Settings → Keybindings, and it asks before quitting while a query is still running, as the window's close button does.

### Fixed

* **Linux install script** — The installation command on the website no longer stops with "Checksum verification failed!": the downloaded release now passes its checksum check, and a mismatch prints the expected and actual hashes. The release signature is now checked against the DBFlux signing key's full fingerprint, using a temporary keyring fetched over HTTPS, so it no longer needs `dirmngr` or the keyserver port and no longer writes to your own keyring. Installing from an extracted release without a terminal installs that release instead of downloading another, `--build` no longer reads its confirmation from the piped script, and `--version 0.8.5` is accepted as `v0.8.5`.
* **.deb and .rpm download links** — The `.deb` and `.rpm` commands in the installation guide and its translations returned 404, because the packages are named after their version. Releases now also publish them as `dbflux-linux-amd64.deb`, `dbflux-linux-arm64.deb`, `dbflux-linux-amd64.rpm` and `dbflux-linux-arm64.rpm`, each with a `.asc` signature and a `.sha256` checksum, so the documented `releases/latest/download/` links download the latest packages.
* **MongoDB over SSH tunnels and replica sets** — A MongoDB connection entered as fields now connects to exactly the host it names (`directConnection=true`, as Compass does). Before, the driver replaced that host with the members the server advertises, so through an SSH tunnel or proxy to a replica set whose member is named after the remote loopback (`127.0.0.1:27017`) it left the tunnel and timed out with `ReplicaSetNoPrimary`, or reached a local MongoDB on the same port.
* **MongoDB SSL mode "on"** — Connecting with SSL mode **on** no longer fails with `tlsallowinvalidhostnames is an invalid option`. The driver's rustls backend does not accept that option, and `tlsAllowInvalidCertificates` already skips the hostname check there.
* **Empty workspace in longer languages** — The start card of the empty workspace is wider, so labels such as Command palette in Spanish no longer wrap onto a second line beside their shortcut keys.
* **Window size and position survive a restart** — The main window reopens at the size and position it had when DBFlux closed, maximized again if it was maximized. A window saved on a display that is no longer connected comes back on one that is attached, and the window is fitted to the screen's usable area, so its title bar and its bottom edge stay visible. Before, each launch gave the window a default size taken from the full display instead of the work area: on a screen whose work area is shorter, the window opened as tall as the screen, with its header above the top edge and its bottom under the taskbar. The first launch of a fresh installation now fits the window to the screen the same way. On Wayland the compositor owns window placement and does not report where a window ended up, so there the position is a request rather than a restored value.
* **Instance metric time ranges** — Live instance charts now display the full selected time range instead of fitting the axis to the samples collected so far. Relative ranges advance on refresh, applied custom ranges stay fixed, and changing a dashboard's shared range immediately updates retained samples and axes even while a refetch is queued or fails. Charts explain that only the latest 120 session samples are kept in memory; refreshing or saving an editable overview does not reconstruct or persist metric history.
* **Vertical scrolling in wide tables** — The vertical scrollbar stays at the visible right edge of the table, even when more columns extend off-screen. It no longer requires scrolling horizontally to the last column before the scrollbar can be used.
* **Switching databases with an environment-variable password** — Connections whose password comes from an environment variable or an inline literal value now keep working when you switch to another database of the same profile or open a second database in its own tab. Before, the new connection silently dropped that password and tried the stored keyring one (or none), so the switch failed with an authentication error unless the password happened to also be stored. A password that comes from a secret provider or an auth profile still cannot be resolved on those paths and now fails with a clear message instead of falling back.
* **The main window is an ordinary window again** — DBFlux created its main window as a floating window, which on macOS opened it as a panel above every other window and outside the reach of AeroSpace, Mission Control, Spaces and Stage Manager, so it could not be tiled, moved between spaces or brought forward with the window manager's own keys. The main window is now an ordinary window, managed like any other application's, and switching between windows follows the layout. Linux and Windows were not affected.
* **Empty workspace card heights** — The Start and Recent cards of the empty workspace are now the same height when four recent files are listed. Before, the Recent card's rows were 2 px shorter, so the card ended 8 px above the Start card.
* **Failed schema loads in the sidebar and the audit log** — The error row under a connection whose schema or database list failed to load now shows its full message in a tooltip instead of only the part that fits the sidebar. The audit entry for a reported error now records the underlying cause and the suggested action in its details, where it used to keep only the error kind. A disconnected connection that was expanded before it closed now draws a collapsed chevron.
* **MCP filter operators visible to AI clients** — The `where` parameter of `select_data`, `count_records`, `aggregate_data`, `update_records` and `delete_records` now lists the filter operators in its description (`$eq`, `$in`, `$like`, `$exists`, `$and` and the rest), with an example. Before, the description said only that the filter is a JSON object, so a client had to guess the operator names.
* **One-row filter and builder fields stay on one line** — The WHERE filter of the data grid, the query builder fields, the document query fields and the console input no longer take a second line. Before, Enter or Shift+Enter added a line break to the field: the text scrolled up out of the single row and the field looked empty while the filter stayed applied. These fields now ignore line breaks from the keyboard and drop them from pasted text, and Enter still applies the filter or submits the command.
* **Row limits on SQL Server** — A SELECT built in the visual query builder on a SQL Server connection with a row limit or an offset now runs. Before, the builder wrote `LIMIT` and `OFFSET` as other databases expect, which SQL Server rejects as a syntax error, so the query failed and its preview showed SQL that could not be run. The builder now writes `OFFSET … ROWS FETCH NEXT … ROWS ONLY`. Opening a SQL Server table that has no primary key and whose first column is `xml`, `text`, `ntext` or `image` also works now: an unsorted page was ordered by the first column, which SQL Server cannot sort for those types, so the table failed to load. Unsorted reads no longer sort by any column, so their row order is whatever the server returns, as on other databases. Other databases generate the same SQL as before.
* **Key-value rows line up with their columns** — In the value panel of a key-value connection such as Redis, the rows of a sorted set, a list, a set, a hash and a stream now span the full width of the panel, so every cell sits under its column header. Before, each row was only as wide as its own text: in a sorted set the score was drawn right after the member name and the relative bars started at a different place on every row, and in the other views the format badge, the delete button and the row borders ended at a different place on every row.

## [0.8.5] - 2026-09-30

### Added

* **Visual query builder for document collections** — MongoDB collections gain a **Builder** button that opens a right-rail builder: filter conditions in all-of / any-of groups with operators that follow each field's type, include or exclude projection, sort, limit and skip, and a group stage with `$count`, `$sum` and `$avg` that runs as a read-only aggregation. Fields come from the collection's schema sample, the builder stays in sync with the query bar, and clauses it cannot show (such as `$expr`) are never overwritten without asking. Document drivers without a builder show the button disabled.

* **Saved document queries** — Queries built in the document builder can be named, saved per collection and reopened in the mode they were saved in.
* **Shortcuts for workspace commands** — Commands that ran only from the command palette now have shortcuts: Ctrl+, opens settings, Ctrl+Shift+E, Ctrl+Shift+R and Ctrl+Shift+T show or hide the editor, results and background tasks panels, and Ctrl+Shift+L, Ctrl+Shift+O, Ctrl+Shift+C, Ctrl+Shift+D, Ctrl+Shift+M and Ctrl+Shift+G open auth profile login, the AWS SSO wizard, a saved chart, a new dashboard, MCP approvals and a governance refresh. macOS uses Cmd instead of Ctrl. Export connections is now in the command palette.
* **Keyboard access to the notifications, sidebar views and last error** — Ctrl+Shift+B opens or closes the notifications center, Ctrl+Shift+5, Ctrl+Shift+6 and Ctrl+Shift+7 show the Connections, Scripts and Dashboards views of the sidebar, and Ctrl+Shift+X opens the most recent error in the audit viewer, as the error toast's View in Audit does. Each is also a command palette entry.
* **Keyboard-operable dropdowns** — A dropdown or multi-select that has keyboard focus now opens with Enter or Space, moves with J and K or the arrows, chooses with Enter, toggles a multi-select item with Space and closes with Escape. Choosing or closing gives focus back to the control that held it. Dropdowns driven by a keyboard ring, such as the execution context bar and the audit filters, keep their ring's keys.
* **Pane actions menu** — In the code editor, Shift+F10 opens a menu of the whole toolbar from the text, in every Vim mode and without Vim, and so do M and Shift+F10 in the execution context bar that Ctrl+K moves to. Script editors (Lua, Python, Bash) get an Actions button in their context bar, so Ctrl+K lands there as well and Enter, M or a click opens the menu. The menu lists Run or Cancel, Run in new tab, Save, Format, Query history, Explain, Chart, Refresh and the auto-refresh interval, each with its shortcut. J and K move, Enter runs the entry and Escape closes the menu. The auto-refresh entry opens the interval list with keyboard focus. The menu is also in the command palette as Open pane actions. The data table keeps M for its context menu.
* **Keyboard-driven export menu** — Ctrl+E in a result grid now opens the export menu with keyboard focus in it. J and K or the arrows move through the save and copy formats, Enter saves or copies in the highlighted format and Escape closes the menu and returns focus to the grid. macOS uses Cmd+E.
* **Result toolbar in the table menu** — The context menu of a result grid (M or Shift+F10) ends with a Toolbar submenu that lists the toolbar and header buttons shown at that moment, such as Export, Clear filter, Reset builder query, the view switch, Open query builder, the auto-refresh interval, Save or Revert all changes, chart Stats, Save chart, Maximize and Hide, each with its shortcut. Shift+F clears the WHERE filter of a table and reloads its rows, as the × in the filter field does.
* **Switch result views from the keyboard** — Shift+T in a result grid shows the result's next view (Data or Grid, JSON, Chart and the others it offers), wrapping, with the keyboard kept in the results. It works in a table and in the results of a query, where Alt+L and Alt+H keep switching result tabs. The Toolbar submenu of the M menu lists the views not shown as Show entries.
* **Keyboard focus in the side panels** — Ctrl+L in a result grid now moves focus into the value panel, row inspector, document panel or query builder open beside it, and Ctrl+H or Escape go back to the grid. Inside, J and K or the arrows scroll a line, Ctrl+D and Ctrl+U or Page Down and Page Up scroll a page, G and Shift+G go to the top and end, and Enter edits the value panel's text, with Escape to stop editing. The keys are listed under the Inspector context in Settings > Keybindings.
* **Value panel and row inspector buttons from the keyboard** — M (or Shift+F10) now opens the grid's context menu from inside the value panel or row inspector too, and its Toolbar submenu lists the open panel's buttons: the value panel's other formats, word wrap, Format, Compact and, once the value changed, Revert and Save, and the row inspector's Pin or Unpin. Before, those buttons needed the pointer.
* **Keyboard access to query result tabs** — In the results of a query, Alt+L and Alt+H show the next and previous result tab, wrapping at either end, and Alt+W closes the tab shown, returning focus to the editor when it was the last one. The pane actions menu of the code editor now also lists Next and Previous result tab, Close result tab, Maximize or Restore results and Hide or Show results while the query has results. Z and Ctrl+Shift+R maximize the results or restore the split, and Ctrl+Shift+E hides or shows them, in step with the header's maximize and hide buttons. macOS uses Cmd+Shift instead of Ctrl+Shift.
* **Keyboard access to the context bar targets** — Enter on the targets list of the execution context bar, shown for sources such as log groups and event streams, now opens the list with keyboard focus: J and K move, Space checks or unchecks a target, and Enter or Escape close the list and return focus to the bar. Before, Enter only opened the list and the pointer had to pick the targets.
* **Keyboard-driven background tasks panel** — With the tasks panel focused (Ctrl+Shift+4), J and K or the arrows move a selection over the tasks, G and Shift+G jump to the first and last, Space or Enter shows or hides the selected task's output, C cancels it, X dismisses it once it has finished and Shift+X clears the finished tasks. M or Shift+F10 opens a menu with the same actions and Hide the tasks panel. Clear finished tasks is also in the command palette. Before, J and K were bound but did nothing, and every task action needed the pointer.
* **Keyboard-driven notifications center** — While the notifications popover is open it keeps the keyboard: J and K or the arrows move a selection over its rows, G and Shift+G jump to the first and last, Enter opens the selected row (an approval in the MCP approvals tab, an error in Audit, the update's release notes, a finished job in the tasks panel), R marks it read, X dismisses it, I installs the listed update, Alt+L and Alt+H switch the filter, Shift+R marks all read and Shift+X clears the read rows. Escape or Ctrl+Shift+B closes it. Before, only Escape and the bell shortcut worked there.
* **Toast buttons from the keyboard** — Ctrl+Shift+Y opens a menu of the newest toast's buttons, such as Copy, View in Audit or Reconnect now, plus Show or Hide details and Dismiss. J and K move, Enter runs the button and Escape closes the menu. It is also in the command palette as Open toast actions. macOS uses Cmd+Shift+Y.
* **Switch the query history lists from the keyboard** — Alt+L and Alt+H show the next and previous list of the query history, Recent or Saved, from the list and from its search, rename and save fields. On macOS, where Option with a letter types a character, the fields keep the key. The keys are listed under the History context in Settings > Keybindings.
* **Keyboard keys for the SQL and query previews** — In the SQL Preview and Query Preview dialogs, Enter or Ctrl+C copies the query and closes the dialog, as the Copy button does, J and K or the arrows scroll the query a line, and Page Up and Page Down scroll it a page. macOS uses Cmd+C. The keys are listed under the SQL Preview context in Settings > Keybindings.
* **Reorder tabs from the keyboard** — Ctrl+Shift+Page Up and Ctrl+Shift+Page Down move the active tab one place left or right, as dragging it does. Both are also command palette entries (Move tab left, Move tab right). They use Ctrl on macOS too, like Ctrl+Tab.
* **Keyboard-driven SQL query builder** — After Ctrl+L moves focus from a table's grid into the query builder, J and K move a cursor over its rows (columns, WHERE conditions and groups, joins, grouping, sort keys, assignments and execution options), H and L move between a row's fields, and Enter or I types in the field, opens its dropdown or presses its button. A adds a condition, join, sort key or assignment, Shift+A adds a filter group, X or D removes the row, Space flips AND / OR, ASC / DESC or a column's checkbox, Alt+L and Alt+H switch between SELECT, UPDATE and DELETE, Ctrl+Enter runs and Ctrl+S saves. M or Shift+F10 opens a menu with the row's actions, Run, Open in Editor, Save, Reset, the modes and Close. Escape leaves a field and then the builder. A keyboard run goes through the same confirmation and mutation policy as the Run button. The keys are listed under the Query Builder context in Settings > Keybindings. macOS uses Cmd instead of Ctrl for the run and save chords.
* **Keyboard-driven document builder** — The document builder of a collection takes the same keys after Ctrl+L: J and K move over the query name, the saved queries while their list is open, the filter groups and conditions, the projection, the sort keys with limit and skip, and the group stage; H and L move between a row's fields. Enter on a field opens the field picker with its search focused, where typing a path and Enter picks it; Enter on an operator opens the operator list, driven by J, K and Enter; Enter on a value types in it. A adds a condition, projected field, sort key, group key or accumulator, Shift+A adds a group, X removes the row, Space flips all-of / any-of, a switch or a sort direction, Shift+J and Shift+K move a sort key, Alt+L and Alt+H switch between Find and Aggregate, Ctrl+Enter finds or runs the pipeline and keeps the keyboard in the builder, and M lists the row's actions with Find or Run pipeline, Open in editor, Save, the saved queries, the modes and Close. The keys are listed under the Document Builder context in Settings > Keybindings.
* **Keyboard-driven charts** — Chart tabs now take the keyboard: H and L highlight the previous and next point of the focused series, G and Shift+G the first and last, J and K move the point to the neighboring series, and the crosshair and readout follow it as they follow the pointer. Space hides or shows the focused series, Alt+L and Alt+H switch the chart type, ] and [ step the time range (Custom included), F5 runs the chart again and Ctrl+S (Cmd+S on macOS) saves it, with Enter and Escape in the name prompt. M or Shift+F10 lists the rest of the toolbar: auto-refresh interval, the custom range controls and Apply, the X, Y, Group and Aggregation pickers (J and K move, Enter picks, Space toggles a Y column, H and L switch picker), Stats and the metric picker controls. The chart view of a result takes the same point keys, and its table menu's Toolbar entry lists the chart type, axis pickers and time range.
* **Keyboard-driven dashboards** — A dashboard tab now takes keymap keys in View and Edit mode, listed under the Dashboard context in Settings > Keybindings: H, J, K, L or the arrows select a panel (the nearest one on the next row for J and K), G and Shift+G the first and last, and a ring marks it. Enter or I opens the panel, so a chart panel takes the chart keys and an inspector panel the table keys until Escape; C configures it, R or F2 renames it, X or Delete removes it, Space folds a divider's section and A adds a panel. In Edit mode Shift with H, J, K or L moves the panel one grid cell and Alt+Shift with them resizes it, refused like a drag when it would leave the grid or cover another panel. Alt+L and Alt+H switch View and Edit, ] and [ step the shared time range, F5 refreshes, and M or Shift+F10 lists all of it with the auto-refresh interval and the custom range controls. In the Configure popover H and L open the axis pickers, J and K move, Space or Enter pick and Alt+L and Alt+H switch the chart type.
* **A dashboard chart panel's own auto-refresh from the keyboard** — With a chart panel opened (Enter), M now also lists the panel's own auto-refresh interval, which opens its interval list with keyboard focus. The dashboard's interval stays a separate entry. Before, only the pointer reached a panel's own interval.
* **Connection imports from the keyboard** — In the Connection Manager's driver list, I opens Import connections and Shift+I opens Import from another client, and both buttons show their keys. Typed into the driver filter, the letter stays text. Import from another client is also a command of its own in Settings > Keybindings.
* **Keyboard-driven Add Panel dialog** — Alt+L and Alt+H switch the dialog's tabs. From the search the arrows move through the chart list and Enter adds the checked charts, or the highlighted one when none is checked. Tab moves into a list, where J and K move, G and Shift+G jump, Space checks a chart or picks a namespace or metric, H and L switch between the Metric tab's two lists and / goes back to the search.
* **Keyboard access to instance inspectors** — An instance inspector tab now takes the table keys, M opens the selected row's context menu with the driver's row actions (such as Kill session), Enter and Escape answer the confirmation, and F5 fetches a fresh snapshot.
* **Keyboard-driven MCP approvals** — The MCP approvals tab now takes keymap keys, listed under the MCP Approvals context in Settings > Keybindings: J and K or the arrows move over the pending calls, G and Shift+G jump to the first and last, A approves and R rejects the selected call, Enter or I types the rejection reason and Escape returns to the list, F5 reloads, and M or Shift+F10 lists the same actions. Approve and Reject can be rebound, and the buttons show the keys in effect.
* **Keyboard-driven schema diff** — A schema diff tab now takes the keyboard: J and K or the arrows move a cursor over the comparison mode, the reference databases, connections or snapshots, Compute, every applicable change and the Preview DDL and Apply buttons, H and L move between a row's buttons, Enter presses the one under the cursor, Space checks or unchecks a change and F5 computes again. M or Shift+F10 lists Compute, Preview DDL, Apply and the two modes. Apply keeps its confirmation. Before, the tab dropped every key.
* **Keyboard access to dump analysis** — In a dump analysis tab, Alt+L and Alt+H move between the Largest keys and By prefix tables, Escape cancels an analysis that is still reading the file, and M lists the other table, a sort per column of the table the keyboard is in and Cancel. Before, the second table, the column sorts and Cancel needed the pointer.
* **Keyboard access to object storage** — In the object browser, M now opens the selected row's menu (before, only a right click did), which also lists Open in system viewer for an object and the listing's buttons: Upload, New folder, Copy the current path, Load more, Show as a list or a tree, and, while a preview shows them, View versions, Load anyway and Discard. With no row selected, M lists the same buttons. In the bucket list, M lists Browse, Calculate size, New bucket and Refresh. In an object editor tab, Escape takes the keyboard out of the text, Enter puts it back, and M then lists Save, Discard, Find, the Auto / Raw interpretation, Reload and Load anyway.
* **Keyboard access to the key-value browser's buttons** — The M menu of the key-value browser now also lists the value panel's buttons (reload the value, the other View as choices and the decompression list of a string value, which opens with keyboard focus, preview or load a large value, a stream's pending entries and claim form) and the toolbar's (tree or list layout, auto-refresh interval, bulk delete, and Stop or Search whole keyspace during a filtered scan). Alt+L and Alt+H step the key type filter, and the mode of the open expiry editor.
* **Keyboard access to the document query bar** — In a document collection, the Toolbar submenu of the M menu now lists the Builder button as Open query builder, or Close builder while the builder is open, Find, Query history, Back to the documents while stepped into a nested value, the other views and, while a commit conflict shows, Reload document and Apply my change; Save all changes and Revert all changes run the edit bar's Commit and Revert. Query history opens the history menu with keyboard focus: J and K move, Enter reruns the query and Escape closes it. Shift+F empties the filter slot and finds, and Alt+L and Alt+H move between the Documents, Schema and Aggregate views.
* **Keyboard access to the audit viewer's export and view switch** — In the audit viewer, Ctrl+E (Cmd+E on macOS) opens the Export menu with keyboard focus: J and K move between CSV and JSON, Enter exports and Escape closes it. Alt+L and Alt+H switch the audit log between the event table and the chart. A row's M menu now also offers Copy row as JSON and, for an agent call parked for approval, Open approval, as the row's detail does.
* **Schema diagram view controls in the context menu** — The schema diagram's M menu now also lists Reset view (100%), Fit to view, Arrange tables, Show column types and Show indexes, which only the toolbar offered before.
* **M opens the pane actions where the results have no menu** — In a results area whose document has no context menu of its own, M and Shift+F10 now open the pane actions menu instead of doing nothing.
* **Rebindable settings keys** — The keys of the settings sections are now keymap commands of the Settings Window context, listed and rebindable in Settings > Keybindings: N, D and I add, delete and import in the profile lists (proxies, SSH tunnels, auth profiles, hooks, services, MCP), and in the key bindings editor R resets the selected binding, P edits its context, Delete or Backspace removes its shortcut, F focuses the filter, and the new Shift+R and C reset every binding and open the context filter. The About page's two links, and the Open browser, Copy URL and Cancel buttons of a login that waits for the browser, are now in the keyboard ring.
* **Vim mode in every multi-line editor** — With Settings > General > Vim mode on, Vim editing now also works in the S3 object editor tab, the object browser's preview editor, the cell editor and document preview dialogs, the import dashboard's JSON editor, the add panel dialog's query editor, the value panel, and a document collection's JSON view and aggregation pipeline. Read-only viewers take motions, Visual selection and yanks: a decoded view in the object browser's preview, the document tree's Raw JSON view, the query builder's SQL preview, the SQL and query preview dialogs and an external audit event's details. Outside the code editor the first Escape leaves Insert mode and the next one does what Escape did before (close the dialog, leave the editor), and Enter in Normal mode moves down instead of confirming a dialog. Turning the setting on or off updates open editors at once.
* **Vim leader key** — In Vim Normal and Visual modes, Space followed by a second key runs a command without leaving the home row: Space A opens the pane actions menu, Space R runs the query, Space E explains it, Space S saves, Space F opens the find panel, Space H and Space L switch the panel's tab and Space P opens the command palette. A key no sequence uses, or no key within a second, leaves Space doing nothing, and Insert mode still types a space. The sequences work in every editor with Vim mode. Inside a dialog they belong to the dialog: Space S saves the cell editor or the document preview, or confirms Import dashboard, Space F opens the editor's find panel, and a command the dialog has no use for does nothing and never reaches the document behind it. They are listed and rebindable under Vim Normal in Settings > Keybindings, where keys recorded after the leader keep following it. Settings > General > Leader key switches the leader to comma or backslash, and open editors follow when you save. Explain query is also a keymap command of its own. The Vim mode setting now reads Vim mode in editors.

### Changed

* **MongoDB extended JSON dates** — `{"$date": "<RFC 3339>"}` in the query bar, in aggregation pipelines and in document edits is now stored as a date. An invalid date string there now fails with an error instead of being saved as a nested object.
* **Global shortcuts while typing** — Shortcuts that hold Ctrl or Cmd, such as Ctrl+Tab, Ctrl+1 to Ctrl+9, Ctrl+W and Ctrl+Shift+P, now work while a text field outside a dialog has focus, such as the sidebar search or the execution context bar. Letters, Tab, Escape, Enter and the arrows stay with the field, and dialogs, menus, dropdowns and pickers keep the shortcuts out until they close.
* **Tab in the code editor** — In Vim Normal and Visual modes, Tab and Shift+Tab now move focus to the next or previous pane instead of doing nothing. Insert mode and editors without Vim keep Tab for indentation.
* **Buttons activate on release** — Buttons, menu rows, list rows and links that acted as soon as the mouse button went down, such as chart axis pickers, dropdown items, the window controls, key-value rows and the tab close button, now act when the button is released and are exposed to assistive technology as clickable. Drag handles, resize grips and dismissing a menu by pressing outside it still act on press.
* **Ctrl+Shift+X clears the error badge** — Opening the most recent error in the audit viewer with Ctrl+Shift+X (Cmd+Shift+X on macOS) now also clears the unread count on the status bar's error badge, as a click on the badge does.
* **Dashboard panel keys** — Enter on a selected dashboard panel now opens it for the keyboard instead of opening its Configure popover, which moved to C. The arrow keys, Enter, F2 and Delete are now rebindable keymap commands, joined by H, J, K and L; Backspace no longer removes a panel (X does).
* **Decoded S3 objects take the keyboard** — A decoded (non-raw) view in the S3 object editor tab and the object browser preview is now a focusable read-only editor instead of a disabled one, so its text can be selected, copied and moved through with Vim motions.
* **SQL preview with Vim mode** — With Vim mode on, the SQL and query preview dialogs open with the keyboard in the query, so J and K move the cursor instead of scrolling the dialog. Without Vim mode they scroll as before.

### Fixed

* **Linux AppImage packaging** — Bundle the shared-library dependency closure, including xkbcommon-x11 and runtime-loaded fontconfig, and build both Linux architectures on Ubuntu 22.04 rather than the newer runner libraries. CI checks the produced AppImages for missing dependencies, GLIBC requirements above 2.35 and early startup failure under Xvfb. AppImage downloads are now named `dbflux-x86_64.AppImage` and `dbflux-aarch64.AppImage`, without the old filename aliases; host graphics drivers are still required.
* **MySQL functional indexes no longer crash DBFlux** — On MySQL 8 and Aurora MySQL 3, loading the details of a table with a functional index, such as `INDEX ((lower(email)))`, no longer aborts the app. The index lists its expression, for example ``(lower(`email`))``.
* **MCP connections with AWS SSO auth profiles** — The MCP server now lists AWS auth profiles from `~/.aws` the way the app does, so a Managed (SSM) connection that uses an AWS SSO profile no longer fails with "Managed access requires an auth profile".
* **Point inspector and Show in tree in table charts** — The chart of a table or collection tab now shows the point inspector for the point under the pointer or the point picked with H and L: the series, time and value, and every column of the row behind it. Show in tree, from the inspector or the table menu's Toolbar entry, selects that row in the table and scrolls to it, leaving a chart-only view for the table. Before, the inspector never appeared. Charts of query editor results still show no inspector.
* **Row actions in the keyboard menu** — The context menu of a result row opened with M or Shift+F10 now lists the driver's row actions, such as Kill session in an instance inspector, which only a right click showed before.
* **Tab in the find panel** — Tab and Shift+Tab no longer get stuck in the editor's find panel when the replace field is hidden: they move focus between panes. With the replace field shown they still switch between the two fields.
* **Escape in the sidebar search** — Escape in the sidebar search field now returns focus to the tree and keeps the typed filter.
* **Sidebar cursor on focus** — When the sidebar tree gains focus with no row selected, from the search field, Ctrl+H or focus on launch, it now selects the row selected last, or the first row, so H, L and Enter act on the first press. Before, J had to be pressed first. A selection already in place is kept.
* **L connects a disconnected connection** — L on a disconnected connection in the sidebar now connects it and opens it once connected, as Enter and the row's chevron do. Before, only Enter connected. H on a connected connection still only collapses it.
* **Show in tree in the chart point inspector** — The Show in tree button now acts only when it is clicked, on release, instead of on any press inside the point inspector. While a chart point is under the pointer, the Toolbar submenu of the table menu offers the same action from the keyboard.
* **Slash in the query history fields** — Typing / in the query history's search, rename or save-name field now inserts the character. Before, the key was taken as the shortcut that focuses the search, so it never reached the field. From the history list, / still focuses the search.
* **Enter in the pane actions menu opened from the editor** — With the pane actions menu opened by Shift+F10 from the code editor text, Enter now runs the highlighted entry instead of breaking the line in the editor, and Escape returns the keyboard to the editor.
* **Tab in the key-value dialogs** — Tab and Shift+Tab in the New key and Add member dialogs now move through their fields like J and K. Before, Tab moved focus to the next pane behind the open dialog.
* **Enter confirms a dangerous console command** — When the key-value console asks to confirm a dangerous command, Enter in its empty field now runs it, as Run anyway does. Before, only the pointer could confirm it.
* **Discard from the keyboard in the object browser** — The dialog that asks what to do with unsaved edits when you leave an object now opens with Save focused and keeps Tab and Shift+Tab among Save, Cancel and Discard, so Enter or Space presses the focused button. Before, Enter saved, Escape cancelled and Discard needed the pointer.
* **Dropdowns in the auth profile form** — Enter on the provider field, or on a field that picks from a list, now opens that list with keyboard focus. Before, Enter did nothing there and only the pointer could choose.
* **Arrow, Page and tab keys in the connection manager** — Down and Up now move through the connection form like J and K. While a field is edited, Down, Up, Ctrl+L and Ctrl+H leave it for the next or previous field or tab, and Page Down and Page Up move an open dropdown a page. Before, those keys did nothing there.
* **Every field of the connection form from the keyboard** — The connection form's keyboard ring now continues past the password through the driver's other fields, such as the auth profile picker of AWS connections, then the SSL mode and the certificate pickers, and after a failed test it reaches the banner's Copy button. Before, those controls were skipped and needed the pointer.
* **Hook and MCP tabs of the connection form from the keyboard** — The Settings tab's ring now stops on each phase's hook dropdown, where Enter opens it with keyboard focus, and the MCP tab has a ring of its own: the MCP switch, the client filter, each listed client, the selected client's access switch and its role and policy pickers. Before, those controls needed the pointer.
* **Keyboard-driven migration wizard** — The migration wizard now takes keymap keys on every step, listed under the Migrate Wizard context in Settings > Keybindings. Alt+L and Alt+H continue and go back, and Ctrl+Enter continues or, on the Confirm step, starts the run. In Source and Target, J and K move through the tree, H and L collapse or expand a node or move between the two trees, and Enter or Space checks a table or chooses the target database. In Tables Mapping, H and L move between a row's target name, mode and Columns, and Enter types the name, opens the mode list or opens the column drill-in, whose source-column lists open with Enter. In Options, Enter types the segment size and Space flips the referential-integrity switch. On Confirm, Space checks the destructive-plan acknowledgment and Shift+J and Shift+K reorder the load order. M lists the footer and step buttons, including Set all to a mode, Cancel migration and Close. macOS uses Cmd+Enter.
* **Typing in the document tree search** — The search field of a document tree now types every letter. Before, letters the tree binds, such as J, K, H, L, G, E, T, R and N, ran tree actions instead of reaching the field, and the field took the keyboard back on every redraw. Enter in the field now returns the keyboard to the tree with the matches kept, so N and Shift+N step through them, and Escape closes the search. The inline value editor keeps its letters too.
* **Tab inside dialogs** — Tab and Shift+Tab now cycle through the controls of an open dialog and wrap around, instead of moving focus to the panels behind it.
* **Vulnerable website dependencies** — The pnpm workspaces of the website and of its MCP server override vulnerable transitive dependencies with patched versions, such as `undici` and `sharp`.
* **Images in the versioned docs** — The versioned documentation build now mirrors `resources/dbflux.png` from each version's git ref next to the markdown it renders, so images the rendered documents reference, such as the README's, load on every published version instead of showing a broken image.

## [0.8.4] - 2026-09-29

### Fixed

* **Typing in the cell editor and document preview** — The cell editor and the document preview dialogs put the keyboard in their text editor when they open, so typing works without clicking it first; Escape and the save shortcut still work from the editor.
* **Letters in connection manager text fields** — Typing `h`, `j`, `k`, `l` and `/` in the connection manager's text fields, such as the driver filter, inserts them instead of running navigation; with no text field focused they still navigate.

## [0.8.3] - 2026-09-29

### Fixed

* **Editing in the object browser preview** — The text preview of an object's own content accepts typing again, so its Save and Discard buttons work; a decoded view (gzip, MessagePack and similar) stays read-only.

## [0.8.2] - 2026-09-27

### Changed

* **Vim search uses the find panel** — In Vim mode, `/` opens the editor's find panel instead of a separate search prompt. Enter and Shift+Enter move the cursor to the next or previous match and keep the panel open, Esc closes it and keeps the query for `n` and `N`, and Ctrl+J returns to the editor.
* **Pane navigation in the code editor** — Ctrl+H, Ctrl+J and Ctrl+K move focus between panes in the code editor with or without Vim, as everywhere else in the app. Find and replace moves to Ctrl+Shift+H on Linux and Windows.

### Fixed

* **Vim keys in the find panel** — Typing in the editor's find panel no longer runs Vim commands, so letters such as `h`, `j`, `k` and `l` reach the search field.
* **Ctrl+H and Ctrl+F in text fields** — Text fields without search no longer swallow Ctrl+H and Ctrl+F, so the app shortcuts bound to those keys run.

## [0.8.1] - 2026-09-27

### Fixed

* **Text on macOS** — Text renders again on macOS. Version 0.8.0 was built without the macOS text system, so every label, input and menu was blank (#768).

## [0.8.0] - 2026-09-26

### Added

* **Bolt Byzantium redesign** — New look across the whole app in dark and light: Archivo and JetBrains Mono type, byzantium accent, chamfered controls, and an islands layout where the sidebar, documents, inspectors and side panels float as separate panels. Settings and the Connection Manager follow the same layout. The theme choices are Follow system, Dark and Light.

* **Notifications center** — The title-bar bell opens a popover with pending MCP approvals, user-facing errors, available updates and finished long tasks, with an unread badge colored by urgency. Approvals are reviewed in the approvals tab; the bell never approves anything.

* **MCP approvals and Migrate data as tabs** — Both open as document tabs instead of overlays, so the app stays usable while they are open. Rejecting an MCP request can carry a reason that the agent reads back and the audit log records. One migration runs at a time.

* **Editor run markers** — Each statement gets a run marker in the gutter, the statement under the cursor is highlighted, and the toolbar shows the statement count and the last run time. File-backed scripts show their path and saved state. Results gain a Data / JSON / Chart switch, a search box that filters rows, content-sized columns and a read-only footer.

* **Query history as a side panel** — History opens as a panel next to the editor instead of a modal.

* **Aggregate view for document collections** — Collections on drivers that support it (MongoDB) gain an Aggregate view with a JSON pipeline editor and read-only results. Pipelines with `$out` or `$merge` go through the dangerous-query confirmation and are recorded in the audit log.

* **Redis key list** — Keys can be browsed as a namespace tree or a list with TTL and size columns, filtered by type on the server, and deleted in bulk by pattern with a preview. Key expiry can be edited, JSON and hex views are available for strings, sorted sets and streams have dedicated panes, and a command console runs against the open database.

* **Document collections** — Collections open in the tree view, have a schema view sampled from the collection, and a Document side panel that shows the selected document as a typed tree with pending edits highlighted. The query bar slots have examples and tooltips.

* **Editable keybindings** — Settings > Keybindings lists every command by context and records new chords, including multi-key sequences.

* **Per-class MCP approvals** — Each policy sets Allow, Ask or Deny per execution class. New policies allow metadata and reads and ask for everything that changes data.

* **Row inspector** — Fields show their type and a boxed value, the header shows the primary key, and references list incoming rows with their counts.

* **Sidebar** — Connected profiles show their round-trip latency, object-storage profiles list their buckets, empty Redis databases fold into one row, and object menus are captioned with the qualified name.

* **Object storage** — The buckets table has a details strip (region, versioning, encryption, public access, size) and the object browser selects the first object on open.

* **Update checks and What's new** — Settings > Updates checks GitHub releases on the chosen channel; available updates appear in the notifications center, and a welcome dialog and a What's new dialog show on first run and after an update.

* **Schema diagram details** — The diagram fits every table on open, and selecting a table opens a panel with its indexes, foreign keys and the tables that reference it.

* **Vim single-character replace** — Normal `r{char}` replaces the character under the cursor, and `Nr{char}` the next N characters on the line, as one undo step; the cursor stays on the first replaced character. It does nothing when fewer than N characters remain before the line ending, on an empty line, or in read-only editors. `r` with `Enter` replaces the characters with one line break that keeps the line's indentation, and `r` with `Tab` writes tabs. `Escape`, `Backspace`, `Delete`, the arrow keys, and leaving the editor cancel without editing; shortcuts cancel and still run. The character can come from an input method (IME). Live UI and IME validation are not claimed.

* **Vim Replace mode** — `R` enters Replace mode, shown as `REPLACE`. Typed characters overwrite the character under the cursor and are appended at a line ending; `Backspace` restores what the session overwrote; `Escape` returns to Normal. The session is one undo step, and read-only editors ignore `R`. Text that arrives without a key press, such as an IME commit, is inserted rather than overwriting. A count before `R` is ignored.

* **Vim Visual Block change** — Visual Block `c` deletes the block columns on every row that reaches the block's left column and enters Insert on the first of those rows; `Escape` inserts the typed text at the same column of the other rows, all in one undo step. Typed text containing a line break is not copied, and leaving the editor ends Insert without copying. Read-only editors keep the selection.

* **Vim Visual character and line change** — `c` changes inclusive selected characters or logical lines through native editing and enters Insert for replacement. One ordinary undo restores the original text and collapsed anchor. Selected-query bytes remain unchanged. Read-only changes leave the selection intact without entering Insert; an empty character or line selection enters Insert without deleting text. Linewise changes handle a trailing empty logical row after LF or CRLF. The 1000-change undo cap, stale-IME limitation, and lack of live UI validation still apply.

* **Vim Normal-mode change commands** — `c` accepts characterwise `h` / `l`, linewise `j` / `k`, word motions `w` / `W` / `e` / `E` / `b` / `B`, and linewise `gg` / `G`, alongside `cc`. `cw` changes through the next `w` boundary. Prefix and inner counts multiply (`2c3w` spans six motions); absolute targets clamp to 1-based rows (`2c3G` targets row 6, while bare `cG` targets the last row). Linewise changes preserve the separator before the following row; counted `cc` includes existing LF or CRLF terminators. Native deletion and Insert replacement form one undo step in ordinary sessions with the first caret restored; read-only changes do nothing. A Vim redo key remains unsupported. Undo groups cap at 1000 changes, so long sessions may require multiple steps. A late stale IME unmark after the next composition starts may prematurely commit the active native composition and split the Vim undo group; transitioning to read-only or Normal finalizes displayed preedit as-is instead of accepting a later candidate. Full IME safety and live UI validation are not claimed.

* **Vim local marks in code editors** — Normal-mode `m{a-z}` sets or
  overwrites a per-document lowercase mark; `'{a-z}` jumps to its line's first
  non-blank character, while backtick followed by the letter jumps to its exact
  position, clamped to a Normal cursor. Marks work in read-only editors and
  follow native edits, IME commits, undo, and redo. Insertions at a mark move
  it after inserted text; deletion or replacement of marked content collapses
  it to the changed range's start, so undo need not restore the deleted-interior
  position. Wholesale value replacement, disabling Vim, or closing the document
  clears marks; they are not shared across tabs or sessions. Desktop IME and
  rendered UI validation remain pending.

* **Vim literal search in code editors** — In Normal mode, `/` opens a native
  text prompt; `Enter` searches forward from the cursor with wrap and
  case-sensitive literal matching. `Escape` cancels without changing the cursor
  or last query. Counted `n` / `N` repeat forward / backward, including in
  read-only editors. Each tab retains its own search query; `Tab` / `Shift+Tab`
  leave focus in the prompt without action. Regex and Vim-style search
  highlighting are not supported; desktop IME and rendered UI validation remain
  pending.

* **Vim pending keys in the code-pane strip** — Shows incomplete raw key
  sequences such as `2`, `2d3`, and `4g`. The sequence clears on completion,
  interruption, focus loss, `Escape`, or `Tab`; no command history or workspace
  status-bar display is added.

* **Vim absolute-line motions** — Normal and Visual `gg` / `G` move to the
  first / last logical line; `Ngg` / `NG` target a clamped 1-based absolute
  line. Visual selection extends; interrupted or unfocused pending `g` clears.
  Normal `d` / `y` with `gg` / `G` now deletes / yanks whole lines through
  the clamped absolute target (bare `gg`: first; bare `G`: last). Prefix or
  inner counts target a 1-based row; together they multiply (`2d3G`: row 6),
  so `1dG` differs from bare `dG`. Read-only deletion is a no-op; yank still
  copies to the clipboard, and deletion is one undo step.

* **Vim Visual selection operators** — Visual character, line, and block
  selections support `d` / `x` deletion and `y` yank to the system clipboard.
  Block deletion uses disjoint row ranges in one undo step. An empty selection
  returns to Normal without editing or changing the clipboard; read-only
  deletion keeps the selection with no effect, while yank still works. `dd`
  and `cc` remain Normal-only.

* **Vim horizontal and vertical operators** — Normal-mode `d` and `y`
  accept `h`/`l` as characterwise motions and `j`/`k` as linewise motions.
  Operator and motion counts multiply (`2d3j` spans six lines). Yanks use
  the system clipboard; read-only deletes do nothing, and each delete is
  one undo step. This is not full Vim compatibility.

* **Vim word-motion operators** — Normal-mode `d` and `y` accept `w`/`W`,
  `e`/`E`, and `b`/`B`. Operator and motion counts multiply (`2d3w`);
  `w`/`b` ranges exclude the destination and `e` ranges include it (also
  for uppercase variants). Yanks use the system clipboard, read-only deletes
  do nothing, and each delete is one undo step. Normal `c` now supports these
  word motions and `h`/`j`/`k`/`l`; this is not full Vim compatibility.

* **Whole-line Vim commands** — Normal-mode `dd` deletes and `yy` copies whole
  logical lines to the system clipboard. Prefix counts and counts between the
  repeated keys apply, stopping at EOF. Existing line endings are preserved in
  yanks; deleting the final line removes its preceding separator. Read-only
  `dd` does nothing, and each counted deletion is one undo step.

* **Expanded Vim editing in code editors** — Normal mode now supports `a`/`A`/`I`
  insertion positions, `e`/`E`/`w`/`W`/`b`/`B` word motions, motion counts,
  and counted `x`/`u`. `v` and `V` now select characters or whole lines using
  real editor ranges; motions and counts extend the selection, `Escape` exits,
  and `Ctrl+Enter` passes nonempty selected query text to execution. Normal
  `Ctrl+v` enters genuine multi-range, display-row rectangular Visual Block
  selection; Insert `Ctrl+v` still pastes. `Ctrl+Enter` joins ordered nonempty
  row fragments with newlines (as with mouse Alt-drag), falling back to the
  full buffer for whitespace-only selections. Block columns count Unicode
  scalars, so tabs, wide characters and combining graphemes may not align to
  visual cells. Live UI visual validation remains pending; pixel-perfect
  alignment is not claimed.

* **Opt-in Vim mode for code editors** — Settings → General → Editor adds a
  Vim mode toggle, off by default. Code editors then open in Normal mode,
  where `h`/`j`/`k`/`l` and `Enter` move, `i` enters Insert mode, `x` deletes
  a character and `u` undoes; `Escape` closes an open completion menu or
  returns to Normal mode. Normal mode inserts no text from any key, paste, or
  input method, and application shortcuts keep working. A strip under the
  editor shows `NORMAL` or `INSERT`.

### Changed

* **Menu and command wording** — Menus and command names use sentence case, and `…` marks only items that open a dialog that asks for more input.

* **Sidebar keys** — In the sidebar, `x` opens the drop confirmation for the selected table, collection or database, and `r` refreshes the selected object instead of the whole connection.

* **MongoDB aggregate classification** — Aggregates with `$out` or `$merge` are classified as writes, which also applies to MCP policies.

* **Background tasks panel** — The collapsed bar is gone; the status bar chip opens the panel, and focus cycling skips it while it is closed.

* **Usage guide** — The usage guide is split into task pages (Getting started, Schema browser, Editor, Results, Key-value, Documents, Query builder) and a separate Keyboard reference.

* **Editor queries now carry a row limit, and drivers that cannot enforce it
  refuse them.** Every query run from the query editor asks the driver for at
  most Settings → General → Execution Safety → **Editor row limit** rows
  (default 10,000, minimum 1, cannot be turned off). MongoDB, Redis, Turso,
  InfluxDB, ClickHouse, Redshift, CloudWatch, external RPC drivers, and
  DynamoDB writes cannot enforce a row limit, so editor queries on them now
  fail with an "Operation not supported" error before they run. Scripts,
  connection hooks, and metrics are unaffected, and no timeout is added.

* SQL Server explicit row limits retain at most N rows across every result set of a batch and flag actual omissions, including at zero; every set is drained, so later statements and mutations finish and late errors propagate. Explicit timeouts and bounded instance requests are refused before execution without clearing a pending cancellation; unbounded requests remain compatible. The row cap does not bound bytes, server work, or elapsed time; Azure SQL Database and Managed Instance were not verified.

* SQLite explicit row limits retain at most N rows across the row-producing statements of a request (including `PRAGMA`, `WITH`, `VALUES`, and `RETURNING`) and flag actual omissions, including at zero; every statement still runs to completion, so mutations finish and late errors propagate. Bounded multi-statement batches are split with SQLite's own lexer and run in order under that one budget, so statements after the budget is exhausted still run, and a failure stops the batch as it does without a limit. Explicit timeouts and bounded instance requests are refused before execution; unbounded requests remain compatible. The row cap does not bound memory, engine work, or elapsed time, and splitting a bounded batch is quadratic in statement length.

* PostgreSQL explicit row limits retain at most N rows across every statement of a request and flag actual omissions, including at zero. Bounded multi-statement batches, previously refused, run statement by statement through the typed streaming path under that one budget, so statements after the budget is exhausted still run and a failure stops the batch. The driver keeps the transaction boundaries of the unbounded simple-query run: statements outside a user transaction run in a transaction the driver commits or rolls back, a `BEGIN` in the script adopts earlier statements, and an open session transaction is joined. `PREPARE TRANSACTION`, and savepoint or chained commands after statements outside an explicit transaction, are refused before execution. Explicit timeouts and bounded instance requests are refused before execution without clearing a pending cancellation. A batch containing a SQL-standard `BEGIN ATOMIC` body fails with a syntax error instead of running.

* MySQL/MariaDB explicit row limits retain at most N rows across script/server result sets and flag actual omissions, including at zero; later mutations finish and errors propagate. Explicit timeouts and bounded instance requests are refused before execution; unbounded requests remain compatible. The row cap does not bound bytes, server work, engine allocation, or elapsed time; hosted MariaDB was not verified.

* ClickHouse and Redshift now refuse explicit query row limits (including zero) and statement timeouts before dispatch or preparation; unprotected queries retain existing behavior, including possible full-result buffering. ClickHouse HTTP timeout does not guarantee server cancellation, and the Redshift early-refusal regression uses PostgreSQL 16 protocol compatibility rather than a hosted Redshift cluster.

### Fixed

* **Credentials in connection strings** — Passwords in `postgresql://`, `mongodb+srv://`, `rediss://` and other URLs, and `password=` or `token=` parameters, are now redacted in audit events and driver error messages. The previous pattern missed `postgresql://`.

* **Quieter shutdown** — Closing the app no longer logs an error for drivers that cannot cancel a running query.

* **Vim Visual selection caret** — Visual character and line selections retain
  their selected text while rendering the caret at the active head, including
  upward motions and lines whose selection includes the next line's start.
  Native selection, blur, and IME take caret ownership back. Live visual
  verification remains pending.

* **Vim linewise yank of a trailing empty line** — `yy` and linewise `y` motions
  copy the existing LF or CRLF separator instead of an empty clipboard value.
  Unterminated lines and empty buffers do not gain a newline.

* **SQLite cancel is no longer lost at query start** — cancelling a SQLite
  query right after it started, before its first statement began running,
  did nothing: SQLite drops an interrupt that arrives before a statement
  steps, so the query ran on (forever, for an endless query). The query now
  checks the cancel request while it runs and ends as cancelled.

* **Chart group splits the lines** — a chart's Group binding was dropped
  before rendering and the chart engine never split series by it, so a
  measurement with tags `host=a` and `host=b` drew one line zigzagging
  between both hosts, and the axis bar showed `Group —`. The first text
  column now becomes the default group for a time-series collection when it
  holds at most 12 distinct values, and a group, default or picked in the
  axis bar, draws one line per value.

* **Stacked bars stack by timestamp** — Stacked Bar summed series by point
  position, so series with different timestamps, such as grouped hosts,
  piled values from different times into one bar. Bars now stack the values
  that share an X value, and a series with no value there adds nothing.

* **Bar chart ticks match the bars** — Bar and Stacked Bar generated Y tick
  labels from the padded or stacked range but drew bars and gridlines with
  the unpadded per-series range, so a Stacked Bar segment of 4.25 appeared
  above the "4" tick and the labels bunched at the bottom. Bars, gridlines,
  tick labels and hover now share one Y range. For Stacked Bar it runs from
  zero to the tallest stack.

* **Time-series measurements open as a chart** — opening a measurement on an
  InfluxDB connection showed a document tree, the toolbar read
  `SELECT * FROM <bucket>.<measurement>` and the status bar `find ...`,
  whatever the connection's query language. A collection on a time-series
  connection now offers the Data, Chart and JSON views and opens as a chart
  when the result has a time and a numeric column. Data shows a grid, and a
  refresh keeps the view you picked. The toolbar and the status bar show the
  query the driver runs, which drivers supply through
  `QueryGenerator::collection_browse_query`. For InfluxDB that is InfluxQL.

* **Active query prompt shows the whole query** — the "Active query running"
  prompt showed the running task's label, which the editor cuts at 80
  characters, so a longer query ended in "..." as in the status bar. The
  prompt now wraps the full query text and caps it at six lines, adding an
  ellipsis only when it does not fit. When several queries run at quit, it
  shows the longest-running one and counts the others.

* External RPC drivers now refuse a query that sets a row limit (including
  zero) or a statement timeout, both in the client before the request is sent
  and in the driver host before the plugin connection runs it. Previously the
  host passed those options through with nothing to guarantee the driver
  honored them. Queries without either option run as before.

* `START TRANSACTION` and `BEGIN` now work from the SQL editor on MySQL,
  including as the first statement of a script. MySQL 8.4 refused them with
  "This command is not supported in the prepared statement protocol yet".

* `F5` now refreshes the focused document (table data, bucket list, object
  listing, key browser), and the audit viewer's `r` refreshes the audit list
  instead of the connection schema. The buckets empty state showed `r refresh`,
  but `r` renames in that view; the hint now shows the key the keymap binds.

* Refreshing a table or collection grid with unsaved cell edits no longer
  drops them: the refresh key, the toolbar button and the command palette show
  a warning to save or revert first, and auto-refresh skips its tick.

* **SSO wizard account and role labels** — the account-ID and role inputs on
  the AWS SSO wizard's second and third steps had only placeholders. They now
  have visible labels, which are also their accessible names, and stable
  `sso-field-account-id` and `sso-field-role-name` ids, like the first step.
  The login modal's waiting indicator now animates while it waits for the
  browser; the elapsed caption still counts whole wall-clock seconds.

* UI automation: `set_text` and `set_value` now fill a text input addressed by
  its element id, and `click_element` accepts text inputs and focuses them for
  `type_text`. Previously both failed on every input, `set_text` with a
  misleading document-range error, so filling a form needed coordinates.

* **Extra hook inputs in the Connection Manager** — the Hooks section of the
  Settings tab shows the "Extra pre-connect" (and post-connect, pre-disconnect,
  post-disconnect) input next to its label again, so extra hooks can be bound
  from the form. Each input takes comma-separated hook IDs or names, shows the
  extras already bound when a connection is edited, is reachable with j/k, and
  is addressable as `cm-setting-<phase>_hook_extra`.

* **More English-only labels are translated** — the audit viewer's tab title,
  filter-bar labels and its category and level chips, the "Off" and "Custom"
  auto-refresh options, the Default and Compact style options in Settings, the
  short time-range presets (15m, 1h, 6h, 24h, 7d), and the dashboard-import
  and export-connection toasts now follow the selected language. Object-storage
  audit events showed a `NULL` category chip; they now show their category.

* The SQL editor warns once when any delivered result set actually omitted rows; the
  data grid shows the warning for its selected result set, even when no rows were
  retained. A result that merely fills its limit is not flagged, and discarded
  stale executions do not raise omission warnings.

* **Cancelled import and migration tables** — after a cancel, the Done screen
  of the import and migrate wizards lists every table, and the table the
  cancel stopped shows as cancelled with the rows it kept instead of
  completed. An import whose connection closed just before the run started
  now reports the error and returns to the configure step, where it used to
  sit on a running screen whose Cancel did nothing. The import configure step
  scrolls its table list, so a bundle with many tables no longer overflows
  the dialog.

* Redis, Turso, and InfluxDB now refuse requested row limits (including zero)
  or statement timeouts before execution with `NotSupported`, rather than
  dispatching commands, SQL, HTTP, or instance-context queries without those
  protections. Unprotected execution remains available; the default editor
  cannot promise these protections on these backends.
  
* **Checkbox names in Settings and the Connection Manager** — every checkbox in
  the Settings window and the Connection Manager now has the text shown next to
  it as its accessible name. In Settings > General all eight checkboxes
  (`vim-mode`, `restore-session`, `requires-preview`, ...) had no name, so a
  screen reader announced a bare checkbox and UI automation could only find them
  by id. Element ids and behavior are unchanged.

* **Audit export asks where to save** — exporting from the audit viewer now
  opens the same save dialog as the other exports, with a timestamped default
  name (`audit_export_<YYYYMMDD-HHMMSS>.<csv|json>`), instead of writing to a
  fixed `~/Downloads/audit_export.*` path that a second export silently
  replaced. Cancelling writes nothing, and write failures are reported with a
  correlation id in the audit log.

* Reject MongoDB execution requests with row limits or statement timeouts before any operation dispatches.

* **Chart controls for missing features removed** — the chart toolbar's PNG
  button, the dashboard Configure popover's Export PNG action, and the point
  inspector's Annotate and Copy as query buttons are gone. They only showed a
  "coming in v0.7" toast or a disabled "Coming soon" label for features that
  do not exist. The point inspector keeps its Show in tree action.

* **CloudWatch query safety** — reject requested row limits and statement timeouts before Logs or Metrics dispatch; unprotected Logs queries retain the fixed SDK `StartQuery` limit of 1000, without a default timeout or server-work guarantee.

* **Audit degraded status** — Settings → Audit now shows a warning-colored dot
  when the audit database could not be opened, instead of the green "enabled"
  dot, and tells you to restart DBFlux. The copied "Audit cannot be enabled"
  error no longer repeats its prefix.

* The Redis key browser now fills each page across `SCAN` batches (and across
  masters on Cluster), bounded to 1000 round trips and 500 ms per page, so a
  sparse filter no longer returns empty pages. Keys repeated by `SCAN` appear
  once per page, and the page's key types are fetched in one pipeline instead
  of one `TYPE` round trip per key.

* **Prompt before abandoning a running query** — disconnecting a connection
  with a query still running, or closing the DBFlux window while any
  connection runs one, now opens the "Active query running" prompt instead of
  acting right away. **Cancel query** cancels the query and stays connected,
  **Keep waiting** changes nothing, and **Disconnect anyway** / **Quit anyway**
  cancels the query and continues. The prompt existed but nothing opened it.

* **Linux title-bar close follows the window-manager close** — the main
  window's in-app close button (client-side decorations) removed the window
  directly, skipping the running-query prompt and the graceful shutdown that
  saves pending edits and closes connections. It now takes the same path as
  closing through the window manager. Other windows keep their close behavior.

* **Cancelling a query no longer freezes the UI** — SQLite's cancel waited
  for the connection lock that the running query holds, so cancelling from the
  editor, the tasks panel, or the running-query prompt froze the window until
  the query ended (forever, for an endless query). SQLite now interrupts
  without taking the lock, and driver cancels for every backend run off the UI
  thread, so a slow network cancel cannot stall it either.

* The key browser filter now passes input containing `*`, `?` or `[` through
  as a glob, so a prefix search such as `leaderboard*` works; plain text still
  matches anywhere in the key. The header count now reads as the number of
  keys on the current page instead of implying a total.

* **Sidebar menus and failed connections** — the Databases folder, the
  instance metric and inspector folders, and the metric, inspector and
  Instance Overview leaves now open their context menu from right click and
  the row button, as `m` already did, and **Open** on those leaves opens them.
  A failed connect now leaves a red error icon on the connection row, with the
  error in its tooltip and **Retry** in its menu, until a new attempt starts,
  the connection succeeds, or the connection is edited. The Saved Charts
  folder no longer offers a **New Saved Chart…** entry that did nothing, and
  index, foreign key and custom type rows offer no menu when the driver
  cannot generate SQL for them.

* **Driver picker arrow keys land on the card you see** — Up and Down in the
  Connection Manager driver picker moved four cards at a time while the window
  showed two per row, so the cursor landed on an unrelated driver. Each
  category section now uses a fixed two-column grid that fits the window, and
  Up/Down move to the card above or below, crossing into the neighboring
  section's matching column.

* **Tasks panel cancel and failed-task retention** — key-value scans, reads
  and mutations no longer show a cancel button, because no key-value driver
  can stop those calls once they start and cancelling only marked the task
  cancelled while the work (including a write) went on. Failed tasks now stay
  in the Tasks panel with a dismiss button instead of disappearing after 60
  seconds, so their error output remains readable; completed and cancelled
  tasks are still removed after 60 seconds.

* **Proxy details show readable labels** — the Access tab's proxy details
  card printed the proxy type and authentication as Rust debug output, such
  as `Http` and `Basic { username: "..." }`. It now shows translated labels:
  HTTP, HTTPS or SOCKS5, and None or Basic with the username.

* **Document tree and schema diagram keys in the keymap** — the document tree's
  keys and the schema diagram's zoom, pan, selection, table-move and layout
  keys now come from the app keymap instead of being hard-coded in each view,
  so Settings → Keybindings lists them under Document Tree and Schema Viz.
  The default keys are unchanged. The tree's `d d` delete sequence stays built
  into the tree, because a keymap entry holds a single keystroke.

* **The new-connection shortcut shown in the empty workspace works** — the
  empty workspace advertised `Ctrl+Shift+N` for a new connection, but nothing
  was bound to it. `Ctrl+Shift+N` (`Cmd+Shift+N` on macOS) now opens the
  Connection Manager, and every empty-state hint reads its chord from the
  keymap, so macOS shows `Cmd` instead of `Ctrl`.


### Added

* **PostgreSQL bounded query execution** — single-statement row limits retain only the requested rows while draining execution to completion; unsupported bounded batches, instance catalog requests, and statement deadlines are rejected before execution.

* **DynamoDB execution safety** — requested timeouts and row-limited writes
  now fail before execution; scan/query use the smaller request/envelope cap
  including zero. PartiQL SELECT rejects zero limits and retains existing
  positive-limit first-page behavior. Limits do not bound bytes or server work;
  hosted AWS behavior was not validated.

* **Shared lazy object hierarchy and collapsed sidebar preview** — the sidebar
  and migration wizard share coordinated loading while keeping independent
  selection; collapsed sidebar entry reveals a temporary preview without
  changing the explicit collapse choice.

* **Opt-in UI automation for agents and tests** — a development build compiled
  with the `ui-automation` feature exposes each window to a local MCP server
  (vendored `gpui-mcp`) that can read the rendered element tree, click, type,
  run app commands and take screenshots. The feature is off by default and is
  never part of release builds; the bridge only accepts processes of the same
  user. On Wayland compositors, screenshots require running DBFlux under
  XWayland. Password, write-only and passphrase inputs now expose the password
  role to accessibility clients, so their value is never readable through the
  element tree, even while a show-password toggle displays it. See
  `docs/UI_AUTOMATION.md`.

* **Safe automatic Deep capture on connect and async snapshot picker** — a
  relational connection with a known database captures a Deep snapshot only
  when every table has loaded columns or sample fields. Creation metadata is
  collected where available; capture errors leave the connection open and do
  not persist a partial Deep snapshot. Cache hydration uses the exact row
  selected by the capture only while that connection remains current; older
  captures cannot prune newer ones at retention one.
  Historic snapshots are loaded in the background, filtered to existing
  profiles, and labeled by timestamp. Unknown databases (including Turso)
  fail closed rather than promising a snapshot on every connect.

* **Faithful MSSQL `CREATE TABLE` generation via schema diff** — the SQL
  Server driver now introspects full column type dimensions (Unicode lengths
  in characters with `MAX` support, byte lengths for character/binary types,
  decimal precision/scale, temporal scale, `float` precision; identity kept
  out of the type name) and reports identity seed/increment as exact
  server-converted text — `numeric(38,0)` identity values beyond any 64-bit
  integer survive verbatim — plus primary-key columns in declared key order,
  a completeness report, and named blockers for creation semantics it cannot
  reproduce (computed columns, user-defined/CLR types, sparse, `FILESTREAM`,
  `ROWGUIDCOL`, memory-optimized, system-versioned temporal, nonclustered
  primary keys, descending primary-key columns, identity `NOT FOR REPLICATION`,
  row/page compression, non-default filegroups, typed `xml` bound to an XML
  schema collection, and legacy-bound or permission-hidden default expressions
  that surface as named incompleteness). Notably, **every character-typed
  column currently refuses**: `sys.columns.collation_name` is non-null for
  all of them — even when the collation was only inherited from the source
  database default — and the target database's default collation is unknown
  at generation time, so only tables whose columns all have non-collated
  types can currently be generated. The schema-diff document forwards the
  reference side's metadata — live through the generic
  `table_creation_metadata` seam, or from a deep snapshot captured
  programmatically — to the target connection, which generates a faithful
  `CREATE TABLE` for both preview and apply and refuses when the metadata is
  missing, incomplete, or blocked, so old snapshots can never regenerate an
  identity-less table. At the generator stage, on-connect capture was shallow;
  the separate Deep capture described above can also persist creation
  metadata. A live reference needs nothing stored. No UI crate branches on
  driver identifiers. MSSQL connections also resolve the actual session
  database (`DB_NAME()`) at
  connect time for URI and direct/SSH default logins, so the driver reports
  the login's real default database instead of an unknown selection.

* **Structured table-creation metadata for faithful schema captures** — deep
  schema snapshots can now carry, per table, the creation details the legacy
  table shape cannot express: identity seed and increment as exact decimal
  strings (SQL Server allows `numeric(38,0)` magnitudes), explicit primary-key
  column order, a completeness report naming what the driver could not
  observe, and actionable blockers that rule out faithful `CREATE TABLE`
  generation. The metadata is a standalone type: the legacy RPC payloads and
  the on-the-wire table shape are untouched. Drivers expose it through new
  defaulted `Connection` seams (`table_creation_metadata` and
  `generate_code_with_creation_metadata`) that preserve existing behavior for
  every driver that has not opted in. Deep snapshot capture collects the
  metadata through those seams, persists it in a new nullable column on
  snapshot table rows (old databases upgrade in place and stay readable), and
  snapshot deduplication no longer discards a fresh capture just because the
  structural fingerprint is unchanged.

* **Key total in the Redis key browser** — with no filter set, the key browser
  now shows how many keys the whole keyspace holds next to the keys on the
  current page. Drivers report it through a new defaulted
  `KeyValueApi::key_count` seam: Redis answers with `DBSIZE`, and a Cluster
  connection sums `DBSIZE` over every master. External drivers carry it over
  driver RPC 1.5; against an older host the total is simply not shown.

* **Interactive schema visualization** — a table or a whole database can now be
  opened as a diagram of the schema instead of a list of objects. Tables render
  as nodes carrying their columns, primary keys and flags, and foreign keys as
  edges between them; the diagram pans by dragging, zooms on the cursor with the
  wheel or from the toolbar between 25% and 400%, and a node can be dragged to
  rearrange the layout. Arrow keys and `hjkl` walk the nodes, and the context
  menu switches between the left-right, snowflake and compact layouts, centers
  the view on a table, opens that table's schema inspector, and copies the
  diagram as DBML or as `CREATE TABLE` / `ALTER TABLE` DDL. The same two formats
  are behind the toolbar's Export button, next to the toggles for column types
  and indexes. Loading a large schema runs in the background and can be
  cancelled. The diagram is read-only: it displays the schema and exports it, and
  never issues DDL of its own.

* **Hook process trees are reclaimed on Windows when a hook is cancelled or
  times out** — cancelling a hook on Windows killed only the direct child, so a
  hook that spawned helpers left them orphaned. A managed hook now runs inside a
  Job Object: cancelling, timing out or aborting it reclaims the whole tree, as
  the Unix build already did through process groups. A detached hook still
  outlives the app unless it is cancelled, and a hook that finishes normally
  leaves its background processes running until DBFlux exits (the Unix build
  leaves them running after that too).

* **Applying a table's pending edits before its tab closes** — closing a table
  tab that holds staged, unapplied grid edits used to be a dead end: the
  unsaved-changes dialog listed the tab, but its action could not do anything
  with a data document, so the tab stayed open with a warning. The dialog now
  names what each entry's pending edits need — save for a file-backed document,
  apply for a table — and its apply action runs the grid's own Save all, so the
  mutations pass through the same mutation policy, table delete confirmation and
  error reporting as the button. The tab closes only once every staged edit has
  landed; a failed statement, a missing connection, or a dismissed delete
  confirmation leaves the tab open with its edits. Until quitting asks too, a
  quit still drops staged grid edits.

* **Toggle Comment in the code editors** — `Ctrl+/` (`Cmd+/` on macOS) comments
  every line the selection touches, or uncomments them when each touched line
  already carries the language's prefix, so the same chord works in the SQL
  editor and in Lua, Python, and Bash scripts. Blank lines are left alone, the
  viewport stays where it was, and a toggle on a bare caret walks the cursor to
  the next line. Read-only documents ignore the command. The command is also
  available in the command palette.

* **TursoDB driver** — connect to Turso Cloud and self-hosted libSQL
  (`sqld`) servers over HTTP with a URL and an auth token. The driver speaks
  the SQLite dialect and supports schema discovery (tables, views, columns,
  indexes, foreign keys, CHECK/UNIQUE constraints), typed grid CRUD, bound
  parameters, multi-statement scripts, the visual query builder, code
  generation, and CSV/JSON export. Interactive transactions work per editor
  tab: each tab runs on its own server stream through a new generic
  execution-session seam, so a `BEGIN` in one tab is never visible to grid
  edits, other tabs, or MCP calls, and closing the tab or changing its
  connection rolls the transaction back. Query cancellation, SSH tunnels,
  embedded replicas, and database switching are not supported yet.
* **Isolated execution sessions** — drivers can now expose an
  `ExecutionSessionFactory`; the editor, grid mutation executor, MCP server,
  and connection teardown route through it so a driver-owned session is
  opened, finished, and closed explicitly with cleanup failures surfaced.
  Existing drivers are unchanged.
* **Grammar-derived SQL keyword completion** — the SQL editor now completes
  the keywords its bundled tree-sitter grammar declares instead of a hand-kept
  list, so words the static list never carried (`EXPLAIN`, `VACUUM`, `WITH`,
  `RETURNING`, …) are suggested on every SQL-style language. A small hand-kept
  supplement covers what the grammar cannot supply: multi-word keywords
  (`GROUP BY`, `ORDER BY`), the aggregate function names, spelling variants
  hidden behind a shared rule (`ILIKE`, `INTEGER`, `INT4`, …), and statements
  the grammar never defines (`GRANT`, `REVOKE`, `FETCH`, …).

* **Korean user interface (#529)** — the app's in-app interface strings (menus,
  dialogs, settings, error messages) are now available in Korean, and the
  language appears in Settings → General on its own with no configuration. This
  supersedes the Weblate translation PR #529. The translation was produced
  without a Korean-speaking reviewer, so terminology may read awkwardly in
  places, and any string not yet translated falls back to English. A new test
  now fails the build if any translated catalog drops or renames an English
  `%{placeholder}` — a failure that is otherwise silent in the UI.

### Fixed

* **Saving, filtering or paging no longer drops other unsaved grid edits** —
  after saving, inserting or deleting rows, the data grid reloaded and
  discarded the edits, inserts and deletes still staged on other rows. The
  reload now carries them over to the reloaded rows by primary key. An edited
  row that is no longer in the reloaded rows is dropped with a warning, and a
  result without a primary key keeps its rows and warns instead of reloading.
  Every other reload of the rows is now refused while unsaved edits exist,
  with one warning telling the user to save or revert them first: changing or
  clearing the filter, the context-menu filters, the row limit, the page keys
  and buttons, a server-side sort, the query builder's Run and Reset, the
  relational filter's re-run once foreign keys load, and a chart re-run. A
  staged insert or delete on its own now counts as an unsaved edit for every
  one of these checks, including refresh. Sorting a static result or a
  collection in memory carries the edits over to the reordered rows by primary
  key, and is refused with the same warning when the result has none.

* **Filters and mutation confirmation samples run on PostgreSQL** — the data
  grid sent visual SELECTs, their row counts and the sample rows of the
  UPDATE / DELETE confirmation dialog as placeholder SQL with separate bound
  values, but drivers execute the SQL text as is and never bind those values.
  Any filter with a value, including dotted relational filters such as
  `created_by.email = 'alice@example.com'`, failed on PostgreSQL with
  "expected 1 parameters but got 0", and a filtered mutation's confirmation
  dialog showed no sample rows. The values are now inlined as dialect literals
  before execution, the same way structured mutations already run, and
  non-ASCII identifiers survive that inlining.

* **Modal footers no longer cover the body** — the shared modal shell sized its
  body to its 96 px minimum instead of its content, so the footer covered the
  end of any taller body, such as the connection name in the Delete connection
  dialog. The body now grows to fit its content and scrolls only when the
  dialog reaches its maximum height.

* **Dropping a table runs the statement the preview shows** — the drop table
  dialog previewed `DROP TABLE ... CASCADE` whenever the table had dependents,
  which SQL Server and SQLite reject and MySQL ignores, while the drop itself
  ran `DROP TABLE IF EXISTS` without `CASCADE` everywhere. Both now come from
  one dialect-owned builder: the dialog shows the exact statement that runs,
  `CASCADE` is used only on PostgreSQL and Redshift, and other databases list
  the dependent objects without claiming they will be dropped. The MCP
  `drop_table` tool and the generic schema drop use the same builder and
  return an error when `cascade` is requested on a database without it.

* **Missing PostgreSQL relations no longer open as empty tables** — asking a
  PostgreSQL connection for the details of a table or view that does not exist
  returned an empty structure instead of an error, so the grid showed a blank
  table. `table_details` now reports `ObjectNotFound` for absent relations;
  real zero-column tables and supported views, partitioned tables and
  partitions keep loading normally (#675).

* **Connection Manager inputs and tabs are named for assistive technology** —
  text inputs in the Connection Manager were announced by their placeholder
  (the Host input read as "localhost") and carried ids generated from runtime
  entity ids, so UI automation could not address them across runs. Each input
  now reports the label shown next to it and a stable id derived from its form
  field (`cm-field-host`, `cm-field-ssh_user`, `cm-setting-refresh_interval`).
  Document tabs and Connection Manager tabs are exposed as tabs inside a tab
  list, with the active tab reported as selected, instead of as buttons.

* UI automation: screenshots now wait until DBFlux has presented the frame that
  follows an action and, on Linux, until two consecutive captures match, so they
  no longer show the previous frame. The new `wait_for_idle` tool waits until
  the element tree stops changing and the window draws at most one frame per
  500 ms.

* UI automation: `focus_element` on a text input now focuses its editor, so a
  following `type_text` types into it instead of failing with "no active text
  input handler". `focus_element`, `click_element` and `double_click_element`
  click a text input inside its text area, near the left edge, instead of at
  its center, which in a narrow input could land on the clear or show-password
  button. Read-only inputs (the audit viewer's event details, the object
  browser's decoded preview, the query builder's SQL preview) now report
  `read_only` in the element tree, and `set_text` and `set_value` refuse them
  with an error instead of replacing text a user could not edit. DBFlux itself
  also ignores a value sent to a read-only input, whichever client sends it.

* **The MCP approvals overlay can be closed** — once opened, the approvals
  overlay stayed on screen until the audit viewer was opened. It now closes
  from the close button in its header, with Escape, or with a click on the
  dimmed area around it, and keyboard focus returns to where it was before.

* **PostgreSQL `NUMERIC` columns show their values** — `NUMERIC` and `DECIMAL`
  values read back as `NULL` in query results, table browsing, MCP
  `select_data`, exports, and the rows returned after an insert, update, or
  delete. They now show the exact decimal PostgreSQL stores, including the
  declared scale (`1123.40`), very large or very precise values, and `NaN`,
  `Infinity`, and `-Infinity`. A value that still cannot be decoded is reported
  as an unsupported type instead of passing for `NULL`.

* **PostgreSQL values that cannot be decoded no longer show as `NULL`** —
  `infinity` and `-infinity` dates and timestamps, and any other value the
  driver could not decode, read back as `NULL` in query results, table
  browsing, MCP `select_data`, exports, and the rows returned after an insert,
  update, or delete. Infinite dates and timestamps now show as `infinity` and
  `-infinity`, as PostgreSQL prints them. A value that still cannot be decoded
  is reported as an unsupported type and flags the result, and a real SQL
  `NULL` shows as `NULL` for every column type, including types without a
  decoder. The instance inspectors log the column and type of a cell they
  cannot decode and show it as unsupported. `numeric[]` arrays now show their
  exact decimals; `money` stays unsupported because its scale depends on the
  server's `lc_monetary` setting.

* **The inspector rail follows the active tab** — switching to a tab, or
  closing the active one, could leave the right-side rail showing the row
  inspector, value panel, or schema inspector of a tab that was no longer
  active. The tab that becomes active now decides what the rail shows, and the
  rail hides when that tab has nothing to show or when the last tab closes.
  Code and schema diagram tabs restore their inspector when you return to them.

* **A failed script no longer leaves the connection stuck in a transaction** —
  a script that opened a transaction and failed partway never reached its
  `COMMIT`, so the transaction stayed open on the connection every tab shares.
  On PostgreSQL every later query failed with `25P02` until a manual
  `ROLLBACK`. On MySQL, MariaDB, SQLite, and SQL Server later queries ran inside
  the leftover transaction, where its partial writes could be committed by
  accident. The driver now rolls back a transaction the failed script opened
  itself and leaves one that was already open, and the error says which of the
  two happened.

* Connection Manager forms: long field labels (such as Redis "Sentinel Master
  Name" and the InfluxDB default bucket/database) now wrap inside the label
  column instead of running into their input, single-choice options such as
  the Redis topology render as radio buttons instead of checkboxes, the secret
  input's placeholder follows its label (InfluxDB v2 shows "API Token", not
  "Password"), and the secret input sits where the driver form places it, so
  the S3 Secret Access Key follows the Access Key ID.

* **`ON COMMIT` no longer shows as a syntax error** — the editor flagged
  PostgreSQL's `ON COMMIT { DROP | DELETE ROWS | PRESERVE ROWS }` clause on
  `CREATE TEMP TABLE` as `Unexpected`, because the bundled SQL grammar has no
  rule for it. The clause is now skipped before the editor checks the syntax,
  and errors elsewhere in the script are still reported at their position.

* **The schema diagram follows the selected language** — its toolbar, context
  menu, layout and export menus, inspector, loading and error messages, toasts,
  tab title, and the sidebar entries that open it ("View Schema Diagram", "View
  Relationships") were always shown in English. They now use the Spanish,
  Korean, and Simplified Chinese catalogs. Audit log summaries stay in English,
  like every other audit event.

* **Ayu colors on buttons and checkboxes** — primary buttons such as Save and
  checked checkboxes now use the selected theme's amber accent instead of the
  component library's default white fill. Component colors, including hover and
  pressed states, stay aligned when switching between Dark, Mirage, and Light.

* **The command palette accepts every letter while typing a search** — the palette
  layer bound bare `s`, `j` and `k` to commands, so the workspace keydown handler
  consumed those keystrokes before the search input saw them. All unmodified
  letters now reach the input; list navigation stays on the arrow keys, with
  Enter to run and Escape to close unchanged.

* **AWS login and SSO wizard labels** — the login modal captioned the
  verification URL as "Start URL"; it now reads "Verification URL" and shows a
  loading indicator while it waits for the browser. The SSO wizard's first-step
  inputs now have visible labels, which are also their accessible names, and
  stable `sso-field-*` ids. Its steps appear in the shared wizard rail instead
  of "Step N:" text, and long account and role lists scroll inside a
  fixed-height box, so the Back and Next buttons stay in view.

* **Composite foreign keys keep the constraint's own column order** — the referenced
  columns came from a join between two catalog views that matched the constraint as a
  set rather than by position, so a key spanning more than one column kept its pairing
  only by accident of the order the catalog happened to return. The single-table view
  and the whole-schema view now read the constraint's own column arrays in order.

* **Enum columns whose type is outside `search_path` offer their values again** —
  the type name a column reports is schema-qualified when its type is not on the
  search path, while the lookup for the enum's labels used the bare type name, so
  the two never matched and the grid fell back to free text instead of the value
  dropdown.

* **A partitioned table keeps its indexes in the sidebar and in comparisons** —
  the bulk index query selected only ordinary tables, but a partitioned table is
  its own relation kind while still carrying entries in the index catalog, so the
  parent lost its indexes while every partition kept theirs. The one-table path
  never filtered, which is why the two disagreed; both agree now.

* **Left-Right now flows left to right on cyclic schemas** — the layered layout only
  handled acyclic graphs, so a schema where two tables reference each other (the
  common case) silently fell back to a grid and the Left-Right choice made no
  difference. Layers are assigned on the graph's strongly connected components now,
  and the tables inside each layer are ordered to reduce crossings.

* **A running import can be cancelled** — the import wizard's running step
  had no Cancel button, while export and migration did. Cancel now stops the
  import after the chunk being written, ends its Tasks panel entry as
  cancelled rather than failed, and reports how many rows were already
  imported. The import's row counter now also advances while it runs, import
  and export show the migration wizard's progress bar when the row total is
  known, and the three data wizards open at the same size.

* **Switching diagram layouts no longer panics** — two tables closer together than
  the gap the edge anchors need — dragged by hand, or placed by the radial layout —
  produced an inverted corridor that made the routing clamp panic.

* **Single-line completion fields keep their text on the row** — the DataView
  `WHERE` filter and the query builder's row inputs (filter, sort, group by,
  join, projected columns) moved to a code-editor widget in the gpui-pre
  migration, and its frame adds code-editor padding inside the 24 px row. The
  placeholder and value were pushed onto the field's bottom edge and clipped
  by its border; they are centered again.

* **Resized data-grid columns survive a sort or refresh** — column widths,
  selection, and scroll position were discarded by every reload (header sort,
  pagination, filter, manual and auto refresh) because the grid state was
  rebuilt from scratch each time. A reload now updates the existing table
  state, so a width follows its column even when the result is reordered or
  re-projected; the cursor is dropped only when the rows themselves are a
  different set (another page, another filter or page size), and the sort
  indicator no longer claims an order the new rows do not have.

* **Closing an empty script no longer waits on its own file** — the close that
  removes an emptied script's backing file used to read the whole file, then
  delete it and rescan the scripts directory, all on the UI thread, so a slow
  or stalled volume froze the window for as long as it took to answer. Those
  three steps now run off the UI thread, and the cleanup still fails closed: a
  file another process wrote into is left alone.

* **Remaining English-only labels are translated** — the command palette
  footer and its "no saved charts" warning, the key-value encoding picker and
  size labels, the audit viewer's filter options, time zone, placeholders and
  row range, the time-range "Custom…" picker, the visual query builder section
  titles, the theme, audit log level and MCP client badges in Settings, the
  object preview's text kind, and the MCP approvals requester and actor lines
  now follow the selected language. SQL keywords in section titles keep their
  SQL spelling. The palette footer no longer advertises an "open in new tab"
  shortcut that did nothing.

* **Closing an untitled buffer asks before it drops the edits** — a buffer
  with no file yet (a new query before its first save, or a restored scratch
  buffer) could only be closed by completing Save As, so dismissing that
  dialog left the tab open with no way out. Every close route now asks first:
  save it, close it without saving, or cancel. "Don't save" removes the tab
  without saving the edits, matching every other document.

* **A refused save before closing says what failed** — closing a tab or
  quitting with edits that could not reach their file reported "Auto-save
  failed", the message for a background autosave the user never asked for. A
  refused close now says the tab stayed open, a refused quit says the edits
  stayed in the session, and both point at `Ctrl+s` / **Save File As** as the
  deliberate overwrite. A file with no trustworthy baseline therefore no
  longer leaves its tab impossible to close without that hint.

* **Confirm modals are keyboard-accessible** — Enter now confirms and
  Escape cancels every confirm dialog (multi-statement script
  confirmation, dangerous query, and any other modal on the shared
  `ConfirmModal` keymap context), and focus moves off the SQL editor
  while a confirmation is open, so typing no longer edits the buffer
  behind it. Focus returns to the editor when the dialog closes; the
  script-confirm Run button is highlighted as the primary action.

* **"Save" on tab close waits for the save to land** — a tab whose close
  opened the unsaved-changes dialog now closes only after the write
  actually succeeded. Dismissing Save As, a failed write, or edits made
  while the write was in flight keep the tab open with its changes
  instead of closing over unsaved work; a document that has no save path
  at all keeps its tab too and says so. "Don't save" discards only the
  documents the dialog listed, not every open tab.

* **Modals answer Enter, Escape and close the same way** — only the delete
  connection and unsaved changes dialogs answered the keyboard, and most
  dialogs had no close button and ignored clicks on the backdrop. Every dialog
  built on the shared modal shell now cancels on Escape, the X button and a
  backdrop click, and confirms on Enter only while its primary action is
  enabled; Enter inside a multi-line editor still inserts a new line. The drop
  table and tunnel passphrase dialogs focus their input when they open, the
  drop table and unsaved changes dialogs use real disabled buttons, and the
  unsaved changes list uses the standard checkbox. The drop table SQL preview
  now quotes the table the way the connection's database does, such as
  backticks on MySQL and brackets on SQL Server, instead of always using
  PostgreSQL double quotes. The cell editor and document preview have their
  own keyboard contexts, and Escape closes them.

* **The remaining dialogs answer Enter, Escape and close too** — the dashboard
  and saved chart dialogs (new dashboard, rename, delete, add panel), the
  connection import and export dialogs, the script and dangerous query
  confirmations, the chart Configure popover and the sidebar's delete
  confirmation for folders, scripts, views and multi-selections ignored the
  keyboard or had no close on the backdrop. They now take focus when they
  open, cancel on Escape, the X button and a backdrop click, confirm on Enter
  only while their primary action is enabled, and give focus back when they
  close. New dashboard and rename need a non-blank name, and their Create and
  Rename buttons are now disabled until then; add panel needs a complete tab,
  the import and export dialogs follow their primary button, and Enter in the
  Configure popover applies. While an import or export runs, Escape, the
  backdrop and Cancel do nothing, since the run cannot be stopped.

* **Password save failures are reported** — a failed keyring write while
  saving or duplicating a connection profile now keeps the form open and
  shows the error instead of silently committing a profile with no secret.

* **An unresponsive system keyring no longer freezes the app** — every
  keyring call now runs on its own thread under a five-second bound, so a
  secret service that never answers (a locked keyring whose unlock prompt
  is never answered, competing providers on `org.freedesktop.secrets`, a
  stuck D-Bus session) reports a timeout instead of blocking the caller —
  the UI thread on the connection save and duplicate paths — forever. After
  a failed *write* DBFlux stops writing for five seconds, so a burst of
  clicks on Save fails immediately instead of paying the bound again and
  leaving another worker behind, and picks writes back up on its own once
  that passes; stored passwords stay readable throughout.

* **MongoDB multi-statement JavaScript script execution** — a buffer that
  does not parse as a single `db.` call or JSON query now runs as a
  mongosh-style script in a sandboxed QuickJS engine, executing every
  statement in source order and reporting a distinct result per statement.
  `find()`/`aggregate()` return a real bounded JS `Array` (`.forEach`,
  `for...of`, `.map`, `.length`, `.toArray()`) capped at 10 000 documents
  with an explicit error on overflow instead of silent truncation, and
  `print()` output is captured alongside the results. Every dispatched
  operation is classified from the constructed operation itself, not from
  source text, so a computed method name or an operation reached only
  inside a loop or conditional is still classified correctly; a script that
  cannot be proven read-only requires one up-front confirmation, and any
  operation exceeding the confirmed ceiling aborts before it reaches the
  server. Each dispatched operation gets its own audit row sharing one
  correlation id. Along the way, MCP/AI-client governance classification of
  MongoDB queries now delegates to the driver's own `LanguageService`
  instead of a core text heuristic — source-text classification cannot see
  past a computed method name or a conditionally-reached operation, which
  dispatch-boundary classification fixes for both scripts and MCP-driven
  execution.

* **A reopened table keeps its grid editable** — the primary key was read from
  the connection's table-details cache under a different database key than the
  one the fetch wrote it under, so only the first open of a table after
  connecting had the inline editor and every later open showed the "no primary
  key" banner until the profile was reconnected. Every reader now builds the
  key the fetch writes with, and details that are already cached are used
  instead of being fetched again. A table whose keys were still unknown when
  its first page loaded is re-queried ordered by those keys, so paging a large
  table no longer repeats or skips rows, and a table-details fetch that cannot
  start reports the failure instead of leaving the grid read-only.

* **An inline edit can be taken back by typing the row's own value** — the
  typed value was compared with the value the row already holds and, on a
  match, an earlier pending change was neither replaced nor dropped: the cell
  kept showing the edit, the row stayed marked as modified, and applying the
  changes wrote the discarded value. Typing the row's own value now drops the
  pending change, the cell and the row go back to clean, and the drop is
  undoable. The enum dropdown, the value panel, "Set NULL", "Set default" and
  paste go through the same path, and paste writes to the row the grid shows
  when a pending insert sits above the selection instead of one row below it.

### Changed

* **Schema metadata is loaded in bulk** — the schema diagram asked the database for
  one table at a time, five queries per table (columns, enum values, indexes,
  foreign keys and constraints), so a sixteen-table schema cost about eighty-five
  sequential round trips and the whole-database diagram, which loads up to a
  hundred tables, could reach roughly five hundred. Metadata is now read once per
  schema and assembled in memory, which brings the same schema to about eleven
  queries and stops the cost from growing with the number of tables. A driver with
  no bulk path still loads one table at a time. The constraint and foreign-key
  introspection also reads the catalog directly now instead of the standard
  information views, which are four-way joins with privilege checks.

* **A diagram warms the sidebar's index and foreign-key folders** — the metadata a
  diagram reads in bulk is handed to the connection's caches, so expanding those
  folders afterwards shows them instead of fetching what the diagram already had. A
  seam that failed leaves its cache empty rather than filling it with a stand-in.

* **Coupled schemas keep their depth** — when tables reference each other in a ring,
  the diagram no longer draws them as one tall column: the cycle is cut open and every
  table keeps the depth its dependencies suggest. The router also steps an edge lane
  around a table that ends up standing in a corridor, and column rows reserve less
  space, so a table takes less width (`timestamp with time zone` is shown as
  `timesta…`, which still identifies it).

* **The schema diagram is laid out to be read** — tables now keep real space
  between them, and the layered view no longer packs a wide table into the next
  column. Foreign keys are drawn as straight orthogonal paths that travel in the
  gaps between tables instead of curves crossing the canvas, and each end carries
  a crow's foot on the table that declares the key and a tick on the table it
  references, so direction no longer has to be traced through a line. Dragged
  tables snap to the background grid, and the toolbar gained **Arrange** — clear
  the manual positions and recompute the layout — and **Fit**, which zooms the
  whole diagram into view.

* **Loading a schema shows the shape of what is coming** — the diagram panel used
  to show a spinner and a label in an otherwise empty canvas; it now shows a grid
  of placeholder tables while the metadata loads, and the spinner animates.

* **Language list derived from the translation catalogs (#360)** — the
  Settings language dropdown now lists every language that ships a catalog in
  `crates/dbflux_i18n/locales/`, with each language named in its own tongue
  via the `language.native_name` key. Contributing a new language on Weblate
  is enough for it to appear in the next build, with no code changes.

### Added

* **Complete Spanish documentation and a language menu (#360)** — the
  website's language switcher is now a dropdown listing every supported
  language, ready to grow beyond two; the docs links in the navigation and
  footer keep the reader's language across hosts. Every document the site
  serves now ships in Spanish: the remaining fourteen guides, the
  architecture and contributing pages, and all thirteen driver READMEs
  (served from `docs/es/drivers/`).

* **Spanish website and documentation (#360)** — dbflux.dev gains a Spanish
  edition under `/es/`: the landing page, about page, navigation, search
  dialog, install tabs and footer read from typed dictionaries with a
  language switcher in the nav; every documentation page exists under
  `/es/docs/…` per version, rendering the Spanish translation when a
  `docs/es/<NAME>.md` sibling exists and the English page with a visible
  "not yet translated" notice (and `noindex`) when it does not. The install,
  usage and connections guides ship translated. Search engines get
  reciprocal `hreflang` pairs, per-locale canonicals and localized sitemap
  entries. Along the way two long-standing link bugs were fixed: relative
  markdown links in the published docs resolved against the wrong root
  (broken GitHub URLs), and links between version-exclusive pages crossed
  into the wrong version.

* **Spanish user interface (#360)** — Settings → General gains a Language
  control with System, English, and Spanish. System follows the OS locale
  and falls back to English when that locale is not supported; the choice
  is persisted and applied on the next start, and the control shows a
  permanent note saying so. The whole application is translated: shared
  components and modals, the connections and scripts sidebar, the command
  palette, every document type (data grid and its context menus, query
  builder, code editor and scripts, key-value, audit viewer, schema diff,
  charts and dashboards, object browser and editor, buckets table, the
  import, export and migrate wizards), the workspace shell (status bar,
  tasks panel, shutdown overlay, login modal, toasts), the settings window
  (general, keybindings, hooks, auth profiles, drivers, MCP, audit, RPC
  services, SSH tunnels, proxies) and the connection manager (all tabs,
  import panel, export modal). Database and protocol vocabulary (query,
  schema, WHERE, SQL, JSON, CSV, driver names, AWS terms, statistic
  names, key chords) stays in English inside Spanish text; persisted
  names and audit records are never translated. The catalogs live in
  `crates/dbflux_i18n/locales/{en,es}.yml`, one file per locale, and are
  managed through Weblate.

### Fixed

* **Honest errors for MongoDB input that is not a single query (#587)** — the
  Mongo editor accepts one `db.collection.method(...)` call or a JSON query,
  and it now says so. Pasting a `mongosh` script used to fail with
  `Invalid JSON: expected value at line 1 column 1`, blaming JSON for input
  that was never JSON; it now reports that scripts are not supported yet.
  Two silent failures are gone with it: a script whose first statement was a
  `db.` call ran that one statement and discarded the rest, and a chained
  call such as `db.users.find({}).limit(5)` ran the `find` and dropped the
  `.limit(5)`, returning more rows than asked for. Both are now refused, the
  chained case naming the method it cannot honour.

* **Several MCP clients per connection (#542)** — the Connection Manager MCP
  tab is now a master-detail view: a filterable list of every trusted client
  on the left, and on the right whether the selected client may use this
  connection, its roles and policies, and a preview of the tools and
  classifications those grant. Previously the tab could bind a single client,
  and saving a connection silently dropped every other binding it held.

* **Keyboard navigation in Settings lists and forms (#543)** — MCP Clients,
  Roles and Policies can now be browsed, created and edited from the keyboard:
  `l`/`enter` opens the form, `n` starts a new item, `j`/`k` and `tab` move
  between fields with a visible focus ring, `enter` activates a field and
  `h`/`escape` return to the list. Built-in roles and policies stay read-only
  under the keyboard cursor. Hooks shows the focus ring on every form field,
  so the cursor moved by `j`/`k` is no longer invisible. `n` creates a new
  item in Proxies, SSH Tunnels and Services as well, and the Audit status
  indicator is no longer a keyboard stop. The MCP sections render their list
  through a new reusable master-detail composite.

* **Editing a cell and clicking another one lost the typed value (#539)** —
  the inline editor closed through the input's blur event, which discarded
  the edit buffer. Selecting or shift-selecting another cell now commits the
  edit in progress, as Enter does, and the value survives as a pending
  change; blur remains a fallback for focus leaving the grid entirely.

* **Save Row shortcuts stopped working after an inline edit** — closing an
  inline editor unmounted the focused element and left the window with no
  focus, so every shortcut bound to the results grid went inert until the
  next click: Cmd/Ctrl+Enter for Save Row, Cmd/Ctrl+A, the arrow keys and
  the vim aliases. Closing an editor now returns focus to the grid.

## [0.7.0] - 2026-07-31

### Added

* **Amazon S3 driver (DBF-26)** — A first-party object-storage driver for AWS
  S3 and S3-compatible endpoints. The connection root shows a buckets table
  (name, region, object count, size, versioning, created); the sidebar lists
  buckets flat, one level deep. The object browser follows AWS-console-style
  per-level pagination by default, with an optional lazy tree mode for full
  expansion. The preview pane renders images and SVGs natively, opens
  text-like objects (txt, md, json, csv, log, ...) in an inline editor with
  dirty tracking and Ctrl+S save-back, and falls back to metadata plus
  download/open-externally for PDF and other binary objects; preview size is
  capped at a configurable 10 MiB, and archived storage classes (GLACIER,
  DEEP_ARCHIVE) never fetch a body. Full object CRUD covers upload, delete,
  type-to-confirm recursive prefix/bucket delete batched in groups of 1000,
  folder and bucket creation with per-endpoint option degradation, rename via
  copy-then-delete, and presigned URLs. A full editor tab with an in-editor
  find panel, a resizable object-details pane, and a row context menu round
  out the browsing experience. Authentication supports AWS profiles/SSO or
  static credentials, with custom endpoints for Cloudflare R2, MinIO, and
  path-style addressing. Every mutation is audited under a new object-storage
  event category, and a MinIO-backed live integration suite runs in CI.
  Deferred: multipart upload with a transfers panel, and an embedded PDF
  viewer.

* **Amazon Redshift driver (read-only) (DBF-23)** — A first-party Redshift
  connection for browsing and querying analytical warehouses. Connect over the
  PostgreSQL wire protocol (host, port `5439`, database, user, password; TLS
  with optional custom root CA and client-certificate mTLS; optional SSH
  tunnel), browse schemas, tables, views, and columns, and run read-only
  `SELECT` queries. Table details surface Redshift-specific distribution and
  sort keys plus advisory (non-enforced) primary/foreign/unique constraints as
  storage hints, shown through a generic sidebar seam that any driver can
  populate. `NUMERIC`/`DECIMAL` values are decoded from the binary wire format.
  This first release is read-only: `INSERT`/`UPDATE`/`DELETE`, inline editing,
  and multi-statement input are rejected with a clear error; IAM/SSO auth,
  `COPY`/`UNLOAD`, and query-plan visualization are not yet supported.
  
* **Context-aware SQL autocomplete in the query editor** — Completion in the
  SQL editor now follows where the cursor sits instead of listing every
  identifier the connection knows: tables and views after `FROM`/`JOIN`,
  columns scoped to the tables actually referenced in the statement, relation
  aliases, CTE names, and `SELECT` output aliases in `GROUP BY` / `ORDER BY` /
  `HAVING`. It parses with tree-sitter so it holds up on half-typed queries,
  prefetches column metadata in the background so a table no longer needs a
  sidebar expand first, and hydrates from the latest deep schema snapshot on
  connect so it starts warm after a restart. Every relational driver benefits;
  non-SQL dialects keep their existing keyword completion.

* **Data transfer — Export, Import, and same-engine Migration for SQL databases** —
  A new transfer engine moves SQL data without leaving DBFlux. Multi-select
  tables in the sidebar and **Export** them to a folder (one CSV or JSON file
  per table plus a `manifest.json` that makes the bundle re-importable),
  **Import** a previously exported bundle into a connected database, or
  **Migrate** tables directly from one connection to another through a guided,
  multi-phase wizard — pick the source tables and the target database from a
  connection → database → schema → table tree, review the mapping in a
  Source / Target / Mapping / Transform grid, and move through Options,
  Confirm, and Run steps tracked in a phase sidebar, in a larger centered
  modal. Migration orders
  tables by foreign-key dependencies (parents before children), with a manual
  reorder step when the graph has cycles and an optional
  disable-referential-integrity toggle during transfer. Target tables can be
  auto-created from the source schema (Create / Use existing / Recreate / Skip),
  columns auto-map by name with adjustable overrides, and destructive modes
  (Recreate, Truncate) require explicit confirmation. This first release covers
  same-engine SQL transfers (PostgreSQL, MySQL/MariaDB, SQLite, SQL Server);
  cross-engine and NoSQL migration are not yet supported.

* **Export / import standalone profiles from Settings (#214)** — SSH tunnels,
  proxies, and auth profiles can now be exported and imported directly from
  their Settings sections, building on the connection portability pipeline
  (#213). Each profile editor gains an **Export** action in its footer
  (keyboard-navigable alongside Save / Delete) that opens the same
  passphrase-encrypted TOML bundle modal, scoped to that single profile; each
  section's list header gains an **Import…** action (also reachable with `i`
  when the profile list is focused) that opens the import wizard with its
  conflict / required-reference resolution. The import wizard now presents as a
  modal dialog with the same chrome as the export modal — in Settings and in the
  Connection Manager alike — so export and import look and behave consistently.
  AWS reflected auth profiles stay reference-only and cannot be exported. Secret
  material travels only inside the encrypted secrets section, passphrase
  encryption is on by default, and the bundle format is unchanged.

* **Export / import connection profiles as a portable bundle (#212)** —
  Connection profiles can be exported to a single passphrase-encrypted TOML
  bundle and imported on another machine, with a wizard that resolves name
  conflicts and required references. A driver seam (`ExportFieldHint`) decides
  per field what travels: regular values are included, passwords and
  write-only fields go into the encrypted secrets section, local file paths are
  flagged as machine-local, and environment-local references (AWS named
  profiles, auth-profile references) are marked required-on-import so the user
  supplies them on the target machine.

* **Schema diff & apply (DBF-24)** — A schema-drift comparison now works at the
  table-set level, not just per table: added, removed, and modified tables are
  detected by `(schema, name)` identity, and each individual change (column
  added/removed/renamed, type or default changed, index added/removed,
  constraint added/removed, primary-key changed) is annotated with its
  governance risk through the same classifier the MCP layer uses, so risky
  operations are labelled consistently everywhere. The drift modal renders the
  new change kinds and the resulting migration can be applied from the UI.

* **Cross-driver query tooling — PartiQL editor and Document-driver builder** —
  The query editor and visual builder are no longer SQL-only. A new
  `EditorLanguageProfile` seam on `DriverMetadata` drives highlighting,
  placeholder, comment prefix, connection-context controls, and live
  diagnostics from driver metadata instead of the query language enum, and the
  builder now opens for any driver whose capabilities support it, sourcing its
  sections and operators from `QueryCapabilities`. In practice this gives
  DynamoDB a full PartiQL surface — SQL-style highlighting, context-aware
  autocomplete over the table and its sampled attributes, `SELECT` reads and
  governed writes through `ExecuteStatement`, and sort-key-only ordering — and
  gives MongoDB read generation from the visual builder. No-`WHERE` PartiQL
  `DELETE`/`UPDATE` is flagged as dangerous through the shared classifier.
  Relational drivers are unchanged.

* **Per-channel app icon and identity (#183)** — Nightly builds now ship their
  own brand mark, application id (`dbflux-nightly`), window title, desktop and
  MIME entries, and database file, so a nightly install coexists with a stable
  one instead of sharing its taskbar entry and data. The channel is derived
  once from the compiled version, and nightly can opt into sharing the stable
  database from Settings. macOS and Windows move onto the same design-system
  mark as Linux; stable packaging output is byte-identical to before.

### Fixed

* **Standalone MCP server failed to start and listed no tools** — The
  governance binding role/policy repositories queried table names that did not
  match the migrated schema, so `dbflux mcp` aborted with "no such table" for
  any profile with a governance binding (the same mismatch also broke saving
  these bindings in the main app). Startup then panicked on a blocking lock
  read inside the async runtime, and `tools/list` returned an empty catalog
  because the tool handler served an empty router instead of the combined one.

* **SSH tunnel / proxy list icon vanishing on long hosts** — The globe icon in
  the Settings SSH tunnels and proxies lists could be squeezed to zero width by
  long, unbreakable hostnames (e.g. EC2 `ec2-…compute.amazonaws.com` addresses),
  so some rows appeared to have no icon. The icon container is now
  `flex_shrink_0` and the text column `min_w_0`, so the icon always renders and
  the subtitle truncates instead.

* **Shutdown left connections and background work dangling** — `SIGINT` and
  `SIGTERM` now run the same graceful shutdown path as closing the window, so
  connections, hooks, and background tasks are torn down instead of being
  killed mid-flight.

* **Connection hooks were dropped when a profile was saved** — Editing a
  profile could discard its hook bindings, and the hook "test" run did not
  execute the configured phases. Both are fixed, and hook phases run as
  configured.

* **Duplicate Settings windows** — Closing and reopening Settings could leave a
  second window behind; only one Settings window can now exist at a time.

* **Sidebar context menus escaped the window and drifted** — Context menus and
  their submenus are now anchored to the owning row instead of trailing the
  cursor, and are repositioned to stay on-screen near window edges.

* **Single-database connections lost their lazy nodes** — Sidebar refresh could
  collapse a lazily loaded single-database node and drop its children.

* **MySQL / MariaDB panicked when connecting over TLS (#291)** — SSL
  connections aborted the process instead of returning an error.

* **Main window did not come to the front on a second launch** — An IPC focus
  request now activates and raises the existing window.

* **Inline table editing discarded typed text** — Text typed into an inline
  cell editor could be reset before commit.

* **Audit CSV export was not RFC 4180-safe** — Text columns are now escaped
  correctly, so exports containing quotes, commas, or newlines round-trip
  losslessly.

* **Settings number inputs collapsed on first layout** — General settings
  number fields are laid out in a flex row with a definite width, so they no
  longer render zero-width until the first resize.

* **MCP governance, audit, and DDL integrity hardening (MCP-1..6)** — Fixes
  across policy evaluation, audit persistence, and DDL classification in the
  MCP governance stack.

* **Security and reliability hardening (SEC2-3..5, MISC-1..15)** — MySQL hex
  literal handling, storage file permissions, `process.run` PATH visibility,
  atomic migration bootstrap, non-panicking `SystemTime` use, and bounded IPC
  reads, plus assorted reliability fixes.

* **Packaging and CI** — The nightly binary build resolves brand-mark
  locations correctly, `dbflux-nightly` is exposed through the Nix overlay with
  a stamped build version, nightly release notes are scoped to commits since
  the previous nightly, and stale nightly assets are pruned.

## [0.6.0] - 2026-06-04

### Added

* **Visual UPDATE / DELETE query builder (#163)** — The
  `QueryBuilderPanel` gains a mode selector that extends the visual SELECT
  builder with UPDATE and DELETE modes, reusing the relational filter bar
  for `WHERE` composition. The SQL preview is always visible and
  regenerates synchronously on every builder change. New core types
  (`VisualMutationSpec`, `MutationKind`, `ColumnAssignment`,
  `AssignmentValue`) feed `QueryGenerator::generate_update_from_spec` /
  `generate_delete_from_spec`, which emit keyset-paginated chunked DML for
  all four SQL dialects; a raw-expression assignment is tracked via a
  `used_raw_expression` flag rather than a textual marker. Execution runs
  through a `MutationExecutor` state machine with three modes —
  `SingleTransaction`, `ChunkedTransaction`, `DirectAutocommit` —
  auto-suggested from the count estimate, the `TRANSACTIONS` capability,
  and primary-key availability, with a tradeoff modal on user override.
  Chunked runs use keyset pagination over the table PK (chunk size
  clamped to `[1000, 10000]`, default 5000), surface per-chunk entries in
  the Tasks panel with cancellation between chunks, and `ROLLBACK` on
  chunk failure. No-`WHERE` UPDATE/DELETE is gated by a doubled
  spec-level + text-level `DangerousQueryKind` check, and a new
  `MutationPolicy` seam (`Allowed` / `ReadOnly` / `ApprovalRequired`)
  composes MCP-actor, per-profile read-only, and default resolution.
  Driver-agnostic by construction: gated on `QueryLanguage::Sql` with no
  per-driver branching.

* **Inline edit on builder-generated SELECT results (#170)** — Inline
  cell edit and row delete now work on results produced by the visual
  query builder, not just plain table browses, when the result is
  provably *editable-safe*: it maps 1:1 to a single underlying table
  and every primary-key column of that table is projected under its
  original name. The builder computes an `EditableBinding` from the
  committed `VisualQuerySpec` and threads it into the DataView, so edits
  and deletes reuse the existing single-table mutation path with a
  `WHERE` built from the projected PK values — no parsing of the
  generated SQL. JOINs are allowed: columns originating from the source
  table are editable while joined columns are marked read-only. The
  result falls back to read-only — with a toolbar hint explaining why —
  when any rule fails: aggregates / `GROUP BY` / `HAVING`, a wildcard
  projection across a JOIN, a primary key that is missing or projected
  under an alias, or a schema cache that has not yet loaded the table's
  keys (the grid upgrades to editable on its own once the keys arrive).
  Free-form editor SQL stays read-only; this is scoped to builder-
  generated queries. Driver-agnostic by construction: the editable-safe
  proof lives in `dbflux_core` over generic spec and metadata types with
  no per-driver branching, so every relational driver picks it up.

* **GROUP BY and aggregates in the visual query builder (#161)** — The
  visual SELECT builder gains a `Group By / Aggregates` section between
  Joins and Sort, with a separate `Having` section that reuses the same
  predicate editor as `Filters` (WHERE). Supported aggregate functions:
  `COUNT`, `COUNT(*)`, `COUNT(DISTINCT)`, `SUM`, `AVG`, `MIN`, `MAX`,
  each with an editable alias that auto-generates from the function and
  column. When the spec becomes grouped, the projection section is
  replaced by a read-only effective `SELECT` preview composed of group
  columns followed by aggregate aliases; sort entries are restricted to
  group columns and aggregate aliases, with invalid entries rejected
  with a visible error. The DataView reshapes in place: rows reflect
  the aggregated result, pagination switches to a `COUNT(*)` subquery
  over the grouped SELECT so the total page count is accurate, and
  aggregate result columns receive the correct `ColumnKind` so chart
  auto-detection keeps working (`COUNT*` → Integer, `AVG` → Float,
  `SUM` preserves Integer/Float, `MIN`/`MAX` preserve input). Editing
  is gated when the result is aggregated: add-row, delete-row,
  edit-cell, and inspect-row become unavailable with explanatory
  tooltips, and the footer surfaces a count of incomplete aggregate
  rows so silently-dropped rows are visible to the user. Driver-
  agnostic by construction: gated on `QueryLanguage::Sql` with no
  per-driver branching, and the existing `SqlSelectBuilder` is extended
  with `build_group_by`, `build_having`, and `build_count_of_grouped`
  shared across SQLite, PostgreSQL, MySQL/MariaDB, and SQL Server.

* **Schema-aware autocomplete for the visual query builder and DataView
  filter (#165)** — Inline suggestion popovers now appear on the
  builder rail's single-line inputs (filter / sort / projected columns,
  join target table, join `ON` left and right sides) and on the
  DataView toolbar's WHERE filter input. Suggestions are sourced from
  the live schema and the builder's own spec — source-table columns,
  declared join aliases (`alias.column`), and joined-table columns
  fetched lazily through the existing background metadata pattern.
  After typing `<alias>.`, results are scoped to that alias's columns
  only. Arrow keys navigate, `Tab` / `Enter` commits, `Esc` and focus
  loss dismiss. Prefix-only filtering for now (substring and SQL
  keyword completion are deliberately deferred). Driver-agnostic by
  construction: suggestions consume `dbflux_core` metadata types
  without branching on driver id, so every relational driver picks the
  feature up automatically.

* **Relational filters in the DataView filter bar (#162)** — The filter
  bar now accepts ORM-style dotted paths like
  `created_by.email LIKE '%@acme.com'` or
  `created_by.organization.name = 'Acme'`. Paths are resolved against
  foreign-key metadata cached on the data grid; the resolver lowers the
  expression into a `VisualQuerySpec` with `JoinOn::FkPath` joins and
  routes it through the same builder pipeline that ships with the
  visual SELECT builder (#146), so there is no second SQL generation
  path. Ambiguous segments surface an inline chip with an "Open in
  builder" action seeded with the joins resolved so far. The feature is
  driver-agnostic and gated on `QueryLanguage::Sql`; non-dotted input
  keeps today's raw-WHERE behavior.

* **Visual SELECT query builder (#146)** — A right-rail query builder
  composes SELECT statements without writing SQL: projection, FROM with
  alias, JOINs, a recursive `WHERE` predicate tree, `ORDER BY`, and
  `LIMIT`/`OFFSET`, with a live parameterized SQL preview. The foundation
  is the new `VisualQuerySpec` (and supporting `FilterNode`, `Predicate`,
  `JoinStep`, `JoinOn`, `Projection`, `SortEntry` types) in
  `dbflux_core`, rendered by `SqlSelectBuilder` behind the defaulted
  `QueryGenerator::generate_select` trait method with dialect-specific
  placeholders for SQLite, PostgreSQL, MySQL/MariaDB, and SQL Server.
  Builders can be saved and reopened: migration 017 adds `qry_saved_queries`
  and its child tables (columns, sorts, joins) with cascading FKs and a
  `UNIQUE (profile_id, name)` constraint, fronted by `SavedQueryRepo` and
  an in-memory `SavedQueryManager`. A `TableProbe` seam verifies table
  existence when importing a saved query onto another connection without
  reaching into driver code. A `column_kind` inference fallback maps
  `type_name` to `ColumnKind` so charts keep working on builder results.
  Driver-agnostic by construction: gated on `QueryLanguage::Sql`.

* **Instance metrics charts and inspectors across drivers (#93)** —
  PostgreSQL, MySQL/MariaDB, MongoDB, Redis, and SQL Server now expose
  live server metrics (time series) and tabular inspectors (sessions,
  processlist, currentOp, CLIENT LIST) through a new `InstanceCatalog`
  driver seam and two capability flags: `INSTANCE_METRICS` and
  `INSTANCE_INSPECTOR`. Each catalog publishes a driver-defined
  **Instance Overview** dashboard that opens read-only and can be
  cloned via "Save as editable" into a persisted, user-owned dashboard.
  Dashboards gain a new `Inspector` panel kind alongside `Chart` and
  `Divider`, persisted via `viz_dashboard_panels.panel_kind`
  (migration 014). Inspector rows expose driver-supplied row actions
  (e.g. *Terminate connection* / *Kill session*) gated by per-driver
  privilege probes (`pg_monitor`, `PROCESS` / `CONNECTION_ADMIN`,
  MongoDB `killOp`, Redis `CLIENT KILL`). Destructive actions route
  through `report_error_async` so failures land in the audit log with a
  correlation id, and every refresh timer (dashboard, chart, inspector)
  skips its tick when the underlying connection is gone so closing a
  connection no longer floods the toast layer.
* **External RPC drivers and auth providers can emit audit events (#157)**
  RPC-backed drivers (driver protocol v1.2, capability `AuditEmit`) and
  auth providers (auth-provider protocol v1.3, hello flag
  `audit_emit_opt_in`) can now write to the audit log over IPC by sending
  `EmitAuditEvent` frames as intermediate `done=false` responses. The host
  sanitizes every event: forces `actor_type`/`source_id` to new
  `ExternalDriver` / `ExternalAuthProvider` variants, fills `actor_id`
  with the registered RPC service ID, overrides connection context from
  `AppState`, enforces a per-source category whitelist (drivers:
  `Connection`/`Query`/`System`; auth providers: `Connection` only), and
  truncates `details_json` to the configured `max_detail_bytes`. A
  per-`socket_id` token-bucket rate limiter (100 events/minute, configurable)
  caps emission; overflow events are dropped silently — the IPC session
  is never blocked or errored — and counted on
  `AuditService::external_audit_dropped`. Older RPC peers that don't
  advertise the capability/flag remain silent.
- Centralized user-facing error reporting (`report_error` / `report_error_async` in `dbflux_ui_base`). Failures across mutations, file save, settings, and workspace actions now surface as a styled toast with a "View in Audit" action, increment a status-bar error badge, and emit a tracing event correlated with the audit row (#156).
- `EventRecord.correlation_id` is now populated from the `correlation_id` tracing field across all `dbflux` targets, regardless of whether the field is recorded via `%` (Display) or `?` (Debug) sigil (#156).
- **Tracing-to-audit bridge for centralized log capture (#154)** — A new `tracing-bridge` feature installs an `AuditLayer` subscriber in the `dbflux`, `dbflux_mcp_server`, and `dbflux_driver_host` binaries that funnels `tracing` events into the audit log through a bounded background queue with an atomic drop counter and in-flight gauge. A configurable `log_capture_min_level` audit setting (default `info`, persisted via migration 014) gates capture and updates the shared level atomic immediately. The layer applies a recursion guard, level gate, and summary truncation, and `AuditService::dropped_log_event_count()` exposes overflow drops.

### Changed

- Toast host applies a severity-aware throttle (capacity 5, refill 1 token / 2 s) to Warning and Info toasts so connection-storm noise does not bury the UI; Error and Fatal toasts bypass the throttle (#156).
- **Provider-neutral auth-profile edit seam (#155)** — The auth-profile edit path no longer carries AWS-specific types in the public core API. `dbflux_core::auth::edit` now exposes a provider-neutral `AuthEditSnapshot` (opaque `Arc<dyn Any>`), `AuthEditTarget`, and `AuthSaveOutcome`; the former `AwsEditFile` / `AwsEditSnapshot` / `AwsSectionHash` types moved to a private `dbflux_aws::edit` module, and `AuthProviderCapabilities` gained an optional `edit` field (serde-defaulted for backward compatibility). All three AWS providers were rewired to the neutral types with no behavior change.

### Fixed

- **Scripts-tab folders can be collapsed again** — Chevron clicks were routed through the connections tree only, so script-folder expansion lookups always returned `false` and every click tried to expand. Toggling now routes through the active tab's tree, propagates the override into the scripts tree state, and applies expansion overrides when building script items so collapses survive a refresh.
- **Syntax highlighting preserved across `AppStateChanged`** — `CodeDocument` re-applied the highlighter mode on every `AppStateChanged`, and `InputState::set_highlighter` clears the cached highlighter until the next render — wiping SQL coloring after running a query until the next keystroke. The document now tracks the last applied `editor_mode` and only re-applies the highlighter when it actually changes.
- **NULL rendered as an empty field in CSV export** — CSV export emitted the PostgreSQL `\COPY` sentinel `\N` for NULL, which most CSV consumers (Excel, Sheets, generic parsers) read as the literal string. NULL now exports as an empty field, the de facto CSV convention.
- **Inactive tab background no longer mismatches the tab bar.**
- **Multiline UPDATE/DELETE no longer falsely flagged as missing a `WHERE`** — The dangerous-query check matched only the literal substring `" where "`, so a `WHERE` placed on its own line (preceded by a newline rather than a space) was never found and the statement was wrongly reported as affecting all rows. Detection now strips single-quoted string literals (honoring `''` escapes) and matches `where` as a whitespace/paren-delimited token, fixing the false positive for both UPDATE and DELETE while still catching `where` text that only appears inside a value.
- **Chart auto-detection across four drivers (#204)** — Drivers now assign `ColumnKind` honestly so the chart engine includes genuine numeric columns and excludes non-plottable ones. CloudWatch CWL Insights `@timestamp` / `@ingestionTime` values are normalised from CWLI format to RFC3339, and the kind scanner skips `Text` samples so mixed-type columns resolve correctly. DynamoDB infers kind from `AttributeValue`, MongoDB from BSON value types (BSON `Timestamp` stays `Unknown` — it carries no wall-clock meaning), and InfluxDB Flux/InfluxQL classify `boolean` as `Integer`. `Value::Bool` plots as 0/1 across all drivers, and `Value::DateTime` / `Value::Date` are extracted as epoch-milliseconds on a time axis. `Value::Time` has no absolute epoch, so SQL Server `TIME` columns are classified `Unknown` instead of being offered as an empty time axis.

## [0.6.0-dev.10] - 2026-05-29

### Added

* **Saved charts, dashboards, and CloudWatch dashboard browsing (#152)** —
  Charts created from query results can now be saved, organized into
  dashboards, and reopened from the sidebar. CloudWatch connections gain a
  browse view that lists the account's dashboards as a read-only catalog so
  they can be inspected without round-tripping through the AWS console.
  The change also lands the workspace's PaneHandle/ResultPanel refactor:
  document tabs share a single closure-erased shell and a universal chrome
  row built from `ToolbarSegment`s, so the mode bar, filter bar, and
  refresh dropdown wrap responsively on narrow windows instead of pushing
  controls off-screen.
* **AWS profiles reflected live from `~/.aws` as source of truth (#149)** —
  AWS SSO, SSO-session, and shared-credentials profiles are now enumerated
  on demand from `~/.aws/config` and `~/.aws/credentials` via mtime-guarded
  caches, with a deterministic UUIDv5 identity per `(provider_id, name)` so
  reflected profiles are stable across launches without ever being stored.
  DBFlux holds zero AWS key material on disk (ADR-7): the static-credentials
  provider and its write-back paths are gone, and all `~/.aws/config`
  writers now go through the atomic locked primitive so concurrent edits
  can no longer truncate the file. Reflected entries surface in the auth
  picker as read-only and are distinguished from stored profiles by a new
  `AuthProfile.read_only` flag.
* **AWS SSO sessions as first-class auth profiles** — A new `aws-sso-session`
  auth provider models the `[sso-session NAME]` block of `~/.aws/config` as
  its own profile, and `aws-sso` profiles reference it via a generic
  `FormFieldKind::AuthProfileRef` dropdown instead of duplicating
  `sso_start_url` / `sso_region` inline. A new `expand_auth_profile_refs`
  pass merges the referenced session's fields into consumers at pipeline-input
  and MCP-resolution time (consumer overrides win). Settings now renders the
  selected session as inert text via `disabled_when_field_set`, and the
  AWS-profile importer routes `[sso-session …]` blocks into the session
  provider so re-importing matches sessions by name. Account/role dropdowns
  always probe with a session marker, so they populate as soon as a valid
  SSO session exists without forcing a new login.
* **Copy-to-clipboard export from the data grid (#153)** — The data-grid
  export menu now offers *Copy to clipboard* alongside *Save as file* for
  every text-friendly format. Binary export is deliberately disabled with
  guidance to use Hex or Base64 instead.

### Changed

* **Single Settings window across all entry points** — The four entry points
  that opened Settings (workspace action, auth-profiles deep link, Connection
  Manager section jump, sidebar footer) now all funnel through a shared
  `open_or_focus_settings` helper. Previously only the workspace path used
  `AppState::settings_window` for dedup, so the other three could stack
  duplicate Settings windows on top of each other.

### Fixed

* **Native file dialog now has a fallback path with user feedback (#153)** —
  `rfd::AsyncFileDialog::save_file()` returns `None` on both user-cancel and
  backend-failure, so on Linux systems without `xdg-desktop-portal` /
  `zenity` / `kdialog` the data-grid export and script *Save As* silently
  dropped the action. DBFlux now pre-flights the backend via a PATH probe;
  when none is available it writes to `~/.local/share/dbflux/exports/` with
  a non-clobbering filename, raises a warning toast, and emits a
  `result_export_fallback` audit event. When a backend exists, `None` is
  treated as a genuine cancel. Script *Save As* mirrors the same pattern
  and now surfaces write failures via toast instead of a silent log line.
* **Schema drift modal no longer fires on every SELECT for multi-FK tables
  (#151)** — The MySQL/MariaDB and MSSQL drivers built their foreign-key
  list from a `HashMap`'s values, whose iteration order is nondeterministic.
  Drift compares cached vs fresh foreign keys positionally and hashes the
  fingerprint in order, so two identical fetches in a different order looked
  like a change. Both drivers now use `ForeignKeyBuilder::build_sorted()`,
  matching the order the SQL `ORDER BY` already specifies and the Postgres
  driver's behavior.
* **MariaDB and InfluxDB profiles default to the correct config variants**
  — `default_db_config_for_kind` fell through to `default_postgres()` for
  MariaDB and InfluxDB, so a profile loaded via this fallback got a Postgres
  config while keeping its real kind; saving then persisted the mismatch,
  and connecting failed with *"Expected MySQL configuration"* for MariaDB.
  MariaDB now maps to `default_mysql()` and InfluxDB to `default_influxdb()`;
  the catch-all arm is removed so new `DbKind` variants fail to compile
  instead of silently degrading to Postgres.
* **AWS SSO login no longer hangs after a successful browser flow** — The
  cache lookup that polled for the new SSO token relied on
  `sha1(start_url)` as the filename. AWS CLI v2 actually names the file
  `sha1(session_name)` whenever the profile uses an `sso_session` block, so
  the fast path silently returned an unrelated, expired file and the polling
  loop spun forever even after `aws sso login` printed *"Successfully logged
  into Start URL"*. `find_sso_cache_contents` now always scans the cache
  directory and picks the newest entry whose `startUrl` field matches,
  covering both the legacy URL-keyed and modern session-keyed schemes.
* **Inline SSO login panel replaces the cross-window modal** — The login
  panel, verification URL, *Open Browser* / *Copy URL* / *Cancel* buttons,
  and the new `abort_sso_login` plumbing now live inside the Auth Profiles
  settings section. Cancel actually kills the running `aws sso login` child
  process via a shared abort flag and a per-profile abort registry. The
  stdout scanner was also rewritten with a bounded `recv_timeout` loop so
  PKCE-flow URLs (which never print `user_code=`) are surfaced immediately
  instead of blocking indefinitely.

## [0.6.0-dev.9] - 2026-05-26

### Added

* **Metric picker rail tab for chart documents** — CloudWatch metric charts now
  open with an interactive picker rail (320 px overlay) that lets users browse
  namespaces, metrics, and dimension combinations fetched live via
  `ListMetrics` pagination. Selecting a metric and pressing Apply swaps the
  chart's data source and auto-runs the query. Results are cached for the
  session by `MetricCatalogCache`. No driver names or categories are hardcoded
  in the UI layer; the Metric tab is gated solely on the generic
  `METRIC_CATALOG` capability bit (#96).
* **Time-range macros for InfluxQL and Flux** — user-written InfluxDB queries
  can opt into UI-driven time-range substitution via Grafana-style tokens
  (`$timeFilter`, `$__from`, `$__to` for InfluxQL; `v.timeRangeStart`,
  `v.timeRangeStop` for Flux). Substitution happens at the execution
  chokepoint in both `CodeDocument` and `ChartDocument`; the InfluxDB driver's
  inject-when-absent path is skipped when macros are present so they take
  precedence without double-injection. Queries without macros keep today's
  byte-for-byte behavior. Documented in the driver README (#119).

### Changed

* **Driver-owned connection form definitions** — Built-in connection form
  schemas moved out of `dbflux_core` and into their owning driver crates.
  Core now keeps only the generic `DriverFormDef` primitives and helper
  builders, while the connection manager reads forms through the existing
  `DbDriver::form_definition()` seam. This removes driver-specific defaults,
  URI placeholders, tab layouts, and conditional field rules from core with
  no connection-manager behavior change (#140).
* **Dialect-specific language services leave core** — SQL Server's
  `TSqlLanguageService` now lives in `dbflux_driver_mssql`, matching the
  MongoDB and MySQL driver-owned language-service pattern. Core retains the
  generic `LanguageService` seam and shared SQL helpers, but no longer exports
  the T-SQL-specific implementation (#129).
* **MongoDB and Redis dangerous-query detection moved to drivers** — MongoDB
  and Redis dangerous-operation classifiers now live in their driver language
  services, and code execution asks the active connection's language service
  to classify dangerous queries. Core still owns the shared
  `DangerousQueryKind` type and SQL classifier, but no longer exports
  Mongo/Redis-specific detection helpers (#139).
* **Sidebar collapses single-database wrapper** — Connections whose driver
  exposes exactly one database (CloudWatch's `logs`, DynamoDB's default
  region, single-file SQLite, etc.) no longer render the redundant database
  level. Child nodes (Collections, Metrics, Tables) attach directly under the
  connection node. Multi-database drivers (Postgres, MySQL, MongoDB) are
  unaffected — the wrapper still discriminates between databases (#131).
* **CloudWatch metric catalog hardening** — The `RealCloudWatchClient` adapter
  now reuses a single long-lived Tokio runtime across `list_metrics` calls
  (previously a new runtime was constructed per call, wasting file descriptors
  during full-namespace sweeps). The namespace sweep is also bounded at 50
  pages (~25,000 metrics) to cap the worst case on very large AWS accounts; the
  cap is documented in the driver README. A future change will replace the cap
  with full timeout + cancellation infrastructure (#96).
* **Sidebar metric leaves dedupe by metric name** — On accounts with
  per-instance metric explosion (e.g. AWS/EC2 with 1000 instances) the
  CloudWatch driver returns one `MetricDescriptor` per `(metric_name,
  dimension_combo)` pair. The sidebar now collapses these into one leaf per
  distinct `metric_name`; dimension refinement still happens inside the chart
  document's picker rail (#96).
* **Metric chart entry point moved to the sidebar** — Clicking a metric leaf
  in the connection sidebar (Metrics > Namespace > Metric) opens a chart
  pre-populated with defaults (Average statistic / 5 min period / aggregate
  across all dimensions) and immediately executes it. The picker rail opens
  alongside for refinement of dimensions, period, and statistic. Duplicate
  clicks on the same metric leaf focus the existing tab (#96).
* **Centralized `TimeRangePanel` custom-picker rendering** — A new
  `render_custom_picker_row` helper (and `CustomPickerSlots` for hosts that
  need per-slot decoration) is shared across `ChartDocument`, `CodeDocument`,
  the data-grid chart toolbar, and the audit document. The data-grid chart
  toolbar gains the custom date/hour/minute picker that previously was
  missing under "Custom…", and audit migrates off the last hand-rolled
  row. Behavior-preserving — public accessors and emitted events are
  unchanged (#121).
* **Chart toolbar wraps on narrow viewports** — The shared chart toolbar
  used by `ChartDocument` and `DataGridPanel` switched from a single
  non-wrapping flex row to the codebase's responsive pattern
  (`flex_wrap` + `gap_x/gap_y`, `min_h(34px)`). Trailing controls (TYPE
  chips, Stats / PNG / Save) no longer push off-screen when the document
  is narrow; rows grow downward instead of clipping (#136).
* **Stats rail gains an in-rail close affordance** — `ChartDocument`'s Stats
  rail now renders a header with a STATS title and an `×` close button so
  users can dismiss it without hunting for the toolbar toggle (#136).

### Removed

* `open_metrics_chart` workspace action and command-palette entry — the sidebar
  tree is now the single entry point for metric charts.
* `ChartDocument::new_empty_metric_chart` constructor — replaced by
  `new_with_source` with a pre-built `MetricSource` and `setup_metric_picker`.

### Fixed

* **Command palette keyboard navigation follows visual sections** — Filtered
  command-palette items now sort by rendered section order before match score,
  so Up/Down navigation moves through Connections, Commands, Charts, Tables,
  and Scripts exactly as displayed. Pressing Up from the first item in a
  section now lands on the previous visible section instead of jumping within
  the score-sorted backing list (#143).
* **Modal sizing & button overflow** — three confirm dialogs (Run entire
  script, Dangerous query, sidebar Delete/Drop) now use the shared
  `ModalShell` primitive with consistent widths and a dedicated footer
  button row. Buttons no longer overflow into the body, and the
  Drop Database / Delete confirms no longer render at half the size of
  the other confirm modals (#130).
* **Chart axis tick density on wide/tall plots** — Three targeted
  adjustments to the chart engine raise tick density without over-ticking
  small charts: `NICE_TIME_STEPS_MS` gains 2h / 3h / 12h / 2d / 3d entries
  (a 3-week range with 12 target ticks no longer collapses to 3 weekly
  ticks), the X-tick clamp floor drops from 4 to 3 so ~400px charts can
  render 3 ticks, and the Y-axis target switches from a build-time
  constant of 5 to a render-time `(plot_h / 60).clamp(3, 12)` that mirrors
  the existing X dynamic path (covers line / area / StackedBar / log).
  PR #123's dynamic edge-label padding is preserved (#132).
* **`ChartDocument` Stats rail toggle now actually renders** — The toggle
  state machine was complete but `render_chart_content` had no
  `ChartRailTab::Stats` branch, so clicking Stats appeared to do nothing.
  The rail now renders for query-result, saved-chart, and CloudWatch
  metric hosts with SERIES / STATS / WINDOW / SOURCE sections matching
  `DataGridPanel`. Closes #133 (#136).
* **MySQL editor diagnostics no longer flag DCL statements** — the MySQL
  driver was using the generic `SqlLanguageService` (tree-sitter-sequel
  / ANSI SQL), which chokes on `CREATE USER 'u'@'h' IDENTIFIED BY '…'`,
  `GRANT … TO 'u'@'h'`, `FLUSH PRIVILEGES`, etc., surfacing spurious
  "Unexpected …" errors. A new `MySqlLanguageService` (mirrors the
  MongoDB pattern) overrides `Connection::language_service()` to return
  empty editor diagnostics — the server stays the source of truth.
  MariaDB shares the impl and is covered automatically. Closes #126
  (#128).
* **`TimeRangePanel` window preserved against stale source-input
  clobber** — The result-panel chart toolbar's panel emitted
  `TimeRangeChanged` on every preset click, but `run_query_text` then
  unconditionally rebuilt `exec_ctx.source` from the once-populated
  `source_*_input` text fields, silently overwriting the panel's
  selection. A new `pending_window_override` on `CodeDocument` carries
  the authoritative panel bounds through a pure
  `resolve_source_context` helper that gives the override precedence
  over the input-driven fallback (and suppresses input validation
  errors when an override is present). `ChartDocument` was unaffected
  (no dual source of truth) (#124).
* **X-axis edge labels no longer clipped on charts** — the label paint
  loop centered labels on tick screen-X with no right-bound clamping,
  and the fixed `MARGIN_RIGHT = 16` did not reserve space for label
  overhang. A pre-shape pass in the paint closure now measures label
  widths and derives effective horizontal padding as
  `max(MARGIN_*, max_label_w / 2.0)` (base margins as a floor), with a
  symmetric left-edge guard. The Y-tick column tracks the effective
  left pad so it stays flush with the plot. Extracted as
  `effective_x_label_padding` with 6 unit tests (#120).
* **`ChartDocument` custom-range apply race** — `apply_custom_range`
  now sets `pending_time_window` and `pending_chart_reexecute`
  synchronously from the validated `(start_ms, end_ms)` returned by
  the panel, instead of waiting for the deferred `TimeRangeChanged`
  subscription. The subscription still fires for `selected_time_range`
  mirroring, but re-execution is no longer gated on its delivery
  timing (#121).
* **Connection + sidebar UX batch** — cancelling a connect task now
  also clears the profile-level pending-operation entry so the
  sidebar exits the "(connecting...)" state immediately. Editing a
  currently-connected profile surfaces a "Reconnect now / Later"
  toast; the edit always persists and the live session refreshes
  only on opt-in. Reopening Settings after closing it no longer
  wastes the first click (stale window handle cleared on close and
  on focus failure). Ctrl+click in the sidebar now seeds the
  keyboard-focused item into the multi-selection before toggling,
  matching the visual cursor (#145).
* **Row inspector follows the active tab and selection** — the
  workspace inspector rail used to be a singleton with no per-tab
  state, so switching tabs left a previous table's inspector
  rendered against the new tab's chrome. `DataGridPanel` now
  remembers `(row, col)` when the inspector opens and re-snapshots
  the row on tab activation, result refresh, and selection
  changes (click / arrow keys). Rows that fall out of bounds after
  a refresh close the rail cleanly. Explicit dismissal (× / ESC)
  drops the cached coords so the rail stays closed on return.
  Inspector column-name and value cells now share a flex layout
  (140px / 220px basis) with ellipsis truncation, so long names
  no longer wrap and resizing the rail redistributes width across
  both columns. `Ctrl+A` / `Cmd+A` inside an inline cell editor
  now selects the input text instead of all table rows (#145).

## [0.6.0-dev.8] - 2026-05-23

### Added

* **Audit event charts** — the Audit document now has a Table/Chart view
  toggle that visualizes the currently filtered audit events as counts
  over time, with one series per group value (grouped by category, outcome,
  or level). The chart honors the document's active time range and
  auto-refresh. Charts are ephemeral (a view mode, not a saved artifact).
* **Logarithmic Y axis for charts** — charts can switch the Y axis between
  linear and logarithmic (log1p) scale, so large spikes no longer flatten
  the rest of the data. Exposed in the audit chart toolbar.
* **CloudWatch metric charts** — CloudWatch connections can graph real
  metrics (via `GetMetricData`) as a time-series chart. An "Open Metrics
  Chart" command is available whenever the active driver advertises the
  generic metric-series capability; the chart refreshes over the active
  time window. The metric is currently fixed (AWS/Lambda Invocations,
  average over 5-minute periods); an in-app metric picker is a follow-up.
* **Generic `ChartDataSource` seam (W0)** — a driver-agnostic chart data
  trait that the audit and CloudWatch chart features both consume. The UI
  never branches on driver identity; charts are wired through metadata and
  capabilities.

### Changed

* **Charts respond to the active theme** — chart canvas chrome (gridlines,
  tick labels, crosshair, hover dot, readout overlays) and chart overlays
  (legend, axis bar, point inspector, picker) now route through a new
  `semantic::ChartColors` palette resolved per active theme. The Light
  theme no longer renders the dark series palette over a light canvas;
  Mirage and Dark use theme-driven series colors via the engine's
  `theme.chart_1..chart_5`. Dark series colors remain byte-identical to
  prior releases. Three deliberate Dark chrome divergences (gridlines via
  `theme.border`, tick labels via `theme.muted_foreground`, hover-dot
  background via `theme.background`) carry through and were validated by
  visual QA.
* **Document toolbar styling unified** — every document type's toolbar now
  uses the same shared primitives (icons, separators, spacing) so the look
  is consistent across SQL editors, chart documents, audit views, and the
  data grid.
* **UI split into six layered crates** — the monolithic `dbflux_ui` crate
  was split into `dbflux_components` (domain-free leaf), `dbflux_ui_base`
  (events/keymap/AppState seam), `dbflux_ui_document` (tabs, panes, all
  document types), `dbflux_ui_windows` (settings + connection manager),
  `dbflux_ui_sidebar`, and a thin `dbflux_ui` integrator. Per-driver
  feature flags no longer live on UI crates (they belong to `dbflux_app`,
  which registers drivers). Incremental rebuilds are noticeably faster.
* **Design tokens consolidated across every UI crate** — every UI crate
  now consumes the centralized `dbflux_components::tokens` scale
  (`Spacing`, `Borders`, `Widths`, `ChartGeometry`) and routes banner
  colors through a single `semantic::BannerColors`. Each crate is locked
  by a source-scanning guardrail test that prevents regressions. Chart
  factory files (`axis_bar`, `point_inspector`, `legend`) sit under the
  guardrail; only `chart/engine.rs` stays exempt for canvas geometry math.
  Behavior-preserving.
* **`dbflux` binary dependency cleanup** — the binary's `Cargo.toml` no
  longer declares the driver/runtime crates as direct optional deps; they
  are activated through `dbflux_app/<feature>`. Feature relays unchanged
  from a user perspective; `--features sqlite,…,lua,aws,mcp` continues to
  work identically.

### Fixed

* **Audit row detail expanded full-width with custom range inputs
  visible** — the Audit document's row detail panel now spans the full
  width of the document and the custom date-range inputs are no longer
  clipped behind toolbar chrome.
* **Audit SQLite "database is locked" errors under contention** — the
  audit store now sets a 5s `busy_timeout` when opening its connection.
  Since the audit database shares a WAL file with `StorageRuntime` (and
  tests may race on a shared temp path), concurrent openers previously
  failed immediately with `SQLITE_BUSY` instead of waiting; they now
  serialize. Fixes intermittent test failures in the MCP governance
  suite.

## [0.6.0-dev.7] - 2026-05-21

### Fixed

* **Focus shortcuts on macOS/Windows** — `Ctrl+Shift+1..4` (Focus
  Sidebar / Editor / Results / Tasks) now fire on every platform. GPUI
  normalizes `Shift`+digit chords at the platform layer (e.g. macOS
  delivers `Ctrl+Shift+2` as `@` with `shift=false`), so the literal
  `KeymapStack` matchers never matched the runtime keystroke. The four
  shortcuts are now registered as native GPUI key bindings, which GPUI
  normalizes per platform/layout at registration time. The `KeymapStack`
  entries are retained solely as the command-palette shortcut-label
  source.
* **DriverCapabilities bit collision** — `MULTI_STATEMENT` and `ROUTINES`
  were both defined as `1 << 47` in the same bitflags, so a driver
  advertising one silently advertised the other. `MULTI_STATEMENT` now
  occupies bit 48, with a regression test asserting the bits are
  distinct.
* **DynamoDB upsert capability** — `MutationCapabilities.supports_upsert`
  was `false` even though the driver implements single-item upsert
  (`PutItem`) and only rejects `many + upsert`. The flag is now `true`,
  so the MCP write tool no longer rejects a supported operation.

## [0.6.0-dev.6] - 2026-05-20

### Added

* **Multi-statement script execution** — running a buffer with no active
  selection now offers to execute the whole script (multiple
  `;`-separated statements) behind a "Run entire script (N statements)?"
  confirmation, on drivers that advertise the new
  `DriverCapabilities::MULTI_STATEMENT` flag. `QueryLanguage` splits
  SQL-family buffers while skipping separators inside strings,
  identifiers, line/block comments, and PostgreSQL dollar-quoted bodies;
  non-SQL languages stay single-statement. PostgreSQL routes batches
  through the simple query protocol (batched columns are untyped text);
  MySQL/MariaDB and SQLite split client-side and run each statement
  through the typed prepared path (also fixing SQLite silently executing
  only the first statement); MSSQL already executed batches natively.
  Each result set renders in its own result tab. The seam is
  driver-agnostic — the UI gates on the capability flag, never on driver
  identity.
* **Stored Procedures / Routines folder** — a capability-gated Routines
  folder now appears under schema nodes in the sidebar, gated on the new
  `DriverCapabilities::ROUTINES` flag (never on driver id). Core exposes
  `RoutineInfo` / `RoutineKind` keyed on the engine-provided
  `specific_name` for overload-safe node identity, plus
  `Connection::schema_routines` / `routine_definition` with default
  empty implementations so non-supporting drivers fall back gracefully.
  PostgreSQL (via `pg_proc`/`pg_get_functiondef` with an aggregate/window
  fallback), MySQL/MariaDB (via `information_schema.ROUTINES` +
  `SHOW CREATE`), and SQL Server (via `sys.objects` +
  `OBJECT_DEFINITION`) implement listing. Clicking a routine opens a
  read-only `CodeDocument` (editor disabled, completion off, mutating and
  execution toolbar buttons hidden) that round-trips across session
  restore.

### Changed

* **Workspace document architecture refactor** — the closed
  `DocumentHandle` enum that previously gated every document type was
  replaced with a `PaneHandle` closure-erasing shell. Adding a new
  document type now requires only a new `<name>/pane.rs` and one
  `open_<name>` function in `workspace/actions.rs`; no changes to
  `workspace/mod.rs`, `tab_manager.rs`, `tab_bar.rs`, or `handle.rs`.
  Introduces `DocumentKey` for tab deduplication (replaces the six
  `is_*` methods), a unified `DocumentEvent` (replaces four per-document
  event enums), and a universal `ResultPanel` + `ViewHandle` chrome host
  with a `ToolbarSegment` slot system (`Left | Center | Right` +
  `index`, `flex_wrap` row) for filter bars, axis bars, range chips,
  and similar view-provided controls. `handle.rs` reduced from 486 to
  29 LOC; `audit/mod.rs` reduced from 3454 to 1628 LOC. No new
  dependencies, no functional regressions, 2169 tests pass.
* **Chart-specific icons across chart surfaces and the result mode bar**
  — added `ChartSpline`/`ChartArea`/`ChartColumnBig`/`ChartBar`/
  `ChartPie`/`ChartNetwork` icons (with a `for_chart_kind` helper) and
  replaced generic placeholders: the chart tab and the "Chart this
  query" menu/editor button now use `ChartSpline`, the chart toolbar
  Stats button uses `ChartBar`, and the Data | Chart | JSON result-view
  mode bar gains per-mode icons.

### Fixed

* **Result mode bar appears in CodeDocument query results** —
  `DataGridPanel::available_result_view_modes` no longer gates on the
  currently active mode, so the Data | Chart | JSON bar now renders the
  moment a `QueryResult` arrives (instead of only after the user
  manually switched away from Table). Regression introduced earlier in
  the workspace-view refactor.

## [0.6.0-dev.5] - 2026-05-20

### Added

* **Microsoft SQL Server driver** — first-class SQL Server support
  built on `tiberius`, with TLS modes (`off`, `on`, `required` +
  `trust_server_certificate`), SSH tunnel and SQL Browser named-
  instance routing, full multi-schema introspection (`hr`, `sales`,
  `dbo`, …), CRUD via `OUTPUT INSERTED.*` / `OUTPUT DELETED.*`,
  `OFFSET ... FETCH NEXT` paging, and cooperative query cancellation
  via side-channel `KILL <spid>` with automatic session restore and
  active-database recovery. `ColumnKind` is wired across every
  `tiberius::ColumnType` so MSSQL results integrate with chart
  auto-detection.

### Fixed

* **Long text wraps in toasts, banners, and the delete-confirmation
  modal** — long error strings and titles previously overflowed past
  the card edge instead of wrapping. The flex chain inside the card
  is now configured so titles and subtitles wrap within the
  container's `max_w`.
* **Delete-confirmation popup no longer duplicates the dedicated
  delete modals** — when `ModalDeleteConnection` or
  `ModalDropTable` is open, the generic confirmation popup is now
  suppressed so users don't see two overlapping delete dialogs.
* **Connection profile add / remove / update now persist on disk** —
  removing a profile failed to delete its row because `save_profiles`
  was upsert-only, and add / update relied on an MCP-side persist
  hook so changes were lost on builds without MCP. `app_state` now
  calls the storage repository directly on every mutation.

## [0.6.0-dev.4] - 2026-05-19

### Fixed

* **Data grid column header prioritizes the column name** — the name,
  PK/FK badges, and type chip were equal-weight siblings, so long type
  labels (e.g. MySQL's raw `MYSQL_TYPE_VAR_STRING`) pushed the column
  name out of view. The name is now the primary affordance rendered with
  the standard foreground and never ellipsized, while the type label and
  PK/FK badges share a single muted styling and shrink first. MySQL now
  maps protocol types to canonical SQL labels (`VARCHAR`, `BIGINT
  UNSIGNED`, `DECIMAL(p,s)`, …) and DynamoDB infers a label from the
  first sampled item instead of showing the literal `"DynamoDB"`.
* **Pending inserts are committed on save** — `request_save_all` emitted
  virtual row indices for pending inserts while the commit path looked
  them up by array index, so on any table with existing rows the save
  aborted silently with no error. Inserts now persist regardless of the
  base row count.
* **Chart engine plots Decimal and Bool columns** — `extract_f64` only
  handled `Value::Int`, `Value::Float`, and timestamp-typed `Value::Text`,
  silently dropping `Value::Decimal` and `Value::Bool`. Columns whose
  `ColumnKind` is numeric (e.g. PostgreSQL `NUMERIC`, MSSQL `DECIMAL`,
  MSSQL `BIT`) now render correctly instead of producing an empty series
  with no error.
* **PostgreSQL array columns accept inserts and updates** — saving a row
  into a `text[]` / `int4[]` / etc. column failed with `expression is of
  type jsonb` because the dialect emitted `'<json>'::jsonb` regardless of
  the destination type. Per-column type metadata now flows from the UI
  data grid and MCP write tools through `RowInsert`/`RowPatch`/
  `SqlUpdateRequest`/`SqlUpsertRequest` to the dialect, which emits
  `ARRAY[...]::elem[]` for array columns and keeps `::jsonb` for JSON
  columns. The IPC wire format stays backward compatible via serde
  shims, so older driver peers keep working.

## [0.6.0-dev.3] - 2026-05-16

### Added

* **Chart engine** — first-class time-series charts across the
  workspace. Results in the data grid gain a Chart mode with an axis
  bindings bar (X / Y / Group By / Aggregate), a shared toolbar
  (range, refresh, window, points, stats, PNG, save), LTTB
  decimation, axis tick labels, a user-toggleable legend, and a
  crosshair readout with nearest-sample lookup. Charts can be saved
  and reopened from the command palette.
* **`ChartDocument`** — standalone chart document opened via "Chart
  this query" from a data grid context menu. Owns its own time-range
  panel, refresh dropdown and execution loop; the query is fixed for
  the document's lifetime.
* **`ColumnKind` metadata** — every driver now reports per-column
  semantic kind (Timestamp, Numeric, Tag, etc.) used by chart
  detection. Wired across Postgres, MySQL, SQLite, MongoDB, Redis,
  DynamoDB, CloudWatch, OpenSearch, Cypher, and InfluxDB.
* **InfluxDB driver** — InfluxDB v1 (InfluxQL) and v2 (Flux) support
  with full query, chart, and metadata integration.

### Changed

* **Branding** — adopted the new DBFlux mark from the design system
  across the application chrome.

## [0.6.0-dev.2] - 2026-05-14

### Fixed

* **SQL editor diagnostics no longer flag PostgreSQL dollar-quoted
  blocks** — valid `DO $$ ... $$;` anonymous code blocks and other
  `$tag$`-quoted bodies were marked with spurious syntax errors because
  the bundled tree-sitter SQL grammar does not understand dollar
  quoting or PL/pgSQL. Parse diagnostics are now skipped when the query
  contains a closed dollar-quoted block.

## [0.6.0-dev.1] - 2026-05-14

### Changed

* **Platform-aware keybindings** — application-level shortcuts now use
  Cmd on macOS and Ctrl on Linux/Windows: command palette
  (`Cmd/Ctrl+Shift+P`), new/close/switch tab, run query, save, open
  script/history, export results, toggle sidebar, audit viewer, and
  Results cell copy. vim-style navigation (`Ctrl+h/j/k/l`, `Ctrl+u/d`)
  and `Ctrl+Tab` / `Ctrl+Shift+Tab` stay literal Ctrl on every platform,
  along with focus shortcuts (`Ctrl+Shift+1..4`) that would clash with
  macOS screenshot bindings and `Ctrl+M` which would clash with
  window-minimize on macOS. Inline data-table commands (Copy, Save row,
  Select all, Undo/Redo) use GPUI's `secondary-` modifier so they pick
  the right key per platform. Command-palette shortcut labels and the
  SQL editor / save-row hints now reflect the platform modifier. Closes
  #63.

## [0.6.0-dev.0] - 2026-05-12

### Features

* **Workspace-level inspector rail** — row inspector promoted to a
  workspace-wide rail and migrated off the per-document overlay (#52).
* **Nix prebuilt-binary package** — `pkgs.dbflux` is now a prebuilt
  binary fetched from the matching GitHub Release (pinned by
  `nix/release-info.nix` and built via `nix/binary.nix`), with a
  fallback `pkgs.dbflux-source` for compiling locally. The flake also
  exposes `overlays.default` so downstream flakes can consume the
  package directly.

### Chores

* Adopt trunk + short-lived release-branch model: add `CONTRIBUTING.md`,
  label-aware PR/issue templates, and `docs/RELEASE.md` documenting the
  cut and tag procedures.
* Release workflow publishes stable tags (`vX.Y.Z`) directly and marks
  `-dev.N` / `-rc.N` tags as prereleases.
* Cherry-pick discipline now requires removing the corresponding entry
  from main's `[Unreleased]` block after the picked commit lands on the
  release branch, and the cut procedure verifies the release workflow
  has the `Classify release` step before tagging.

## [0.5.6] - 2026-05-13

### Fixes

* Toast bubble no longer overflows the screen when the subtitle is long.
  The title and subtitle now stack vertically inside a `flex_1 min_w_0`
  column so the subtitle wraps within the card's `max_w` (raised from
  26rem to 28rem) instead of pushing the whole toast past the workspace
  edge. The card also calls `.occlude()` so clicks on its empty area no
  longer fall through to the sidebar or document underneath.

## [0.5.5] - 2026-05-13

### Fixes

* Schema-drift preflight no longer reports phantom "all columns removed"
  for queries whose table lives outside `public`. The fresh fetch is now
  steered to the right schema via a layered precedence (query qualifier
  → cached `TableInfo.schema` → editor toolbar's schema → `public`
  fallback), and the checker defensively skips any entry whose driver
  lookup returns zero columns — preventing the empty `TableInfo` from
  poisoning the autocomplete and table-detail caches via the
  "Refresh & re-run" path.

### Chores

* Pin EOL to LF via `.gitattributes` (`* text=auto eol=lf`) so
  `cargo fmt` no longer desyncs Windows working trees that default to
  `core.autocrlf=true`.

## [0.5.4] - 2026-05-13

### Fixes

* Results table horizontal trackpad / wheel scroll now respects the
  platform sign convention (macOS "natural scrolling" preference,
  Linux / Windows scroll direction) and the body shifts on the same
  frame as the scrollbar, removing the one-frame lag that read as
  jitter during trackpad momentum. Follow-up to #60.

## [0.5.3] - 2026-05-13

### Features

* Ctrl+C / Cmd+C now copies the selected cell (or range) from the Results
  grid to the clipboard, matching the right-click → Copy behavior.

### Fixes

* Results table now scrolls horizontally with trackpad / Magic Mouse
  gestures and `Shift+Wheel`. The horizontal scroll handle is owned by
  a 1px phantom scroller so the scrollbar widget can drive it, which
  meant horizontal wheel deltas landing on the header or body were
  dropped; the table now forwards those deltas to the handle, and the
  vertical-only uniform list is restricted to its axis so GPUI's
  built-in delta.x → delta.y fallback no longer double-scrolls on
  shift+wheel (#58).

## [0.5.2] - 2026-05-13

### Fixes

* Results data grid shows the horizontal scrollbar immediately when
  the columns are wider than the viewport. gpui-component scrollbars
  render fully transparent at idle and only fade in after a scroll
  event; the horizontal axis is driven by a 1px phantom scroller that
  never receives the wheel, so previously the bar stayed invisible
  until the user arrowed past the right edge. The horizontal scrollbar
  is now configured with `ScrollbarShow::Always`.

## [0.5.1] - 2026-05-12

### Features

* Logger now initialises at the very start of `run_gui()` so startup
  diagnostics (IPC socket binding, auth token init) reach the log sink.
  Setting `DBFLUX_LOG_FILE` redirects all `log::*!` output to the given
  file in append mode — useful on Windows where the GUI subsystem hides
  stderr.

### Fixes

* SQL editor keeps focus after dismissing the completion popup with Esc.
  gpui-component's `CompletionMenu::hide` clears the menu but the
  follow-up re-render drops `window.focus` even though the input still
  owned it synchronously; the editor pane now re-focuses its input on
  the next tick so typing keeps working.

## [0.5.0] – 2026-05-11

### Features

* **Design system foundation** — new `dbflux_components` crate with a complete
  design-system token scale (`AppStyle` Compact / Default density tiers,
  semantic color tokens, density accessors threaded through `Button`,
  `Dropdown`, `PanelHeader`, `Surface`, `Badge`, `FocusFrame`, `Text` and the
  whole typography stack). The Style is persisted in `general_settings` and
  selectable from a new Style dropdown in General settings. Ayu Mirage joined
  Ayu Dark as a first-class theme.
* **Hi-Fi design bundle applied across the app** — workspace chrome refresh
  (Linux CSD titlebar with breadcrumb, doc-tab dirty dot, pulsing status bar),
  sidebar (compact tab strip, magnifier-prefix search, no double border,
  `StatusDot` per row, single compact footer with connected/idle count),
  data grid with column PK/FK badges and row-state colors, paginator
  `‹ N / Total ›`, schema-drift detection with modal, command palette
  redesign (grouped sections, `Chord` shortcuts, deep-Ayu-Dark background),
  settings navigation (uppercase XS group headers, `warning_bg`-tinted active
  item, keybinding rows with `Chord` + conflict banner), audit document
  6-column grid with `BannerColors` LVL chips, empty workspace state with
  shortcut chords.
* **New shared primitives** — `StatusDot`, `BannerBlock`, `TypeToConfirm`,
  `Chord`, `KbdBadge`, `SegmentedControl`, `FilePicker`, `Logs` icon,
  `RowColors`/`BannerColors`/`StatusDotPalette` token families, `Anim` and
  `Widths`/`Shadows` constants.
* **Rich Toast system** — explicit `Toast::xxx(title).subtitle(...).body(...)`
  `.details(...).code_block(...).progress(...).action(...).collapsible()`
  `.push(cx)` builder with auto-dismiss policy per variant, action buttons,
  collapsible details, and a 4 px left accent stripe. All ~100 call sites
  migrated to the explicit builder; the old `cx.toast_xxx(msg, window)`
  trait removed. SQL execution errors render rich with `FormattedError`
  (subtitle = SQLSTATE, body = message, code_block = HINT, "Copy" action).
* **Row Inspector overlay** — 320 px floating panel with PK/FK indicators,
  FK forward-resolution (issued against the per-database connection so it
  works on Postgres' connection-per-database model), inline wrapping for
  long FK headers and resolution errors, drag-mask resize (240 – 1280 px),
  scroll containment, and a working `×` close button.
* **Connection manager rebuild** — driver picker as a grouped, alphabetical
  4-col card grid with `/`-focusable filter input and 2D keyboard
  navigation; per-driver SSL modes via `SegmentedControl` declared by each
  driver's metadata; cert paths chosen via `FilePicker`; SSH passphrase
  prompt with 60 min in-memory remember; enriched test-connection
  `BannerBlock` (engine version, RTT, server time, SSL ciphersuite).
* **Driver metadata expansion** — new `DatabaseCategory::LogStream` (with
  CloudWatch reclassified to it and using the new `Logs` icon),
  `DeploymentClass` enum (Self-hosted / Embedded / Cloud-managed) surfaced
  in Settings → Drivers, per-driver `SslModeOption` lists and
  `SslCertFields` capability. MongoDB and Redis gained TLS support
  (`CombinedPemFile` helper concatenates cert+key for MongoDB).
* **Schema-aware features** — `SchemaCache::dependents` cache, per-driver
  `fetch_dependents`, `referenced_tables`, `fetch_row_by_pk`,
  `test_connection_rich` on `Connection`; `SchemaFingerprint` for drift
  detection.
* **Built-in CloudWatch Logs integration** (#43).
* **External RPC auth providers reach AWS parity** — runtime registration
  over RPC, login-capable providers with device-URL flow surfaced in the
  shared login modal, opaque `AuthSessionDto.session_data` round-trip, and
  generic `DynamicSelect` form fields whose options are fetched through the
  new `FetchFieldOptions` IPC method. Auth-provider IPC reaches v1.2 with a
  `secret_dependency_opt_in` manifest flag; `Password`-typed values are
  stripped from option requests by default. AWS SSO Account ID / Role Name
  dropdowns now travel through the generic path — no provider id is
  hard-coded in the Settings panel anymore. The Provider selector is a
  single dropdown over the full registry (built-in + RPC-discovered).
* **Sidebar batch delete** — multi-select rows and delete them in one action.
* **RPC services foundation** — formalised driver and auth-provider service
  kinds, shared bootstrap, and negotiated API-version contracts at startup.

### Fixes

* `FetchOptionsError::SessionExpired` and `NeedsLogin` now surface a visible
  per-field re-login hint and provider-level banner instead of being
  silently logged.
* `RefreshTrigger::Manual` only fetches on cache miss — no more refetch on
  every render.
* MySQL connection configs are preserved across reloads.
* The data grid keeps CRUD actions available on empty tables.
* `nix develop` is back to a working state.
* Sidebar tree survives degraded storage loads and no longer overwrites a
  broken connection tree.
* PostgreSQL `GRANT` statements no longer surface false-positive
  diagnostics in the editor.
* Editor focus is preserved after running a query.

### Chores

* CI now runs DynamoDB live integration tests.
* Workspace-wide rustc/clippy lints (warn level) opted into by all driver
  crates; `rustfmt.toml` baseline added.
* Repo-specific workflow skills added for contributor automation.

---

## [0.4.6] – 2026-04-18

### Features

* Add sidebar refresh and drop actions for schema nodes (#29)
* Add a new app icon and fix the About section display

### Fixes

* Improve small app icon rendering in packaging assets
* Persist all pending row changes on save, not just the first (#28)
* Keep column resize drag active until mouse release

### Improvements

* Restore plural-aware delete confirmation copy for multi-row deletes after the main/dev merge

---

## [0.4.5] – 2026-04-15

### Features

* Register value providers for AWS static credentials auth (#22)
* Sign .deb/.rpm packages natively and make GPG signing always-on (#6, #23)

### Fixes

* Use UUID for temp SQLite path to avoid parallel test lock contention
* Align audit filter controls and multi-select behavior (#21)

### Improvements

* Unify MCP audit with app-wide audit system (#20)

---

## [0.4.4] – 2026-04-09

### Features

* Add MCP `create_type` support (#15)

### Fixes

* Add Linux client-side window decorations in the UI (#14)
* Expand command palette global search behavior (#17)
* Preserve MongoDB SRV URIs in URI mode (#19)

### Improvements

* Add a pull request template to standardize change summaries and validation details

---

## [0.4.3] – 2026-04-08

### Features

* Implement cooperative query cancellation for MongoDB driver (#11)
* Wire proxy tunnels into the connect pipeline (#12)

### Improvements

* Update README with screenshot and installation options

---

## [0.4.2] – 2026-04-06

### Features

* Add deb and rpm package generation to Linux release workflow

---

## [0.4.1] – 2026-04-05

### Fixed

* PKGBUILD now downloads pre-built Linux binaries from GitHub Releases instead of compiling from source
* Release artifacts (tar.gz, AppImage) now include LICENSE files

---

## [0.4.0] – 2026-04-05

### Architecture

* Codebase split into `dbflux_app` (pure domain, no GPUI) and `dbflux_ui` (all GPUI/UI code); `dbflux` binary is now a thin shell
* `AppState` extracted as a plain struct in `dbflux_app`; `AppStateEntity` wrapper with GPUI event emission lives in `dbflux_ui`
* `dbflux_core` reorganized from 50 flat files into 10 thematic subdirectories (`core/`, `driver/`, `schema/`, `sql/`, `query/`, `connection/`, `storage/`, `data/`, `config/`, `facade/`)

### Drivers

* **DynamoDB**: built-in driver with full CRUD, SSM tunnel integration, and AWS SSO auth
* **PostgreSQL, MySQL, SQLite, MongoDB, Redis**: driver stability fixes, schema introspection, filter translation, pagination, and aggregate handling
* Driver crates now include README files documenting features and limitations

### MCP Governance

* Policy engine with roles, trusted clients, and tool policies
* Approval service for deferred destructive/write operations
* SQLite-backed audit logging with CloudWatch-like viewer
* Standalone MCP server (`dbflux mcp`) integrated as optional CLI subcommand
* Granular MCP tools for query, schema, DDL preview, and more

### Connection Infrastructure

* Proxy tunnel support: SOCKS5 and HTTP CONNECT with per-connection selection
* SSH tunnel with adaptive sleep and host key verification
* Connection hooks: reusable Bash/Python/Lua scripts bound to PreConnect, PostConnect, PreDisconnect, PostDisconnect phases
* Unified SQLite storage in `~/.local/share/dbflux/dbflux.db`

### UI/UX

* Tab context menu (Close, Close Others, Close All, Duplicate)
* Settings sidebar with collapsible categories (TreeNav component)
* Audit viewer with full keyboard navigation (`j/k`, `g/G`, `]/[`, `m` for context menu)
* Language-specific script icons in sidebar
* X11 window rendering fixes and platform-aware floating windows
* Live output streaming for script execution

### Security

* `SecretString` end-to-end across core, drivers, and IPC handoff
* Per-process authentication tokens for local IPC and driver RPC
* URI passwords sanitized before persistence
* Lua VM memory capped at 16 MiB

### AWS

* In-app AWS SSO login flow with account/role discovery wizard
* Provider-agnostic auth with runtime-registered `AuthProviderRegistry` (AWS SSO, Static, Shared credentials)
* Managed access via AWS SSM port-forward tunnels (no SSH key needed for RDS/EC2)
* Value sources for managed access fields: SSM Parameter Store, Secrets Manager, environment variables
* SSO auth profiles write back to `~/.aws/config` for compatibility with other AWS tools
* DynamoDB driver uses same managed access pipeline for seamless AWS integration

---

## [0.3.7] – 2026-03-06

### Added

* Dedicated style CI workflow that runs `cargo fmt --check` and `cargo clippy --workspace -- -D warnings`

### Changed

* New connections and SSH tunnels now save credentials to the system keyring by default unless the checkbox is explicitly disabled
* Release workflow now blocks artifact builds until both tests and style checks pass

### Fixed

* SQL query context selectors now refresh when connections and databases change, so tabs opened before connecting can pick their execution target correctly
* Per-database query task cancellation now cleans up the exact connection target, allowing the sidebar to reopen those databases after cancellation
* PostgreSQL connection retry setup and live integration tests now compile cleanly under current type inference requirements
* Restored the full `LICENSE-MIT` text in release artifacts

---

## [0.3.6] – 2026-02-28

### Added

* Comprehensive live integration tests for all five database drivers (43 tests covering schema introspection, CRUD, browse/count, explain, describe, cancellation, code generators, document CRUD, and KeyValueApi)
* Docker-based test infrastructure for PostgreSQL, MySQL, MongoDB, and Redis with automatic container lifecycle management
* Driver contract validation tests for metadata, form definitions, and capability declarations

### Changed

* AppState now accepts an external driver registry, making driver wiring controllable across different runtime contexts
* Document open and query connection selection extracted into explicit decision paths for consistent handling of missing connections and per-database routing
* MySQL `information_schema` queries migrated from `format!()` string interpolation to parameterized queries (`conn.exec` with `?` placeholders)
* MySQL nullable column reads (`Option<String>`) now use `row.get_opt()` to correctly distinguish SQL NULL from missing columns

### Fixed

* MySQL schema introspection panic on MySQL 8.4 where `column_key` in `information_schema.columns` can be NULL
* MySQL constraint introspection panic where `GROUP_CONCAT` over a `LEFT JOIN` returns NULL for CHECK constraints without key columns
* Windows portable builds no longer open a CMD console window when launched outside a terminal
* CI integration test job now installs required system dependencies (`libdbus-1-dev`, `libxkbcommon-dev`)

## [0.3.5] – 2026-02-26

### Added

* Explicit unsupported-value representation in query results (`UNSUPPORTED<type>`) to distinguish decode gaps from real `NULL` values

### Changed

* Unsupported values are now treated as read-only in the data grid and are excluded from save/copy mutation flows

### Fixed

* Added complete PostgreSQL `tsvector`/`tsquery` handling across table browse, query results, and grid filtering
* PostgreSQL fallback decode paths no longer misrepresent unknown types as `NULL`, reducing confusion and avoiding incorrect edits

---

## [0.3.4] – 2026-02-26

### Added

* Inline enum/set dropdown editing in the data grid with keyboard navigation (`j/k`, arrows, `Enter`, `Esc`)
* Nullable enum editing support with explicit `NULL` option in dropdowns
* Driver-level enum value metadata (`enum_values`) in `ColumnInfo` for PostgreSQL and MySQL
* Info-level logging for unsupported value decoding paths in PostgreSQL, MySQL, and SQLite drivers

### Changed

* PostgreSQL column introspection now uses `pg_catalog` + `format_type(...)` to preserve real type names (including user-defined types)
* PostgreSQL generated SQL literals now use escaped single-quoted string literals for readability
* MySQL `ENUM(...)` and `SET(...)` column definitions are parsed and exposed as selectable values in the UI

### Fixed

* PostgreSQL custom types (enum/domain/composite/range) no longer appear as `NULL` due to restrictive string decoding
* Table mode command routing now handles `Execute`/`Cancel` correctly, restoring keyboard-driven inline editing flow
* `LIKE` filter generation now only adds `ESCAPE '\\'` when required by the search value
* PostgreSQL `uuid` columns now cast to `::text` for `LIKE` filters

---

## [0.3.3] – 2026-02-26

### Added

* File-backed "New Tab" flow and keyboard navigation in the context bar
* Settings toggle to mask and reveal SSH password fields
* MongoDB sidebar metadata with collection-level indexes and a database-level indexes folder
* MongoDB field schema sampling in the sidebar (field type, optionality, nested fields)

### Changed

* Sidebar schema folders now stay visible with zero counts while lazy details load
* SQL and MongoDB schema folders are collapsed by default to avoid layout jumps during refresh

### Fixed

* Sidebar expansion no longer gets stuck in a loading state when opening schema nodes
* Closing a database connection no longer blocks the UI thread and freezes the app

---

## [0.3.2] – 2026-02-24

### Added

* Filter submenu in data grid context menu for SQL databases (=, <>, >, <, IS NULL, IS NOT NULL, Remove filter)
* Order submenu in data grid context menu for SQL databases (ASC, DESC, Remove order)
* MongoDB filter submenu in document tree context menu with Extended JSON values, `$and` composition, and NULL semantics (`$exists` guard)
* ListFilter and ArrowUpDown icons
* Empty state for the sidebar connections tab ("No connections yet" hint)

### Changed

* CI release workflow extracts changelog section from CHANGELOG.md instead of using hardcoded text

### Fixed

* GPUI newline panic: escape control characters in `Value::Json` preview in document tree
* GPUI newline panic: escape control characters in `Value::Text` and catch-all rendering in document card view
* GPUI newline panic: use compact JSON (no newlines) when composing MongoDB filters for the single-line filter input
* Toolbar clear-filter button now re-runs the query after clearing (was only calling `cx.notify()` without `refresh()`)
* Refactored icon asset loading to use `ALL_ICONS` lookup table instead of match arms

---

## [0.3.1] – 2026-02-24

### Fixed

* Table expansion in sidebar now loads and displays columns, indexes, and foreign keys instead of showing a stuck "Loading..." placeholder
* Concurrent table expansions no longer overwrite each other (replaced single pending action slot with per-item map)
* Failed schema fetches now collapse the table node instead of leaving it stuck in loading state
* Cache key mismatch between tree builder and fetch path that prevented details from ever appearing for per-database connections

### Added

* Collapsed sidebar now shows separate buttons for Connections and Scripts tabs
* FileCode icon registered in asset source

---

## [0.3.0] – 2026-02-23

### Added

#### MongoDB Support

* MongoDB driver with collection browsing, CRUD operations, and schema introspection
* Document tree view with keyboard navigation, search, and value expansion
* MongoDB query parsing and validation with positional diagnostics
* MongoDB shell query generator for "Copy as Query" support
* Document view context menu with language-aware editor

#### Redis Support

* Redis driver with key-value API integration
* Key-value document browser with keyboard-navigable new-key modal
* Support for all Redis data types: String, Hash, Set, Sorted Set, List, Stream
* Context menu and real pagination for the key browser
* Live TTL countdown display
* Add Member modal for collection types
* Redis key completions and command arity validation in the editor

#### Script Documents

* File-backed query documents with Open (`Ctrl+O`), Save (`Ctrl+S`), and Save As (`Ctrl+Shift+S`)
* Execution context bar with connection, database, and schema dropdowns per tab
* Scripts folder in the sidebar with file and folder management

#### Session Persistence

* Auto-save on a 2-second debounce after each keystroke
* Scratch files for untitled tabs, shadow files for file-backed tabs (explicit `Ctrl+S` still writes the original)
* Full session restore on startup from `~/.local/share/dbflux/sessions/`
* Conflict detection: warns when original file was modified externally while a shadow existed
* Tabs close without unsaved-changes warnings

#### Per-Database Connections

* PostgreSQL supports multiple databases open simultaneously in the sidebar
* Query tabs target a specific database connection instead of sharing a single switchable one

#### Document System

* Tab-based document architecture with `DocumentHandle` and `TabManager`
* SQL query documents with multiple result tabs (MRU ordering)
* Collapsible, resizable sidebar dock and bottom dock panels
* History modal integrated with document-based focus system

#### Editor Enhancements

* Language-aware autocompletion (SQL tables/columns, MongoDB collections, Redis keys)
* Live query diagnostics with positional error markers
* Redis command arity validation in the editor

#### Data Grid

* Inline cell editing with focus handling
* Modal editor for JSON and long text values (`CellEditorModal`)
* Context menu with CRUD operations and SQL generation
* Keyboard navigation in context menus
* Column resizing via drag
* Support for empty tables in the data grid
* Row insert and duplicate without requiring a primary key

#### Query Generation

* Unified query generation with "Copy as Query" and preview modal
* `QueryGenerator` trait implemented by PostgreSQL, MySQL, SQLite, MongoDB, and Redis drivers
* `SqlDialect` trait for SQL flavor differences across drivers

#### Export

* Multi-format export: CSV, JSON, Text, and Binary
* Export generalized by result shape instead of hardcoded CSV

#### Auto-Refresh

* Interval-based auto-refresh with unified refresh split button
* `DocumentTaskRunner` for unified async task tracking

#### Connection Manager

* URI connection mode for PostgreSQL and MySQL
* Bidirectional sync between connection URI and individual form fields

#### Query Safety

* Dangerous query detection for SQL, MongoDB, and Redis commands
* Confirmation dialog with query preview before destructive operations

#### Sidebar

* Schema-level indexes, foreign keys, and data types in the tree
* Schema-level metadata support for MySQL and SQLite
* Context menus for indexes, foreign keys, and custom types
* `q`/`e` keys to switch between Connections and Scripts tabs
* Inline rename in the tree (both tabs)
* Default focus to sidebar on startup when no tabs are open

#### Packaging & CI

* macOS release builds with `.app` bundle (`Info.plist`)
* Windows release builds with Inno Setup installer
* MongoDB and Redis feature flags enabled in default builds

### Changed

* `CellValue` pre-computes display text at construction time (avoids allocation during render)
* Lazy loading for PostgreSQL and SQLite drivers (shallow metadata first, details on demand)
* Sidebar uses `SchemaNodeId` parsing instead of stale underscore prefixes
* Custom toast implementation replaces `gpui-component` toast
* AppState decomposed into focused sub-managers in `dbflux_core`
* Architecture decoupled: core traits, driver capabilities, and error formatting extracted
* Oversized UI modules split into focused submodules (sidebar, SQL query, modals, SSH form)
* Active context detection improved in data grids
* Document focus restored correctly across menus and modals
* Scripts tab styling matches connections tab (icon and label colors)
* Removed force-close flow (double `Ctrl+W` warning, pending force close state)

### Performance

* Fixed catastrophic 1 FPS rendering issue in the data table
* Row-level event handlers replace per-cell closures in tables
* Background executor used consistently for all database operations

### Fixed

* Document focus restored across menus and modals
* Redis database state handling and UI interaction bugs
* SSH tunnel form mouse focus syncs with keyboard state
* Settings sync between SSH form fields
* Panics and unwraps eliminated across UI and driver code
* Empty query results now return column metadata correctly
* DDL queries show preview modal and editor height is correct
* Sidebar "New File"/"New Folder" creates inside the selected folder instead of at root
* Reveal in File Manager works on macOS and Windows (not just Linux)
* Opening an already-open script activates its tab instead of closing it

## [0.2.0] – 2026-01-30

### Added

#### MySQL Support

* MySQL/MariaDB driver with full query execution and schema introspection
* Dual connection architecture (sync for schema, async for queries)
* Dynamic connection forms that adapt to driver-specific requirements

#### Sidebar Enhancements

* Folder-based organization for connection profiles
* Drag and drop support for connections and folders
* Multi-selection (Shift+click, Ctrl+click)
* Keyboard shortcuts for rename, delete, and new folder actions

#### Query Safety

* Confirmation dialogs for dangerous SQL queries (DELETE, DROP, TRUNCATE without WHERE)
* Driver-delegated SQL generation from context menu (SELECT, INSERT, UPDATE, DELETE)

#### Results Table

* Column sorting via header clicks (ASC/DESC)
* Custom DataTable component with virtualized rendering

#### Icons

* Centralized SVG icon system with `AppIcon` enum and compile-time embedding
* Icons across the editor toolbar (History, Save), Run/Cancel buttons, and tabs
* Sidebar tree icons (database brands, folders, tables, views, columns, indexes)
* Icons in context menus, results footer, pagination, and export actions
* Icons in connection manager (tabs, form headers, buttons)
* Icons in settings sidebar and About section
* Icons in toast notifications (success, info, warning, error)
* Icons in confirmation dialogs (delete, dangerous query)
* Database brand icons for PostgreSQL, MySQL, MariaDB, and SQLite
* Third-party licenses listed in About (Lucide ISC, Simple Icons CC0)

#### Packaging & Distribution

* Nix flake with development shell
* Arch Linux PKGBUILD
* Linux installer script (`curl | bash`)
* GPG-signed release artifacts
* GitHub Actions–based release workflow

### Changed

* Lazy loading of table details in the sidebar (improves performance on large schemas)
* Schema loading deferred until node expansion
* Active databases are now visually highlighted in the sidebar

### Performance

* Eliminated hover-induced re-renders in the data table
* Fixed subscription leaks in the table component

### Fixed

* Horizontal auto-scroll when navigating the data table with the keyboard

## [0.1.2] - 2025-01-25

### Fixed

- Connection Manager: SQLite form navigation now works correctly (`j/k` navigates between Name, File Path, and action buttons instead of jumping to non-existent PostgreSQL fields)
- Connection Manager: Pressing Enter while editing an input now exits edit mode and moves to the next field
- Connection Manager: Input blur events now properly restore keyboard navigation focus

## [0.1.1] - 2025-01-25

### Added

- About section in Settings with version info, GitHub links, and license (Apache 2.0 / MIT)
- SSH tunnel form keyboard navigation (row-based: `j/k` between rows, `h/l` within fields, `Tab` sequential, `g/G` first/last)
- Database switch now appears as cancellable background task

### Fixed

- Settings window now opens as singleton (reuses existing window instead of opening duplicates)
- Stale settings window handle is now cleared when the window is closed
- SSH form field selection resets to valid field when switching auth method (PrivateKey ↔ Password)
- SSH selected index adjusts correctly when tunnels are deleted
- `z` keybinding for panel collapse now works in Editor and Background Tasks (previously only Results)

## [0.1.0] - 2025-01-25

Initial release of DBFlux.

### Added

#### Database Support
- PostgreSQL driver with full query execution and schema introspection
- SQLite driver for local database files
- SSL/TLS support for PostgreSQL (Disable, Prefer, Require modes)
- SSH tunnel support with multiple authentication methods (key, password, agent)
- Reusable SSH tunnel profiles

#### User Interface
- Three-panel workspace layout (Sidebar, Editor, Results)
- Resizable and collapsible panels
- Schema tree browser with hierarchical navigation (databases, schemas, tables, views, columns, indexes)
- Visual indicators for column properties (primary key, nullable, type)
- Multi-tab SQL editor with syntax highlighting
- Virtualized results table with column resizing
- Table browser mode with WHERE filters, custom LIMIT, and pagination
- Command palette with fuzzy search and scroll support
- Toast notifications for user feedback
- Background tasks panel with progress and cancellation
- Status bar showing connection and task status
- Keyboard-navigable context menus with nested submenu support

#### SQL Execution
- Query execution with result display
- Query cancellation support (PostgreSQL uses `pg_cancel_backend`, SQLite uses `sqlite3_interrupt`)
- Execution time and row count display
- Multiple result tabs

#### Query Management
- Query history with timestamps and execution metadata
- Saved queries with favorites support
- Search and filter across history and saved queries
- Unified history/saved queries modal with keyboard navigation
- Persistent storage in `~/.config/dbflux/`

#### Connection Management
- Connection profiles with secure password storage (system keyring)
- Connection manager with full form validation
- Test connection before saving
- Quick connect/disconnect from sidebar

#### Keyboard Navigation
- Vim-style navigation (j/k/h/l) throughout the application
- Context-aware keybindings (Sidebar, Editor, Results, History, Settings)
- Global shortcuts for common actions
- Tab cycling between panels
- Full keyboard support in connection manager form
- Results toolbar navigation: `f` to focus toolbar, `h/l` to navigate elements, `Enter` to edit/execute, `Esc` to exit
- Panel collapse toggle with `z` key
- Context menu navigation: `j/k` to move, `Enter` to select, `l` to open submenu, `h/Esc` to close

#### Export
- CSV export for query results

#### Settings
- SSH tunnel profile management
- Keybindings reference section with collapsible context groups and search filter

### Known Limitations

- No dark/light theme toggle (uses system default)
