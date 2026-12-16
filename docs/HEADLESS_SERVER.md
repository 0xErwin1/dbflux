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

Each one takes exactly the options its `dbflux` counterpart takes: see
[Command line](CLI.md) for `query`, `run` and `export`, and
[AI + MCP](MCP_AI_INTEGRATION.md) for `mcp`. Nothing about the desktop
application is reachable here: `--gui` and a bare script path are usage errors,
because this binary has no window to open or focus.

## Drivers

The binary ships the drivers a server reaches over the network: PostgreSQL,
MySQL/MariaDB, SQL Server, MongoDB, Redis, DynamoDB, CloudWatch, InfluxDB,
Redshift, ClickHouse, Turso, S3 and AWS Secrets Manager, plus the auth, SSH and
proxy machinery they use. The embedded engines (SQLite, DuckDB and the Parquet
and CSV file sources) are not included.

## Secret store

The daemon keeps secrets in an encrypted file with two commands that touch it
outside the daemon. Both ask for the passphrase on a terminal, never as an
argument, and `--store <PATH>` names the file.

```bash
dbflux-server store init --store /var/lib/dbflux/store.dbf
dbflux-server store set db-password --profile <PROFILE-ID> --store /var/lib/dbflux/store.dbf
```

`store init` creates an empty store and refuses to touch a path that is already
occupied. Its passphrase key is Argon2id; the cost defaults to 64 MiB, 3 passes and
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

The file is tamper-evident: a modified, spliced, reordered or truncated record
and, while the daemon runs, an older copy of the file are refused. Reading an
unreachable store reports its I/O error, not a missing entry.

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
  configuration does not declare `auto_unlock` (below). A development run removes
  the sockets it bound when it refuses here; an adopted socket stays the unit's.
  Daemon mode resolves values through the encrypted store only, so disable or
  remove an RPC provider service first; disabled services and RPC drivers do not
  stop the daemon.

### Unlocking the store

```toml
auto_unlock = "physical-tpm"
```

The unit's `dbflux-store.passphrase` credential unlocks the store at startup only
when the configuration declares `auto_unlock = "physical-tpm"`, a TPM the operator
controls physically. Seal the credential to it and load it with
`LoadCredentialEncrypted=`, never `LoadCredential=` or `SetCredential=`. A vTPM
counts as no TPM: on a VPS leave the key out, start the store locked and unlock it
over the operator channel. No other value is accepted.

**Breaking change.** A unit that ships `dbflux-store.passphrase` without
`auto_unlock` used to unlock the store; the daemon now refuses to start and names
the credential. Add the declaration (physical TPM only) or remove the credential.

Unlock attempts over the operator channel are verified even when the store is
already unlocked. A successful unlock is audited before it takes effect; the audit
row of a refused attempt (wrong passphrase or throttled) is best effort, logged
when it cannot be written. After 3 wrong passphrases in a row from
one uid, the next attempt is not checked and answers `unlock_throttled`; the wait
starts at 2 s, doubles with each further failure and is capped at 300 s.

### Strict egress

Every profile the daemon loads at startup or receives through a copy reaches its
database over verified TLS, or is not served, except a profile admitted by the
loopback exception below.

- PostgreSQL, MySQL and MariaDB profiles get `egress_tls = "true"` in their
  connection settings, whatever the profile said, so the driver refuses every mode
  that does not verify the server (`verify-full` for PostgreSQL), naming the mode.
  A profile that never set an SSL mode is refused as `prefer`. The daemon also
  removes `egress_tunnel_loopback` from these profiles: the exception below is not
  a way around verification for a driver that has the gate.
- Every other driver is unavailable: a copy is refused, and a session on a loaded
  profile is refused, with `driver_unavailable` naming the driver.
- **Loopback exception.** A profile of another driver is served only when all of
  these hold: it reaches its database through an SSH tunnel; it sets
  `egress_tunnel_loopback = "true"` in its connection settings; and the one
  `host:port` the driver dials is the bastion's own loopback (`127.0.0.1`, `::1`
  or `localhost`), with no value ref on `host` that could replace it before the
  driver dials. A URI (`use_uri`), a MongoDB host list or `mongodb+srv`, and
  every driver that does not reach a host through a tunnel are refused, because
  they can dial addresses outside the tunnel. **Redis is never eligible**: a
  tunnelled connect probes the server's topology and, on a cluster, dials the node
  addresses the server advertises, outside the tunnel, and the profile cannot prove
  what the server will advertise. The exception does not verify TLS: the SSH
  tunnel protects the hop to the bastion's loopback, but the database connection
  itself uses whatever the profile asks for. A Redshift profile with
  `ssl_mode=disable` is served and connects without TLS.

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
that does not enforce it (every driver but PostgreSQL, MySQL and MariaDB) is
refused too, because it would be reported as verified while nothing checks it.
This holds for the setting under every driver, not only the three that enforce it.
Strict egress leaves the pin as it is.

A pinned copy whose pin matches a bastion key different from the one the daemon
has recorded for that bastion replaces the recorded key. The record is shared with
the other, unpinned profiles of the same bastion, so they connect against the new
key from then on; this is the key-rotation design, not a side effect.

The daemon never trusts a host key on first use. A tunnel with a pin connects
only to a bastion presenting that key. A tunnel copied without a pin is accepted,
but its connections are refused for an unknown host, so it connects only when the
daemon's own known-hosts file already holds the bastion's key.

### Operator statements

A statement through the operator channel follows the profile's read-only flag, its
environment rule and the dangerous-query check, in the same order as the headless
commands. The channel has no field to type a confirmation, so a statement that
needs one is refused with `confirmation_required`: an environment rule of typed
confirmation or approval, or a dangerous statement such as `DELETE` without
`WHERE`. For SQL the refusal comes before any connection is made. For other
languages (MongoDB) the environment rule is checked first, but a dangerous
statement is judged by the driver's language service after the connection opens,
so the tunnel and database session are used before the refusal; nothing runs. A typed-confirmation field is future work.

A read runs where the database itself refuses writes. A driver that cannot enforce
that is refused for reads with `read_only_unenforceable`, naming the driver.

### Limits and error codes

| Code | Meaning |
|---|---|
| `confirmation_required` | The statement needs a confirmation the channel cannot carry. |
| `driver_unavailable` | The driver has no verified-TLS gate and no exception applies, or is not built in. |
| `read_only_unenforceable` | The driver cannot enforce read-only execution for a read. |
| `too_many_statements` | 32 statements already in flight on the connection. |
| `too_many_sessions` | 8 open sessions on the connection, or 16 for the uid. |
| `rate_limited` | The uid's request bucket is empty; the connection stays open. |
| `unlock_throttled` | The uid is waiting out an unlock backoff. |
| `audit_unavailable` | The action's audit row could not be written within 6 s. |

Requests are limited per uid with a token bucket of 100 requests that refills at
50 per second. Cancelling a statement draws on a bucket of its own, 10 cancels
refilling at 5 per second, so a uid that spent its request allowance can still stop
the statement it is running. The wait a `rate_limited` reply advertises is rounded
up to a whole millisecond, so a retry after it finds a token.

Copy and unlock are audited first or they do not stand, each in its own
order. An unlock verifies the passphrase, writes its audit row, and only then
installs the store's keys, so a row that cannot be written leaves the store as it
was. A copy publishes its store entries and profile row first, then writes its audit
row within the bound, and is undone (entries and row removed, nothing registered)
when the row cannot be written. A rollback that itself fails says so in the reply,
names the copied profile's id and what remained, because that copy can come back
at the next start. The same holds when the profile save itself fails and the removal of the
store entries then fails: the reply says the copy failed and that its secret entries may
remain under the profile id (remove them from the secret store; `dbflux-server store` has no remove command yet), and an error audit row
records the failed rollback. The whole copy, its audit row and its rollback run to their end
even if the connection that asked for it goes away meanwhile.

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
sends the driver's own cancel, but never drops the row. Statement audit rows are
best effort: a row that cannot be written or times out is logged and the statement's
result is still returned, so the row is not guaranteed to exist. A copy interrupted between the
store batch and the profile save removes the batch.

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

## Linking a machine from the desktop

The desktop reaches a daemon's operator socket over SSH. The `dbflux_machine_link`
crate is the core of that link: the machine records, the pinned host key, the `ssh`
bridge and one supervised connection per machine. It has no window code; the views
that show machines in the sidebar come later, from approved designs.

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
idle timeout, and drops a connection that does not answer it within 30 seconds. The
interval must stay below the daemon's `idle_timeout_seconds`; a desktop configured for
a daemon with a shorter timeout derives it from that value. A request that gets no
reply within 5 minutes fails with a timeout while the connection stays open and its
late reply is discarded.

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
