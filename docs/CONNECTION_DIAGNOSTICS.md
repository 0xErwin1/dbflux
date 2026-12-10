# Connection Diagnostics

**Diagnose** explains why a connection fails or is degraded. It runs ten checks
one after another, stops at the first one that fails, and tells you which step
broke, what it saw and what to try. Every check is read-only.

## Quick path

1. Open the connection in the [Connection Manager](CONNECTIONS.md#opening-the-connection-manager).
2. Press **Diagnose** in the footer, next to **Test connection**. The
   **Diagnostics** tab opens and the steps run in order.
3. Read the banner at the top. It names the failing step, says **Connected, with
   N things to look at** when the run is degraded, says **All supported checks
   passed**, or says **Diagnostics stopped** when you pressed **Stop**.
4. Press **Copy as Markdown** to paste the report into a ticket or a chat.

## Diagnose or Test connection

| | **Test connection** | **Diagnose** |
|---|---|---|
| Question it answers | Does the connection open? | Where does it stop working, and why? |
| Result | Success or an error message | A report with ten steps, each with an outcome, details and a suggested fix |
| Also checks | | Permissions, metadata access, a safe query and latency |

**Test connection** is unchanged. Diagnose is a separate action, and you can use
either one.

## Where to open it

- **Diagnose** in the Connection Manager footer.
- The **Diagnostics** tab of the Connection Manager.
- **Diagnose…** in the sidebar menu of a connection that failed to connect.
- **Diagnose** on the toast that reports a connection failure.

The last two open the Connection Manager on the Diagnostics tab.

## The ten steps

| # | Step | What it checks |
|---|---|---|
| 1 | Configuration | The profile settings are valid. |
| 2 | DNS | The host name resolves to an address. |
| 3 | Tunnel and proxy | The SSH tunnel or proxy, if you configured one, is ready. |
| 4 | Network reachability | DBFlux can open a connection to the address and port. |
| 5 | TLS | The connection negotiates TLS, and which version and cipher it uses. |
| 6 | Authentication | The server accepts the user and credentials. |
| 7 | Database selection | The chosen database exists and can be used. |
| 8 | Basic permissions | Whether the user can write or is read-only. |
| 9 | Metadata access | DBFlux can list the objects of the database. |
| 10 | Safe query | A trivial query is answered, and how long it takes. |

The steps are grouped as **Reach the server** and **Use the database** in the
panel.

## What each outcome means

| Outcome | Meaning | Fails the report? |
|---|---|---|
| **Passed** | The check succeeded. | No |
| **Warning** | The check worked but something deserves attention, such as a slow response or a connection that is not encrypted. | No |
| **Limited** | The check worked with fewer privileges than a full access. It is shown apart from hard failures. | No |
| **Failed** | The check did not succeed. The panel shows the details and a suggested fix. | Yes |
| **Not supported** | The driver does not offer this check. | No |
| **Skipped** | The check did not run. | No |

**Limited**, **Not supported** and **Skipped** never fail the report.

The banner summarises the run as **Passed** (**All supported checks passed**),
**Degraded** (**Connected, with N things to look at**) or **Failed** (**<step>
failed at step N of 10**). A run that you end with **Stop** shows **Diagnostics
stopped**: the finished steps keep their outcome and the steps it did not reach
read **Stopped before this step**. Counts under the banner show how many steps
ended in each outcome.

## What Diagnose does to your database

- Checks are read-only and low impact. Diagnose does not change data and does
  not run expensive queries.
- [Connection hooks](SETTINGS.md#connection-hooks) are not run. The
  Configuration step only notes how many hooks the profile has.
- **Stop** ends a run early and keeps the steps that already finished.

## Copy as Markdown

**Copy as Markdown** puts the report on the clipboard as Markdown. Redaction is
best-effort. DBFlux replaces with `[REDACTED]`:

- the password in a URI (`scheme://user:password@host`);
- the value of a `key=value` or `key: value` pair whose key contains
  `password`, `passwd`, `pwd`, `secret`, `token`, `api_key`, `access_key`,
  `private_key` or `credential`, with or without spaces around the separator
  and with or without quotes, including pairs nested in a quoted value that is
  kept. A pair joined to the previous one by a comma is part of that pair's
  value and is not examined: in `dsn='host=db,password=x'` the `password=x`
  stays. The key may itself be quoted, as in `{"authToken":"x"}` or
  `'token'='x'`. A key is recognized only when it is made of letters, digits,
  `_`, `-` and `.`: in `"password (primary)"=hunter2` the key contains a space
  and parentheses, so the value stays;
- the value of an `Authorization` or `Proxy-Authorization` header that starts
  with `Bearer`, `Basic`, `Digest`, `Negotiate` or `NTLM`, up to the end of the
  line;
- the token after a bare `Bearer`, when it contains a digit or one of
  `- . _ ~ + / =`, or is at least 20 characters long. The test applies only to
  the first run of letters, digits and `- . _ ~ + / =`: in `bearer ab!cd1234`
  only `ab` is tested, so the value stays. Only that first run is replaced,
  so the rest can stay visible: `bearer abc123!secret` becomes
  `bearer [REDACTED]!secret`. Short purely alphabetic words such as
  "bearer of bad news" are kept.

An unquoted value ends at whitespace, at `;`, or at a `&` that is followed by a
new `key=` pair. DBFlux cannot know where an unquoted value with spaces ends, so
in `password=correct horse` only `correct` is replaced and `horse` stays. A `&`
inside a value, as in `password=alpha&omega`, is part of it.

Anything else is copied as it is, for example a secret that appears without one
of those key names or inside a sentence. Read the report and remove what you do
not want to share before you paste it.

## Driver support

| Driver | TLS and privilege details |
|---|---|
| PostgreSQL | Yes |
| MySQL and MariaDB | Yes. Privileges are never reported as **Limited**, because grants are not parsed. |
| Every other driver | **Not supported** for the TLS and privilege details. The other steps still run. |

## Known limits

- **DNS** and **Network reachability** are **Skipped** for profiles configured
  only by URL, such as ClickHouse, InfluxDB and URI mode. DBFlux has no host and
  port to test there.
- On a sign-in failure, **TLS** is **Skipped**, not **Passed**. Sign-in and TLS
  happen in the same driver call, so DBFlux cannot tell whether TLS worked.
- A failed step **Skips** every later step.
- DBFlux only observes what it can reach. It does not troubleshoot your network
  beyond these checks, and it does not repair credentials.

## Related

- [Connecting to a Database](CONNECTIONS.md) — the Connection Manager, SSH tunnels, proxies and auth profiles.
- [Settings & Hooks](SETTINGS.md) — connection hooks, which Diagnose does not run.
