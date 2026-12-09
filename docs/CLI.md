# Command line

The `dbflux` binary can run queries, scripts and exports against your saved
connection profiles without opening a window, so scripts, CI jobs and agents
can use the connections you already set up in the app. These commands use the
same drivers, profiles, auth profiles, policy and audit trail as the desktop
app, and they never stop to ask for anything.

## Quick path

```bash
# Print the result of one statement as CSV
dbflux query --profile "Local Postgres" --execute "SELECT id, email FROM users" --format csv

# Run a script, one statement after another
dbflux run --profile "Local Postgres" migrations/seed.sql

# Write a result to a file; the format follows the extension
dbflux export --profile "Local Postgres" --execute "SELECT * FROM orders" --output orders.csv
```

`--profile` takes the profile's name, exactly as it appears in the sidebar, or
its id. When two profiles share a name the command fails and lists their ids, so
use the id.

## Commands

| Command | What it does |
|---|---|
| `dbflux query` | Runs one statement, from `--execute <TEXT>` or `--file <PATH>`, and prints its result to standard output. |
| `dbflux run <FILE>` | Runs a script file. Statements are split the same way the editor splits them and run in order; the run stops at the first one that fails. |
| `dbflux export` | Runs one statement and writes its result to `--output <PATH>`. |

Options shared by the three commands:

| Option | Meaning |
|---|---|
| `--profile <NAME or ID>` | The saved connection profile to use. Required. |
| `--format <FORMAT>` | The output format. Without it, `query` and `run` print a table or a JSON result as `csv`, a text result as `text` and a binary result as `binary`; `export` takes the format from the output file's extension (`md`, `txt`, `bin` and `b64` are accepted too). |
| `--confirm-dangerous` | Lets a statement run that the editor would ask you to confirm, such as `DELETE` without `WHERE`. |
| `--password-env <VAR>` | Reads the connection password from the environment variable `VAR`. |

The formats are the ones the export engine offers for the result: `csv`,
`json`, `json-compact` and `markdown` for a table; `json`, `json-compact` and
`csv` for a JSON result; `text` and `json` for a text result; and `binary`,
`hex` and `base64` for a binary result. A format the result cannot be written in is
refused with the list of the ones it can.

A statement that returns no rows, such as an `UPDATE`, prints
`<n> rows affected` to standard error, so standard output carries only results.
When a statement returns several result sets, `query` and `run` print each one,
separated by a blank line, and `export` writes the first and warns about the
rest. When a script fails, the results of the statements that ran before it are
printed first, then the error.

## Authentication never prompts

A run never waits for input. Wherever the app would ask you for something, the
command stops with a configuration error instead:

- **A password the profile does not save.** Store it in the profile, use a value
  source for it, or pass it with `--password-env`. The password is never accepted
  as a command-line argument, where other users of the machine can read it.
- **An SSH key passphrase.**
- **An interactive sign-in**, such as an expired AWS SSO session. Sign in from the
  app or with your provider's own tool first; the command uses the session once
  it is valid.
- **A locked OS keyring.** A keyring that does not answer in time is reported
  instead of waiting for its unlock dialog.

## Policy and audit

The commands apply the same rules as the editor:

- A profile marked read-only refuses anything other than reads.
- The environment's safety rule applies: **Read-only** and **Block destructive
  operations** refuse what they refuse in the editor, **Warn only** runs, and
  **Require typed confirmation** and **Require approval** refuse, because there
  is nobody to type or approve during the run. See
  [Environments and safety rules](ENVIRONMENTS.md).
- A connection that requires approval for changes refuses them; there is nobody
  to approve them during the run.
- A dangerous statement that the app's settings would ask you to confirm runs
  only with `--confirm-dangerous`; when those settings do not ask, it runs as it
  would in the editor. A statement the app blocks outright, such as a flush you
  disabled, is always refused.
- In a script, every statement is checked before the first one runs, so a
  script with one refused statement changes nothing.

Connection attempts, executed statements and policy refusals are recorded in
the audit log, the same rows the app writes, including confirmed dangerous
statements. A run that stops before connecting records no connection or query
event: an unset or empty `--password-env` variable stops it before DBFlux opens
its data, so nothing is written, while a run that stops because a password is
missing has already opened it and, with auditing enabled, can record a system
event from that startup. Rows are written only while auditing is enabled
in Settings, with one exception: if the audit log opened but DBFlux cannot
read its audit settings at startup, auditing stays on and records that failure
even when the stored setting turns it off. If the audit log itself could not be
opened, nothing is recorded. A failed audit write does not stop the command. See
[Audit](AUDIT.md).

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Everything ran. |
| `1` | The connection or a statement failed in the database. |
| `2` | A configuration or usage problem: an unknown profile, a missing password, a bad option, an unreadable file, a format the result cannot use. |
| `3` | A policy refused a statement. |

## What is redacted

Error messages go to standard error as one line, `error: <message>`. Before the
prefix is added, the message is cleaned of every secret the connection used:
the password, whether it came from `--password-env`, the profile, the keyring,
a value source or a remembered prompt, the SSH and proxy secrets, and values a
value source resolved. The values are also removed when a server echoes them
JSON-escaped, and credentials embedded in connection URIs are removed too. Each
is replaced with `[redacted]`.

A password the driver generates itself, such as an RDS IAM authentication
token for PostgreSQL, never reaches the command and is not redacted.

Only error lines carry the `error:` prefix. Other lines on standard error, such
as `3 rows affected` or a warning, are written by the command itself, contain no
text from the database and are not redacted. The values in your query results
are printed as the database returned them.

When every statement succeeds and standard output is closed while the result
is written, as in `dbflux query ... | head`, the command ends quietly with exit
code `0`. A statement that fails still exits with its own code.
