# dbflux-agent

The forced command an AI agent's SSH key runs on the DBFlux daemon's host. It
forwards the agent's stdio to the daemon's agent socket, and nothing else.

```text
# ~dbflux-agent-<name>/.ssh/authorized_keys
restrict,command="dbflux-agent" ssh-ed25519 AAAA... agent@example
```

The agent then runs `ssh vps` and speaks MCP on the resulting stdin and stdout.
The forced command passes no argument, so the socket path is compiled in and the
daemon derives the agent's identity from the kernel uid of the connection.

## Features

- Two-way byte forwarding between stdin/stdout and `/run/dbflux/agent.sock`,
  ending when either side closes. EOF on stdin shuts the socket's write half
  down, so the daemon sees the end of a request instead of waiting for more.
  Each chunk read from the socket reaches stdout and is flushed at once: a
  request/response protocol must not wait for a buffer to fill.
- Verifies the daemon before writing a byte. The socket's directory must be
  owned by root, must not be a symlink and must not be writable by its group or
  by others, because a socket file's owner is only meaningful if nobody else
  could have created it. The expected uid is then the owner of the socket file,
  read with `lstat`; a symlink or anything that is not a socket is refused. The
  connected peer's uid (from the kernel, never from the peer) must be that
  owner, and a daemon owned by uid 0 is refused unless `--dev` is given.
- No identity of its own: there is no `--client-id`, and one is a usage error.
  The daemon reads the uid the kernel attests (C2').
- Tokio is the only dependency. No `dbflux_*` crate, no storage, no driver and
  no GUI: `python3 scripts/lint.py agent-deps` fails when one appears.
- Exit codes: `0` after a clean end, `1` when the daemon is unreachable or the
  forwarder refuses it, `2` for a usage error. Diagnostics go to stderr; stdout
  carries only forwarded bytes, because it is the MCP stream.

## Limitations

- `--socket <path>` and `--dev` exist for development only. Production uses the
  compiled-in path and never a root-owned daemon.
- The forwarder does not authenticate the agent. One OS user per agent, the
  kernel uid check on the daemon side and the `restrict` SSH options are what
  separate agents from each other and from the operator (C2', C4).
- A refusal *by the daemon* is not exit 1. When the daemon refuses a peer it
  closes the socket without writing anything (C2'), and the forwarder reports
  that as a clean end: exit 0 with empty stdout. An agent therefore reads the
  refusal from the empty MCP answer, not from the exit code; exit 1 is only the
  daemon being unreachable or this process refusing to talk to it.
- It forwards one connection and exits. Reconnection is the SSH client's job.
- A daemon that is not running is reported as unreachable; the forwarder never
  starts one.
