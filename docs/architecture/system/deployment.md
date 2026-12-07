---
title: Deployment
owner: TBD
sources:
  - .github/workflows/**
  - crates/dbflux_core/src/release_channel.rs
  - crates/dbflux_app/src/updates/**
  - packaging/**
  - scripts/install.sh
verified: 74c1b6547
status: current
---

# Deployment

DBFlux is a desktop application. There is no server runtime in this repository ([Build & Deploy](../../../ARCHITECTURE.md#build--deploy)). "Deploying" means building signed installable artifacts, publishing a GitHub release and syncing package-channel metadata. The authoritative release procedure is [docs/RELEASE.md](../../RELEASE.md); this page maps it onto the workflow files and does not restate it.

## Where it runs

Build matrix in `.github/workflows/build.yml`:

| OS | Targets | Artifacts named in the workflow |
|---|---|---|
| Linux (`ubuntu-24.04`, `ubuntu-24.04-arm`) | `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | tar.gz, AppImage, `.deb`, `.rpm` (nfpm configs in `packaging/`) |
| macOS (`macos-15`) | `x86_64-apple-darwin`, `aarch64-apple-darwin` | `.dmg` via `create-dmg` |
| Windows (`windows-latest`) | amd64 | `.zip` and an Inno Setup installer (`resources/windows/installer.iss`); SignPath signing step |

Release features are set in the `FEATURES` env of `build.yml` (SQLite, PostgreSQL, MySQL, SQL Server, MongoDB, Redis, DynamoDB, CloudWatch, InfluxDB, ClickHouse, Turso, DuckDB, AWS).

## Release channels

`ReleaseChannel::from_version` (`crates/dbflux_core/src/release_channel.rs`) derives the channel from the compiled version: `-nightly` is Nightly, `-rc` is Rc, anything else is Stable. CI stamps the version before building.

| Channel | `app_id` | Display name | Database file | Release tag (per [RELEASE.md](../../RELEASE.md#channels)) |
|---|---|---|---|---|
| Stable | `dbflux` | DBFlux | `dbflux.db` | `vX.Y.Z` |
| Rc | `dbflux` | DBFlux | `dbflux.db` | `vX.Y.Z-rc.N` |
| Nightly | `dbflux-nightly` | DBFlux Nightly | `dbflux-nightly.db` | `nightly` (rolling) |

Nightly coexists with stable because both identity and database differ; the code comment gives the reason as protection from a failed pre-release migration. The running app can check GitHub for a newer release at startup (`crates/dbflux_app/src/updates/check.rs`, preference in `updates/settings.rs`).

## Pipeline

```mermaid
flowchart TB
    dev["Developer pull request"] --> checks["tests.yml, style.yml,<br/>installer.yml, web.yml"]
    checks --> main["main"]
    main -->|"cron + guard"| nightly["nightly.yml"]
    tag["Tag v*.*.*"] --> release["release.yml"]
    nightly --> build["build.yml<br/>(reusable)"]
    release --> build
    build --> publish["GitHub release<br/>+ provenance attestation"]
    publish --> sync["sync-release-channels.yml"]
    sync --> meta["sync-release-metadata.yml<br/>(PRs)"]
    sync --> aur["sync-release-aur.yml"]
    release --> brew["Homebrew tap job"]
    release --> telem["Telemetry build admission"]
```

| Workflow | Trigger | Does |
|---|---|---|
| `tests.yml` | PR to main/dev; weekly cron; push touching manifests, lockfile, toolchain, cargo config or the file itself; dispatch | Change-scope detection, sharded deterministic tests, Docker-backed live integration matrix, cross-platform check |
| `style.yml` | push and PR to main/dev, weekly cron, dispatch | fmt, clippy (matrix), cargo-machete, cargo-deny advisories |
| `installer.yml` | PR to main/dev, dispatch | ShellCheck and remote install/uninstall test of `scripts/install.sh` |
| `web.yml` | PR to main/dev (markdown and `web/**`), dispatch | Builds and type-checks the site per `DOCS_MODE`, link check; the file states nothing deploys from it |
| `build.yml` | `workflow_call` | Reusable build: Linux, macOS, Windows packages, GPG signing |
| `nightly.yml` | daily cron `17 3 * * *`, dispatch | Guard (canonical repo, new commits, Tests and Style green on the commit), compute version, build, publish rolling `nightly` release, register build with telemetry collector |
| `release.yml` | push of tag `v*.*.*`, dispatch | Classify channel, build, create release (git-cliff notes), Homebrew tap update, telemetry admission, then sync channels (skipped for `-dev.`) |
| `sync-release-channels.yml` | called by release, or dispatch | Validates the tag is on a branch, then runs metadata and AUR syncs |
| `sync-release-metadata.yml` | called | Opens deterministic-branch PRs for Nix and website metadata |
| `sync-release-aur.yml` | called | Publishes the stable release to the AUR |

Other install paths named in the repo: `scripts/install.sh` (Linux installer), Nix (`flake.nix`), AUR, Homebrew cask (`scripts/homebrew_cask.py`).

## Open questions

- Environments other than local desktops (staging, hosted services) do not appear in this repository; confirm none exist. (owner: TBD)
- Where the website is actually served from; `web.yml` builds only. (owner: TBD)
- Telemetry collector hosting and retention. (owner: TBD)
