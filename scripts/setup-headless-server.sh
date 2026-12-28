#!/bin/bash
#
# Set up the DBFlux headless daemon on a Linux server (docs/HEADLESS_SERVER.md
# § Deployment).
#
# It creates the OS users and groups, installs the two binaries behind a
# digest check (or a signature check, see below), installs the hardened systemd units, writes the daemon
# configuration, registers each agent and the operator key, initialises the
# encrypted store and enables the sockets once a store exists. It is safe to run
# again: every step checks what already exists and leaves it alone. It never
# overwrites the configuration file except to replace the uid of a recreated
# agent, a key file or a store. A run that changes the server binary, a unit or
# the agent registrations restarts a running daemon.
#
# Usage (as root), from a published release. The release signs SHA256SUMS with
# a dedicated GPG signing subkey; the script verifies that signature with gpgv
# against the public key committed in packaging/keys/, then checks the two
# binaries against the signed SHA256SUMS, and refuses on any mismatch:
#   setup-headless-server.sh \
#     --server-binary ./dbflux-server-linux-x86_64 \
#     --agent-binary ./dbflux-agent-linux-x86_64 \
#     --sha256sums ./SHA256SUMS            # SHA256SUMS.asc beside it \
#     --operator-key ./operator.pub --operator-from 203.0.113.7 \
#     --agent claude=./claude.pub --agent-from 198.51.100.0/24
#
# Usage (as root), from a binary you built from source. There is no signature
# to check: the digest is one you computed yourself with sha256sum, so it only
# detects a change after that point, and the script writes it to the root-owned
# file the unit checks at every start (C11):
#   setup-headless-server.sh \
#     --server-binary ./dbflux-server --server-sha256 <hex> \
#     --agent-binary ./dbflux-agent   --agent-sha256 <hex> \
#     ...
#
# docs/HEADLESS_SERVER.md § Deployment and docs/RELEASE.md describe what the
# signature and the digest each protect against.

set -euo pipefail

# Names the units, the daemon configuration and the tests agree on. Keep these
# in step with packaging/systemd/*; scripts/test_headless_packaging.py checks it.
readonly DAEMON_USER="dbflux"
readonly AGENTS_GROUP="dbflux-agents"
readonly OPERATOR_GROUP="dbflux-operator"
readonly OPERATOR_USER="dbflux-operator"
readonly AGENT_USER_PREFIX="dbflux-agent-"

# DBFLUX_CONFIG_DIR, DBFLUX_STATE_ROOT, DBFLUX_SSH_HOME_ROOT, DBFLUX_INSTALL_DIR
# and DBFLUX_UNIT_DIR exist so the tests can point those roots at a scratch
# directory; a real setup never sets them.
readonly INSTALL_DIR="${DBFLUX_INSTALL_DIR:-/usr/lib/dbflux}"
readonly CONFIG_DIR="${DBFLUX_CONFIG_DIR:-/etc/dbflux}"
readonly CONFIG_FILE="${CONFIG_DIR}/daemon.toml"
readonly DIGEST_FILE="${CONFIG_DIR}/dbflux.sha256"
# The unit sets XDG_DATA_HOME=/var/lib, so the daemon's database is
# /var/lib/dbflux/dbflux.db; the trust-client command must resolve the same one.
readonly STATE_ROOT="${DBFLUX_STATE_ROOT:-/var/lib}"
readonly STATE_DIR="${STATE_ROOT}/dbflux"
readonly STORE_FILE="${STATE_DIR}/store.db"
readonly SSH_HOME_ROOT="${DBFLUX_SSH_HOME_ROOT:-/var/lib/dbflux-ssh}"
readonly UNIT_DIR="${DBFLUX_UNIT_DIR:-/etc/systemd/system}"
readonly TMPFILES_DIR="/etc/tmpfiles.d"
# The release signing public key, armored, committed by the maintainer. The
# script never fetches it: a key downloaded next to the artifacts would vouch
# for itself.
readonly DEFAULT_PUBLIC_KEY_RELATIVE="keys/dbflux-release-signing.asc"

# The options every authorized key carries (C2', C4, S6). Keep identical to
# packaging/headless/authorized_keys.*.example.
readonly KEY_OPTIONS="restrict,no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding,no-user-rc"
readonly AGENT_COMMAND="${INSTALL_DIR}/dbflux-agent"
readonly OPERATOR_COMMAND="${INSTALL_DIR}/dbflux-agent --socket /run/dbflux/operator.sock"

SCRIPT_DIRECTORY="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIRECTORY
PACKAGING_DIRECTORY="${DBFLUX_PACKAGING_DIR:-${SCRIPT_DIRECTORY}/../packaging}"

server_binary=""
agent_binary=""
server_sha256=""
agent_sha256=""
operator_key_file=""
operator_from=""
agent_from=""
skip_store_init=false
telemetry_level=basic
egress_mode=""
sums_file=""
sums_signature=""
public_key_file=""
signing_fingerprint=""
verify_only=false
scratch_directory=""
# What a running daemon or its sockets only take up when they are restarted:
# the daemon reads its binary, unit and agents once, at start.
binary_changed=false
service_unit_changed=false
socket_unit_changed=false
registration_changed=false
enable_sockets=true
# Set when the sockets were left disabled because no store exists yet.
sockets_deferred=false
agent_specs=()
# Public-key blob -> the account it is for, across --operator-key and --agent.
declare -A claimed_keys=()

usage() {
    cat <<'USAGE'
Usage: setup-headless-server.sh [options]    (run as root)

Required:
  --server-binary PATH     the dbflux-server binary to install
  --agent-binary PATH      the dbflux-agent forwarder to install
  and one of the two ways to vouch for them:

From a published release (signature checked with gpgv, then the digests):
  --sha256sums FILE        the release's SHA256SUMS; its signature must be
                           FILE.asc unless --sha256sums-signature says otherwise
  --sha256sums-signature FILE
                           the detached signature of SHA256SUMS
  --public-key FILE        the armored release signing public key (default:
                           packaging/keys/dbflux-release-signing.asc beside
                           this script)
  --signing-key-fingerprint HEX
                           also require the signature to come from this key
                           (the signing subkey or its primary key)
  --verify-only            verify and stop: installs nothing, needs no root

Built from source (no signature; the digest is the one you computed):
  --server-sha256 HEX      the SHA-256 of the server binary
  --agent-sha256 HEX       the SHA-256 of the agent binary

Operator and agents (each needs a source address, never "anywhere"):
  --operator-key FILE      the operator's SSH public key file
  --operator-from PATTERN  sshd from= pattern for the operator key
  --agent NAME=FILE        an agent: creates dbflux-agent-NAME and registers
                           its public key; repeatable
  --agent-from PATTERN     sshd from= pattern for every --agent key

Egress mode of a new installation (daemon.toml: egress; asked on a terminal):
  --egress MODE            strict: verified TLS only, no local port, and only
                           drivers that can enforce both. relaxed: connections
                           run as the profile names them (any TLS mode, local
                           tunnel ports, http and localhost endpoints). Required
                           without a terminal; an existing daemon.toml is kept

Telemetry (the server reports a count of itself; see PRIVACY.md):
  --telemetry LEVEL        basic (default), minimal or off, written to daemon.toml
                           as telemetry = "LEVEL". Turn it off later by setting
                           telemetry = "off" there or DBFLUX_TELEMETRY=off in the
                           daemon's environment

Other:
  --skip-store-init        do not create the encrypted store. The sockets are then
                           not enabled either, because the daemon they start has
                           no store to unlock: run the printed commands, or run
                           the script again once a store exists
  --no-enable              install everything but do not enable the sockets
  -h, --help               show this help

Without --operator-key and --agent the users are still created and the
units installed; add keys later by running the script again.
USAGE
}

die() {
    echo "setup-headless-server: $*" >&2
    exit 1
}

note() {
    echo "setup-headless-server: $*"
}

require_value() {
    [[ $# -ge 2 && -n "$2" ]] || die "$1 needs a value"
}

parse_arguments() {
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --server-binary) require_value "$@"; server_binary="$2"; shift 2 ;;
            --agent-binary) require_value "$@"; agent_binary="$2"; shift 2 ;;
            --server-sha256) require_value "$@"; server_sha256="$2"; shift 2 ;;
            --agent-sha256) require_value "$@"; agent_sha256="$2"; shift 2 ;;
            --sha256sums) require_value "$@"; sums_file="$2"; shift 2 ;;
            --sha256sums-signature) require_value "$@"; sums_signature="$2"; shift 2 ;;
            --public-key) require_value "$@"; public_key_file="$2"; shift 2 ;;
            --signing-key-fingerprint) require_value "$@"; signing_fingerprint="$2"; shift 2 ;;
            --verify-only) verify_only=true; shift ;;
            --operator-key) require_value "$@"; operator_key_file="$2"; shift 2 ;;
            --operator-from) require_value "$@"; operator_from="$2"; shift 2 ;;
            --agent) require_value "$@"; agent_specs+=("$2"); shift 2 ;;
            --agent-from) require_value "$@"; agent_from="$2"; shift 2 ;;
            --telemetry)
                require_value "$@"
                case "$2" in
                    basic | minimal | off) telemetry_level="$2" ;;
                    *) die "--telemetry takes basic, minimal or off, not \"$2\"" ;;
                esac
                shift 2 ;;
            --egress)
                require_value "$@"
                case "$2" in
                    strict | relaxed) egress_mode="$2" ;;
                    *) die "--egress takes strict or relaxed, not \"$2\"" ;;
                esac
                shift 2 ;;
            --skip-store-init) skip_store_init=true; shift ;;
            --no-enable) enable_sockets=false; shift ;;
            -h | --help) usage; exit 0 ;;
            *) usage >&2; die "unknown argument: $1" ;;
        esac
    done
}

require_root() {
    if [[ "$(id -u)" -ne 0 ]]; then
        die "must run as root: it creates users, installs root-owned files and enables systemd units"
    fi
}

is_hex_digest() {
    [[ "$1" =~ ^[0-9a-fA-F]{64}$ ]]
}

# An sshd from= value is a comma-separated list of patterns. Anything with a
# quote, a space or a control character could end the option early and add
# another, so only the characters a pattern needs are accepted.
is_from_pattern() {
    [[ "$1" =~ ^[A-Za-z0-9.:*?/!,_-]+$ ]] || return 1
    # A pattern that matches every address restricts nothing, so the key would
    # work from anywhere: a bare wildcard, a wildcard-only dotted form such as
    # "*.*", a zero-length CIDR prefix. A negated entry restricts nothing on
    # its own either, so at least one entry must be a positive, specific one.
    local entry positive=0
    local -a entries
    IFS=',' read -r -a entries <<<"$1"
    for entry in "${entries[@]}"; do
        [[ -n "$entry" ]] || return 1
        [[ "$entry" == '!'* ]] && continue
        [[ "$entry" =~ ^[*?.:]+$ ]] && return 1
        [[ "$entry" == */0 ]] && return 1
        positive=1
    done
    [[ "$positive" -eq 1 ]]
}

is_agent_name() {
    # "dbflux-agent-" is 13 bytes and useradd allows a 32-byte login, so 19 remain.
    [[ "$1" =~ ^[a-z][a-z0-9-]{0,18}$ ]]
}

# One line, one key, no options: the key file is data, never allowed to carry
# its own options (a command= or a no-restrict of its own).
is_plain_public_key() {
    local file="$1"
    [[ -f "$file" ]] || return 1
    [[ "$(grep -c . "$file")" -eq 1 ]] || return 1
    grep -Eq '^(ssh-ed25519|sk-ssh-ed25519@openssh\.com|ecdsa-sha2-nistp[0-9]+|sk-ecdsa-sha2-nistp256@openssh\.com|ssh-rsa) [A-Za-z0-9+/=]+( [^"]*)?$' "$file" || return 1
    # The pattern accepts a truncated key; OpenSSH's own parser does not.
    ssh-keygen -l -f "$file" >/dev/null 2>&1
}

# The base64 key material of a public key line, whatever options precede it and
# whatever comment follows: two lines are the same key exactly when this is the
# same, which a comparison of whole lines would miss.
public_key_blob() {
    local pattern='(^|[[:space:]])(ssh-ed25519|sk-ssh-ed25519@openssh\.com|ecdsa-sha2-nistp[0-9]+|sk-ecdsa-sha2-nistp256@openssh\.com|ssh-rsa)[[:space:]]+([A-Za-z0-9+/=]+)'
    [[ "$1" =~ $pattern ]] || return 1
    printf '%s' "${BASH_REMATCH[3]}"
}

# The account other than "$2" whose installed key file already holds the key
# "$1", if any.
installed_key_owner() {
    local blob="$1" skip="$2" file user line found
    for file in "$SSH_HOME_ROOT"/*/.ssh/authorized_keys; do
        [[ -f "$file" ]] || continue
        user="$(basename "$(dirname "$(dirname "$file")")")"
        [[ "$user" != "$skip" ]] || continue
        while IFS= read -r line; do
            found="$(public_key_blob "$line")" || continue
            if [[ "$found" == "$blob" ]]; then
                printf '%s' "$user"
                return 0
            fi
        done <"$file"
    done
    return 1
}

# One public key may belong to one account only. An agent host that holds the
# operator's key could log in as the operator and approve its own executions
# (C4), and two agents with one key would share an identity (C2'). The check
# covers the keys given in this run and the keys already installed for other
# accounts, and compares the key material, never the comment or the options.
claim_key() {
    local user="$1" file="$2" blob owner
    blob="$(public_key_blob "$(grep . "$file")")" || die "$file is not a public key this script can read"
    if [[ -n "${claimed_keys[$blob]+set}" ]]; then
        die "the same public key is given for ${claimed_keys[$blob]} and $user; every agent and the operator need distinct keys"
    fi
    claimed_keys[$blob]="$user"
    if owner="$(installed_key_owner "$blob" "$user")"; then
        die "the public key in $file is the same public key already installed for $owner; every agent and the operator need distinct keys"
    fi
}

check_key_separation() {
    local spec
    if [[ -n "$operator_key_file" ]]; then
        claim_key "$OPERATOR_USER" "$operator_key_file"
    fi
    for spec in ${agent_specs[@]+"${agent_specs[@]}"}; do
        claim_key "${AGENT_USER_PREFIX}${spec%%=*}" "${spec#*=}"
    done
}

# Exactly one way to vouch for the binaries: a signed SHA256SUMS, or digests the
# operator computed from a source build. Mixing them would let a digest typed on
# the command line stand in for the signature.
validate_digest_source() {
    if [[ -n "$sums_file" ]]; then
        [[ -z "$server_sha256" && -z "$agent_sha256" ]] \
            || die "--sha256sums takes the digests from the signed file; do not also pass --server-sha256 or --agent-sha256"
        [[ -f "$sums_file" ]] || die "not a file: $sums_file"
        return 0
    fi
    [[ -z "$sums_signature" && -z "$public_key_file" && -z "$signing_fingerprint" ]] \
        || die "--sha256sums-signature, --public-key and --signing-key-fingerprint only apply with --sha256sums"
    is_hex_digest "$server_sha256" || die "--server-sha256 must be 64 hex characters (or pass --sha256sums to verify a signed release)"
    is_hex_digest "$agent_sha256" || die "--agent-sha256 must be 64 hex characters (or pass --sha256sums to verify a signed release)"
}

validate_arguments() {
    local spec name file
    command -v ssh-keygen >/dev/null || die "ssh-keygen is required to check the public keys (install the OpenSSH client)"
    [[ -n "$server_binary" ]] || die "--server-binary is required"
    [[ -n "$agent_binary" ]] || die "--agent-binary is required"
    [[ -f "$server_binary" ]] || die "not a file: $server_binary"
    [[ -f "$agent_binary" ]] || die "not a file: $agent_binary"
    validate_digest_source

    if [[ -n "$operator_key_file" ]]; then
        [[ -n "$operator_from" ]] || die "--operator-key needs --operator-from: a key with no source restriction works from anywhere"
        is_from_pattern "$operator_from" || die "--operator-from is not a plain address pattern"
        is_plain_public_key "$operator_key_file" || die "$operator_key_file is not a single plain public key line"
    elif [[ -n "$operator_from" ]]; then
        die "--operator-from needs --operator-key"
    fi

    if [[ ${#agent_specs[@]} -gt 0 ]]; then
        [[ -n "$agent_from" ]] || die "--agent needs --agent-from: a key with no source restriction works from anywhere"
        is_from_pattern "$agent_from" || die "--agent-from is not a plain address pattern"
    elif [[ -n "$agent_from" ]]; then
        die "--agent-from needs at least one --agent"
    fi

    for spec in ${agent_specs[@]+"${agent_specs[@]}"}; do
        [[ "$spec" == *=* ]] || die "--agent expects NAME=FILE, got: $spec"
        name="${spec%%=*}"
        file="${spec#*=}"
        is_agent_name "$name" || die "agent name '$name' must be lowercase letters, digits and hyphens, starting with a letter"
        is_plain_public_key "$file" || die "$file is not a single plain public key line"
    done

    check_key_separation
}

# Check a binary against the digest from the release before it goes anywhere.
verify_binary() {
    local file="$1" expected="$2" actual
    actual="$(sha256sum "$file" | cut -d' ' -f1)"
    if [[ "${actual,,}" != "${expected,,}" ]]; then
        die "$file has digest $actual, expected $expected; refusing to install it"
    fi
}

# The digest the signed SHA256SUMS lists for exactly this file name. A name that
# is missing, or listed twice, is an error: `sha256sum --check --ignore-missing`
# alone would pass when neither binary is named in the file. The length is
# checked apart because the awk of Debian 12 does not match {64}.
signed_digest_for() {
    local name="$1" sums="$2" matches
    matches="$(awk -v name="$name" '
        match($0, /^[0-9a-fA-F]+ [ *]/) && RLENGTH == 66 && substr($0, 67) == name { print substr($0, 1, 64) }
    ' "$sums")"
    [[ -n "$matches" ]] || return 1
    [[ "$(grep -c . <<<"$matches")" -eq 1 ]] || return 1
    printf '%s' "$matches"
}

cleanup_scratch() {
    if [[ -n "$scratch_directory" && -d "$scratch_directory" ]]; then
        rm -rf -- "$scratch_directory"
    fi
}

missing_public_key_message() {
    cat <<MESSAGE
the release signing public key is not available at $1.
The release signature cannot be checked without it, so nothing was installed.
The key is committed to the repository at packaging/keys/dbflux-release-signing.asc;
get it from a checkout of the release tag you are installing (this script's own
directory has it when you run the script from that checkout), or pass the file
with --public-key. Compare its fingerprint (gpg --show-keys --fingerprint FILE)
with the one published in docs/RELEASE.md before trusting it. To install a
binary you built yourself, use --server-sha256 and --agent-sha256 instead.
MESSAGE
}

# Check the signature of SHA256SUMS with gpgv against the public key, then the
# two binaries against the signed file. On success it sets server_sha256 and
# agent_sha256 from the verified file. Everything is read from private copies in
# a scratch directory, so a file replaced after the check cannot change what was
# checked. The user's own GnuPG home is never touched.
verify_signed_release() {
    local signature="${sums_signature:-${sums_file}.asc}"
    local key="${public_key_file:-${PACKAGING_DIRECTORY}/${DEFAULT_PUBLIC_KEY_RELATIVE}}"
    local status keyring name path actual_fingerprint accepted=false line
    local -a field

    command -v gpgv >/dev/null || die "gpgv is required to verify the release signature (Debian/Ubuntu: apt install gpgv; Fedora/RHEL: dnf install gnupg2-verify)"
    command -v gpg >/dev/null || die "gpg is required to convert the public key for gpgv (Debian/Ubuntu: apt install gnupg)"
    [[ -f "$key" ]] || { missing_public_key_message "$key" >&2; die "refusing to continue without the public key"; }
    [[ -f "$signature" ]] || die "no signature at $signature: refusing to trust $sums_file without one"
    if [[ -n "$signing_fingerprint" ]]; then
        signing_fingerprint="${signing_fingerprint//[[:space:]]/}"
        [[ "$signing_fingerprint" =~ ^([0-9a-fA-F]{40}|[0-9a-fA-F]{64})$ ]] \
            || die "--signing-key-fingerprint must be the 40 or 64 hex characters of a key fingerprint"
    fi

    scratch_directory="$(mktemp -d)"
    trap cleanup_scratch EXIT
    chmod 0700 "$scratch_directory"
    install -d -m 0700 "${scratch_directory}/home" "${scratch_directory}/files"
    cp -- "$sums_file" "${scratch_directory}/files/SHA256SUMS"
    cp -- "$signature" "${scratch_directory}/SHA256SUMS.sig"
    keyring="${scratch_directory}/release-signing.gpg"
    GNUPGHOME="${scratch_directory}/home" gpg --batch --quiet --dearmor --output "$keyring" "$key" 2>/dev/null \
        || die "$key is not an armored OpenPGP public key"
    [[ -s "$keyring" ]] || die "$key holds no OpenPGP key"

    status="$(GNUPGHOME="${scratch_directory}/home" gpgv --status-fd 1 --keyring "$keyring" \
        "${scratch_directory}/SHA256SUMS.sig" "${scratch_directory}/files/SHA256SUMS" 2>"${scratch_directory}/gpgv.log")" \
        || die "the signature of $sums_file is not valid for the release signing key; refusing to install ($(tr '\n' ' ' <"${scratch_directory}/gpgv.log"))"
    while IFS= read -r line; do
        [[ "$line" == "[GNUPG:] VALIDSIG "* ]] || continue
        # VALIDSIG <signing key> <date> <timestamp> <expires> <version> <reserved> <pk algo> <hash algo> <class> <primary key>
        read -r -a field <<<"$line"
        if [[ -z "$signing_fingerprint" ]]; then
            accepted=true
        else
            for actual_fingerprint in "${field[2]}" "${field[11]:-}"; do
                [[ "${actual_fingerprint^^}" == "${signing_fingerprint^^}" ]] && accepted=true
            done
        fi
    done <<<"$status"
    [[ "$accepted" == true ]] || die "the signature is valid but not from the expected key ${signing_fingerprint:-<any>}; refusing to install"

    for path in "$server_binary" "$agent_binary"; do
        name="$(basename -- "$path")"
        signed_digest_for "$name" "${scratch_directory}/files/SHA256SUMS" >/dev/null \
            || die "$name is not listed exactly once in the signed $sums_file; refusing to install a file the release does not vouch for"
        [[ ! -e "${scratch_directory}/files/${name}" ]] \
            || die "the server and agent binaries must have different file names, as in the release"
        ln -s -- "$(readlink -f -- "$path")" "${scratch_directory}/files/${name}"
    done
    (cd "${scratch_directory}/files" && sha256sum --check --ignore-missing --strict SHA256SUMS) \
        >"${scratch_directory}/check.log" 2>&1 \
        || die "a binary does not match the signed SHA256SUMS; refusing to install ($(grep -v ': OK$' "${scratch_directory}/check.log" | tr '\n' ' '))"

    server_sha256="$(signed_digest_for "$(basename -- "$server_binary")" "${scratch_directory}/files/SHA256SUMS")"
    agent_sha256="$(signed_digest_for "$(basename -- "$agent_binary")" "${scratch_directory}/files/SHA256SUMS")"
    note "the signature of $sums_file is valid and both binaries match it"
}

ensure_group() {
    local name="$1"
    if getent group "$name" >/dev/null; then
        return 0
    fi
    groupadd --system "$name"
    note "created group $name"
}

ensure_daemon_user() {
    if id -u "$DAEMON_USER" >/dev/null 2>&1; then
        return 0
    fi
    # No login shell and no home: the daemon user is never logged into. Its
    # state directory is created by the unit's StateDirectory=.
    useradd --system --gid "$DAEMON_USER" --no-create-home \
        --home-dir "$STATE_DIR" --shell /usr/sbin/nologin "$DAEMON_USER"
    note "created user $DAEMON_USER"
}

# A login user whose home is root-owned. sshd's StrictModes accepts a
# root-owned home and key file, and the user cannot rewrite its own forced
# command.
ensure_ssh_user() {
    local name="$1" group="$2" home="${SSH_HOME_ROOT}/$1"
    if ! id -u "$name" >/dev/null 2>&1; then
        useradd --system --gid "$group" --no-create-home \
            --home-dir "$home" --shell /bin/sh "$name"
        # useradd leaves a system account locked ("!"), and sshd refuses to
        # log a locked account in even with a key. "*" is unlocked but has no
        # password that could ever match, so only the key works.
        usermod --password '*' "$name"
        note "created user $name"
    fi
    install -d -m 0755 -o root -g root "$home" "${home}/.ssh"
}

ensure_users() {
    ensure_group "$DAEMON_USER"
    ensure_group "$AGENTS_GROUP"
    ensure_group "$OPERATOR_GROUP"
    ensure_daemon_user
    install -d -m 0755 -o root -g root "$SSH_HOME_ROOT"
    ensure_ssh_user "$OPERATOR_USER" "$OPERATOR_GROUP"
    install -d -m 0700 -o "$DAEMON_USER" -g "$DAEMON_USER" "$STATE_DIR"
}

install_binaries() {
    install -d -m 0755 -o root -g root "$INSTALL_DIR" "$CONFIG_DIR"
    cmp -s -- "$server_binary" "${INSTALL_DIR}/dbflux-server" || binary_changed=true
    install -m 0755 -o root -g root "$server_binary" "${INSTALL_DIR}/dbflux-server"
    install -m 0755 -o root -g root "$agent_binary" "${INSTALL_DIR}/dbflux-agent"
    local temporary
    temporary="$(mktemp "${CONFIG_DIR}/.dbflux.sha256.XXXXXX")"
    {
        printf '%s  %s\n' "${server_sha256,,}" "${INSTALL_DIR}/dbflux-server"
        printf '%s  %s\n' "${agent_sha256,,}" "${INSTALL_DIR}/dbflux-agent"
    } >"$temporary"
    chmod 0644 "$temporary"
    chown root:root "$temporary"
    mv -f "$temporary" "$DIGEST_FILE"
    sha256sum --check --strict --quiet "$DIGEST_FILE" || die "the installed binaries do not match $DIGEST_FILE"
    note "installed binaries and $DIGEST_FILE"
}

install_units() {
    local unit
    for unit in dbflux-server.service dbflux-server-agent.socket dbflux-server-operator.socket; do
        if ! cmp -s -- "${PACKAGING_DIRECTORY}/systemd/${unit}" "${UNIT_DIR}/${unit}"; then
            case "$unit" in
                *.socket) socket_unit_changed=true ;;
                *) service_unit_changed=true ;;
            esac
        fi
        install -m 0644 -o root -g root "${PACKAGING_DIRECTORY}/systemd/${unit}" "${UNIT_DIR}/${unit}"
    done
    note "installed systemd units in $UNIT_DIR"
    # The tmpfs directory for carried TLS files (C5): systemd recreates it at
    # every boot from this file, and it is created now for the running system.
    install -d -m 0755 -o root -g root "$TMPFILES_DIR"
    install -m 0644 -o root -g root "${PACKAGING_DIRECTORY}/systemd/dbflux-server.tmpfiles.conf" \
        "${TMPFILES_DIR}/dbflux-server.conf"
    systemd-tmpfiles --create "${TMPFILES_DIR}/dbflux-server.conf"
    note "created /run/dbflux-carried for the TLS files a connection carries"
}

# Whether the daemon finds a command on `path`: its unit's ProtectHome=yes hides
# the home directories, even behind a link.
daemon_finds() {
    local tool="$1" path="$2" found
    found="$(PATH="$path" command -v "$tool")" || return 1
    case "$(readlink -f -- "$found")" in
        /home/* | /root/* | /run/user/*) return 1 ;;
    esac
}

# AWS connections need two commands this script does not install. They are
# looked for where the daemon will look: the PATH of its unit.
report_missing_aws_tools() {
    local unit_path
    local -a missing=()
    unit_path="$(sed -n 's/^Environment=PATH=//p' "${PACKAGING_DIRECTORY}/systemd/dbflux-server.service")"
    daemon_finds aws "$unit_path" || missing+=("\`aws\` (AWS SSO sign-in and SSM connections)")
    daemon_finds session-manager-plugin "$unit_path" \
        || missing+=("\`session-manager-plugin\` (SSM connections)")
    [[ ${#missing[@]} -gt 0 ]] || return 0
    local list="${missing[0]}${missing[1]:+ and ${missing[1]}}"
    note "the daemon cannot find $list on its PATH, or they are in /home or /root, which it cannot read;" \
        "other connections work without them"
}

operator_uid() {
    id -u "$OPERATOR_USER"
}

# The egress mode of a new installation: the flag, else the operator's answer.
# An existing configuration keeps whatever it says.
choose_egress_mode() {
    [[ ! -e "$CONFIG_FILE" && -z "$egress_mode" ]] || return 0
    local needs_flag="a new installation needs an egress mode: pass --egress strict or --egress relaxed"
    [[ -t 0 ]] || die "$needs_flag"
    note "choose the egress mode of this server (daemon.toml: egress):"
    note "  strict: verified TLS only, no local port, and only drivers that can enforce both"
    note "  relaxed: connections run as the profile names them: any TLS mode, local tunnel ports, http and localhost endpoints"
    local answer
    while true; do
        read -r -p "setup-headless-server: strict or relaxed? " answer || die "$needs_flag"
        case "$answer" in
            strict | relaxed) egress_mode="$answer"; return 0 ;;
        esac
    done
}

write_daemon_config() {
    if [[ -e "$CONFIG_FILE" ]]; then
        note "$CONFIG_FILE exists; leaving it as it is (its telemetry and egress settings apply, not --telemetry or --egress)"
        return 0
    fi
    local temporary
    temporary="$(mktemp "${CONFIG_DIR}/.daemon.toml.XXXXXX")"
    cat >"$temporary" <<CONFIG
# Written by setup-headless-server.sh. See docs/HEADLESS_SERVER.md.
socket_directory = "/run/dbflux"
carried_directory = "/run/dbflux-carried"
store_path = "${STORE_FILE}"
agents_group = "${AGENTS_GROUP}"
operator_group = "${OPERATOR_GROUP}"
operator_uid = $(operator_uid)

# "strict" (default): verified TLS only, no local port, gated drivers only.
# "relaxed": connections run as the profile names them.
egress = "${egress_mode:-strict}"

# What the server reports about itself: "basic" (default), "minimal" or "off".
# DBFLUX_TELEMETRY=off in the daemon's environment also turns it off.
telemetry = "${telemetry_level}"
CONFIG
    chown root:"$DAEMON_USER" "$temporary"
    chmod 0640 "$temporary"
    mv -f "$temporary" "$CONFIG_FILE"
    note "wrote $CONFIG_FILE"
    print_telemetry_notice
}

print_telemetry_notice() {
    note "telemetry: this server reports its usage at level \"${telemetry_level}\" (the default is \"basic\"). It sends a count only: a random server id, the version, channel, operating system and architecture, once per build and once per week, to https://telemetry.dbflux.dev. It never sends profiles, queries, results, hosts, users, agents or paths. To turn it off set telemetry = \"off\" in ${CONFIG_FILE}, or start the daemon with DBFLUX_TELEMETRY=off in its environment. Details: PRIVACY.md."
}

# Reads the [[agents]] tables of the configuration block by block, so the
# spelling of a line (spacing, quotes, a trailing comment) does not matter.
# With mode "uid" it prints the uid held for the client id and exits 0 when an
# entry exists, 1 when none does; with mode "set" it prints the whole file with
# that entry's uid replaced.
# shellcheck disable=SC2016 # an awk program: the dollar signs are awk's, not the shell's
readonly AGENT_TABLE_AWK='
    function flush(   at) {
        if (count == 0) { return }
        if (matched) {
            found = 1
            if (mode == "uid") { print held }
            else {
                if (held == "") { lines[++count] = "uid = " uid }
                for (at = 1; at <= count; at++) {
                    if (lines[at] ~ uid_line) { lines[at] = "uid = " uid }
                }
            }
        }
        if (mode == "set") { for (at = 1; at <= count; at++) { print lines[at] } }
        count = 0; matched = 0; held = ""
    }
    BEGIN {
        uid_line = "^[[:space:]]*uid[[:space:]]*=[[:space:]]*[0-9]+[[:space:]]*(#.*)?$"
        client_line = "^[[:space:]]*client_id[[:space:]]*=[[:space:]]*[\"\047]" name "[\"\047][[:space:]]*(#.*)?$"
    }
    /^[[:space:]]*\[/ { flush(); in_agent = ($0 ~ /^[[:space:]]*\[\[agents\]\][[:space:]]*(#.*)?$/) }
    {
        if (in_agent) {
            lines[++count] = $0
            if ($0 ~ uid_line) { held = $0; sub(/^[^=]*=[[:space:]]*/, "", held); sub(/[[:space:]]*(#.*)?$/, "", held) }
            if ($0 ~ client_line) { matched = 1 }
        } else if (mode == "set") { print }
    }
    END { flush(); if (mode == "uid") { exit(found ? 0 : 1) } }
'

# The uid the configuration holds for a client id; fails when it has no entry.
configured_agent_uid() {
    awk -v mode=uid -v name="$1" "$AGENT_TABLE_AWK" "$CONFIG_FILE"
}

# The daemon refuses a configuration with no agent, so the entries are
# appended as agents are created, never written as a placeholder. A user that
# was deleted and created again has a new uid, and the old entry would map a
# uid nobody holds: it is rewritten, because the daemon refuses two entries for
# one client id. The rewrite replaces the file atomically.
register_agent_in_config() {
    local name="$1" uid="$2" current temporary
    if current="$(configured_agent_uid "$name")"; then
        if [[ "$current" == "$uid" ]]; then
            return 0
        fi
        temporary="$(mktemp "${CONFIG_DIR}/.daemon.toml.XXXXXX")"
        awk -v mode=set -v name="$name" -v uid="$uid" "$AGENT_TABLE_AWK" "$CONFIG_FILE" >"$temporary"
        chown --reference="$CONFIG_FILE" "$temporary"
        chmod --reference="$CONFIG_FILE" "$temporary"
        mv -f "$temporary" "$CONFIG_FILE"
        registration_changed=true
        note "replaced the stale uid ${current:-<none>} of agent $name with $uid in $CONFIG_FILE"
        return 0
    fi
    printf '\n[[agents]]\nuid = %s\nclient_id = "%s"\n' "$uid" "$name" >>"$CONFIG_FILE"
    registration_changed=true
    note "registered agent $name (uid $uid) in $CONFIG_FILE"
}

# The daemon refuses an agent whose client id no trusted-client row names, and
# only the daemon user may write dbflux.db, so the id is registered through
# the daemon's own command, as that user, against the database the unit uses.
# Adding an id that is already trusted changes nothing.
register_trusted_client() {
    local name="$1" output
    output="$(runuser -u "$DAEMON_USER" -- env "XDG_DATA_HOME=${STATE_ROOT}" "HOME=${STATE_DIR}" \
        "${INSTALL_DIR}/dbflux-server" trust-client add "$name" --name "Agent ${name}")" \
        || die "could not register $name as a trusted client"
    note "$output"
    if [[ "$output" != *"nothing changed"* ]]; then
        registration_changed=true
    fi
}

# Install one key file as the user's forced-command line. Root-owned, so the
# account cannot change the command; replaced only when the content differs.
install_authorized_key() {
    local user="$1" source_file="$2" from="$3" command="$4"
    local target="${SSH_HOME_ROOT}/${user}/.ssh/authorized_keys" key line
    key="$(grep . "$source_file")"
    line="${KEY_OPTIONS},from=\"${from}\",command=\"${command}\" ${key}"
    if [[ -f "$target" ]] && [[ "$(cat "$target")" == "$line" ]]; then
        return 0
    fi
    printf '%s\n' "$line" >"${target}.new"
    chown root:root "${target}.new"
    chmod 0644 "${target}.new"
    mv -f "${target}.new" "$target"
    note "installed the key of $user"
}

register_operator() {
    [[ -n "$operator_key_file" ]] || return 0
    install_authorized_key "$OPERATOR_USER" "$operator_key_file" "$operator_from" "$OPERATOR_COMMAND"
}

register_agents() {
    local spec name file user
    for spec in ${agent_specs[@]+"${agent_specs[@]}"}; do
        name="${spec%%=*}"
        file="${spec#*=}"
        user="${AGENT_USER_PREFIX}${name}"
        ensure_ssh_user "$user" "$AGENTS_GROUP"
        register_agent_in_config "$name" "$(id -u "$user")"
        register_trusted_client "$name"
        install_authorized_key "$user" "$file" "$agent_from" "$AGENT_COMMAND"
    done
}

init_store() {
    if [[ -e "$STORE_FILE" ]]; then
        note "$STORE_FILE exists; leaving it as it is"
        return 0
    fi
    if [[ "$skip_store_init" == true || ! -t 0 ]]; then
        note "no store was created. Run, as root on a terminal:"
        note "  runuser -u $DAEMON_USER -- ${INSTALL_DIR}/dbflux-server store init --store $STORE_FILE"
        return 0
    fi
    note "creating the encrypted store; choose its passphrase"
    runuser -u "$DAEMON_USER" -- "${INSTALL_DIR}/dbflux-server" store init --store "$STORE_FILE"
}

# Socket activation starts the daemon at the first connection, so enabling the
# sockets before a store exists would start a daemon with nothing to unlock and
# take agents' connections. The sockets wait for the store instead.
enable_units() {
    [[ "$enable_sockets" == true ]] || return 0
    systemctl daemon-reload
    if [[ ! -e "$STORE_FILE" ]]; then
        sockets_deferred=true
        note "warning: the sockets were NOT enabled: no store exists at $STORE_FILE"
        note "create it, then enable the sockets (or run this script again):"
        note "  runuser -u $DAEMON_USER -- ${INSTALL_DIR}/dbflux-server store init --store $STORE_FILE"
        note "  systemctl enable --now dbflux-server-agent.socket dbflux-server-operator.socket"
        return 0
    fi
    systemctl enable --now dbflux-server-agent.socket dbflux-server-operator.socket
    note "enabled dbflux-server-agent.socket and dbflux-server-operator.socket"
}

check_agent_configuration() {
    if ! grep -q '^\[\[agents\]\]' "$CONFIG_FILE"; then
        note "warning: $CONFIG_FILE has no agent yet; the daemon refuses to start until one is added (--agent NAME=FILE)"
    fi
}

# A daemon that is not running needs nothing: its next start reads the new files.
restart_running_daemon() {
    [[ "$binary_changed" == true || "$service_unit_changed" == true \
        || "$socket_unit_changed" == true || "$registration_changed" == true ]] || return 0
    systemctl is-active --quiet dbflux-server.service || return 0
    local -a units=(dbflux-server.service)
    # systemd refuses to restart a socket on its own while its service runs.
    if [[ "$socket_unit_changed" == true ]]; then
        units+=(dbflux-server-agent.socket dbflux-server-operator.socket)
    fi
    systemctl daemon-reload
    systemctl restart "${units[@]}" \
        || die "could not restart dbflux-server.service: the change is installed but not running (see journalctl -u dbflux-server.service)"
    note "restarted dbflux-server.service to apply the change: its store is locked again unless auto_unlock unlocks it, so unlock it from the desktop if it shows locked"
}

report_done() {
    if [[ "$sockets_deferred" == true ]]; then
        note "done, but the daemon is not reachable yet: create the store and enable the sockets as printed above"
        return 0
    fi
    note "done. Next: unlock the store from the desktop, then see docs/HEADLESS_SERVER.md § Deployment"
}

main() {
    parse_arguments "$@"
    if [[ "$verify_only" == true && -z "$sums_file" ]]; then
        die "--verify-only needs --sha256sums: a digest you typed in is not a signature to verify"
    fi
    [[ "$verify_only" == true ]] || require_root
    validate_arguments
    if [[ -n "$sums_file" ]]; then
        verify_signed_release
    fi
    verify_binary "$server_binary" "$server_sha256"
    verify_binary "$agent_binary" "$agent_sha256"
    if [[ "$verify_only" == true ]]; then
        note "verified; nothing was installed (--verify-only)"
        return 0
    fi
    choose_egress_mode
    ensure_users
    install_binaries
    install_units
    report_missing_aws_tools
    write_daemon_config
    register_agents
    register_operator
    check_agent_configuration
    init_store
    enable_units
    restart_running_daemon
    report_done
}

# Sourcing the file defines the functions without running the setup, which is
# how the tests reach them.
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi
