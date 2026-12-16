#!/usr/bin/env bash

# Run inside the native-architecture Ubuntu 22.04 container, never on the host.
set -euo pipefail

if [[ "$#" != 1 ]]; then
  echo 'Usage: appimage-build.sh TARGET' >&2
  exit 2
fi
case "$1" in
  x86_64-unknown-linux-gnu | aarch64-unknown-linux-gnu) build_target="$1" ;;
  *) echo "Unsupported build target: $1" >&2; exit 2 ;;
esac
: "${CARGO_HOME:?CARGO_HOME must identify the container Rust installation}"
: "${FEATURES:?FEATURES must identify the release build features}"

readonly MOLD_ARCHIVE=mold-2.41.0-x86_64-linux.tar.gz
readonly MOLD_SHA256=a3696680d99e692970590a178bc3a33d78d60d1c6dc9db7a11b557b02b751f5d

install_mold() {
  local archive_path="/tmp/$MOLD_ARCHIVE"
  curl --fail --silent --show-error --location --retry 5 --output "$archive_path" \
    "https://github.com/rui314/mold/releases/download/v2.41.0/$MOLD_ARCHIVE"
  printf '%s  %s\n' "$MOLD_SHA256" "$archive_path" | sha256sum --check
  tar -xzf "$archive_path" -C /usr/local --strip-components=1
}

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
  build-essential ca-certificates curl git gnupg pkg-config cmake \
  software-properties-common python3-launchpadlib \
  libssl-dev libdbus-1-dev libxkbcommon-dev libxkbcommon-x11-dev \
  libfontconfig1 libfreetype6-dev

# Jammy's GCC 11 and mold 1.0.3 produced a binary whose bundled DuckDB failed
# every file open (issue #1528). The container stays on Jammy for the glibc 2.35
# floor, but C and C++ build with GCC 13 and x86_64 links with a pinned mold.
add-apt-repository --yes ppa:ubuntu-toolchain-r/test
apt-get install -y --no-install-recommends gcc-13 g++-13

link_flags=""
if [[ "$build_target" == x86_64-unknown-linux-gnu ]]; then
  # RUSTFLAGS replaces the mold flag from .cargo/config.toml, so repeat it.
  install_mold
  link_flags="-C link-arg=-fuse-ld=mold"
fi

# GCC 13's libstdc++ needs newer GLIBCXX versions than Jammy ships, so it is
# linked statically: CXXSTDLIB stops the cc crate from adding a shared
# -lstdc++, and the link arguments put the static archive in its place.
# The executable exports none of its symbols, so the host's Mesa drivers still
# load the system libstdc++ (see appimage-libraries.sh).
# On aarch64 the static libstdc++ is built with outline atomics and calls
# __aarch64_* helpers that live only in libgcc.a. rustc links with
# -nodefaultlibs, so libgcc must follow libstdc++ explicitly or a binary whose
# Rust code never pulled those helpers in (the DuckDB driver tests) fails to
# link.
target_variable=${build_target//-/_}
export "CC_${target_variable}=gcc-13"
export "CXX_${target_variable}=g++-13"
export "CXXSTDLIB_${target_variable}="
export "CARGO_TARGET_${target_variable^^}_LINKER=gcc-13"
export RUSTFLAGS="$link_flags -C link-arg=-Wl,-Bstatic -C link-arg=-lstdc++ -C link-arg=-lgcc -C link-arg=-Wl,-Bdynamic"

# Use the repository-pinned Rust toolchain, with a distinct Jammy artifact cache.
export PATH="${CARGO_HOME}/bin:$PATH"
rustup target add "$build_target"
cargo build --release --locked --features "$FEATURES" --target "$build_target"

# The driver tests open, create and reopen DuckDB files with this toolchain, so
# a C++ toolchain that breaks the bundled engine fails the release here.
# --lib skips doctests: rustdoc does not receive RUSTFLAGS, so a doctest would
# link DuckDB without the static C++ runtime.
cargo test --release --locked -p dbflux_driver_duckdb --lib --target "$build_target"
mkdir -p AppDir/usr/bin
cp "target/$build_target/release/dbflux" AppDir/usr/bin/dbflux
bash scripts/appimage-libraries.sh bundle AppDir

# Retain Jammy package copyright/license notices for redistributed libraries.
for copyright_notice in /usr/share/doc/*/copyright; do
  package_directory=${copyright_notice%/copyright}
  license_directory="AppDir/usr/share/licenses/system/${package_directory##*/}"
  mkdir -p "$license_directory"
  cp -L "$copyright_notice" "$license_directory/copyright"
done

bash scripts/appimage-libraries.sh verify AppDir
