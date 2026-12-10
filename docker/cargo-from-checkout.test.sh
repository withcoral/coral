#!/usr/bin/env bash
# Builds small Cargo workspaces from several checkouts into one shared target
# folder, the way each runtime image build copies its checkout over /src and
# mounts the shared target cache, and checks that each build runs its own
# checkout's code.
#
#   docker/cargo-from-checkout.test.sh
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
script="$root/docker/cargo-from-checkout.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The test's own target folder, whatever the caller's Cargo configuration says.
unset CARGO_BUILD_TARGET_DIR RUSTC_WRAPPER
export CARGO_TARGET_DIR=target

# checkout DIR MESSAGE MIGRATIONS FEATURES: a workspace whose `app` prints
# `words::text()`: MESSAGE, then the number of files in words/migrations,
# which a build script counts, as `coral-db`'s watches its migrations folder.
# FEATURES are the `words` features that `app` turns on; `loud` shouts.
checkout() {
  local dir="$1" message="$2" migrations="$3" features="$4" n
  mkdir -p "$dir/app/src" "$dir/words/src" "$dir/words/migrations"
  cat >"$dir/Cargo.toml" <<'EOF'
[workspace]
members = ["app", "words"]
resolver = "2"
EOF
  cat >"$dir/app/Cargo.toml" <<EOF
[package]
name = "app"
version = "0.1.0"
edition = "2021"

[dependencies]
words = { path = "../words", features = [$features] }
EOF
  echo 'fn main() { println!("{}", words::text()); }' >"$dir/app/src/main.rs"
  cat >"$dir/words/Cargo.toml" <<'EOF'
[package]
name = "words"
version = "0.1.0"
edition = "2021"

[features]
loud = []
EOF
  cat >"$dir/words/build.rs" <<'EOF'
fn main() {
    println!("cargo:rerun-if-changed=migrations");
    let count = std::fs::read_dir("migrations").unwrap().count();
    println!("cargo:rustc-env=MIGRATIONS={count}");
}
EOF
  cat >"$dir/words/src/lib.rs" <<EOF
pub fn text() -> String {
    let text = format!("{} {}", "$message", env!("MIGRATIONS"));
    if cfg!(feature = "loud") { text.to_uppercase() } else { text }
}
EOF
  for n in $(seq "$migrations"); do echo "-- $n" >"$dir/words/migrations/$n.sql"; done
  (cd "$dir" && cargo generate-lockfile --offline --quiet)
}

# age DIR: dates every file and folder of a checkout before any build, as a
# checkout made before the last build of another one is.
age() { find "$1" -exec touch -t 202001010000 {} +; }

# copy_in DIR: replaces the build folder's files with the checkout's, keeping
# their times, as COPY does.
copy_in() {
  mkdir -p "$work/src"
  find "$work/src" -mindepth 1 -maxdepth 1 ! -name target -exec rm -rf {} +
  cp -Rp "$1/." "$work/src/"
}

# expect NAME WANT DIR: builds the checkout through the script and checks what
# the app prints.
expect() {
  local name="$1" want="$2" got
  copy_in "$3"
  (cd "$work/src" && "$script" build --locked --offline --quiet)
  got="$("$work/src/target/debug/app")"
  if [[ "$got" != "$want" ]]; then
    echo "FAIL: $name: printed '$got', want '$want'" >&2
    exit 1
  fi
  echo "ok: $name"
}

# A checkout older than another checkout's build differs from it in a source
# file and lacks one of its migrations.
checkout "$work/older" "older" 1 ""
age "$work/older"
checkout "$work/newer" "newer" 2 ""
rm -rf "$work/src"
expect "builds the newer checkout" "newer 2" "$work/newer"
expect "builds the older checkout after the newer one" "older 1" "$work/older"

# A checkout whose files match the last build, but whose `app` asks for other
# `words` features than it did: the build of those features is older than
# its files.
checkout "$work/quiet" "first" 1 ""
age "$work/quiet"
checkout "$work/loud" "second" 1 '"loud"'
checkout "$work/quiet-second" "second" 1 ""
age "$work/quiet-second"
rm -rf "$work/src"
expect "builds the quiet checkout" "first 1" "$work/quiet"
expect "builds the loud checkout" "SECOND 1" "$work/loud"
expect "builds the quiet features from the last build's files" "second 1" "$work/quiet-second"

# A build that skips the script, as one from a checkout that predates it does,
# compiles crates that the record does not describe.
checkout "$work/kept" "kept" 1 ""
age "$work/kept"
rm -rf "$work/src"
expect "builds a checkout" "kept 1" "$work/kept"
checkout "$work/skipping" "skipping" 1 ""
copy_in "$work/skipping"
(cd "$work/src" && cargo build --locked --offline --quiet)
expect "builds it again after a build that skipped the script" "kept 1" "$work/kept"
