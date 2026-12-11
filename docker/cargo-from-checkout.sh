#!/bin/sh
# Runs `cargo "$@"` on this checkout in ./target, a build folder that other
# checkouts share, such as the runtime image's cache mount.
#
#   docker/cargo-from-checkout.sh build --locked --release -p coral-ee
#
# Cargo rebuilds a workspace crate only when one of its files is newer than
# its last build. COPY keeps each file's time from its checkout, so a file can
# be older than a build that compiled another checkout's version of it, and
# Cargo then ships that version. target/checkout-sources records the digest
# of each file that the last finished build read. Touching each file whose
# digest changed, and the nearest folder of each file that is gone, makes
# Cargo rebuild what differs: a build script can watch a folder, such as
# coral-db's migrations. A release build keeps no incremental cache, so
# touching every file would recompile every workspace crate.
#
# The ./target folder must be this run's alone while it runs: the image's
# cache mount is `sharing=locked`.
set -eu

record=target/checkout-sources
# Older macOS versions have shasum and no sha256sum. Both print the same lines.
if command -v sha256sum >/dev/null 2>&1; then
    sha256='sha256sum'
else
    sha256='shasum -a 256'
fi
now=$(mktemp)
trap 'rm -f "$now"' EXIT
{
    printf 'cargo %s\n' "$*"
    rustc -vV
    # $sha256 is unquoted so that it splits into a command and its arguments.
    find . -path ./target -prune -o -type f -exec $sha256 {} +
} >"$now"
LC_ALL=C sort -o "$now" "$now"

# What decides which crates Cargo compiles, and with which settings. When it
# changes, Cargo can reuse a crate that an earlier build compiled from other
# files.
build_settings() {
    grep -Ev '^[0-9a-f]{64}  ' "$1"
    grep -E '^[0-9a-f]{64}  .*/Cargo\.(toml|lock)$' "$1"
}

# The record describes the target folder only while no build that skips this
# script, such as one from a checkout that predates it, has written there.
if [ -f "$record" ] && [ -z "$(find target -newer "$record" -print -quit)" ] &&
    [ "$(build_settings "$record")" = "$(build_settings "$now")" ]; then
    LC_ALL=C sort "$record" "$now" | uniq -u | sed -n 's/^[0-9a-f]\{64\}  //p' |
        while IFS= read -r path; do
            while [ ! -e "$path" ]; do path=$(dirname "$path"); done
            touch "$path"
        done
else
    find . -path ./target -prune -o -exec touch {} +
fi
# A build that stops part way leaves crates of both checkouts behind.
rm -f "$record"
cargo "$@"
mv "$now" "$record"
# Newer than everything this build wrote, so that a later write shows.
touch "$record"
