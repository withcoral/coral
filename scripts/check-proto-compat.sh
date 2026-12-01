#!/usr/bin/env bash
# Fails when a protobuf module breaks the wire against the newest release in
# HEAD's history (ADR 0046): during a rolling upgrade, a peer one release
# back must still read what this checkout sends and call what it served.
# Runs `buf breaking` with the rules in each module's buf.yaml, for every
# crate that has one. A module the release lacks is new, and has no peer to
# break; a module this checkout lacks fails. Needs Buf on PATH
# (`make lint-proto` installs it).
#
#   scripts/check-proto-compat.sh [release-tag]   # default: the newest release
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

# A release is a `vX.Y.Z` tag, as scripts/check-protocol-level.sh reads one:
# a pre-release or a tag of another shape is none.
release="${1:-$(git tag --merged HEAD --list 'v[1-9]*' --sort=-version:refname |
  { grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true; } | head -n 1)}"
if [ -z "$release" ]; then
  echo "check-proto-compat: no release tag in HEAD's history; fetch the tags and retry" >&2
  exit 1
fi

if ! git rev-parse --verify --quiet "$release^{commit}" >/dev/null; then
  echo "check-proto-compat: $release names no commit; fetch the tags or name a release" >&2
  exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failed=()
# A module the release has and this checkout lacks removes every method an
# older peer calls on it.
for module in $(git ls-tree --name-only "$release" crates/); do
  if git cat-file -e "$release:$module/buf.yaml" 2>/dev/null && [ ! -f "$module/buf.yaml" ]; then
    failed+=("$module, which this checkout removes")
  fi
done

for config in crates/*/buf.yaml; do
  module="$(dirname "$config")"
  if ! git cat-file -e "$release:$config" 2>/dev/null; then
    echo "check-proto-compat: $release has no $module; skipped"
    continue
  fi
  git archive "$release" -- "$config" "$module/proto" | tar -x -C "$work"
  if (cd "$module" && buf breaking --against "$work/$module" --error-format=msvs); then
    echo "check-proto-compat: $module against $release"
  else
    failed+=("$module")
  fi
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "check-proto-compat: since $release, these modules break a peer one release back:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  echo "Reserve a removed field's number. Keep every method and service an older peer calls. ADR 0046 has the steps a change takes." >&2
  exit 1
fi
