#!/usr/bin/env bash
set -euo pipefail
commit_sha="${1:?expected a commit SHA}"
workspace_version="$(
  awk '
    /^\[workspace\.package\][[:space:]]*(#.*)?$/ { in_section = 1; next }
    /^\[/ { in_section = 0 }
    in_section && /^[[:space:]]*version[[:space:]]*=/ {
      line = $0
      sub(/^[[:space:]]*version[[:space:]]*=[[:space:]]*"/, "", line)
      sub(/"[[:space:]]*(#.*)?$/, "", line)
      print line
      exit
    }
  ' Cargo.toml
)"
if [[ ! "$workspace_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; then
  echo "staging-version: could not read a valid [workspace.package].version from Cargo.toml (got '${workspace_version}')" >&2
  exit 1
fi
echo "${workspace_version}-main.${commit_sha:0:7}"
