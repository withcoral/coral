#!/usr/bin/env bash
# Helm records each input file's mtime. Normalize checkout times on a copy
# so the same chart reuses one OCI blob across builds and reruns.
set -euo pipefail
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
cp -R charts/coral "$work/coral"
TZ=UTC find "$work/coral" -exec touch -t 200001010000 {} +
helm package "$work/coral" --destination "$work"
if [[ -n "${TAG_NAME:-}" ]]; then
  test -f "$work/coral-${TAG_NAME#v}.tgz"
fi
mv "$work"/coral-*.tgz coral.tgz
# Cloud transports the archive as a bounded base64 Job argument.
[[ "$(wc -c <coral.tgz)" -le 81920 ]] || { echo "Coral chart exceeds 80 KiB" >&2; exit 1; }
