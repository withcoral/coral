#!/usr/bin/env bash
# Print the Coral images in images.txt as repository@digest, without tags.
# A caller checking an earlier release may allow the old two-image layout.
set -euo pipefail

images="${1:?expected images.txt}"
for name in coral coral-web coral-run-executor; do
  repo="ghcr.io/withcoral/$name"
  if [[ "$name" == coral-run-executor && "${2:-}" == --allow-legacy ]] &&
    ! grep -qF "$repo" "$images"; then
    continue
  fi
  line="$(grep -E "^ghcr\.io/withcoral/${name}:" "$images" || true)"
  if [[ "$line" == *$'\n'* || ! "$line" =~ ^[^:]+:[^@[:space:]]+@sha256:[0-9a-f]{64}$ ]]; then
    echo "images.txt must pin $repo once, by tag and digest" >&2
    exit 1
  fi
  echo "${repo}@${line##*@}"
done
