#!/usr/bin/env bash
# Prints the version of the chart that release TAG's upgrade gate starts
# from: the newest stable release before TAG whose chart GHCR holds. Prints
# nothing when there is none, as for the chart's first release, and the gate
# then skips. A release before the chart existed holds none, and one whose
# chart GHCR does not hold never shipped it. Any other answer fails, so that
# an outage or a denied read cannot skip the gate.
#
# Usage: scripts/chart-upgrade-from.sh TAG
#
# Needs helm and TAG's history with its tags.
set -euo pipefail

[[ $# -eq 1 ]] || {
  echo "Usage: $0 TAG" >&2
  exit 2
}
tag="$1"
if ! git rev-parse --verify --quiet "$tag^{commit}" >/dev/null; then
  echo "chart-upgrade-from: $tag names no commit; fetch the tags" >&2
  exit 1
fi

if ! command -v helm >/dev/null; then
  echo "chart-upgrade-from: needs helm on PATH" >&2
  exit 1
fi

chart='oci://ghcr.io/withcoral/charts/coral'
# Stable releases only, newest first: a pre-release is not a customer's.
for release in $(git tag --merged "$tag" --list 'v[0-9]*' --sort=-version:refname |
  grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | grep -vx "$tag"); do
  git cat-file -e "$release:charts/coral/Chart.yaml" 2>/dev/null || continue
  version="${release#v}"
  if errors="$(helm show chart "$chart" --version "$version" 2>&1 >/dev/null)"; then
    echo "$version"
    exit 0
  fi
  # GHCR finds no manifest for a version that the package does not hold. It
  # also denies a package that does not exist yet, but as it denies one it
  # cannot read, a denial fails.
  if [[ "$errors" != *"404: manifest unknown"* ]]; then
    echo "chart-upgrade-from: GHCR did not answer for $version: $errors" >&2
    exit 1
  fi
done
