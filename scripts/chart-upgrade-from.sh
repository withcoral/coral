#!/usr/bin/env bash
# Prints the version of the chart that release TAG's upgrade gate starts
# from: the newest stable release before TAG that shipped its chart. Prints
# nothing when there is none, as for the chart's first release, and the gate
# then skips.
#
# A release ships its chart when its run pushes and signs it, and the step
# after attaches images.txt to its GitHub Release. A release without
# images.txt never shipped one: its run stopped first, as 1.12.0's did. GHCR
# cannot tell us, since it denies a package that does not exist as it denies
# one we cannot read. A release that shipped its chart must serve it, so any
# other answer, from GitHub or GHCR, fails, and an outage or a denied read
# cannot skip the gate.
#
# Usage: scripts/chart-upgrade-from.sh TAG
#
# Needs helm, gh signed in to the repository (GH_TOKEN, GH_REPO) and TAG's
# history with its tags.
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

for tool in helm gh; do
  if ! command -v "$tool" >/dev/null; then
    echo "chart-upgrade-from: needs $tool on PATH" >&2
    exit 1
  fi
done

chart='oci://ghcr.io/withcoral/charts/coral'
# Stable releases only, newest first: a pre-release is not a customer's.
for release in $(git tag --merged "$tag" --list 'v[0-9]*' --sort=-version:refname |
  grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | grep -vx "$tag"); do
  git cat-file -e "$release:charts/coral/Chart.yaml" 2>/dev/null || continue
  if ! assets="$(gh release view "$release" --json assets --jq '.assets[].name' 2>&1)"; then
    [[ "$assets" == *"release not found"* ]] && continue
    echo "chart-upgrade-from: GitHub did not answer for $release: $assets" >&2
    exit 1
  fi
  grep -qx images.txt <<<"$assets" || continue
  version="${release#v}"
  if ! errors="$(helm show chart "$chart" --version "$version" 2>&1 >/dev/null)"; then
    echo "chart-upgrade-from: $release shipped its chart, but GHCR did not serve it: $errors" >&2
    exit 1
  fi
  echo "$version"
  exit 0
done
