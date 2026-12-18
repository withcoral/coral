#!/usr/bin/env bash
# Fails when an image has a critical vulnerability that has a fix. AWS
# Marketplace scans each version that Coral lists and does not show us what it
# finds, so Coral runs its own gate. A finding with no fix yet does not fail:
# nothing in the image can remove it. Trivy sees the image's packages, not
# the npm packages that coral-web's server.mjs bundles.
#
# CI's images job, the daily dependency check and the release run it. Trivy's
# database comes from a registry on each CI run, so a registry outage fails
# the scan as a finding would.
#
# Each argument is an image. One that the container engine holds, such as
# coral:local from `make docker-build`, is scanned from a saved copy; any other
# is read from its registry. TRIVY_USERNAME and TRIVY_PASSWORD, when set, sign
# in to the registry.
#
#   scripts/scan-images.sh coral:local coral-web:local coral-run-executor:local
#   scripts/scan-images.sh ghcr.io/withcoral/coral:1.18.0
#
# Trivy runs from an image pinned by digest. Change the pin only to a release
# that Aqua Security has not withdrawn.
set -euo pipefail

trivy=ghcr.io/aquasecurity/trivy:0.69.3@sha256:bcc376de8d77cfe086a917230e818dc9f8528e3c852f7b1aff648949b6258d1c
engine="${CONTAINER_ENGINE:-$(command -v docker >/dev/null 2>&1 && echo docker || echo podman)}"

if (($# == 0)); then
  echo "usage: $0 IMAGE..." >&2
  exit 2
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failed=()
for image in "$@"; do
  echo "== $image"
  trivy_run=(run --rm -e TRIVY_USERNAME -e TRIVY_PASSWORD
    # A volume, not a host folder, so the database Trivy downloads keeps
    # between runs with no root-owned files on the host.
    -v coral-trivy-cache:/root/.cache/trivy)
  if "$engine" image inspect "$image" >/dev/null 2>&1; then
    "$engine" image save --output "$work/image.tar" "$image"
    # Z relabels the archive, so that Podman on an SELinux host can read it.
    trivy_run+=(-v "$work/image.tar:/image.tar:ro,Z" "$trivy" image --input /image.tar)
  else
    trivy_run+=("$trivy" image "$image")
  fi
  if ! "$engine" "${trivy_run[@]}" --quiet --scanners vuln --severity CRITICAL \
    --ignore-unfixed --exit-code 1 --format table; then
    failed+=("$image")
  fi
  rm -f "$work/image.tar"
done

if ((${#failed[@]})); then
  echo "Fixable critical vulnerabilities, or a scan that did not finish, in: ${failed[*]}" >&2
  echo "Update the package that has the finding, or drop it from the image." >&2
  exit 1
fi
echo "No fixable critical vulnerabilities in: $*"
