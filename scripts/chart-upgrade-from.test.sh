#!/usr/bin/env bash
# Tries each case scripts/chart-upgrade-from.sh must judge, one at a time, in
# a throwaway repository of release tags, with a stand-in `helm` that knows
# which charts GHCR holds. It runs this checkout's script, so an uncommitted
# change to it is what gets tested.
#
#   scripts/chart-upgrade-from.test.sh
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
repo="$work/repo"
script="$work/chart-upgrade-from.sh"
cp scripts/chart-upgrade-from.sh "$script"

# The stand-in helm: `helm show chart oci://... --version V` finds V when
# $work/published lists it, and fails as GHCR does for a version it does not
# hold when $work/missing does: denied while no chart was ever published,
# manifest unknown after. Otherwise it fails as a registry that is down.
mkdir "$work/bin"
cat >"$work/bin/helm" <<'EOF'
#!/usr/bin/env bash
version="${*: -1}"
if grep -qx "$version" "$STAND_IN/published" 2>/dev/null; then
  echo "name: coral"
elif grep -qx "$version" "$STAND_IN/missing" 2>/dev/null; then
  if grep -q . "$STAND_IN/published"; then
    echo "Error: ... response status code 404: manifest unknown: manifest unknown" >&2
  else
    echo "Error: ... response status code 403: denied: requested access to the resource is denied" >&2
  fi
  exit 1
else
  echo "Error: failed to do request: connection refused" >&2
  exit 1
fi
EOF
chmod +x "$work/bin/helm"

git init --quiet "$repo"
# release TAG [chart]: commits a release, with the chart when asked, and tags it.
release() {
  if [[ "${2:-}" == chart ]]; then
    mkdir -p "$repo/charts/coral"
    echo "name: coral" >"$repo/charts/coral/Chart.yaml"
    git -C "$repo" add charts
  fi
  git -C "$repo" -c user.name=test -c user.email=test@example.invalid \
    -c commit.gpgsign=false -c core.hooksPath=/dev/null \
    commit --quiet --allow-empty -m "$1"
  git -C "$repo" tag "$1"
}
release v1.9.0
release v1.10.0
release v1.11.0 chart
release v1.12.0-beta.1
release v1.12.0
release v1.13.0-beta.1
release v1.13.0

failures=0

# expect NAME TAG PUBLISHED MISSING OUT: with the charts PUBLISHED and
# MISSING (space-separated versions) in GHCR, the script given TAG prints
# OUT. An OUT of "fails: TEXT" expects a failure that prints TEXT.
expect() {
  local name="$1" tag="$2" out status
  printf '%s\n' $3 >"$work/published"
  printf '%s\n' $4 >"$work/missing"
  set +e
  out="$(cd "$repo" && STAND_IN="$work" PATH="$work/bin:$PATH" bash "$script" "$tag" 2>&1)"
  status=$?
  set -e
  if [[ "$5" == "fails: "* ]]; then
    [[ $status -ne 0 && "$out" == *"${5#fails: }"* ]] && ok=1 || ok=0
  else
    [[ $status -eq 0 && "$out" == "$5" ]] && ok=1 || ok=0
  fi
  if [[ $ok -eq 1 ]]; then
    echo "ok: $name"
  else
    echo "FAIL: $name (exit $status)" >&2
    echo "$out" >&2
    failures=1
  fi
}

expect 'the first release with a chart skips' v1.11.0 '1.11.0' '' ''
expect 'the newest stable release before' v1.13.0 '1.11.0 1.12.0' '' '1.12.0'
expect 'a beta upgrades from the stable release before it' v1.13.0-beta.1 '1.11.0 1.12.0' '' '1.12.0'
expect 'a release whose chart was never published is passed over' v1.13.0 '1.11.0' '1.12.0' '1.11.0'
expect 'a denied read fails, though the package may not exist' v1.13.0 '' '1.11.0 1.12.0' 'fails: denied'
expect 'a registry that does not answer fails' v1.13.0 '' '' 'fails: connection refused'
expect 'a tag that names no commit fails' v9.9.9 '' '' 'fails: v9.9.9 names no commit'

exit "$failures"
