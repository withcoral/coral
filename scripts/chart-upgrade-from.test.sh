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

# The stand-ins. `gh release view vV ...` lists images.txt when
# $work/shipped lists V, answers "release not found" when $work/unreleased
# does, lists other assets otherwise, and fails as GitHub does when it is
# down if $work/gh-down exists. `helm show chart oci://... --version V`
# finds V when $work/published lists it, and otherwise fails as GHCR does for
# a package that it does not hold or that we cannot read.
mkdir "$work/bin"
cat >"$work/bin/gh" <<'EOF'
#!/usr/bin/env bash
version="${3#v}"
if [[ -e "$STAND_IN/gh-down" ]]; then
  echo "HTTP 502: Bad Gateway" >&2
  exit 1
elif grep -qx "$version" "$STAND_IN/shipped" 2>/dev/null; then
  printf '%s\n' coral-linux.tar.gz images.txt
elif grep -qx "$version" "$STAND_IN/unreleased" 2>/dev/null; then
  echo "release not found" >&2
  exit 1
else
  echo coral-linux.tar.gz
fi
EOF
cat >"$work/bin/helm" <<'EOF'
#!/usr/bin/env bash
version="${*: -1}"
if grep -qx "$version" "$STAND_IN/published" 2>/dev/null; then
  echo "name: coral"
else
  echo "Error: ... response status code 403: denied: requested access to the resource is denied" >&2
  exit 1
fi
EOF
chmod +x "$work/bin/gh" "$work/bin/helm"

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

# expect NAME TAG SHIPPED PUBLISHED OUT: with the releases SHIPPED
# (space-separated versions) carrying images.txt and the charts PUBLISHED in
# GHCR, the script given TAG prints OUT. An OUT of "fails: TEXT" expects a
# failure that prints TEXT. A case that needs $work/unreleased or
# $work/gh-down writes it first; expect removes both after each case.
expect() {
  local name="$1" tag="$2" out status
  printf '%s\n' $3 >"$work/shipped"
  printf '%s\n' $4 >"$work/published"
  set +e
  out="$(cd "$repo" && STAND_IN="$work" PATH="$work/bin:$PATH" bash "$script" "$tag" 2>&1)"
  status=$?
  set -e
  rm -f "$work/unreleased" "$work/gh-down"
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

expect 'the first release with a chart skips' v1.11.0 '' '' ''
expect 'the newest stable release before' v1.13.0 '1.11.0 1.12.0' '1.11.0 1.12.0' '1.12.0'
expect 'a beta upgrades from the stable release before it' v1.13.0-beta.1 '1.11.0 1.12.0' '1.11.0 1.12.0' '1.12.0'
expect 'a release that never shipped its chart is passed over' v1.13.0 '1.11.0' '1.11.0' '1.11.0'
expect 'with none shipped the gate skips, though GHCR denies each read' v1.13.0 '' '' ''
echo 1.12.0 >"$work/unreleased"
expect 'a tag with no GitHub release is passed over' v1.13.0 '1.11.0' '1.11.0' '1.11.0'
expect 'a shipped chart that GHCR does not serve fails' v1.13.0 '1.11.0 1.12.0' '1.11.0' 'fails: v1.12.0 shipped its chart, but GHCR did not serve it'
touch "$work/gh-down"
expect 'GitHub that does not answer fails' v1.13.0 '1.11.0' '1.11.0' 'fails: 502'
expect 'a tag that names no commit fails' v9.9.9 '' '' 'fails: v9.9.9 names no commit'

exit "$failures"
