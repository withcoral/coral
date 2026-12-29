#!/usr/bin/env bash
# Tries each case scripts/publish-staging.sh must handle, against a throwaway
# repository and stand-in `docker`, `cosign` and `gh` adapters on PATH.
#
#   scripts/publish-staging.test.sh
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
script="$root/scripts/publish-staging.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir "$work/bin" "$work/repo"

cat >"$work/bin/docker" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
echo "docker $*" >>"$CALL_LOG"
if [[ "${1:-}" == buildx && "${2:-}" == build ]]; then
  metadata=""
  for arg in "$@"; do
    if [[ "${prev:-}" == "--metadata-file" ]]; then metadata="$arg"; fi
    prev="$arg"
  done
  case "$*" in
    *name=ghcr.io/withcoral/coral-staging,*|*name=ghcr.io/withcoral/coral,*) digest=$FAKE_CORAL_DIGEST ;;
    *name=ghcr.io/withcoral/coral-web-staging,*|*name=ghcr.io/withcoral/coral-web,*) digest=$FAKE_REEF_DIGEST ;;
    *name=ghcr.io/withcoral/coral-run-executor-staging,*|*name=ghcr.io/withcoral/coral-run-executor,*) digest=$FAKE_EXECUTOR_DIGEST ;;
    *) echo "Unexpected image: $*" >&2; exit 1 ;;
  esac
  if [[ -n "${DOCKER_BUILD_FAIL:-}" && "$*" == *"$DOCKER_BUILD_FAIL"* ]]; then
    echo "docker stand-in: build failed" >&2
    exit 1
  fi
  printf '{"containerimage.digest":"%s"}\n' "$digest" >"$metadata"
  exit 0
fi
if [[ "$1 $2 $3" == "buildx imagetools create" ]]; then
  exit 0
fi
if [[ "${1:-}" == buildx && "${2:-}" == imagetools && "${3:-}" == inspect && "${4:-}" == --raw ]]; then
  ref="${5:-}"
  manifest="$(awk -v ref="$ref" '$1 == ref { print $2 }' "$MANIFEST_TABLE")"
  if [[ -z "$manifest" ]]; then
    echo "docker stand-in: no manifest for $ref" >&2
    exit 1
  fi
  printf '%s' "$manifest"
  exit 0
fi
echo "docker stand-in: unexpected arguments: $*" >&2
exit 2
EOF

cat >"$work/bin/cosign" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
echo "cosign $*" >>"$CALL_LOG"
if [[ -n "${COSIGN_FAIL:-}" && "${1:-}" == "$COSIGN_FAIL" ]]; then
  echo "cosign stand-in: ${COSIGN_FAIL} failed" >&2
  exit 1
fi
EOF

cat >"$work/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ -z "${GH_TOKEN:-}" ]]; then
  echo "gh stand-in: GH_TOKEN must be passed to gh" >&2
  exit 1
fi
echo "gh $*" >>"$CALL_LOG"
EOF

cat >"$work/bin/oras" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
echo "oras $*" >>"$CALL_LOG"
[[ "$1" == push && " $* " == *" --export-manifest index.json "* ]]
[[ "$*" == *"ghcr.io/withcoral/coral-staging:release-sha-"* ]]
[[ "$(cat release.json)" == "$RELEASE_MANIFEST" ]]
[[ "$*" == *"coral.tgz:application/vnd.cncf.helm.chart.content.v1.tar+gzip"* ]]
[[ "$(cat coral.tgz)" == chart ]]
printf 'test-oci-manifest' >index.json
EOF
chmod +x "$work/bin/oras"
chmod +x "$work/bin/docker" "$work/bin/cosign" "$work/bin/gh"

sha256_hex() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum | cut -d' ' -f1
  else
    shasum -a 256 | cut -d' ' -f1
  fi
}

digest_of() { printf 'sha256:%s' "$(printf '%s' "$1" | sha256_hex)"; }

git init --quiet "$work/repo"
printf chart > "$work/repo/coral.tgz"
chart_digest="$(digest_of chart)"
cat >"$work/repo/Cargo.toml" <<'EOF'
[workspace]
members = ["crates/coral"]

[workspace.package]
edition = "2024"
version = "1.15.0" # x-release-please-version
license = "Apache-2.0"
EOF
git -C "$work/repo" add Cargo.toml
git -C "$work/repo" -c user.name=test -c user.email=test@example.invalid \
  -c commit.gpgsign=false -c core.hooksPath=/dev/null \
  commit --quiet -m "initial"
short_git_sha="$(git -C "$work/repo" rev-parse --short HEAD)"
commit_sha="$(git -C "$work/repo" rev-parse HEAD)"
expected_version="1.15.0-main.${commit_sha:0:7}"
coral_manifest="coral-staging-manifest"
reef_manifest="coral-web-staging-manifest"
executor_manifest="coral-run-executor-staging-manifest"
coral_digest="$(digest_of "$coral_manifest")"
reef_digest="$(digest_of "$reef_manifest")"
executor_digest="$(digest_of "$executor_manifest")"

reset_manifests() {
  cat >"$work/manifests" <<EOF
ghcr.io/withcoral/coral-staging:sha-${commit_sha} ${coral_manifest}
ghcr.io/withcoral/coral-web-staging:sha-${commit_sha} ${reef_manifest}
ghcr.io/withcoral/coral-run-executor-staging:sha-${commit_sha} ${executor_manifest}
EOF
}
reset_manifests

export CALL_LOG="$work/calls.log"
export MANIFEST_TABLE="$work/manifests"
export FAKE_CORAL_DIGEST="$coral_digest"
export FAKE_REEF_DIGEST="$reef_digest"
export FAKE_EXECUTOR_DIGEST="$executor_digest"
summary="$work/summary.md"

mkdir "$work/repo/scripts"
cp "$root/scripts/release-manifest.sh" "$root/scripts/staging-version.sh" "$work/repo/scripts/"
build_images() (
  cd "$work/repo"
  export PATH="$work/bin:$PATH" RUNNER_TEMP="$work" GITHUB_OUTPUT="$work/output" COMMIT_SHA="$commit_sha"
  : >"$CALL_LOG"
  : >"$GITHUB_OUTPUT"
  "$root/scripts/build-images.sh" "$1"
)

(
  cd "$work/repo"
  cp Cargo.toml ../stable.toml
  sed 's/1.15.0/1.15.0-rc-1.2/' ../stable.toml >Cargo.toml
  [[ "$(scripts/staging-version.sh "$commit_sha")" == "$expected_version" ]]
  mv ../stable.toml Cargo.toml
)
build_images staging
[[ $(grep -c '^docker buildx build .*push-by-digest=true' "$CALL_LOG") == 3 ]]
! grep -Eq -- 'CORAL_RELEASE_BUILD|--tag |--annotation |name=ghcr.io/withcoral/coral(-web|-run-executor)?,' "$CALL_LOG" || exit 1
grep -qF -- "--build-arg CORAL_GIT_SHA=$short_git_sha" "$CALL_LOG"
grep -qF -- "--build-arg CORAL_WEB_VERSION=$expected_version" "$CALL_LOG"
grep -qF -- "--build-arg CORAL_WEB_REVISION=$commit_sha" "$CALL_LOG"
grep -qF -- '--target run-executor' "$CALL_LOG"
manifest="$(sed -n 's/^manifest=//p' "$work/output")"
manifest_digest="$(digest_of test-oci-manifest)"
jq -e --arg revision "$expected_version" --arg commit "$commit_sha" \
  --arg chart "$chart_digest" --arg coral "$coral_digest" --arg web "$reef_digest" --arg executor "$executor_digest" \
  '. == {schema:1, chart:$chart, revision:$revision,commit:$commit,images:{coral:$coral,"coral-web":$web,"coral-run-executor":$executor}}' <<<"$manifest" >/dev/null
if DOCKER_BUILD_FAIL=coral-run-executor-staging build_images staging 2>"$work/error"; then exit 1; fi
grep -qF 'docker stand-in: build failed' "$work/error"
if CORAL_RELEASE_BUILD=1 build_images staging 2>"$work/error"; then exit 1; fi
grep -qF 'CORAL_RELEASE_BUILD must be unset' "$work/error"
CORAL_RELEASE_BUILD=1 CORAL_RELEASE_DATE=2026-12-01 TAG_NAME=v1.15.0 build_images release
[[ $(grep -c 'CORAL_RELEASE_BUILD=1 .*CORAL_RELEASE_DATE=2026-12-01' "$CALL_LOG") == 2 ]]
[[ $(grep -c 'index:org.opencontainers.image.description=' "$CALL_LOG") == 3 ]]
! grep -Eq -- '-staging|--tag ' "$CALL_LOG" || exit 1
release="$(sed -n 's/^manifest=//p' "$work/output")"
jq -e '.revision == "1.15.0"' <<<"$release" >/dev/null
pins="$(printf 'ghcr.io/withcoral/%s:1.15.0\n' coral coral-web coral-run-executor)"
envoy="docker.io/envoyproxy/envoy@$coral_digest"
images="$(printf '%s\n' "$pins" "$envoy" | RELEASE_MANIFEST="$release" "$root/scripts/release-manifest.sh" release images)"
grep -qxF "ghcr.io/withcoral/coral-run-executor:1.15.0@$executor_digest" <<<"$images"
grep -qxF "$envoy" <<<"$images"
if RELEASE_MANIFEST="$release" "$root/scripts/release-manifest.sh" release images <<<"$envoy" 2>"$work/error"; then exit 1; fi
grep -qF 'missing Coral image' "$work/error"
echo "ok: Staging and release builds emit three untagged digests with separate build flags"

# run_publish [ENV...] -- [ARG...]: runs publish-staging.sh in $work/repo with a
# clean Staging environment, resetting CALL_LOG and GITHUB_STEP_SUMMARY first.
run_publish() {
  local env_args=()
  while [[ "${1:-}" != "--" ]]; do
    env_args+=("$1")
    shift
  done
  shift
  : >"$CALL_LOG"
  : >"$summary"
  (
    cd "$work/repo" &&
      env -u CORAL_RELEASE_BUILD -u CORAL_CLOUD_DISPATCH_APP_ID -u GH_TOKEN -u COSIGN_FAIL -u DOCKER_BUILD_FAIL \
        RELEASE_MANIFEST="$manifest" \
        ${env_args[@]+"${env_args[@]}"} \
        PATH="$work/bin:$PATH" \
        RUNNER_TEMP="$work" \
        GITHUB_STEP_SUMMARY="$summary" \
        bash "$script" "$@" 2>&1
  )
}

assert_published_and_signed() {
  local calls="$1"
  if grep -qF 'docker buildx build' <<<"$calls"; then echo 'promotion rebuilt an image' >&2; exit 1; fi
  grep -qF "imagetools create --tag ghcr.io/withcoral/coral-staging:sha-$commit_sha ghcr.io/withcoral/coral-staging@$coral_digest" <<<"$calls"
  grep -qF "imagetools create --tag ghcr.io/withcoral/coral-web-staging:sha-$commit_sha ghcr.io/withcoral/coral-web-staging@$reef_digest" <<<"$calls"
  grep -qF "imagetools create --tag ghcr.io/withcoral/coral-run-executor-staging:sha-$commit_sha ghcr.io/withcoral/coral-run-executor-staging@$executor_digest" <<<"$calls"
  if grep -qE 'CORAL_RELEASE_BUILD|:latest|ghcr\.io/withcoral/coral(-web|-run-executor)?[:@ ]' <<<"$calls"; then
    echo "FAIL: unexpected production repository, :latest tag, or CORAL_RELEASE_BUILD in calls:" >&2
    echo "$calls" >&2
    exit 1
  fi
  grep -qF "cosign sign --yes ghcr.io/withcoral/coral-staging@${coral_digest}" <<<"$calls"
  grep -qF "cosign sign --yes ghcr.io/withcoral/coral-web-staging@${reef_digest}" <<<"$calls"
  grep -qF "cosign sign --yes ghcr.io/withcoral/coral-run-executor-staging@${executor_digest}" <<<"$calls"
  grep -qF "cosign verify --certificate-identity https://github.com/withcoral/coral/.github/workflows/ci.yml@refs/heads/main --certificate-oidc-issuer https://token.actions.githubusercontent.com ghcr.io/withcoral/coral-staging@${coral_digest}" <<<"$calls"
  grep -qF "cosign verify --certificate-identity https://github.com/withcoral/coral/.github/workflows/ci.yml@refs/heads/main --certificate-oidc-issuer https://token.actions.githubusercontent.com ghcr.io/withcoral/coral-web-staging@${reef_digest}" <<<"$calls"
  grep -qF "cosign verify --certificate-identity https://github.com/withcoral/coral/.github/workflows/ci.yml@refs/heads/main --certificate-oidc-issuer https://token.actions.githubusercontent.com ghcr.io/withcoral/coral-run-executor-staging@${executor_digest}" <<<"$calls"
  grep -qF "cosign sign --yes ghcr.io/withcoral/coral-staging@$manifest_digest" <<<"$calls"
  grep -qF "$manifest_digest" "$summary"
  grep -qF "$commit_sha" "$summary"
  grep -qF "$expected_version" "$summary"
  grep -qF "$coral_digest" "$summary"
  grep -qF "$reef_digest" "$summary"
  grep -qF "$executor_digest" "$summary"
}

out="$(run_publish -- "$commit_sha")"
assert_published_and_signed "$(cat "$CALL_LOG")"
grep -q '::notice' <<<"$out"
grep -q 'CORAL_CLOUD_DISPATCH_APP_ID' <<<"$out"
grep -q 'skipped (`CORAL_CLOUD_DISPATCH_APP_ID` is not configured yet)' "$summary"
if grep -q '^gh ' "$CALL_LOG"; then
  echo "FAIL: gh must not run when CORAL_CLOUD_DISPATCH_APP_ID is unset" >&2
  exit 1
fi
echo "ok: publishes and signs Staging images and skips dispatch when CORAL_CLOUD_DISPATCH_APP_ID is unset"

out="$(run_publish CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_short_lived_installation_token -- "$commit_sha")"
assert_published_and_signed "$(cat "$CALL_LOG")"
if grep -q '::notice' <<<"$out"; then
  echo "FAIL: must not emit unset-app-id notice when CORAL_CLOUD_DISPATCH_APP_ID is set" >&2
  echo "$out" >&2
  exit 1
fi
grep -qxF "gh workflow run deploy-coral-staging.yml --repo withcoral/coral-cloud --ref main -f manifest_digest=$manifest_digest" "$CALL_LOG"
grep -q 'dispatched `deploy-coral-staging.yml`' "$summary"
echo "ok: dispatches deploy-coral-staging.yml on withcoral/coral-cloud when CORAL_CLOUD_DISPATCH_APP_ID is set"

# refuse_before NAME FORBIDDEN_TOOLS_REGEX TEXT [ENV...] -- [ARG...]: fails with
# TEXT before any matching tool runs.
refuse_before() {
  local name="$1" forbidden="$2" text="$3" out status
  shift 3
  set +e
  out="$(run_publish "$@")"
  status=$?
  set -e
  if [[ $status -ne 0 && "$out" == *"$text"* ]] && ! grep -qE "$forbidden" "$CALL_LOG"; then
    echo "ok: $name"
  else
    echo "FAIL: $name (exit $status)" >&2
    printf 'output:\n%s\ncalls:\n%s\n' "$out" "$(cat "$CALL_LOG")" >&2
    exit 1
  fi
}

# refuse_preflight NAME TEXT [ENV...] -- [ARG...]: fails with TEXT and makes no
# external tool calls.
refuse_preflight() {
  local name="$1" text="$2"
  shift 2
  refuse_before "$name" '.' "$text" "$@"
}

other_sha="0000000000000000000000000000000000000000"
[[ "$other_sha" != "$commit_sha" ]] || other_sha="1111111111111111111111111111111111111111"

refuse_preflight 'no arguments' 'Usage:' --
refuse_preflight 'short commit SHA' '40-character lowercase hex commit SHA' -- '60cca5a'
refuse_preflight 'uppercase commit SHA' '40-character lowercase hex commit SHA' -- '60CCA5A1234567890ABCDEF1234567890ABCDEF0'
refuse_preflight 'COMMIT_SHA does not match checked-out HEAD' 'does not match COMMIT_SHA' -- "$other_sha"
refuse_preflight 'CORAL_RELEASE_BUILD set' 'CORAL_RELEASE_BUILD must be unset' CORAL_RELEASE_BUILD=1 -- "$commit_sha"
refuse_preflight 'CORAL_CLOUD_DISPATCH_APP_ID set without GH_TOKEN' 'GH_TOKEN is required' CORAL_CLOUD_DISPATCH_APP_ID=123456 -- "$commit_sha"

cp "$work/repo/Cargo.toml" "$work/Cargo.toml.bak"
printf '[workspace]\nmembers = []\n' >"$work/repo/Cargo.toml"
refuse_preflight 'missing [workspace.package].version' '[workspace.package].version' -- "$commit_sha"
mv "$work/Cargo.toml.bak" "$work/repo/Cargo.toml"

printf 'ghcr.io/withcoral/coral-staging:sha-%s wrong-manifest\n' "$commit_sha" >"$work/manifests"
refuse_before 'refuses dispatch when the tag differs from the signed digest' '^gh ' 'resolves to' \
  CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_token -- "$commit_sha"

reset_manifests
refuse_preflight 'missing chart' 'Invalid release manifest' RELEASE_MANIFEST="$(jq -c 'del(.chart)' <<<"$manifest")" -- "$commit_sha"
refuse_preflight 'changed chart' 'Chart does not match' RELEASE_MANIFEST="$(jq -c '.chart=.images.coral' <<<"$manifest")" -- "$commit_sha"
refuse_preflight 'missing digest' 'Invalid release manifest' RELEASE_MANIFEST="$(jq -c 'del(.images.coral)' <<<"$manifest")" -- "$commit_sha"
refuse_preflight 'malformed digest' 'Invalid release manifest' RELEASE_MANIFEST="$(jq -c '.images.coral="wrong"' <<<"$manifest")" -- "$commit_sha"
refuse_preflight 'unknown repository' 'Invalid release manifest' RELEASE_MANIFEST="$(jq -c '.images.other=.images.coral' <<<"$manifest")" -- "$commit_sha"
refuse_preflight 'other build' 'does not match the checkout' RELEASE_MANIFEST="$release" -- "$commit_sha"

refuse_before 'refuses to dispatch when cosign verification fails' '^gh ' 'cosign stand-in: verify failed' \
  COSIGN_FAIL=verify CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_token -- "$commit_sha"

# A release fetched for Marketplace must have the tag's signer, commit and
# revision. Substituting either the index or the document must fail closed.
cat >"$work/bin/crane" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
case "$1 $2" in
  # Both tags resolve so a mismatched revision reaches the signed document check.
  "digest ghcr.io/withcoral/coral:release-1.15."[01]) echo "$INDEX_DIGEST" ;;
  "manifest ghcr.io/withcoral/coral@$INDEX_DIGEST") printf '%s' "$INDEX" ;;
  "blob ghcr.io/withcoral/coral@$PAYLOAD_DIGEST") printf '%s' "$PAYLOAD" ;;
  *) exit 2 ;;
esac
STUB
chmod +x "$work/bin/crane"
media=application/vnd.withcoral.release.v1+json
payload_digest="$(digest_of "$release")"
index="$(jq -cn --arg chart "$chart_digest" --arg media "$media" --arg digest "$payload_digest" --argjson size "${#release}" \
  '{schemaVersion:2,artifactType:$media,layers:[{mediaType:$media,digest:$digest,size:$size},{mediaType:"application/vnd.cncf.helm.chart.content.v1.tar+gzip",digest:$chart,size:5}]}')"
index_digest="$(digest_of "$index")"
fetch_release() {
  env PATH="$work/bin:$PATH" CORAL_CHART_PATH="$work/repo/coral.tgz" SIGNER_IDENTITY=release-identity SIGNER_ISSUER=issuer \
    INDEX_DIGEST="$index_digest" INDEX="$index" PAYLOAD_DIGEST="$payload_digest" PAYLOAD="$release" \
    VERSION=1.15.0 COMMIT_SHA="$commit_sha" "$@" "$root/scripts/release-manifest.sh" release fetch
}
[[ "$(fetch_release)" == "$release" ]]
grep -qxF "cosign verify --certificate-identity release-identity --certificate-oidc-issuer issuer ghcr.io/withcoral/coral@$index_digest" "$CALL_LOG"
for change in "CORAL_CHART_PATH=$work/repo/Cargo.toml" "COMMIT_SHA=$other_sha" "COSIGN_FAIL=verify" "INDEX={}" "PAYLOAD={}" "VERSION=1.15.1"; do
  if fetch_release "$change" >"$work/out" 2>"$work/error"; then
    echo "Accepted an invalid release with $change" >&2
    exit 1
  fi
  [[ ! -s "$work/out" ]]
done
# The signed index and payload hashes are valid in every case. Only the
# declared size is wrong, including an oversized but valid JSON document.
for declared in "$((${#release} - 1))" "$((${#release} + 1))" "1.5" "16384"; do
  payload="$release"
  if [[ "$declared" == 16384 ]]; then
    printf -v payload '%-16385s' "$release"
  fi
  pin="$(digest_of "$payload")"
  wrong_size="$(jq -c --arg pin "$pin" --argjson size "$declared" \
    '.layers[0] += {digest:$pin, size:$size}' <<<"$index")"
  if fetch_release "INDEX_DIGEST=$(digest_of "$wrong_size")" "INDEX=$wrong_size" \
    "PAYLOAD_DIGEST=$pin" "PAYLOAD=$payload" >"$work/out" 2>"$work/error"; then
    echo "Accepted a document of ${#payload} bytes declared as $declared" >&2
    exit 1
  fi
  [[ ! -s "$work/out" ]]
done
echo "ok: Marketplace verifies the exact signed release before using its image digests"
