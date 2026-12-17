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
  tag=""
  prev=""
  for arg in "$@"; do
    if [[ "$prev" == "--metadata-file" ]]; then metadata="$arg"; fi
    if [[ "$prev" == "--tag" ]]; then tag="$arg"; fi
    prev="$arg"
  done
  if [[ -n "${DOCKER_BUILD_FAIL:-}" && "$tag" == *"$DOCKER_BUILD_FAIL"* ]]; then
    echo "docker stand-in: build failed for $tag" >&2
    exit 1
  fi
  if [[ "$tag" == ghcr.io/withcoral/coral-staging:* ]]; then
    printf '{"containerimage.digest":"%s"}\n' "$FAKE_CORAL_DIGEST" >"$metadata"
  elif [[ "$tag" == ghcr.io/withcoral/coral-web-staging:* ]]; then
    printf '{"containerimage.digest":"%s"}\n' "$FAKE_REEF_DIGEST" >"$metadata"
  elif [[ "$tag" == ghcr.io/withcoral/coral-run-executor-staging:* ]]; then
    printf '{"containerimage.digest":"%s"}\n' "$FAKE_EXECUTOR_DIGEST" >"$metadata"
  else
    echo "docker stand-in: unexpected image tag: $tag" >&2
    exit 1
  fi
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
        ${env_args[@]+"${env_args[@]}"} \
        PATH="$work/bin:$PATH" \
        RUNNER_TEMP="$work" \
        GITHUB_STEP_SUMMARY="$summary" \
        bash "$script" "$@" 2>&1
  )
}

assert_published_and_signed() {
  local calls="$1"
  grep -qF "docker buildx build" <<<"$calls"
  grep -qF -- "--platform linux/amd64" <<<"$calls"
  grep -qF -- "--build-arg CORAL_GIT_SHA=${short_git_sha}" <<<"$calls"
  grep -qF -- "--tag ghcr.io/withcoral/coral-staging:sha-${commit_sha}" <<<"$calls"
  grep -qF -- "--build-arg CORAL_WEB_VERSION=${expected_version}" <<<"$calls"
  grep -qF -- "--build-arg CORAL_WEB_REVISION=${commit_sha}" <<<"$calls"
  grep -qF -- "--tag ghcr.io/withcoral/coral-web-staging:sha-${commit_sha}" <<<"$calls"
  grep -qF -- "--tag ghcr.io/withcoral/coral-run-executor-staging:sha-${commit_sha}" <<<"$calls"
  grep -qF -- "--target run-executor" <<<"$calls"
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
grep -qF "gh workflow run deploy-coral-staging.yml --repo withcoral/coral-cloud --ref main -f commit_sha=${commit_sha} -f coral_version=${expected_version} -f coral_digest=${coral_digest} -f reef_digest=${reef_digest} -f executor_digest=${executor_digest}" "$CALL_LOG"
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
refuse_before 'refuses when pushed tag resolves to an unexpected digest' '^(cosign|gh) ' 'resolves to' \
  CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_token -- "$commit_sha"

reset_manifests
refuse_before 'stops immediately when docker buildx build fails' \
  '^(docker buildx imagetools inspect --raw ghcr\.io/withcoral/coral-web-staging:|cosign |gh )' \
  'docker stand-in: build failed' \
  DOCKER_BUILD_FAIL=coral-web-staging CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_token -- "$commit_sha"

refuse_before 'refuses to dispatch when cosign verification fails' '^gh ' 'cosign stand-in: verify failed' \
  COSIGN_FAIL=verify CORAL_CLOUD_DISPATCH_APP_ID=123456 GH_TOKEN=ghs_token -- "$commit_sha"
