#!/usr/bin/env bash
# Builds, pushes and keylessly cosign-signs the Staging runtime, Run Executor and Reef images
# for COMMIT_SHA on main, then dispatches withcoral/coral-cloud's Staging
# rollout workflow when CORAL_CLOUD_DISPATCH_APP_ID is configured.
#
# Usage: scripts/publish-staging.sh COMMIT_SHA
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 COMMIT_SHA" >&2
  exit 2
fi
commit_sha="$1"
if [[ ! "$commit_sha" =~ ^[0-9a-f]{40}$ ]]; then
  echo "publish-staging: expected a 40-character lowercase hex commit SHA, got '${commit_sha}'" >&2
  exit 2
fi
if [[ -n "${CORAL_RELEASE_BUILD:-}" ]]; then
  echo "publish-staging: CORAL_RELEASE_BUILD must be unset for Staging builds" >&2
  exit 1
fi
if [[ -n "${CORAL_CLOUD_DISPATCH_APP_ID:-}" && -z "${GH_TOKEN:-}" ]]; then
  echo "publish-staging: GH_TOKEN is required when CORAL_CLOUD_DISPATCH_APP_ID is set" >&2
  exit 1
fi

head_sha="$(git rev-parse HEAD)"
if [[ "$head_sha" != "$commit_sha" ]]; then
  echo "publish-staging: checked-out HEAD (${head_sha}) does not match COMMIT_SHA (${commit_sha})" >&2
  exit 1
fi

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
  echo "publish-staging: could not read a valid [workspace.package].version from Cargo.toml (got '${workspace_version}')" >&2
  exit 1
fi
coral_version="${workspace_version}-main.${commit_sha:0:7}"
# Match Makefile's `git rev-parse --short HEAD` so BuildKit reuses the runtime
# compile layer from `Images / Tests`.
build_arg_git_sha="$(git rev-parse --short HEAD)"

coral_image="ghcr.io/withcoral/coral-staging"
executor_image="ghcr.io/withcoral/coral-run-executor-staging"
reef_image="ghcr.io/withcoral/coral-web-staging"
tag="sha-${commit_sha}"
signer_identity="https://github.com/withcoral/coral/.github/workflows/ci.yml@refs/heads/main"
signer_issuer="https://token.actions.githubusercontent.com"

temp_dir="$(mktemp -d "${RUNNER_TEMP:-/tmp}/publish-staging.XXXXXX")"
trap 'rm -rf "$temp_dir"' EXIT

sha256_hex() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum | cut -d' ' -f1
  else
    shasum -a 256 | cut -d' ' -f1
  fi
}

built_digest=""
build_and_push() {
  local image="$1" metadata="$temp_dir/metadata.json" digest raw_hex tagged
  shift
  rm -f "$metadata"
  docker buildx build --platform linux/amd64 --provenance=true "$@" \
    --tag "${image}:${tag}" \
    --push \
    --metadata-file "$metadata" . >&2
  digest="$(jq -er '."containerimage.digest"' "$metadata")"
  raw_hex="$(docker buildx imagetools inspect --raw "${image}:${tag}" | sha256_hex)"
  tagged="sha256:${raw_hex}"
  if [[ "$tagged" != "$digest" ]]; then
    echo "publish-staging: ${image}:${tag} resolves to ${tagged}, not ${digest}" >&2
    exit 1
  fi
  built_digest="$digest"
}

build_and_push "$coral_image" --file docker/Dockerfile \
  --build-arg "CORAL_GIT_SHA=${build_arg_git_sha}" \
  --label "org.opencontainers.image.source=https://github.com/withcoral/coral" \
  --label "org.opencontainers.image.version=${coral_version}" \
  --label "org.opencontainers.image.revision=${commit_sha}"
coral_digest="$built_digest"

build_and_push "$executor_image" --target run-executor --file docker/Dockerfile \
  --build-arg "CORAL_GIT_SHA=${build_arg_git_sha}" \
  --label "org.opencontainers.image.source=https://github.com/withcoral/coral" \
  --label "org.opencontainers.image.version=${coral_version}" \
  --label "org.opencontainers.image.revision=${commit_sha}"
executor_digest="$built_digest"

build_and_push "$reef_image" --file docker/Dockerfile.reef \
  --build-arg "CORAL_WEB_VERSION=${coral_version}" \
  --build-arg "CORAL_WEB_REVISION=${commit_sha}"
reef_digest="$built_digest"

for ref in "${coral_image}@${coral_digest}" "${reef_image}@${reef_digest}" "${executor_image}@${executor_digest}"; do
  cosign sign --yes "$ref"
  cosign verify \
    --certificate-identity "$signer_identity" \
    --certificate-oidc-issuer "$signer_issuer" \
    "$ref" >/dev/null
done

write_summary() {
  local dispatch_status="$1"
  [[ -n "${GITHUB_STEP_SUMMARY:-}" ]] || return 0
  cat >>"$GITHUB_STEP_SUMMARY" <<EOF
### Staging images published

- \`commit_sha\`: \`${commit_sha}\`
- \`coral_version\`: \`${coral_version}\`
- \`coral_digest\`: \`${coral_digest}\`
- \`reef_digest\`: \`${reef_digest}\`
- \`executor_digest\`: \`${executor_digest}\`
- \`dispatch\`: ${dispatch_status}
EOF
}

if [[ -z "${CORAL_CLOUD_DISPATCH_APP_ID:-}" ]]; then
  write_summary "skipped (\`CORAL_CLOUD_DISPATCH_APP_ID\` is not configured yet)"
  echo "::notice title=Coral Cloud dispatch not configured::CORAL_CLOUD_DISPATCH_APP_ID is not configured yet; skipping withcoral/coral-cloud dispatch for ${coral_version} (${commit_sha})."
  exit 0
fi

gh workflow run deploy-coral-staging.yml \
  --repo withcoral/coral-cloud \
  --ref main \
  -f "commit_sha=${commit_sha}" \
  -f "coral_version=${coral_version}" \
  -f "coral_digest=${coral_digest}" \
  -f "reef_digest=${reef_digest}" \
  -f "executor_digest=${executor_digest}"
write_summary "dispatched \`deploy-coral-staging.yml\` on \`withcoral/coral-cloud\` (\`main\`)"
