#!/usr/bin/env bash
# Signs and tags the Staging digests that passed the image and install gates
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

coral_version="$(scripts/staging-version.sh "$commit_sha")"
coral_digest="${CORAL_DIGEST:-}"
reef_digest="${REEF_DIGEST:-}"
executor_digest="${EXECUTOR_DIGEST:-}"
for digest in "$coral_digest" "$reef_digest" "$executor_digest"; do
  if [[ ! "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "Expected three tested Staging image digests" >&2
    exit 1
  fi
done

coral_image="ghcr.io/withcoral/coral-staging"
executor_image="ghcr.io/withcoral/coral-run-executor-staging"
reef_image="ghcr.io/withcoral/coral-web-staging"
tag="sha-${commit_sha}"
signer_identity="https://github.com/withcoral/coral/.github/workflows/ci.yml@refs/heads/main"
signer_issuer="https://token.actions.githubusercontent.com"

sha256_hex() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum | cut -d' ' -f1
  else
    shasum -a 256 | cut -d' ' -f1
  fi
}

for ref in "${coral_image}@${coral_digest}" "${reef_image}@${reef_digest}" "${executor_image}@${executor_digest}"; do
  cosign sign --yes "$ref"
  cosign verify \
    --certificate-identity "$signer_identity" \
    --certificate-oidc-issuer "$signer_issuer" \
    "$ref" >/dev/null
  image="${ref%@*}"
  docker buildx imagetools create --tag "${image}:${tag}" "$ref"
  tagged="sha256:$(docker buildx imagetools inspect --raw "${image}:${tag}" | sha256_hex)"
  if [[ "$tagged" != "${ref#*@}" ]]; then
    echo "publish-staging: ${image}:${tag} resolves to ${tagged}, not ${ref#*@}" >&2
    exit 1
  fi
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

# Cloud's pinned 1.17.0 chart still starts executors from the Coral image.
# Switch the dispatch only after the worker pins a chart with runExecutors.image.
gh workflow run deploy-coral-staging.yml \
  --repo withcoral/coral-cloud \
  --ref main \
  -f "commit_sha=${commit_sha}" \
  -f "coral_version=${coral_version}" \
  -f "coral_digest=${coral_digest}" \
  -f "reef_digest=${reef_digest}"
write_summary "dispatched \`deploy-coral-staging.yml\` on \`withcoral/coral-cloud\` (\`main\`)"
