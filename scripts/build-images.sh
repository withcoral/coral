#!/usr/bin/env bash
# Push untagged OCI indexes. Tests, signing and promotion all consume these
# exact digests. Only tagged releases compile in usage reporting and a date.
set -euo pipefail

[[ "$(git rev-parse HEAD)" == "${COMMIT_SHA:?}" ]] || { echo "Wrong checkout for $COMMIT_SHA" >&2; exit 1; }
args=(--build-arg "CORAL_GIT_SHA=$(git rev-parse --short HEAD)")
case "${1:-}" in
  staging)
    [[ -z "${CORAL_RELEASE_BUILD:-}" ]] || { echo 'CORAL_RELEASE_BUILD must be unset' >&2; exit 1; }
    suffix=-staging
    version="$(scripts/staging-version.sh "$COMMIT_SHA")"
    ;;
  release)
    suffix=
    : "${TAG_NAME:?}"
    version="${TAG_NAME#v}"
    args+=(--build-arg "CORAL_RELEASE_BUILD=${CORAL_RELEASE_BUILD:?}" --build-arg "CORAL_RELEASE_DATE=${CORAL_RELEASE_DATE:?}")
    ;;
  *) echo 'Usage: scripts/build-images.sh staging|release' >&2; exit 2 ;;
esac

images='{}'
build() {
  local name="$1" description="$2" metadata="$RUNNER_TEMP/build.json" digest
  shift 2
  if [[ -z "$suffix" ]]; then
    # GHCR reads the package description from the index, before it is signed.
    set -- "$@" --annotation "index:org.opencontainers.image.description=Coral $description $version. Release notes: https://github.com/withcoral/coral/releases/tag/$TAG_NAME"
  fi
  rm -f "$metadata"
  docker buildx build --platform linux/amd64 --provenance=true "$@" \
    --output "type=image,name=ghcr.io/withcoral/$name$suffix,push-by-digest=true,name-canonical=true,push=true" \
    --metadata-file "$metadata" .
  digest="$(jq -er '."containerimage.digest" | select(test("^sha256:[0-9a-f]{64}$"))' "$metadata")"
  images="$(jq -c --arg name "$name" --arg digest "$digest" '.[$name]=$digest' <<<"$images")"
}

args+=(--file docker/Dockerfile
  --label "org.opencontainers.image.source=https://github.com/withcoral/coral"
  --label "org.opencontainers.image.version=$version"
  --label "org.opencontainers.image.revision=$COMMIT_SHA")
build coral runtime "${args[@]}"
build coral-run-executor 'Run Executor' "${args[@]}" --target run-executor
build coral-web Web --file docker/Dockerfile.reef \
  --build-arg "CORAL_WEB_VERSION=$version" --build-arg "CORAL_WEB_REVISION=$COMMIT_SHA"
if command -v sha256sum >/dev/null 2>&1; then
  chart="sha256:$(sha256sum coral.tgz | cut -d' ' -f1)"
else
  chart="sha256:$(shasum -a 256 coral.tgz | cut -d' ' -f1)"
fi
manifest="$(jq -cn --arg chart "$chart" --arg revision "$version" --arg commit "$COMMIT_SHA" --argjson images "$images" \
  '{schema:1, chart:$chart, revision:$revision, commit:$commit, images:$images}')"
echo "manifest=$manifest" >>"$GITHUB_OUTPUT"
