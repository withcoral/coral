#!/usr/bin/env bash
# One immutable description of the chart and images built together. Registry paths are
# policy, never data supplied by a release. The chart owns third-party pins.
set -euo pipefail

mode="${1:?expected staging or release}"
case "$mode" in
  staging) suffix=-staging ;;
  release) suffix= ;;
  *) exit 2 ;;
esac
operation="${2:?expected refs, images, publish or fetch}"
repo="ghcr.io/withcoral/coral$suffix"
media=application/vnd.withcoral.release.v1+json
chart_media=application/vnd.cncf.helm.chart.content.v1.tar+gzip
chart="${CORAL_CHART_PATH:-coral.tgz}"

digest_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print "sha256:" $1}'
  else
    shasum -a 256 "$1" | awk '{print "sha256:" $1}'
  fi
}

verify() {
  cosign verify --certificate-identity "${SIGNER_IDENTITY:?}" \
    --certificate-oidc-issuer "${SIGNER_ISSUER:?}" "$repo@$1" >/dev/null
}

if [[ "$operation" == fetch ]]; then
  [[ "$mode" == release ]]
  work="$(mktemp -d)"
  trap 'rm -rf "$work"' EXIT
  digest="$(crane digest "$repo:release-${VERSION:?}")"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]]
  verify "$digest"
  crane manifest "$repo@$digest" > "$work/index.json"
  [[ "$(digest_of "$work/index.json")" == "$digest" ]]
  descriptor="$(jq -er --arg media "$media" --arg chart "$chart_media" '
    select(.schemaVersion == 2 and .artifactType == $media and (.layers|length) == 2) |
    select(.layers[1].mediaType == $chart and (.layers[1].size | type == "number" and . > 0 and . <= 81920 and . == floor)) |
    .layers[0] | select(.mediaType == $media and (.digest | test("^sha256:[0-9a-f]{64}$")) and
      (.size | type == "number" and . > 0 and . <= 16384 and . == floor)) |
    [.digest, .size] | @tsv' "$work/index.json")"
  read -r layer size <<<"$descriptor"
  # Read one byte past the declared size to detect overruns without filling disk.
  crane blob "$repo@$layer" | head -c "$((size + 1))" > "$work/release.json"
  [[ "$(wc -c < "$work/release.json")" -eq "$size" ]]
  [[ "$(digest_of "$work/release.json")" == "$layer" ]]
  manifest="$(cat "$work/release.json")"
else
  manifest="${RELEASE_MANIFEST:?expected a release manifest}"
fi
jq -se '
  length == 1 and (.[0] |
  keys == ["chart","commit","images","revision","schema"] and .schema == 1 and
  (.chart | type == "string" and test("^sha256:[0-9a-f]{64}$")) and
  (.commit | test("^[0-9a-f]{40}$")) and
  (.revision | test("^[0-9]+[.][0-9]+[.][0-9]+(-[0-9A-Za-z-]+([.][0-9A-Za-z-]+)*)?$")) and
  (.images | keys == ["coral","coral-run-executor","coral-web"] and
    all(.[]; type == "string" and test("^sha256:[0-9a-f]{64}$"))))
' <<<"$manifest" >/dev/null || { echo "Invalid release manifest" >&2; exit 1; }

# Publication and Marketplace both have the tested archive locally. The
# latter must match the signed release even if the public chart tag moves.
if [[ "$operation" != images ]]; then
  pin="$(jq -er .chart <<<"$manifest")"
  [[ -s "$chart" && "$(wc -c <"$chart")" -le 81920 && "$(digest_of "$chart")" == "$pin" ]] || {
    echo 'Chart does not match the release manifest' >&2
    exit 1
  }
fi
case "$operation" in
  fetch)
    jq -e --arg pin "$pin" --argjson size "$(wc -c <"$chart")" \
      '.layers[1].digest == $pin and .layers[1].size == $size' "$work/index.json" >/dev/null
    jq -ce --arg version "$VERSION" --arg commit "${COMMIT_SHA:?}" \
      'select(.revision == $version and .commit == $commit)' <<<"$manifest"
    ;;
  refs)
    jq -r --arg suffix "$suffix" '.images | to_entries[] | "ghcr.io/withcoral/\(.key)\($suffix)@\(.value)"' <<<"$manifest"
    ;;
  images)
    # Resolve exactly the chart's default image set, including the Envoy pin.
    jq -nr --argjson manifest "$manifest" '
      ($manifest.images | to_entries | map({key:("ghcr.io/withcoral/" + .key + ":" + $manifest.revision),value}) | from_entries) as $pins |
      [inputs] as $refs |
      if ($pins | keys) - $refs != [] then error("missing Coral image in chart") else
        $refs[] as $ref |
        if $pins[$ref] then $ref + "@" + $pins[$ref]
        elif ($ref | test("^[^@]+@sha256:[0-9a-f]{64}$")) then $ref
        else error("unrecognized image: " + $ref) end
      end' -R
    ;;
  publish)
    # Sign the exported manifest's digest. Never resolve a mutable tag to
    # decide what to sign or what Cloud should install.
    work="$(mktemp -d)"
    trap 'rm -rf "$work"' EXIT
    cp "$chart" "$work/coral.tgz"
    cd "$work"
    printf '%s\n' "$manifest" >release.json
    if [[ "$mode" == staging ]]; then
      tag="release-sha-$(jq -r .commit <<<"$manifest")"
    else
      tag="release-$(jq -r .revision <<<"$manifest")"
    fi
    oras push --artifact-type "$media" --export-manifest index.json \
      "$repo:$tag" "release.json:$media" "coral.tgz:$chart_media" >&2
    digest="$(digest_of index.json)"
    cosign sign --yes "$repo@$digest" >&2
    verify "$digest"
    printf '%s\n' "$digest"
    ;;
  *) echo 'Expected refs, images, publish or fetch' >&2; exit 2 ;;
esac
