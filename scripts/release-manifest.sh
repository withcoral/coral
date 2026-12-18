#!/usr/bin/env bash
# One immutable description of the images built together. Registry paths are
# policy, never data supplied by a release. The chart owns third-party pins.
set -euo pipefail

mode="${1:?expected staging or release}"
case "$mode" in
  staging) suffix=-staging ;;
  release) suffix= ;;
  *) exit 2 ;;
esac
manifest="${RELEASE_MANIFEST:?expected a release manifest}"
jq -e '
  keys == ["commit","images","revision","schema"] and .schema == 1 and
  (.commit | test("^[0-9a-f]{40}$")) and
  (.revision | test("^[0-9]+[.][0-9]+[.][0-9]+(-[0-9A-Za-z.]+)?$")) and
  (.images | keys == ["coral","coral-run-executor","coral-web"] and
    all(.[]; type == "string" and test("^sha256:[0-9a-f]{64}$")))
' <<<"$manifest" >/dev/null || { echo "Invalid release manifest" >&2; exit 1; }

case "${2:?expected refs, images or publish}" in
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
    cd "$work"
    printf '%s\n' "$manifest" >release.json
    repo="ghcr.io/withcoral/coral$suffix"
    if [[ "$mode" == staging ]]; then
      tag="release-sha-$(jq -r .commit <<<"$manifest")"
    else
      tag="release-$(jq -r .revision <<<"$manifest")"
    fi
    media=application/vnd.withcoral.release.v1+json
    oras push --artifact-type "$media" --export-manifest index.json \
      "$repo:$tag" "release.json:$media" >&2
    digest="sha256:$(sha256sum index.json | cut -d' ' -f1)"
    cosign sign --yes "$repo@$digest" >&2
    cosign verify --certificate-identity "${SIGNER_IDENTITY:?}" \
      --certificate-oidc-issuer "${SIGNER_ISSUER:?}" "$repo@$digest" >/dev/null
    printf '%s\n' "$digest"
    ;;
  *) echo 'Expected refs, images or publish' >&2; exit 2 ;;
esac
