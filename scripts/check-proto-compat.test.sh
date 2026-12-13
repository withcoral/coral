#!/usr/bin/env bash
# Tries each case scripts/check-proto-compat.sh must judge, one at a time, in
# a throwaway repository whose one release holds this checkout's protobuf
# modules. It runs this checkout's checker, so an uncommitted change to the
# checker is what gets tested. Needs Buf on PATH.
#
#   scripts/check-proto-compat.test.sh
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
repo="$work/repo"
checker="$work/check-proto-compat.sh"
cp scripts/check-proto-compat.sh "$checker"

grpc='crates/coral-grpc'
link='crates/coral-run-executor'
workspace_proto="$grpc/proto/coral/management/v1/workspace.proto"
link_proto="$link/proto/coral/run_executor/v1/link.proto"

mkdir -p "$repo"
for module in "$grpc" "$link"; do
  mkdir -p "$repo/$module"
  cp "$module/buf.yaml" "$repo/$module/buf.yaml"
  cp -R "$module/proto" "$repo/$module/proto"
done
git -C "$repo" init --quiet
git -C "$repo" add .
# commit MESSAGE: commits the throwaway repository's index.
commit() {
  git -C "$repo" -c user.name=test -c user.email=test@example.invalid \
    -c commit.gpgsign=false -c core.hooksPath=/dev/null commit --quiet -m "$1"
}
commit release
git -C "$repo" tag v9.9.9

failures=0

in_repo() { (cd "$repo" && "$@"); }
# edit FILE PERL: rewrites FILE in the throwaway repository, and stops the
# test when PERL changes nothing, so a case cannot pass vacuously.
edit() {
  local before
  before="$(in_repo cat "$1")"
  in_repo perl -0pi -e "$2" "$1"
  if [[ "$(in_repo cat "$1")" == "$before" ]]; then
    echo "edit: no change to $1" >&2
    exit 1
  fi
}

# expect NAME TEXT [RELEASE]: the checker, given RELEASE when set, fails and
# prints TEXT. An empty TEXT expects a clean pass.
expect() {
  local name="$1" text="$2" out status
  set +e
  out="$(cd "$repo" && bash "$checker" ${3:+"$3"} 2>&1)"
  status=$?
  set -e
  if [[ -z "$text" && $status -eq 0 ]] || [[ -n "$text" && $status -ne 0 && "$out" == *"$text"* ]]; then
    echo "ok: $name"
  else
    echo "FAIL: $name (exit $status)" >&2
    echo "$out" >&2
    failures=1
  fi
  in_repo git checkout --quiet -- .
  in_repo git clean -fdq
}

expect 'nothing changed' ''

expect 'a release that names no commit' 'v9.9.8 names no commit' v9.9.8

edit "$workspace_proto" 's/^(  string display_name = 2;\n)/$1  \/\/ A field the test adds.\n  uint32 test_only = 9999;\n/m'
expect 'a new field' ''

edit "$workspace_proto" 's/^(service WorkspaceService \{\n)/$1  \/\/ A method the test adds.\n  rpc TestOnly(Workspace) returns (Workspace);\n/m'
expect 'a new method' ''

edit "$workspace_proto" 's/^  string display_name = 2;\n/  reserved 2;\n/m'
expect 'a field removed with its number reserved' ''

edit "$workspace_proto" 's/^  string display_name = 2;\n//m'
expect 'a field removed without its number reserved' 'FIELD_NO_DELETE_UNLESS_NUMBER_RESERVED'

edit "$workspace_proto" 's/^  string display_name = 2;/  int64 display_name = 2;/m'
expect 'a field whose type changed' 'FIELD_WIRE_COMPATIBLE_TYPE'

edit "$workspace_proto" 's/^  rpc CreateWorkspace\(CreateWorkspaceRequest\) returns \(Workspace\);\n//m'
expect 'a method removed' 'RPC_NO_DELETE'

edit "$workspace_proto" 's/^  rpc CreateWorkspace\(CreateWorkspaceRequest\) returns \(Workspace\);\n//m'
edit "$grpc/buf.yaml" 'if (/^  ignore_only:\n    RPC_NO_DELETE:\n/m) { s/^(  ignore_only:\n    RPC_NO_DELETE:\n)/$1      - proto\/coral\/management\/v1\/workspace.proto\n/m } else { s/^breaking:\n/$&  ignore_only:\n    RPC_NO_DELETE:\n      - proto\/coral\/management\/v1\/workspace.proto\n/m }'
expect 'a method removed under an ignore_only entry' ''

edit "$workspace_proto" 's/^\/\/[^\n]*\nservice WorkspaceService \{\n.*?^\}\n//ms'
expect 'a service removed' 'PACKAGE_SERVICE_NO_DELETE'

edit "$link_proto" 's/^  uint32 free = 1;\n//m'
expect 'a link field removed without its number reserved' "$link"

in_repo rm -rf "$link"
expect 'a module removed' "$link, which this checkout removes"

in_repo git rm --quiet -r "$link"
commit 'no link'
in_repo git tag -f v9.9.9 >/dev/null
in_repo git checkout --quiet HEAD~1 -- "$link"
expect 'a module the release lacks' ''

exit "$failures"
