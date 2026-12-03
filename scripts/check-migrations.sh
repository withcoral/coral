#!/usr/bin/env bash
# Fails when this checkout edits, renames or deletes a migration that is on
# main, adds one whose version does not sort after every version on main,
# gives two steps the same version, or adds one where no ledger reads it.
# Databases record applied migrations by checksum, so changing an applied
# migration breaks a database created from an earlier main.
#
# Also fails when a migration it adds can break an older Coral that still runs
# during a rolling upgrade, unless the migration declares why that Coral keeps
# working. scripts/migration-compatibility.mjs has the rules.
#
#   scripts/check-migrations.sh [base-ref]   # default: origin/main
set -euo pipefail

base_ref="${1:-origin/main}"
scripts="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$(git rev-parse --show-toplevel)"

if ! git rev-parse --verify --quiet "$base_ref^{commit}" >/dev/null; then
  echo "check-migrations: $base_ref not found; fetch it and retry" >&2
  exit 1
fi
if ! fork_point="$(git merge-base HEAD "$base_ref")"; then
  echo "check-migrations: no common history with $base_ref; fetch more history (git fetch --unshallow) and retry" >&2
  exit 1
fi

# Coral 0.x kept another schema, and Coral 1.x refuses to open the state it
# wrote. No database created from a 0.x main runs these migrations, so a
# checkout that forks from one has nothing on main to keep.
if git show "$fork_point:Cargo.toml" 2>/dev/null | grep -qE '^version = "0\.'; then
  echo "check-migrations: $base_ref forks from Coral 0.x, whose state Coral 1.x rejects; nothing to compare" >&2
  exit 0
fi

# One version sequence, the shared SQLx chain. Its database-specific halves sit
# in subfolders of its directory.
chain='crates/coral-db/migrations'
# SQLx reads the chain's directory and each database's half, nothing deeper.
chain_runs="^$chain/((postgres|sqlite)/)?[^/]+\.sql$"
pathspec=":(glob)$chain/**/*.sql"

# The versions of the chain's migrations in `ref`, one per line.
chain_versions() {
  git ls-tree -r --name-only "$1" -- "$chain" | { grep -E "$chain_runs" || true; } |
    sed -nE 's#^.*/0*([0-9]+)_[^/]*$#\1#p'
}

status=0

# The migration plan reads only the chain's files, so a migration added to
# another crate's folder, or to another subfolder of the chain, would never run.
crate_migrations=':(glob)crates/*/migrations/**/*.sql'
stray="$({
  git diff --no-renames --name-only --diff-filter=A "$fork_point" -- "$crate_migrations"
  git ls-files --others --exclude-standard -- "$crate_migrations"
} | grep -vE "$chain_runs" | sort -u || true)"
if [ -n "$stray" ]; then
  echo "check-migrations: these migrations never run; add them to $chain, or its postgres/ or sqlite/ folder, instead:" >&2
  echo "$stray" | sed 's/^/  /' >&2
  status=1
fi

# True when `file` collided on every database that runs it in every first-parent
# commit on `fork_point` since it was added, so no database created from main
# could apply it. That lets a follow-up renumber or revert the colliding file
# while keeping any migration that was ever runnable fixed.
collided_since_added() {
  local file="$1" systems version added_in commit system count
  if [[ "$file" =~ ^$chain/postgres/[^/]+\.sql$ ]]; then
    systems="postgres"
  elif [[ "$file" =~ ^$chain/sqlite/[^/]+\.sql$ ]]; then
    systems="sqlite"
  elif [[ "$file" =~ ^$chain/[^/]+\.sql$ ]]; then
    systems="postgres sqlite"
  else
    return 1
  fi
  [[ "$(basename "$file")" =~ ^0*([0-9]+)_ ]] || return 1
  version="${BASH_REMATCH[1]}"
  added_in="$(git log -n 1 --first-parent --diff-filter=A --format='%H' "$fork_point" -- "$file")"
  [ -n "$added_in" ] || return 1
  while IFS= read -r commit; do
    [ -n "$commit" ] || continue
    for system in $systems; do
      count="$(git ls-tree -r --name-only "$commit" -- "$chain" |
        grep -cE "^$chain/(($system)/)?0*${version}_[^/]+\.sql$" || true)"
      [ "${count:-0}" -gt 1 ] || return 1
    done
  done < <(
    git rev-list --first-parent "${added_in}..${fork_point}"
    printf '%s\n' "$added_in"
  )
  return 0
}

changed="$(git diff --no-renames --name-status --diff-filter=MDT "$fork_point" -- "$pathspec" |
  while IFS=$'\t' read -r kind file; do
    [ -n "$file" ] || continue
    if [ "$kind" = D ] && collided_since_added "$file"; then
      continue
    fi
    printf '%s\n' "$file"
  done)"
if [ -n "$changed" ]; then
  echo "check-migrations: these migrations are on $base_ref and must not change; add a new migration instead:" >&2
  echo "$changed" | sed 's/^/  /' >&2
  status=1
fi

max="$(chain_versions "$base_ref" | sort -n | tail -1)"
# A chain with no migrations on main yet accepts any version, 0000 included.
max="${max:--1}"

added="$({
  git diff --no-renames --name-only --diff-filter=A "$fork_point" -- "$pathspec"
  git ls-files --others --exclude-standard -- "$pathspec"
} | { grep -E "$chain_runs" || true; } | sort -u)"
while IFS= read -r file; do
  [ -n "$file" ] || continue
  if ! [[ "$(basename "$file")" =~ ^0*([0-9]+)_ ]]; then
    echo "check-migrations: $file must start with a numeric version, like $(printf '%04d' $((max + 1)))_name.sql" >&2
    status=1
  elif [ "${BASH_REMATCH[1]}" -le "$max" ]; then
    echo "check-migrations: $file must use a version above $max, the highest on $base_ref" >&2
    status=1
  fi
done <<<"$added"

present="$(git ls-files --cached --others --exclude-standard -- "$pathspec" |
  { grep -E "$chain_runs" || true; } | sort -u | while IFS= read -r file; do
  if [ -f "$file" ]; then
    printf '%s\n' "$file"
  fi
done)"
duplicate_versions="$(for system in postgres sqlite; do
  printf '%s\n' "$present" |
    sed -nE "s#^$chain/(($system)/)?0*([0-9]+)_[^/]+\.sql\$#\3#p" |
    sort -n | uniq -d
done | sort -nu)"
while IFS= read -r version; do
  [ -n "$version" ] || continue
  echo "check-migrations: these migrations share version $version; give each step its own version:" >&2
  printf '%s\n' "$present" | grep -E "^$chain/((postgres|sqlite)/)?0*${version}_[^/]+\.sql$" | sed 's/^/  /' >&2
  status=1
done <<<"$duplicate_versions"

# With `[search] semantic_search_enabled = false`, Coral starts on a Postgres
# without pgvector, and the chain must too. The vector table lives outside the
# chain: coral_search::prepare_vector_table creates it at boot. A bare
# `vector` counts only as a column type: search migrations also use the word
# for a text vector, as in `unnest(vector)`.
pgvector="$(echo "$added" | { grep -v '^$' || true; } | while IFS= read -r file; do
  grep -qiE \
    -e '(^|[^[:alnum:]_])(halfvec|sparsevec)([^[:alnum:]_]|$)' \
    -e '(^|[^[:alnum:]_])vector[[:space:]]*\(' \
    -e '[[:alnum:]_"][[:space:]]+vector[[:space:]]*([,);[]|$|(not|null|default|primary|references|unique|check|constraint|generated|collate)([^[:alnum:]_]|$))' \
    -e '::[[:space:]]*vector([^[:alnum:]_]|$)' \
    -e 'extension[[:space:]]+(if[[:space:]]+not[[:space:]]+exists[[:space:]]+)?"?vector([^[:alnum:]_]|$)' \
    "$file" && echo "$file"
done || true)"
if [ -n "$pgvector" ]; then
  echo "check-migrations: these migrations name pgvector, which a Postgres without it cannot run; change coral_search::prepare_vector_table instead:" >&2
  echo "$pgvector" | sed 's/^/  /' >&2
  status=1
fi

# A rolling upgrade runs the previous Coral while this one migrates, so an
# older Coral must keep working on the schema a new migration leaves. The
# SQLite half of a step is the same step, often written as a table rebuild,
# so the shared files and the Postgres halves stand for both.
# A removal names the step of the change that stopped using what it removes.
# A release user upgrades from one release to the next, so that step must be
# in a release: the release then no longer uses what is removed, and does not
# remove it yet. A step that any release has, the newest release has.
# The removal also names the first release that has the step, which Coral
# tells the operator. So this lists each released step as `step=release`:
# the first release whose shared chain has the step. A later release adds
# steps above those of the release before it. Coral reads a release as
# `vX.Y.Z`, so a tag of another shape, a pre-release among them, is none.
released_steps() {
  # Below step 0000, the first step of the chain.
  local highest=-1 tag version
  while IFS= read -r tag; do
    for version in $(chain_versions "$tag" | sort -n); do
      if [ "$version" -gt "$highest" ]; then
        highest="$version"
        printf '%s=%s ' "$version" "$tag"
      fi
    done
  done < <(git tag --merged "$fork_point" --list 'v[1-9]*' --sort=version:refname |
    { grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' || true; })
}
compatibility=()
while IFS= read -r file; do
  if [ -n "$file" ] && [[ "$file" != "$chain/sqlite/"* ]]; then
    compatibility+=("$file")
  fi
done <<<"$added"
if [ "${#compatibility[@]}" -gt 0 ]; then
  # Only a removal's declaration reads the releases.
  released=""
  if grep -qiE 'rolling-upgrade:[[:space:]]*unused since' "${compatibility[@]}"; then
    released="$(released_steps)"
  fi
  if ! node "$scripts/migration-compatibility.mjs" --released "$released" "${compatibility[@]}"; then
    status=1
  fi
fi

exit "$status"
