---
status: accepted
---

# Lists page by a plain key

Every list that can grow without bound pages forward-only by a unique, stable key within its scope, owned by the domain
module in one read snapshot (fetching `limit + 1` rows to detect a next page). The cursor is the key's plain text form
owned by the key type—never an opaque, scope-bound, or signed token. Text keys compare in byte order on both SQLite and
Postgres for identical paging.

Each page request re-authorizes and applies its own scope and filter predicates beside the key predicate, so a cursor
from another Workspace, Principal or filter can only position inside the caller's own scope and cannot leak rows.
Binding or signing cursors therefore protected nothing while making cursors unreadable in logs and tests. Pages are
not snapshots across requests; a row with a stable key present throughout appears once, and deleted cursor rows do not
break continuation. Lists bounded by configuration or another bounded list need not page.

## Exceptions

- **Universal Search pages by a plain offset** ([#2809](https://github.com/withcoral/coral/issues/2809)). Ranked
  results have no stable key, and agents read paging state on most searches while rarely paging; an opaque cursor costs
  tokens on every response while protecting nothing because every page re-authorizes and re-ranks.
- **SCIM Directory user listing** pages by 0-based offset and limit in `UserId` byte order and returns `total_results`
  to satisfy RFC 7644 §3.4.2.4 ([ADR 0049](0049-a-directory-manages-people-through-stable-coral-user-ids.md)).
- **Run observation cursors** track a position in a Run's Event stream, not a list key
  ([ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)).

## Considered options

- **Scope-bound or signed opaque page tokens.** Rejected: redundant with per-page authorization and query scoping.
- **Offset pagination for ordinary lists.** Rejected: inserts/deletes before the offset skip or duplicate rows and
  force scanning skipped rows on every page.

## Consequences

- Existing lists migrating off legacy scoped tokens maintain bidirectional rolling-upgrade compatibility under
  [ADR 0046](0046-each-protobuf-api-works-with-the-previous-release-in-both-directions.md).
