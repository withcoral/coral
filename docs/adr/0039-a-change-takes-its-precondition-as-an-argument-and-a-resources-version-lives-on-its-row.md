---
status: accepted
---

# A change takes its precondition as an argument, and a resource's version lives on its row

Every management resource that can suffer concurrent update conflicts stores a positive-integer version directly on
its own row, incremented by one on every update. Any domain method whose write can conflict takes a required typed
precondition (`coral_workspace::IfMatch`), and any Workspace administration method that must not run twice takes a
required typed idempotency key (`coral_workspace::RequestId`). Neither is carried as an optional field in
`ChangeContext`, so the compiler prevents callers from omitting a conflict check and prevents non-checking methods from
silently accepting an etag.

The etag exposed by Adapters is the version's canonical plain decimal spelling (Providers retain their existing
identity-plus-version derived token; legacy UUID etags still parse as well-formed and fail as stale rather than
malformed). A `RequestId` is a normalized UUID; duplicate submissions from the same User are refused.

## Considered options

- **Keeping etag and request ID as optional fields on `ChangeContext`.** Rejected: callers could omit checks silently
  and methods without conflict checks accepted etags and ignored them.
- **Keeping random concurrency tokens in a separate metadata table.** Rejected: created three inconsistent concurrency
  schemes across resources, complicated portable SQL backfills, and separated timestamps from entity rows.

## Consequences

- Each resource's version (and its creation/update timestamps, where tracked) lives on its own table (the former
  concurrency metadata table has been removed).
- Re-adding a removed Workspace Membership starts again at version 1 (with the new grant's creation time); the sole
  designated Owner invariant still prevents destructive drift.
- `IfMatch::any()` exists only under `cfg(test)` and `test-fixtures` so tests unrelated to conflict checking can pass
  it without weakening production signatures.
