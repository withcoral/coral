---
status: accepted
---

# Authored Tools are typed from the caller's declarations, and type errors stay advisory

Saving a Private Tool types every literal Call Path its source references under `coral.providers`, `coral.private`,
`coral.shared`, and Built-in Tools on `coral` from the declarations the caller can discover (#2426). Publishing a Shared
Tool types from the publishing Owner's discoverable declarations, keeping `coral.private` as `any` because each caller
resolves their own Private Tools at runtime. Diagnostics are strictly advisory: a save or publish with type errors
still succeeds.

## Considered options

- **Type-checking `exec` Programs too.** Rejected after benchmark testing: caught no bugs beyond nonexistent Call Paths
  (already rejected at admission), while inaccurate upstream OpenAPI schemas caused agents to "fix" working calls into
  broken ones. Authored Tools differ because future callers read their generated declarations.
- **Rejecting saves with type errors.** Rejected: encourages `as any` casts and lets inaccurate Provider schemas block
  working tools.
- **Typing against the entire Workspace catalog.** Rejected: too large for compilation deadlines, so Coral resolves
  only literal Call Paths referenced in source.

## Consequences

- Typing uses `describe` visibility rules and never reveals hidden or disabled Tools to the author.
- A Shared Tool's published declaration may inline result types from a Provider Tool the publishing Owner can discover
  even for Principals who cannot discover that Tool; this keeps declarations consistent before and after sharing, and
  Owners review both source and declaration before publishing.
- `coral` exposes exactly the Built-in Tools of the compiling Coral version (missing declarations type as `any`), so
  unknown members on `coral` produce diagnostics without leaking Workspace state.
- Typing never fails a save or publish (falling back to untyped paths if bounds or deadlines are hit), and stored
  diagnostics are not recomputed when a Provider changes later.
