---
status: accepted
---

# Universal Search never gates the catalog

Universal Search is an asynchronous projection of the catalog. It never affects whether a Tool can be called, and no
Provider Setup, Publication, or Authored Tool write waits for it. An indexing limit or failure is logged and never
refuses a call; an agent that knows a Tool's Call Path can call it even if search has not indexed it.

Search therefore builds entries from committed Generations and Authored Tools after commit, not inside materialization
or source transactions (building search text during materialization previously made large declarations block Provider
Tools and added heavy latency to Setup previews).

## Source writes never touch search tables

Source transactions never read or write search tables, and search tables hold no foreign keys to Provider Generations or
Authored Tools (a cascade from Private Tools into search previously caused lock waits and Postgres deadlocks,
[#2684](https://github.com/withcoral/coral/issues/2684)). Post-commit notifications pass IDs only and are idempotent;
a periodic reconcile pass repairs anything missed and cleans up replaced Generations and deleted Tools. Search queries
always filter against live sources, so deleted Tools vanish from results immediately even before their index rows are
removed. Lexical search tables keep a foreign key to `workspace_records` (Workspaces are never deleted on user request
paths), while vector tables hold no foreign keys at all because `sqlite-vec` cannot enforce them
([ADR 0035](0035-universal-search-adds-a-vector-list-from-a-bundled-cpu-model.md)).

## Considered options

- **Indexing inside Publication for atomic activation.** Rejected: blocks Setup/Publication on indexing failures and
  cost, while reconcile already handles the brief visibility gap.
- **Locking the Workspace index or holding Tool rows during indexing.** Rejected: serializes deletes behind search or
  imposes fragile cross-module lock ordering.
- **Transactional outbox.** Rejected: adds a write to every source transaction when state-based reconciliation already
  heals missed notifications.
