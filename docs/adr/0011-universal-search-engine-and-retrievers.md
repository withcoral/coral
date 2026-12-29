---
status: accepted
---

# Split Universal Search into an engine and one retriever per Search Entity kind

Universal Search consists of one engine and one retriever per Search Entity kind: Provider Tools, Private Tools and
Shared Tools ([ADR 0034](0034-every-callable-is-a-tool.md)). The engine normalizes the query, queries every retriever,
runs the Authored Tool rerank step
([ADR 0044](0044-a-rerank-step-decides-by-distance-whether-an-authored-tool-is-strong.md)), fuses ranked lists by
position and pages the result. Each retriever owns everything specific to its kind: applying domain visibility rules,
lexical and vector retrieval/merging
([ADR 0035](0035-universal-search-adds-a-vector-list-from-a-bundled-cpu-model.md)), and exact Call Path resolution.
Search applies visibility but never decides it; those rules stay with owning domains.

Raw scores are incomparable across retrievers (each kind has different fields), so retrievers reduce scores to a
`strong` or `weak` judgment (with `0044` computing `strong` vs `last` for Authored Tools from comparable cosine
distances) and Search Hits carry no match evidence. Fusion orders `strong` before `weak` before `last`, each group by
position—demoting weak matches rather than dropping them. At equal position, ties break Provider Tool > Private Tool >
Shared Tool (putting Private Tools first caused unrelated Private Tools sharing one generic word to crowd rank 1).
[#2792](https://github.com/withcoral/coral/pull/2792) holds the per-kind matching rules.

Search owns its own index tables rather than storing search entries on Provider Generations. After a source commits,
notifications trigger asynchronous indexing and a periodic reconcile pass heals missed updates; ranking runs in the
database (Postgres FTS and SQLite FTS5) with identical field weights
([ADR 0017](0017-universal-search-never-gates-the-catalog.md)).

## Considered options

- **Kind-neutral scoring or per-kind branches inside one engine.** Rejected: shared scores drifted because Authored
  Tools lack Provider titles/names, pushing targeted Private Tools down; per-kind engine branches coupled every new
  kind into every loop.
- **Lanes-only retriever trait with engine-owned ranking.** Rejected: prevented each kind from ranking over its own
  fields and signals.
