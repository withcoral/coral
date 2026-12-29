---
status: accepted
---

# A rerank step decides by distance whether an Authored Tool is strong

Universal Search runs a rerank step between retrievers and fusion to assign the final mark of each Authored Tool
(Private Tool or Shared Tool). An Authored Tool is **strong** only when one of three rules holds:

1. **Phrase:** a field holds the query's words in order.
2. **Rare path word, near enough:** a query word starts a word of the Tool's path, few Provider Tool paths in the
   Workspace share that word prefix ([#3426](https://github.com/withcoral/coral/issues/3426)), and the Tool is no
   farther from the query than a fixed rank in the Provider Tool vector list (before merge truncation), or the farthest
   Provider Tool with a distance when fewer have one.
3. **Distance:** the Tool is strictly nearer to the query than the nearest Provider Tool in that vector list.

When either distance is unavailable (e.g., semantic search off or missing vectors), the rare path word decides alone
and rule 3 does not fire. Any Authored Tool that no rule makes strong gets a third mark, **last**, which fusion places
after every weak Provider Tool. Provider Tools keep the rules of
[ADR 0011](0011-universal-search-engine-and-retrievers.md) and
[ADR 0035](0035-universal-search-adds-a-vector-list-from-a-bundled-cpu-model.md).

## Why

[ADR 0035](0035-universal-search-adds-a-vector-list-from-a-bundled-cpu-model.md)'s fixed top-K vector strong rule works
for large Provider catalogs, but a caller typically has very few Authored Tools—so the least-distant ones were always
marked strong on every search, crowding target Provider Tools out of the top results
([#3412](https://github.com/withcoral/coral/issues/3412)). Removing the strong mark alone was insufficient because
positional fusion still placed weak Authored Tools ahead of weak Provider Tools, hence the `last` mark. Because all
retrievers compute cosine distance from the same query vector and model, relative distances compare safely across kinds
where retriever scores do not, without needing a brittle absolute distance cutoff.

## Considered options

- **Rare path word alone, without distance.** Rejected: long queries still matched rare words by chance, crowding
  Provider pages; no rarity cutoff satisfied both Provider and Authored Tool recall.
- **Phrase and distance only (no rare path word).** Rejected: hurt worded Authored Tool queries significantly.
- **Fixed cosine distance threshold or fixed margin.** Rejected: `bge-small-en-v1.5` score distributions shift across
  corpora, whereas comparing against the request's own Provider Tool vector list is self-calibrating.
- **Dropping vector search for Authored Tools, or merging all kinds into one cross-kind vector list.** Rejected: the
  first loses recall on worded and paraphrase queries; the second reverses ADR 0011's retriever boundary.

## Consequences

- This is the one place in the search engine that branches on entity kind and inspects cosine distances; retrievers
  still never compare raw scores across kinds, and the step only adjusts marks without reordering windows or breaking
  offset paging.
- An Authored Tool sharing no word with the query is rarely promoted to strong, though it still appears as `last` when
  page space allows.
- The step's boundary leaves room for a future cross-kind reranker as a separate measured decision.
