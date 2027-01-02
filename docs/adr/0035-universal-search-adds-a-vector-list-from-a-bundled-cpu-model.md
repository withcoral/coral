---
status: accepted
---

# Universal Search adds a vector list from a bundled CPU model

Lexical search missed Tools when a query described what a Tool does without matching words in its description. Each
retriever in [ADR 0011](0011-universal-search-engine-and-retrievers.md) now runs a vector query alongside its lexical
query in the same read snapshot, merges the two lists by reciprocal rank with equal weight, and feeds the result into
existing fusion and Authored Tool reranking
([ADR 0044](0044-a-rerank-step-decides-by-distance-whether-an-authored-tool-is-strong.md)). One boot setting disables
the vector side; it is on by default. [Map #2856](https://github.com/withcoral/coral/issues/2856) and
[#3050](https://github.com/withcoral/coral/issues/3050) hold the benchmarks and constants.

## Decisions

- **One in-process CPU model, no API or sidecar.** Coral runs `BAAI/bge-small-en-v1.5` (384-d fp32 ONNX) in-process on
  CPU via statically linked `ort` (`coral-embed`, `PreferCPU` to avoid slow/heavy CoreML offloading), with the model
  manifest compiled into the binary and no operator override. A separate inference sidecar or external embedding API
  would add deployment/supervision overhead across Desktop and servers or send catalog text off-host. Below x86-64-v3,
  semantic search stays off.
- **Per-kind retrieval and fixed Provider strong count.** Each retriever applies its own visibility `WHERE` clause to
  the vector query, skips vectors whose revision or source stamp is stale, and breaks distance ties by a stable key so
  offset paging stays stable ([ADR 0037](0037-lists-page-by-a-plain-key.md)). A fixed top count of the Provider Tool
  vector list marks entries strong regardless of page size (Authored Tools are marked by
  [ADR 0044](0044-a-rerank-step-decides-by-distance-whether-an-authored-tool-is-strong.md)). Queries embed the frozen
  query string once per request; over-limit Provider Tool index texts shape descriptions to preserve input and shallow
  success-output field names ([#3654](https://github.com/withcoral/coral/issues/3654)).
- **Search Hits carry no match evidence.** Vector hits have no matched lexical tokens, so `matched_tags`,
  `matched_inputs`, Guidance Snippets, and dropping hits with no matched field are removed.
- **Background Embedder with predicate drain and content-hash reuse.** The Embedder runs asynchronously on low-priority
  OS threads (one `ort` session per thread, queries prioritized over indexing), draining stale rows by predicate rather
  than a queue table so indexing stays decoupled from writes
  ([ADR 0017](0017-universal-search-never-gates-the-catalog.md)). Vectors store the SHA-256 of their index text so
  unchanged Tools across new Provider Generations or index-text-only manifest changes reuse vectors within the same
  Workspace without re-running the model ([#3361](https://github.com/withcoral/coral/issues/3361)).
- **Vector storage sits outside the migration chain.** Because Postgres deployments with semantic search off must still
  boot without `pgvector`, boot prepares the vector table from the manifest and recreates it only when the dimension
  changes. Postgres stores denormalized filter columns beside `halfvec(384)` for exact single-table scans; SQLite uses a
  `sqlite-vec` `vec0` table paired with a plain key table (isolated in its own crate as the lone `unsafe` FFI call) and
  falls back to lexical if `EXPLAIN QUERY PLAN` shows filters do not reach `vec0`. Vector tables hold no foreign keys
  (reconcile cleans orphans).
- **Self-contained model delivery and fail-open queries.** Coral checks a read-only system path (baked into server
  images), then its state directory, and otherwise downloads the SHA-256-verified model from `withcoral/coral-releases`
  on GitHub Releases. Until the model and vectors are ready—or on any vector query error—retrievers silently fall back
  to lexical search and record the reason in telemetry ([#2855](https://github.com/withcoral/coral/issues/2855),
  [#3057](https://github.com/withcoral/coral/issues/3057)).

## Considered options

- **External embedding API or inference sidecar (TEI/Ollama).** Rejected: sends catalog text out of the deployment,
  needs API keys/network on Desktop, or adds a second supervised process on every platform.
- **Larger or late-interaction models (`Qwen3-Embedding-0.6B`, `bge-base`, `LateOn`).** Rejected: failed latency/memory
  floors on a single x86 vCPU without enough hit@10 gain to justify multi-token storage or higher cost.
- **HNSW approximate index on Postgres.** Rejected for now: loses recall, needs per-Workspace iterative-scan tuning and
  extra memory, while exact `halfvec` scans stay fast for current Workspace sizes.
- **Cross-kind vector merge or similarity score threshold.** Rejected: breaks ADR 0011's retriever boundary, and fixed
  similarity thresholds shifted across corpora and datasets.
- **Cross-Workspace vector reuse.** Deferred: needs a rule for timing side-channels across Workspaces.

## Consequences

- Large new Providers rank lexically for minutes until background embedding catches up; changing the model or inference
  settings re-embeds all Entities.
- Embedding CPU and memory (one model copy per Embedder thread) live inside the Coral process; if server contention
  becomes an issue, moving inference out of process will be a new decision. Where the Instance Roles are separate, only
  a Coral Instance that has the core role loads the model
  ([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)).
- Self-hosted Postgres operators must install `pgvector` or disable semantic search; large numbers of big Workspaces
  require sufficient Postgres memory to keep `halfvec` tables warm.
- Retained Task history pages can still carry old match-evidence fields, which Reef treats as optional.
