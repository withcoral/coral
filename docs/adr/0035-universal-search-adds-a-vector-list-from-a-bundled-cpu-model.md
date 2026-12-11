---
status: accepted
---

# Universal Search adds a vector list from a bundled CPU model

Each kind's retriever runs a vector query beside its lexical query, merges the two lists and marks each entry strong or
weak; the engine's fusion does not change. One embedding model, `BAAI/bge-small-en-v1.5`, runs on the CPU inside the
Coral process on Desktop and on the server. On a server that separates the Instance Roles, it runs inside each Coral
Instance that has the core role
([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)). A background
Embedder gives each Search Entity a vector of its text, and an
Entity without a current vector ranks by words alone. Search Hits carry no evidence. One setting turns the vector side
off.

The kinds are those of [ADR 0034](0034-every-callable-is-a-tool.md): Provider Tools, Private Tools and Shared Tools,
found through `coral.search`.

Universal Search ranked by words only, so a query that names a Tool by what it does, not by the words in its
description, missed it. On the labelled bench, hit@10 goes from 0.668 (words alone) to 0.753 (fused) on the Microsoft
Graph run (Set B, Postgres, 2,385 queries over 19,830 rows), from 0.737 to 0.844 on Set A over SQLite and from 0.761 to
0.852 on Set A over Postgres (998 queries), and no Provider falls below its lexical score at 10. The numbers and the paired tests are in
[the pick](https://github.com/withcoral/coral/issues/2865#issuecomment-6740646173); the design and its measurements are
on the map [#2856](https://github.com/withcoral/coral/issues/2856).

## Three limits set first

[#2845](https://github.com/withcoral/coral/issues/2845) fixed three things before any measurement:

- **No embedding API.** An API model ranks higher (OpenAI `text-embedding-3-large` scored 0.884 vector-only on Set A in
  the first test, against 0.826 for bge-small), but it sends catalog text out of the deployment, needs a key and network
  on every Desktop, and costs money per row. Deferred, not refused.
- **One CPU model inside the Coral process.** No sidecar, no separate inference server (TEI, Ollama), no GPU. A second
  process is one more thing to ship, supervise and update on three Desktop platforms and in the server image. The cost:
  the model's CPU and memory land in the Coral process, and a busy server can slow down. If that happens, inference
  moves out of the process; that is a new decision.
- **Measure first.** An offline harness (`tools/universal-search/prototype-semantic/` in coral-benchmarks) measured 24
  model files across dimensions, index texts, query texts and merge rules on both sets, on an M4 Pro and on one
  Skylake vCPU without VNNI, before any product code.

## The vector list

The vector query carries the lexical query's `WHERE`: the caller's discoverable Providers, complete Generations, policy
exclusions and the Provider filter. It reads only vectors of the current Embedder revision, and before the merge the
retriever drops each vector entry whose source stamp differs from its Search Entity's, so a vector of an old model or
of old text never ranks. Both queries return the window depth from the same read snapshot. The retriever merges them
by reciprocal rank with equal weight and cuts the result to the window. A Provider Tool is strong when the retriever's
own strong rule holds for it, wherever it came from, or when it is among a fixed number at the top of the vector list.
An Authored Tool is not strong by its place in the vector list. The rerank step makes it strong by a phrase, by a rare
path word when it is no farther than the Provider Tool of a fixed rank in the Provider Tool vector list before the
merge, or when it is strictly nearer than the nearest Provider Tool there
([ADR 0044](0044-a-rerank-step-decides-by-distance-whether-an-authored-tool-is-strong.md)). When the Authored Tool
or the Provider Tools have no distance, the rare path word decides alone. Each entry that the vector list holds
carries its distance for that step, and each answer carries the distances of its vector list; an entry of the lexical
list alone carries none. The vector side merges no list across kinds: the engine's strong-first fusion
([ADR 0011](0011-universal-search-engine-and-retrievers.md)) merges the windows by position. The manifest holds the
merge constants; [#3050](https://github.com/withcoral/coral/issues/3050) has their values.

- **The strong count is fixed.** It does not follow the request's limit, so the order is the same for every page size and
  offset pages ([ADR 0028](0028-search-pages-by-a-plain-offset.md)) do not repeat or skip rows. Vector hits that are
  never strong lose 2.1 to 3.8 points on Set B. The best similarity threshold was 0.2 to 2.4 points lower, its
  value moved between sets and models, and a threshold relative to the top hit marked all 50 vector hits strong
  on queries with a flat top.
- **Ties break by a stable key**, in the vector query and in the merge (for example `ORDER BY distance, tool_key`).
  Without it, a page can repeat or skip a row when the index has not changed.
- **Query text: the frozen query alone**, with the model's query prefix, embedded once per request by the engine and
  given to every retriever. The Task's goal added at most 0.8 points, none of it significant, and the bench's stand-in
  for it (the writer's full question, 102 characters at the median) is longer than a real Task intent (80 at most).
- **Index text.** A Provider Tool whose text fits the model's token limit: its Provider's display name with the words of
  its Call Path, its title, its description, and its distinct input and output field names. When that text exceeds the
  model's token limit, the Embedder keeps only input field names and shallow success-output field names, strips
  documentation appendices, code blocks, Markdown tables and link URLs from the description copy it embeds, and reserves
  the tail of the model's token window for those field names before cutting the cleaned description to the room left
  ([#3654](https://github.com/withcoral/coral/issues/3654)). On the expanded Set B corpus (27,101 Provider Tools), this
  changes only the 203 over-limit Tools (0.75%), removes all 128 cases where truncation dropped every field name, lifts
  over-limit hit@10 across every measured surface (+1.11 points on expanded Set B Postgres, p = 0.047; +0.86 points on
  expanded Set A Postgres; +0.62 points on expanded Set A SQLite; lifting Replicate from 90.91% to 94.32%, above its
  93.18% lexical floor), and reuses 99.25% of stored vectors unchanged. The stored description stays raw for the Search
  Hit Description Snippet and lexical search. A Private or Shared Tool: the words of its Call Path, its description and
  its input field names, with no token-limit shaping; none of the 90 measured production Authored Tools exceed the token
  limit, and on synthetic long single-line runbooks shaping loses 4.17 points by cutting runbook prose. Field names win
  on Set B; the signature line costs twice as much to embed for no gain there.

Rejected: weight 1:2 for the vector list (up to 1.4 points lower, and Notion falls below lexical); a strong count tied to
the limit; a merge in the engine across kinds, which would change ADR 0011's fusion for no measured gain; applying
bounded output field names corpus-wide to within-limit Provider Tools (gains +0.40 points on within-limit expanded Set B
Postgres at p = 0.103, missing the +1.0 point / p < 0.01 bar while forcing 94.38% of rows to re-embed on CPU and losing
2.53 points on Set C sentence and alternate-word queries); dropping success-output field names on over-limit Provider
Tools (inputs-only yields +0.00 points hit@10 and -0.99 points hit@1 across 812 over-limit expanded Set B Postgres
cases).

## Search Hits lose their evidence

`matched_tags`, `matched_inputs`, the Guidance Snippet and the rule that dropped a hit with no matched field go. The
Description Snippet starts at the beginning of the description. A hit from the vector list has no matched word to show,
and the drop rule would remove it. ADR 0011 states the new contract.

[The prototype](https://github.com/withcoral/coral/issues/2864#issuecomment-6685151365) measured no cost: the same hits
on every Set A page and pages 2.2% smaller; in duels the turns, tokens and cost per solve moved less than 9% with no
significant sign test. Reef reads the old fields as optional and keeps doing so, because retained Task history pages
still hold them.

## The model

`BAAI/bge-small-en-v1.5` (MIT, 33.4M parameters), the author's fp32 ONNX file, 384 dimensions, on Desktop (macOS arm64,
Windows x64, Linux x64) and in the server image. bge-base and jina-embeddings-v2-base-code score the same on every set
(p ≥ 0.13) at four times the cost per query and per row, and jina-code puts Notion below lexical. Qwen3-Embedding-0.6B
gains 2.1 points on Set B (p 0.0012), but on one Skylake vCPU a query takes 347 ms and the model needs 3.5 GB. Desktop
picks are judged on that vCPU as the x86 floor, not only on Apple silicon. One model for both targets means one
manifest, one delivery path and one set of bench results.

**Late interaction.** A late-interaction model (one vector per token, scored by MaxSim) earns its runtime only if it
beats the best single-vector model on Set B by at least 2 points of hit@10 with p < 0.01, and fits the target's latency
floor. LateOn, the best measured, beat Qwen3 by 0.8 points (p 0.20) and costs 188 ms a query on the x86 floor. Taking
one later changes the storage (a per-token blob per row, 14 to 34 times one 384-d vector; neither sqlite-vec nor
pgvector holds it as a vector), adds a MaxSim scorer in Rust over the fused top results, and removes the KNN query.

**Runtime.** [`ort`](https://github.com/withcoral/coral/issues/2867#issuecomment-6742949196), statically linked with
ONNX Runtime 1.31.0, in its own crate, `coral-embed`. Every session sets `AutoDevicePolicy::PreferCPU`: `ort`'s default,
`MaxEfficiency`, puts part of the graph on CoreML on macOS, four times slower with about seven times the memory. The
Rust vectors match the harness to 4.2e-7 with the same hit@10. A query embeds in about 3 ms on one M4 core and 12 ms on
one x86 vCPU; an embedding process peaks at 320 to 360 MiB; the `coral` binary grows by 29.6 MB on macOS and 32.9 MB on
Linux. Windows size and speed are not measured yet. Below x86-64-v3 the vector side stays off. The prebuilt runtime's
Windows 10 1903 floor is accepted.

**Manifest.** The model is a manifest compiled into the binary: model id, file names, download URL, SHA-256, size,
dimension, maximum tokens, query and document prefixes, index text, query text, merge weight and strong count. There is
no operator override. The Embedder revision is a digest of the model, inference and index-text fields that change stored
vectors, separate from the indexer revision, so a model or index-text change marks every Entity for the Embedder without
re-indexing words.

## The Embedder

The Embedder is the third supervised task beside Observer and Reconcile. It runs on OS threads at low priority. It has
one thread by default, so a user's machine stays responsive, and an operator can give it more. Coral loads one model
session for each thread, each with one intra-op thread, and a call takes any free session. On the bench texts, eight
sessions embed 4.7 to 4.9 times as fast as one.
Eight intra-op threads in one session embed only 2.0 times as fast. Each session adds a copy of the model in memory
([#3361](https://github.com/withcoral/coral/issues/3361)). A drain gives its batches to the threads, and each row of a
read is in one batch only. A query goes before every document that has not started, on any session. The
Embedder wakes on every index write, on the reconcile tick and at boot, and drains a predicate, not a
queue table: a vector is stale when it is missing, when its revision differs, or when its source stamp differs from the
row's `indexed_at`. It takes the oldest Generation first, in small batches, with one write per batch under the
Workspace's index lock that checks staleness again. A failed batch logs, backs off and retries once. When the retry
fails in the database, the Embedder skips nothing, starts no other batch, and stops until the next wake. When it fails in the model, the
Embedder embeds a fixed probe text; if the probe fails too, the model is down, and the Embedder stops the same way.
Otherwise it tries the batch's rows one by one, and a row that the model still refuses is skipped until its revision or
source stamp changes or the process restarts. A database failure in those tries stops the drain as above; it skips no
row, so the rows refused before it are tried again at the next wake. The probe stands in for the rows beside a failing row, so one bad row cannot hold back
every row behind it, even when it is alone in its batch. The skip list lives in memory; there is no stored per-row
failure state. Saving a Private Tool or publishing a Shared Tool never calls the model. Query embedding runs on a
blocking thread at normal priority.

Semantic search finds the Tools of a Graph-sized Provider (19,830 rows) after about 11.5 minutes on one x86 vCPU and 2.9
minutes on one M4 core; until then they rank by words. Two Coral Instances that have the core role, side by side or
overlapping during a rolling upgrade, can embed the same rows; the write checks staleness, so this costs CPU only.

**Reuse by text.** The model runs only for a text that has no reusable vector in the same Workspace. A new Generation gives
each Tool a new Search Entity, and a raised indexer revision can give a row a new stamp with the same text; without
reuse, either one made the vector of every such row again, also when one Tool of many changed or when only the Provider
Configuration did. Each vector row keeps the SHA-256 of the index text it was made from. Stored vectors from any
Embedder revision that shares the manifest's model and inference fields are reusable: when only the index-text rule
changes, a row whose own vector holds a valid stamped digest of its current text promotes its revision and source stamp
in place without running the model or rewriting the vector, while rows whose index text changed or that lack a valid
stamped digest run the model. Another row's vector of the same text from a reusable revision goes through the same write
as a model vector. Changing any model or inference field invalidates every prior revision. The kind of the Tool plays no
part. A digest counts only while the stamp written with it equals the vector's source stamp, because an older Coral in a
rolling update writes vectors without it. The vectors of a replaced Generation are sources until the reconcile pass
removes them.

## Storage

One vector table per backend (on SQLite, the pair of tables below), keyed like the entity table, with the revision and
source stamp beside each vector.
Coral creates it at boot from the manifest, before the Embedder starts, and drops and recreates it when the dimension changes. It lives outside
the migration chain, the one exception to that rule: a migration with a vector column fails on a Postgres without
pgvector, and Coral with the vector side off must start there. On a table that a Coral older than reuse by text made,
boot adds what reuse needs as nullable columns and an index, and keeps every row. A row without a digest is no source
until the Embedder writes its vector again; no backfill runs.

- **Postgres:** `halfvec(384)`, with the filter columns (kind, Provider, Generation, Tool key, Embedder revision) on
  the vector table, so the vector query reads it alone and scans it exactly. At the sandbox RDS shape the
  [scan](https://github.com/withcoral/coral/issues/2948#issuecomment-6689216657) costs about 1.55 µs a row: a Graph
  Workspace takes 31 to 37 ms, and p50 passes 50 ms at about 32,000 rows per Workspace. Joined to the entity table, a
  Provider filter made the planner sort by distance and nested-loop (p99 about 630 ms at 10 Workspaces), and the plan
  slowed as other Workspaces arrived. `halfvec(384)` keeps 26 MB per Graph Workspace against 44 MB for `vector(384)`.
- **pgvector is required on Postgres** while the vector side is on. The storage check creates the extension where its
  role may (the RDS master user may, as for `pg_trgm`) and otherwise refuses to start with a one-line remedy. With the
  setting off it checks nothing.
- **SQLite:** a sqlite-vec `vec0` table of `float[384]` (sqlite-vec has no fp16 type), version pinned, registered for
  the whole process before coral-db opens its first pool. The registration is one `unsafe` call, so it lives in a crate
  of its own and every other crate keeps `unsafe` code forbidden. `vec0` finds a vector by an integer rowid, and the
  entity table has no integer key that `VACUUM` keeps, so a plain key table beside it holds each vector's rowid with
  its revision and source stamp; the two are created and dropped together. The vector query takes the eligibility SQL
  through `rowid IN (subquery)`. sqlite-vec is best effort: if `EXPLAIN QUERY PLAN` shows the filter does not reach
  `vec0`, SQLite stays lexical, with no BLOB scan or other workaround.
- **No foreign keys**, not even to `workspace_records`. A `vec0` table cannot hold one, and a cascade from a source
  makes a delete wait for the index ([#2684](https://github.com/withcoral/coral/issues/2684)). The Reconcile task removes
  vectors whose Search Entity or Workspace is gone. Retrieval reads only live sources
  ([ADR 0017](0017-universal-search-never-gates-the-catalog.md)), so an orphan never reaches a page; ADR 0017 states
  this exception.

Rejected for now: HNSW. It makes a large Workspace fast (about 4 ms) but loses 3 to 6% recall, needs an iterative scan,
`ef_search` of 200 or more and a custom plan per Workspace, and its index needs memory too.

## Delivery

One find-or-fetch path in the Coral process; Electron takes no part. The process looks for the manifest's files under a
read-only system path first (the server image puts them there), then under `models/<model id>/` in its state directory.
If they are absent, it downloads them from a model release in `withcoral/coral-releases` through the outbound client, to
a temporary name renamed after the SHA-256 matches, and retries with backoff while the process runs. GitHub Releases is
the one download host Coral already trusts; no Coral bucket exists. Search is lexical until the files land. Folders the
manifest no longer names are deleted after the new model lands. A host without network access gets the files at the
system path, or turns the vector side off.

## The setting and failures

One process-wide setting, read at boot, turns the vector side off; the vector side is on by default. Off means no query
embedding, no Embedder thread, no download and no extension check.

A failure on the vector side at query time (model absent, session error, vector table missing during a rolling update,
vector query error) gives that retriever its lexical list alone. It never puts the retriever in the `Error` state, and
the page says nothing. Telemetry says it ([#2855](https://github.com/withcoral/coral/issues/2855)): the retriever's
span records whether it merged the two lists or used the lexical list alone, with one reason for each cause above, for
the setting and for the CPU floor ([#3057](https://github.com/withcoral/coral/issues/3057) names them). A span times
the query embedding, and the Embedder reports its backlog, batch durations and skipped rows, and for each write the
vectors it reused and those the model made.

## Consequences

- Search Hits change shape. Programs that read `matched_tags`, `matched_inputs` or the Guidance Snippet get nothing.
- A new Provider, and each Tool whose text changed, ranks by words for minutes. A new Generation whose Tool texts did
  not change has its vectors without the model when the Embedder reaches it before the reconcile pass removes the
  replaced Generation; an Embedder busy with other rows can miss that. Vectors written before reuse by text have no
  digest, so the first new Generation of each Provider after the upgrade embeds all its Tools again. On a server,
  Workspaces share the Embedder's threads: on one thread, ten new Graph-sized Providers take about two hours.
- Vectors cost database memory. On db.t4g.medium (4 GiB) the vectors of about 17 Graph Workspaces stay warm at
  `halfvec(384)` (extrapolated from 10 measured); past that the instance swaps and a query takes 0.8 to 2 s.
- The Coral process carries the model: about 30 MB of binary, a 133 MB model file, and up to about 360 MiB while it
  embeds on one thread. Each further thread adds a copy of the model. Where the Instance Roles are separate, each Coral
  Instance with the core role carries it, and a Coral Instance without the core role loads no model.
- On SQLite, the writes of several Embedder threads wait for the one writer. Under heavy publishing, a write can reach
  the write time limit. The drain then stops until the next wake and skips no row.
- Self-hosted operators on Postgres install pgvector or turn the setting off.
- A model change is a code change: a new manifest, a new revision, and every Entity re-embeds. An index-text change also
  gives a new Embedder revision so every Entity is checked, while Entities whose shaped text did not change and whose
  stored vector carries a valid stamped digest promote their existing vectors in place without running the model. A new
  dimension recreates the vector table.
- Not decided here: how Workspaces share the Embedder on a busy server, a cap on embedded Workspaces or a larger
  database class, HNSW past a row count, tuning the merge weight on real queries, query text beyond the frozen query
  (the Task intent, the search `intent` argument), and reuse of vectors across Workspaces, which no case needs now and
  which needs a rule for the timing signal between Workspaces
  ([#3361](https://github.com/withcoral/coral/issues/3361)).
