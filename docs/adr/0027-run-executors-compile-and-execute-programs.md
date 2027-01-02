---
status: accepted
---

# Run Executors compile and execute Coral Programs outside the Coral process

Every V8 isolate that compiles or executes Principal-authored code runs in a **Run Executor**, a separate `coral`
process outside Coral's control plane. The Coral process starts no V8 isolate in production (the in-process engine stays
only for tests). A Run Executor isolates Program resource use and crashes from the control plane and allows scaling or
running Programs on another runtime.

This replaced the earlier in-process **Run Owner** and **Run Inbox** design: Runs now wait in the database with no
owning Coral Instance, Run Executors dial Coral to take them, and outside requests commit directly under the Run Ledger
head. [Map #2629](https://github.com/withcoral/coral/issues/2629) holds the measurements and detailed specs.

## Decisions

- **Run Executors always dial Coral.** Every Run Executor opens one authenticated HTTP/2 gRPC connection to Coral's
  Run Executor listener (plaintext only inside a private network or loopback, with TLS terminated at the boundary),
  carrying a pull stream for room/compiles and one Run stream per Run, with its bearer token on every call. By default,
  each Coral Instance spawns bounded local child processes on demand so upgrades keep working with zero new config;
  operators turn local children off to run standalone container Run Executors for access isolation and independent
  scaling.
- **Database queue with pull-stream takes.** Acceptance writes the waiting Run to the database and rings a named queue
  signal (`coral-db`), avoiding polling and avoiding waking every Coral Instance on unrelated commits. Each Coral
  Instance runs a take loop across its pull streams, claiming oldest waiting Runs up to each Run Executor's reported
  free room. Coral never refuses a Run for capacity; taken Runs that fail to start return to waiting.
- **Three fenced writers under one Run Ledger head.** Keeping the Run Ledger invariants—prefix-complete Events, exact
  Run Output Budget, eager admission, bounded Fan-out Limit, and a held Policy Enforcement Point reading authority facts
  under shared locks—any nonterminal Run has three writers: the loop holding its Run stream, the Coral Instance
  receiving an outside request (approval decision or cancellation), and one lease-elected sweeper. Every write is
  predicated on the Run's claim and ledger head, so the first commit wins with no Run Inbox or cross-instance RPC. A
  single per-instance change-signal reader batches head checks for all local loops.
- **Reconnect without resuming.** A started Run survives the loss of its link or Coral Instance: the Run Executor
  redials any Coral Instance that has the core role, receives the committed request watermark, and resends unconfirmed
  requests in order. Only dispatches in flight on the dead Coral Instance are lost, settling as `indeterminate`
  (`upstream_incomplete`); the Program continues. Coral never snapshots or resumes a dead isolate. During a
  **Shutdown Drain**, a Coral Instance stops starting new dispatches on remote Run streams and moves each cleanly once
  its pull stream is gone and its in-flight dispatches finish; remote streams still open at the drain limit close
  forcibly and their in-flight calls end `indeterminate`. Local children cannot move, so they keep dispatching through
  the drain and at the drain limit end `Interrupted` (or `TimedOut` if past their deadline). The drain also finishes the
  requests in flight on the Coral Instance's other listeners, and the one limit covers all of it
  ([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)).
- **Clock decisions stay inside fenced writes.** Only the Run stream loop and the lease-elected sweeper compare a clock
  against deadlines; readers display recorded state beside deadlines and never derive expiry from `now`. Terminations
  commit first (ending the Run and open Invocations in one chunk with no grace period), then notify the Run Executor.
  Liveness is tracked by one lease per Run Executor, not per Run.
- **Compiles ride the pull stream with database relay fallback.** Each Run Executor keeps one warm compiler with its own
  compile room separate from Run room, so full Run capacity never blocks compilation (including saves made inside a
  running Program). A Coral Instance holding open pull streams uses its own; one with no pull streams relays compiles
  through a database row to any instance with compile room.
- **Zero-trust Run Executor authority.** Coral admits a Run Executor only by operator-configured bearer token (required
  when binding off loopback or when local children are disabled) or stdin token for a local child, outside `[outbound]`.
  A Run Executor receives no Workspace, Principal, Task, Account, or Provider credentials; Coral enforces authorization,
  policy, and approval on each request (while the Run Executor checks output values/limits and the Run Output Budget
  before sending, and Coral confirms at commit).
- **Independent telemetry, Coral-owned spans.** A Run Executor opens no spans—Coral owns every Run and compile span,
  passing trace context for correlated logs—and exports its own OTLP metrics/logs directly rather than carrying metrics
  over the link ([#2705](https://github.com/withcoral/coral/issues/2705)).
- **Remote runtimes sit behind a bridge.** A runtime that cannot speak gRPC directly (assessed on paper for Cloudflare
  Workers in [#2640](https://github.com/withcoral/coral/issues/2640)) is driven by a Run Executor bridge container that
  speaks the standard link to Coral.

## Versions

One `PROTOCOL_LEVEL` integer covers both `link.proto` messages and the Program Runtime Surface (`globals.json`). A
release that changes either raises it by exactly one, enforced by `scripts/check-protocol-level.sh` (alongside
[ADR 0046](0046-each-protobuf-api-works-with-the-previous-release-in-both-directions.md)'s wire compatibility checks).
Each side accepts peers within ±1 level so Coral Instances and Run Executors roll independently without version-aware
routing:

- **Message or field:** two releases—one teaches both sides to read it, the next starts sending it (removals go in
  reverse). A field whose absence matches older behavior takes one step.
- **Runtime global:** three releases—because the compiler runs on the Run Executor's release, the compiler accepts a new
  global two releases after Run Executors provide it (and stops two releases before removal). Built-in Tools are passed
  per compile from Workspace admission and need no version steps.

## Considered options

- **Keeping an in-process Run Owner or Run Inbox.** Rejected: isolates belonged in separate processes, and testing showed
  fenced per-Run chunks racing direct outside commits kept the Run Owner's burst throughput without an inbox, broker, or
  cross-instance forwarding.
- **Coral dialing Run Executors, or Run Executors polling.** Rejected: dialing breaks behind NAT and hosted fleets;
  polling adds idle traffic where room reports plus a named queue signal suffice.
- **Waking the take loop on the general change signal.** Rejected: unrelated commits caused excessive wakeups and adding
  a throttle interval added ~30 ms latency to every Run ([#3496](https://github.com/withcoral/coral/issues/3496)).
- **Postgres advisory locks for sweeper election.** Rejected: dead nodes hold locks until TCP timeout; a lease row gives
  Coral its own bound.
- **Carrying Run Executor metrics over the gRPC link or opening spans in Run Executors.** Rejected: couples link schema
  to every new metric and duplicates span ownership.
- **Local children off by default, or unbounded.** Rejected: off by default breaks existing upgrades; unbounded children
  can OOM-kill Coral's container.
- **Not-ready health check without a Run Executor.** Rejected: would take down Reef, sign-in and MCP during a Run
  Executor outage.
- **Snapshotting isolates to resume lost Runs.** Rejected: Coral never resumes a Run.

## Consequences

- A Run waits in the queue until room exists; its deadline starts only when a Run Executor loads it and Coral commits
  the start chunk.
- A lost Run Executor ends its started Runs once its lease lapses; unstarted Runs return to the queue.
- A Coral Instance with open pull streams compiles only on them rather than borrowing idle compilers from other
  instances, avoiding extra database relay writes on the normal path.
- Local children share Coral's OS user and container memory limit; production isolation and scaling use standalone Run
  Executor containers with local children disabled.
- A Run CPU Budget enforces thread CPU time safely without `unsafe`; Windows lacks a safe thread-CPU call, so operators
  cannot lower the CPU budget there.
- Request work and Run Ledger commits share one database pool, with no reserved capacity.
