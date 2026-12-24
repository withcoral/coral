# Repository guidance

## Canonical context

- Use `GLOSSARY.md` as the product glossary.
- Issues live in `withcoral/coral`. Always pass `--repo withcoral/coral` to
  `gh`; this checkout also has an unrelated `upstream` remote.
- The PR title becomes the squash commit that release-please reads. Use
  Conventional Commits, `type(scope): summary`, and keep the title current as
  the branch changes. Only `feat`, `fix`, `perf`, and breaking (`type!:`)
  titles open a release PR and reach the changelog, so give a user-visible
  change one of those. The scope appears in the release notes, so name what a
  user sees, not an internal codename: `ui` for Reef and Wax, never `reef`.
  `.github/workflows/pr.yml` lists the rejected scopes.
- Tracker conventions, triage labels, and domain-document rules are under
  `docs/agents/`.

## Durable boundaries

- Keep transport and presentation adapters thin. Put domain behavior behind a
  transport-neutral interface.
- Coral keeps no MCP session: every MCP request stands on its own credential,
  so any Coral Instance serves it
  ([ADR 0029](docs/adr/0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)). Do
  not hold state between a client's requests in the Adapter, and do not send a
  client anything outside the response to its own request.
- The Workspace, Catalog, Provider, Tool policy, authored Tool, Universal
  Search, Run, Task and Agent model errors each state the database error
  behind them (`database_error`, `into_database_error`). The Provider, Tool
  policy, authored Tool, Universal Search, Run and Task errors also state the
  Workspace refusal they wrap (`workspace_refusal`; `refusal` on
  `coral_workspace::Error`). Each names every variant. Ask the error for
  these facts; do not match its variants to find them, and give a new error
  that another module wraps the same methods. A caller still matches the
  outcomes of the call it made, and an Adapter reports a wrapped error as
  that error's own mapper does.
- A method whose change can conflict takes the etag its caller read as a
  `coral_workspace::IfMatch` argument, and a Workspace administration method
  that must not run twice takes a `coral_workspace::RequestId` argument
  ([ADR 0039](docs/adr/0039-a-change-takes-its-precondition-as-an-argument-and-a-resources-version-lives-on-its-row.md)).
  Do not carry either in `ChangeContext`, and do not make either optional. An
  Adapter reads them with `IfMatch::parse` and `RequestId::parse`. A Provider
  Publication keeps its own `coral_provider::ManagementRequestId`, which
  replays the stored result. `IfMatch::any()` is compiled only under
  `cfg(test)` and the `test-fixtures` feature, which only dev-dependencies
  enable: a test whose subject is not the conflict check passes it.
- The Coral process starts no V8 isolate. Compile and execute only through a
  Run Executor (ADR 0027).
- A change to the messages in `link.proto` (a comment or a format edit is
  none) or to the Program Runtime Surface's `globals.json` raises
  `PROTOCOL_LEVEL` by one over the last release, and takes the steps that the
  Versions section of ADR 0027 gives a message, a field or a global.
  `scripts/check-protocol-level.sh` checks the level.
- Each protobuf API works with a peer one release back, in both directions,
  because the chart rolls Coral Instances, Reef and Run Executors in no order
  ([ADR 0046](docs/adr/0046-each-protobuf-api-works-with-the-previous-release-in-both-directions.md)).
  A method or field that Reef or a Coral Instance relies on ships one release
  before it relies on it, unless the side that relies on it works without it.
  `scripts/check-proto-compat.sh` checks the wire and keeps every method and
  service; it cannot see what a peer relies on.
- Read process environment only at process bootstrap. Pass explicit values to
  domain code. The `env` Secret Store is the one exception: bootstrap hands it
  a reader, and it reads only under its guarded prefix (ADR 0036).
- Bootstrap builds one `coral_db::Clock` (`Launcher::clock()`). Give a new
  reader of the time that clock, not a `SystemClock` of its own, so that a
  test can drive it. Code that only decides takes the instant from its caller.
- A sweep, a check or a cleanup that the server runs on a cadence is a
  periodic pass. Its module exposes the pass as one function, and bootstrap
  schedules it with `Passes` (`crates/coral-app/src/bootstrap/periodic.rs`); do
  not give a new pass its own timer loop. Search reconciliation keeps its own
  supervisor. A timer that belongs to one connection, stream or child process,
  such as a keepalive or a lease renewal, is not a pass.
- Route untrusted outbound HTTP through `coral-outbound::Client`. Pass the
  bootstrap-resolved operator destination policy to domain modules. Identity and
  inbound listener selection do not determine outbound permissions. See
  [ADR 0008](docs/adr/0008-outbound-network-permissions.md) for composition defaults.
  That policy is for Providers. Fetch a client metadata URL through
  `coral_outbound::MetadataClient`, which resolves public addresses only.
- Keep cross-crate W3C propagation, safe telemetry fields, the `coral.*`
  metric catalog, and export filtering in `coral-telemetry`. Domain modules own
  signal timing and record metrics through `coral_telemetry::metric`.
  Application bootstrap owns exporter configuration.
- A Run Executor opens no span: Coral opens every span of a Run and of a
  compile. A number that only a Run Executor knows is a metric that the Run
  Executor records through its own exporter, not a new field on the link
  (ADR 0027).
- Keep generated files marked `linguist-generated` in `.gitattributes`.
- A build that Coral publishes sets `RUSTY_V8_ARCHIVE_SHA256` to its target's
  digest in `[workspace.metadata.v8-archive]` in `Cargo.toml`, so the v8
  crate's build script rejects a downloaded V8 archive with another digest.
  Desktop staging reads the table and `docker/Dockerfile` repeats its Linux
  rows; give a new published build the same pin.
- Sign-in modes sit behind `coral-sign-in` (`SignInModeFactory` in
  `Extensions::sign_in_modes`), keeping core free of enterprise mode names
  ([ADR 0033](docs/adr/0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md),
  [ADR 0047](docs/adr/0047-a-saml-response-is-accepted-only-in-the-browser-that-began-the-sign-in-and-one-store-holds-every-user-identifier.md)).
  Core owns the sealed sign-in cookie, User provisioning, authorization codes,
  and tokens; a mode owns its protocol endpoints, `SameSite` choice, and
  verification. Do not add a server-side pending-sign-in or assertion-ID replay
  table: an unsolicited response restarts a fresh sign-in via Reef when
  configured, or refuses directly
  ([ADR 0047](docs/adr/0047-a-saml-response-is-accepted-only-in-the-browser-that-began-the-sign-in-and-one-store-holds-every-user-identifier.md)).

### Enterprise code in `ee/`

[ADR 0033](docs/adr/0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md)
has the reasons; `ee/AGENTS.md` has the rules for work inside `ee/`.

- Code outside `ee/` never depends on, imports, feature-gates on, or names
  code inside it, tests included. Build, release and dev tooling may select the
  `coral-ee` package. When an Enterprise Feature needs something new from the
  rest of Coral, add a general extension point outside `ee/` first; the same
  PR is fine. `scripts/check-ee-boundary.sh` checks part of this.
- Gate enterprise behavior on the Edition at runtime, never on a Cargo feature
  or `cfg`.
- `ee/` never adds a migration. Put the schema an Enterprise Feature needs in
  the shared chain, named for the general concept.
- A plain `cargo build` builds the Apache-2.0 `coral`. Build the released
  binary with `-p coral-ee`, never from a `--workspace` build: Cargo builds a
  dependency shared by several packages once, with every feature any of them
  asks for.
- `ee/` code, commit messages, PR titles and descriptions are all public.

### Persistence

- Keep domain database queries, table identifiers, row mapping, and persistence
  encoding in `repository.rs`, `*_repository.rs`, or `repository/` modules.
  Keep authorization decisions, lifecycle rules, and outcome selection in domain
  code outside those files. Domain code owns transaction choreography; repository
  facets join its transaction and retain scoping, locking, and conditional-write
  predicates needed for atomicity. Return typed evidence rather than raw rows or
  query expressions to domain callers.
- Mark observable mutations with `Transaction::execute_change` in the owning
  repository (or through its existing lifecycle/Run evidence write). Reads, row
  holds (`fetch_optional_locked`), and worker-lease renewals (`execute`) must
  not wake activity observers or Run waits. Time-dependent visibility also
  needs an observation deadline.
- A write that makes a Run wait for a take, such as an acceptance or a
  put-back, rings `run_repository::QUEUE` with `Transaction::ring_on_commit`.
  The take loop follows only that signal, so a Run whose write rings nothing
  can wait up to the loop's backstop.
- A `coral-run` write that can add a request to `notification_recipients`
  or remove one rings `history_repository::NOTIFICATION_QUEUE` the same way:
  a new Approval Request or one that leaves `pending`, and a `pending`
  Invocation that starts to wait for a connection, stops, or ends. The Web
  Push delivery pass reads the queue on that signal, at a due time, when a
  send ends and at its backstop, not on every commit. A write of another crate that changes the queue (a
  connection request's end, a Membership, a rule) rings nothing and waits
  for the backstop.
- Open read-only work with `Database::begin_read_snapshot` and non-holding
  checks. `Database::begin` takes SQLite's write lock at `BEGIN`, so it waits
  behind every other writer.
- A list that can grow without limit pages by a plain key in its owner, with
  `coral_db::PageRequest` and `Page`; its cursor binds nothing
  ([ADR 0037](docs/adr/0037-lists-page-by-a-plain-key.md)). Directory user
  listing is an explicit exception: it pages by 0-based offset and limit in
  `UserId` byte order and returns `total_results`
  ([ADR 0037](docs/adr/0037-lists-page-by-a-plain-key.md),
  [ADR 0049](docs/adr/0049-a-directory-manages-people-through-stable-coral-user-ids.md)).
- The Policy Enforcement Point and the held rechecks before it read the fact
  rows they never write (a Workspace, a Provider, a policy rule, an Account)
  with `RowLock::Shared`
  (`Transaction::fetch_optional_locked`; `coral_db::RowLock` documents what
  each backend does). Other decisions hold those rows with
  `RowLock::Exclusive`, never a no-op `UPDATE`; a row the transaction goes on
  to write is always held that way.
  A row that two shared-hold decisions may both create for the first time (an
  Account placeholder, a connection request) is inserted with
  `ON CONFLICT DO NOTHING` and reread, since no shared hold serializes its
  creators.
- Program acceptance holds each Shared Tool row it links with
  `RowLock::Shared`, so one popular Shared Tool does not serialize acceptance
  across Members; the publish that moves its current revision and the removal
  that tombstones it hold the row exclusively. A Private Tool row keeps the
  exclusive hold: only its owner links it.
- A Run executes on a Run Executor over a Run stream
  ([ADR 0027](docs/adr/0027-run-executors-compile-and-execute-programs.md)).
  The Coral Instance that holds the stream hosts the Run's loop (the
  `run_stream::run_loop` module of `coral-run`). The loop applies the stream's requests in number
  order, commits each chunk under the claim and the head and marks it by its
  commit time, and rebuilds a chunk on a head that another writer moved
  under the claim, dropping the requests that writer committed. At the Run's
  deadline, at a CPU or memory limit, or when its Program host is lost, it
  commits what it applied, then ends the Run and its open Invocations in one
  chunk, and only then does the stream hear of it. A reopen of the
  stream starts a new loop, rebuilt from the ledger; the loop it replaces
  rebuilds nothing, and its chunk is refused. A loop writes its Run only
  while the row names its Coral Instance as the stream's holder. In the
  Shutdown Drain, a loop dispatches no call the Program makes after the
  drain starts, and once its Coral Instance holds no pull stream and no
  dispatch is in flight, it detaches and ends the stream cleanly. At the
  drain's length it moves the stream at once, and the Coral Instance the
  stream reopens on ends the calls still in flight `indeterminate`. A local
  child's stream can reopen only on its parent, so
  its loop keeps dispatching through the drain, and at the drain's length
  it ends the Run Interrupted, or TimedOut past its deadline.
- A nonterminal Run has three writers: its loop, the Coral Instance that
  receives an outside request for it (a decision on one of its Approval
  Requests, or a cancellation), and the Run sweeper, one Coral Instance at a
  time, elected by a lease row. Each writes under the claim and the head, so
  the first commit wins: a receiver whose write found the head moved rereads
  and retries a bounded number of times, then answers
  `RunRequestNotYetRecorded`, which its caller retries. Each takes its rows in
  one order: the Invocation and Approval Request rows, then the Run row;
  none holds the Run row first. A loop learns of another writer only from
  the Run's head, so give such a writer no side table to tell it. Only the
  loop and the sweeper compare a clock with a deadline: the receiver records
  a decision as made and a cancellation as Canceled. A waiting Invocation
  parks with its loop and never polls or subscribes to the change signal
  itself; its Coral Instance's wake-up reader wakes the loop, and the held
  recheck decides. Readers show the recorded state beside a deadline and
  never derive TimedOut or Expired from `now`. A connection request is
  Account-owned: the Account module records its expiry when a holder reads
  it, and the loop's timer only wakes the Invocations parked on it.
  Retention holds and deletes terminal Runs only.
- A Run write ends on the database's answer, never on the clock: an
  unanswered write (`Error::is_operational`: a lost connection, a session the
  database ended or refused, a pool timeout, a lock race) means a reread and
  a retry with bounded backoff until the answer comes or the loop has
  retired, and a definite answer (a rejection, a claim mismatch, an ended
  Run, a corrupt head) stops it. The loop's own end of its Run (at its
  deadline, at a CPU or memory limit or a lost Program host, at the drain's
  length for a local child, or on a reopen that finds its Principal gone or
  its `Open` broken) alone retries every answer but a claim mismatch or an
  ended Run. An end that reaches a loop whose commit was refused goes
  through the terminal write instead, which stops on a definite answer and
  leaves the Run to the sweeper. No write records a termination intent or
  waits a grace: the chunk that decides a termination ends the Run.
- A write to a source never touches the Universal Search tables, and they keep
  no foreign key to a source but the Workspace (the vector table keeps none).
  Notify `SearchIndex` after the commit with ids alone; its reconcile pass
  repairs what a notification missed
  ([ADR 0017](docs/adr/0017-universal-search-never-gates-the-catalog.md)).
- The transaction that removes a Private or a Shared Tool also removes its
  exact rules: the caller that owns the transaction joins
  `coral_policy::remove_authored_tool_rules_in_transaction` with the removed
  Tools' keys.
- A Provider Generation row is written once and never updated, and its id is
  never reused: to change a catalog, publish a new Generation, in a migration
  or a repair as in product code. `coral_catalog::SchemaGraphCache` relies on
  it: a Coral Instance serves a Generation's parsed schema graph from memory
  while the cache holds it, and never rereads the row to check it.
- An instant is a `coral_db::UnixNanos` and a span is a `std::time::Duration`.
  A repository binds and decodes `UnixNanos` directly, and a row struct keeps
  its column's name. A crate that still carries an instant as an `i64`
  converts at its call edge with `UnixNanos::new` or `.get()`.
- Give each independently identified entity one stable ID as its sole primary
  key. Use a composite primary key only when the tuple is the domain identity.
- `user_identifiers` holds both Identity Provider sign-in identifiers
  (`subject`, `name_id`) and Directory identifiers (`directory_user_name`,
  `directory_external_id`)
  ([ADR 0047](docs/adr/0047-a-saml-response-is-accepted-only-in-the-browser-that-began-the-sign-in-and-one-store-holds-every-user-identifier.md),
  [ADR 0049](docs/adr/0049-a-directory-manages-people-through-stable-coral-user-ids.md)).
  Queries checking whether a User has an Identity Provider sign-in identity
  must filter `user_identifiers.kind` to sign-in kinds (`subject`, `name_id`);
  Identity Provider sign-ins check `user_identifiers` first by `(kind, value)`,
  falling back on a missing OIDC Subject to an unlinked `users.subject` row only
  when that User holds no stored sign-in identifier yet and linking it.
  Built-in Sign-in resolves Members by email and Sign-in Credential instead
  ([ADR 0045](docs/adr/0045-coral-can-sign-people-in-without-an-identity-provider.md)).
  New identity channels add identifier kinds to `user_identifiers` rather than
  new lookup tables or columns on `users`. Non-OIDC Users leave `users.issuer`
  and `users.subject` null; OIDC Users keep them for issuer-affinity checks and
  `idp_iss`/`idp_sub` token claims.
- For Workspace-owned data, every externally influenced read or write must
  match both the Workspace and entity identity, even when the entity ID is
  globally unique. Two exceptions find a row with no Workspace, and the
  Workspace of the row found scopes every later read. Agent authentication at
  the Organization MCP Endpoint finds the Registration by credential verifier
  alone, because the credential is a secret, not an ID. A Run stream's `Open`
  comes from a Run Executor the link admitted, and finds the Run by its id
  and the execution claim a take gave that Run Executor.
- Add every schema migration to `crates/coral-db/migrations`, the one shared
  chain. Write one portable file that both databases run. When SQLite and
  Postgres must perform a step differently, add one file with the same name to
  both `postgres/` and `sqlite/` instead. The one exception is the Universal
  Search vector table, which
  [ADR 0035](docs/adr/0035-universal-search-adds-a-vector-list-from-a-bundled-cpu-model.md)
  keeps out of the chain so that a Postgres without pgvector still runs it.
- Change a schema only by adding a migration. Never delete a migration that
  is on `main`, or change its file name or bytes: databases created from an
  earlier `main` must keep booting.
  `scripts/check-migrations.sh` checks this.
  Keep the fence that rejects state written by Coral 0.x.
- A migration also follows the schema rules under Rolling upgrades.
- Keep schemas portable across SQLite and Postgres and fail on schema drift;
  do not use `IF NOT EXISTS` to hide unexpected state.
- When a migration needs a database feature whose availability it cannot
  ensure or diagnose clearly, such as `pg_trgm` or FTS5's trigram tokenizer,
  check it at boot before the chain runs, as `coral_search::prepare_storage`
  does. The check names the feature and what the operator can do about it.
- Universal Search's vector table (on SQLite, a key table and a sqlite-vec
  table) is the one table outside the chain, so a Postgres without pgvector
  still runs the chain. While
  `[search] semantic_search_enabled` is on, boot needs pgvector on Postgres
  and sqlite-vec on SQLite, and `coral_search::prepare_vector_table` creates
  the table at boot and recreates it only when the manifest's dimension
  changes. On a table of that dimension, boot adds the nullable columns and
  the index of vector reuse when they are missing: the one place where
  Coral probes for a column. It refuses a reuse column or index of another
  shape, and keeps the rows and any other change to the key table. An older
  Coral writes that table with the columns it knows and leaves the digest
  stale, so the digest counts only while the stamp written with it equals
  the vector's source stamp, as `field_names_fingerprint` does on
  `search_entities`.
  `scripts/check-migrations.sh` rejects a migration that names pgvector.
- Run shared repository behavior tests against SQLite and Postgres. Use
  `make postgres-tests` for Rust repository tests. For Reel's Postgres product
  evidence, use the E2E scope and cadence under Validation.
  Both own disposable databases through `scripts/postgres.ts`.

### Rolling upgrades

[ADR 0043](docs/adr/0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)
has the reasons.

- A rolling upgrade runs two versions of Coral on one Postgres database (on
  SQLite, one process serves the database), and Coral names no window of
  versions. So make a change compatible: a Coral without it keeps working
  beside a Coral that has it, however old the first one is. Stagger a change
  that cannot be compatible across releases. One release makes every Coral
  able to do without the old thing or to read the new one, and a later release
  makes the break. The rules below apply this to each kind of change.
- The schema. The newer Coral migrates at boot while the older one still
  serves. Two rules follow.
  - The previous release keeps working on the schema that a new migration
    leaves. Keep a migration additive: a new table, a new index, a new column
    that is nullable or has a default. A new column changes no query that
    names its columns, so name them: no `SELECT *`, and no `INSERT` without a
    column list. To drop, rename, retype or tighten what a release uses,
    stagger the change across releases. One release adds the new shape and
    still writes the old one, because the release before it reads the old
    one. A later release, which follows one that no longer uses the old
    shape, migrates it away.
  - A newer release never runs on an older schema. Coral applies its whole
    plan before it serves, and code relies on that schema: do not probe for a
    table or a column, and do not keep a path for a database that lacks a
    migration.

  `scripts/check-migrations.sh` names each statement in a new migration that
  can break an older release, and says how to declare one that does not. It
  reads SQL text in the shared files and the Postgres halves, not stored
  values.

  A deployment may run any build of `main`, and two builds between two
  releases have one version. So a removal names a step, not a release: the
  migration of the change that stopped using what it removes. Give that
  change a migration. If it needs none, add a marker, a migration that holds
  only a comment. Coral acts on the name (`crates/coral-db/src/upgrade.rs`).
  On Postgres it applies the removal only where the named step is applied
  already, so an upgrade cannot skip the build that stopped. On both
  databases, no Coral whose plan lacks the named step starts afterwards. The
  check accepts a named step only when a release has it, so that no release
  holds both halves of a stagger. The removal also names the first release
  that has the step. Coral decides nothing by it: a refusal names it, so
  that the operator knows which version to start first. The check prints the
  release to write.
- A stored value. A release reads a new value, such as a new `kind`, before
  any release writes it, and no migration rewrites rows into a form the
  previous release cannot read. The migration check does not read stored
  values: keep this rule yourself.
- An encoding that two versions both read, such as the sealed sign-in cookie
  (`sealed_handshake`), an access token, a page token or a stored encoding. A
  release reads both forms before any release writes the new one. No check
  runs an older Coral against the new form: keep this rule yourself.
- A protobuf API. An upgrade rolls `coral`, `coral-web` and Run Executors in
  no order, so each protobuf API works with a peer one release back, in both
  directions. The protobuf rule under Durable boundaries has the steps for a
  new method or field and for a removal, and
  [ADR 0046](docs/adr/0046-each-protobuf-api-works-with-the-previous-release-in-both-directions.md)
  has the reasons. The Run Executor link also follows the protocol level of
  [ADR 0027](docs/adr/0027-run-executors-compile-and-execute-programs.md).
- A setting. Give a new setting a default, so that a config without it
  starts every version. Remove a setting in one release: Coral refuses a key
  that it does not know, so that release does not start on a config that
  still holds the key. Name the key in the release notes.
- Search rows. A change to how Coral indexes or embeds needs no stagger and
  no migration: search rows are derived, and any Coral builds them again.

### Reef and Desktop

- `apps/reef/server-tracing.js` owns Reef's server spans. Keep their attributes
  within the keys `coral-telemetry` exports (`crates/coral-telemetry/src/field.rs`);
  no export filter runs in Reef, so a new attribute reaches the backend as written.
- Wax (`apps/reef/app/wax`) owns reusable visual behavior and styling. Extend
  its primitives when a UI needs a missing capability; app-specific modules
  compose Wax and own layout, not a parallel set of controls or theme values.
- `apps/reef/app/wax` stands alone, so that another app can use a copy of that
  one folder. A Wax file imports a package or another Wax file. Put a helper or
  an asset that Wax needs in that folder.
- When a table row opens a page, pass the path to `Table.Row`'s `to` so a
  click anywhere in the row opens it, and link its name with `Table.RowLink`.
  Do not make only the name a link, or style the name as a link.
  Use `Table.useRowCursor` so ↑, ↓ and Enter reach the rows.
- Match a filter field's text with `filterQuery` (`apps/reef/app/wax/utils/filter-query.ts`),
  not `includes`, so every filter trims the query and ignores case the same
  way. To bold the matches, use Wax's `HighlightedMatches`.
- Do not show status or meaning with color alone. Pair color with a distinct
  icon shape or text, so color-blind users can read it (WCAG 1.4.1).
- Browser access to Coral belongs in React Router server loaders, actions, and
  explicit resource routes. Live updates are the one exception:
  `apps/reef/app/lib/activity-stream.ts` holds the only streaming connection,
  to a same-origin resource route. Loaders supply initial data; streams only
  push later changes. Reef's `.oxlintrc.json` and
  `app/__tests__/architecture.test.ts` enforce the rest of this boundary.
- The organization's settings have their own navigation, which replaces the
  sidebar's workspace switcher and pages. A page joins them by sitting under
  the `routes/settings.tsx` layout in `routes.ts`. Do not decide which
  navigation to show from a page's path: the pages keep unrelated addresses.
- Add or extend Reef Vitest coverage when a change fixes a reproducible bug,
  introduces branching behavior (validation, state transitions, or error handling),
  or affects security or an architecture invariant. Name the failure the test
  catches and assert observable behavior through the owning module's interface.
  For bug fixes, verify that the regression test fails without the fix.
- Keep tests beside the behavior they protect. Exercise existing module boundaries;
  do not extract single-use helpers solely to test them or assert implementation
  details. Use Storybook and Chromatic for visual states and browser tests for
  behavior that depends on browser APIs or a complete user journey. `npm test`
  runs every story's `play` function in Chromium, so an assertion there is a
  test; give each behavior one home, a story or a Vitest test, and query by role
  and label with Testing Library in both. After a `click`, the pointer stays
  on the element, so a `hover` on it does nothing: `unhover` it first. Wait
  for an animated popup with `waitFor`, since `expect(await findBy…)` checks
  it only once. Styling and
  static markup changes alone do not need Vitest coverage. Vitest coverage does
  not replace required product-journey or local/remote parity evidence.
- Use vanilla-extract, not Tailwind.
- Format Reef with `npm run format --prefix apps/reef` (oxfmt). Do not run
  `prettier`: a dependency installs it, but it uses other settings, and oxfmt
  keeps the objects it splits across lines, so `oxfmt` afterwards does not
  undo it.
- Reef has one build for every deployment. Do not add a Desktop build marker
  or branch Reef on its host. Desktop's window behavior belongs in the
  `apps/desktop` main process.
- Do not make CI download a GitHub release asset that it cannot restore from a
  cache; GitHub's release downloads fail for minutes at a time. Packaging
  downloads no Electron artifact once `npm ci` and
  `.github/actions/electron-cache` have run: `electronDownload.checksums`
  stops electron-builder fetching `SHASUMS256.txt`. electron-builder's own
  tools (AppImage, NSIS, 7-Zip) still download on a fresh runner. Keep the
  Electron path offline when you add a package target, and cache a new
  downloaded tool.
- User-facing copy across Reef, Desktop, notifications, and standalone auth/MCP
  HTML follows `docs/agents/copy.md` — read it before adding or editing UI
  strings, dialogs, errors, or notifications.

### Tests

- Test each rule once, at its owner: the crate or module that implements it.
  Transport and route tests assert their contract (status, reason, projection)
  and leave domain rules to the owner's tests.
- Assert a denial's exact error variant and that the denial changed nothing. A
  bare error check also passes on a database failure.
- Assert deltas and domain properties, not totals. Event counts, byte sizes, and
  page sizes move whenever unrelated behavior changes.
- To prove that a read does not send a statement for each row, read
  `TestDatabase::statements_sent` around it for a small fixture and a large
  one, and assert that the two differences are equal. It counts reads and
  writes on both databases.
- Extend the nearest shared helper (`coral-test-support` or the crate's test
  harness) and write near-duplicate cases as one table test. After a TDD loop,
  fold the tracer tests into that table before you open the PR.
- A test that compiles TypeScript but is not about the compilation deadline
  uses `coral_test_support::TEST_COMPILATION_TIMEOUT`. The production deadline
  fails such tests on a starved runner.
- A test that runs a Program serves its `RunModule` on a Run Executor in the
  test process: `coral_run::testing::serve_on_run_executor` (the
  `test-support` feature of `coral-run`). The rule that the Coral process
  starts no V8 isolate is for the shipped binary. A test about the `coral`
  binary, its children or its process boundary goes under
  `crates/coral/tests`, which builds the binary, and passes
  `env!("CARGO_BIN_EXE_coral")` through `Launch.run_executor_program` or
  `ServerBuilder::with_run_executor_program`.
- A test server whose subject is not semantic search turns it off: write its
  config with `coral_test_support::write_server_config`. With the default on,
  a start whose state root holds no model, as a test's fresh one does,
  downloads the model (133 MB) from GitHub and runs the Embedder.
  Reel's stack and its Desktop profiles turn it off too.
- In a unit or in-process test, drive time with fake timers or a test
  clock, not real waits. A test that starts Coral in its own process gives it
  a `coral_test_support::ManualClock` through `Launch::clock`. A Reel journey
  whose subject is real elapsed time, such as a session's renewal, keeps the
  real clocks. Read the clock once per decision, in tests and product code
  alike: two readings can differ, and a millisecond then decides which of two
  equal timers fires first.
- Inject faults through the owning crate's API or
  `TestDatabase::execute_fixture_sql`, so the test runs on both databases.
  Production `#[cfg(test)]` hooks only synchronize timing; every tested path is
  one production runs.
- Before a test asserts that something did not happen, switch off every path
  that could make it happen. Three paths record an Approval Request's
  expiry: the loop's timer, the loop's periodic precheck of parked waits
  (`ExecutionPolicy::with_wakeups`), which wakes the parked Invocation so its
  held recheck finds the deadline passed and records it, and the Run
  sweeper.
- Do not race a real timer against database work: the database is slower on
  CI, most of all on Postgres. Give the Run a long real deadline and send the
  timer's message to the loop yourself. Order messages by waiting on an
  observer signal, such as `CommitGate::dequeued`, never on `sleep`.
- A test hook that blocks a Tokio task blocks in `tokio::task::block_in_place`,
  and its tests use `#[tokio::test(flavor = "multi_thread")]`: it panics on
  the default current-thread runtime. A plain blocking call also strands the
  task that worker woke last, and no other worker can run it.

### Credentials

- Tests that use dummy credentials must select filesystem credential storage.
  Do not write test credentials to the OS keychain.

## Validation

Use focused unit/integration tests during implementation. Run the applicable
required gates below after the change stabilizes, then report what ran:

| Change                   | Required gate                                                                                                                                                                                |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dev scripts              | `./dev test`, `make script-tests`                                                                                                                                                            |
| Public docs (`apps/docs`) | `make docs-checks`                                                                                                                                                                          |
| Rust                     | `make rust-checks`                                                                                                                                                                           |
| coral-v8 embedded JS     | `npm run check --prefix crates/coral-v8`                                                                                                                                                     |
| Postgres-backed behavior | `make postgres-tests`                                                                                                                                                                        |
| Reef                     | `npm run check --prefix apps/reef`, `npm run typecheck --prefix apps/reef`, `npm test --prefix apps/reef`, `npm run build --prefix apps/reef`, then `npm run test:server --prefix apps/reef` |
| Desktop                  | `npm run check --prefix apps/desktop`, `npm test --prefix apps/desktop`, then the Reel `desktop` suite: `npm run test:e2e --prefix apps/reef -- --suite desktop`                             |
| Helm chart               | `make chart-checks`, then `npm run test:e2e --prefix apps/reef -- --suite helm-install`                                                                                                      |
| Runtime or Reef image    | `make docker-test`                                                                                                                                                                           |

### E2E scope and cadence

- Give each scenario a cross-process journey or local/remote parity claim that
  lower-level tests cannot prove. Test form state, copy, and status tables in
  Vitest or server tests.
- Treat E2E as an acceptance gate, not the default edit–test loop. Batch changes
  before running affected scenarios; use a focused browser test during debugging
  when lower-level tests cannot reproduce the failure.
- Select affected scenarios for browser-dependent changes. Read
  [Reel's run guide](apps/reef/e2e/README.md) for file/folder filters and suite
  selection. Run database and deployment variants required by the affected
  behavior or the issue's acceptance criteria.
- Reserve full-suite runs for the final integration checkpoint or explicit
  acceptance requirements. With multiple agents, designate one integration agent
  to own full-suite validation of the combined changes.
- After a failure, rerun the failing selection while fixing it. Repeat required
  broader validation at the final checkpoint after fixes.
- Preserve required product-journey and local/remote parity evidence. Report
  scenario selection, database, deployment suite, and unrun required checks;
  a focused pass is not a full-suite pass.

## Maintaining agent guidance

- Keep an `AGENTS.md` rule only when it is durable, non-obvious, and changes a
  contributor's decision.
- Do not copy repo maps, temporary implementation details, generic engineering
  advice, or facts that a nearby manifest already makes clear.
- Link to a canonical spec or tool instead of copying its full contract.
- When a rule becomes stale or enforced clearly by code, tests, or tooling,
  delete it.
- If a change creates a new durable contributor constraint, update the nearest
  relevant `AGENTS.md` and validate that the guidance matches the behavior.
