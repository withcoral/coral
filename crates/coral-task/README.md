# Task orchestration

## Interface and ownership

- `TaskModule` owns goal lifecycle, visibility, bounded Task-scoped summaries,
  exact history, associations, and retention-unit decisions.
- `TaskCommands` composes `TaskModule` and `RunModule` to orchestrate attributed
  Run submissions (`submit` and `submit_new_task`). MCP passes authenticated
  scope, Task identity (or initial Task goal), per-call intent, and submission
  inputs. The commands own durable begin and final transaction choreography.
- `RunModule` remains independently usable. Its preparation, transactional
  acceptance, and post-commit launch facets share the implementation used by
  standalone Runs. It carries no Task identifiers, dependency, context field, or
  recording callback.
- Run acceptance returns scope-bound **staged** evidence. Task commits acceptance,
  its association, and completion before calling Run's post-commit launch facet.
  Run owns claims, deadlines, execution, the Policy Enforcement Point, and
  recovery. An interrupted handoff leaves accepted evidence, not permission to
  replay a request.
- Historical discovery (`search` and `describe`) and Private Tool authoring
  (`save` and `delete`) records remain readable from Task history without
  reinterpreting stored projections, and summary reads never select the response
  or diagnostics columns. Agents now discover with `coral.search` and author
  Private Tools inside a Run, so no production surface records new discovery or
  authoring Attempts; only `test-fixtures` helpers construct them to exercise
  retained history.

## State and failure windows

On an existing Task, a submission attempt gets a generated identity before
preparation. Begin and ending serialize on the goal: closing rejects later
attempts, not an already-begun submission. (`submit_new_task` prepares Run
admission first so a refused Program starts no Task, then starts the Task and
commits its first accepted Run together.) Completion takes the same lock and
does not require an open goal. Run acceptance, Task association, and attempt
completion commit in one transaction. Database uncertainty remains unknown;
only `RunModule`'s safe definite rejection completes a failed submission
attempt. Post-commit launch errors never undo acceptance or replace successful
completion.

Task completion atomically stores outcome, optional feedback, and terminal time.
Feedback accepts either outcome, is nonblank, contains no null character, and has
at most 4,096 Unicode scalar values. The first durable tuple wins; retries cannot
add feedback or renew retention. Feedback shares Task visibility and retention
and appears only in authorized exact detail, never activity summaries or telemetry.

The exact-unit retention methods take an explicit current time. They lock and
recheck the goal and owning Run evidence before deleting a group.
Standalone cleanup checks for an association before applying its independent
clock. Lower deletion facets are transactional only: they do not independently
expire associated work. Run deletion retains Administrative Lifecycle Events and
shared identity/configuration workflows. Missing historical detail is unavailable,
not a lookup of replacement current content.

## Verification and delivery seams

`command_tests.rs` exercises real compiler and Run behavior, exact snapshots,
closure and handoff interruption, and real statement/deferred-commit faults.
Private test controls stop at domain timing seams; they do not enlarge the
production interface. Tests use `coral-test-support` for both SQLite and Postgres.
MCP's credential-free tracer verifies transport attribution and recorded admission
failure. Run's required-action tests also exercise shared-workflow-safe deletion.
