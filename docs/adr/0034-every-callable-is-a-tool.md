---
status: accepted
---

# Every callable is a Tool: Private and Shared Tools are Invocations that Coral performs

Programs call three kinds of Tool under one uniform contract—asynchronous, taking one plain-data object, returning
plain data, recorded as a Tool Invocation, and governed by a Tool Access State:

- **Provider Tools** at `coral.providers.<namespace>.<path>` and **Built-in Tools** directly on `coral`.
- **Private Tools** at `coral.private.<path>`, owned by the Principal who saved them.
- **Shared Tools** at `coral.shared.<path>`, published by a Workspace Owner from a Private Tool and owned by the
  Workspace.

Each Workspace has an always-present Private Provider and Shared Provider whose Tools Coral performs alongside the
Built-in Provider, so Authored Tools reuse the same catalog, search, policy, approval and Invocation machinery as
Provider Tools. This avoids a second governance model, lets sharing change only a call's prefix, and keeps the data-only
boundary needed for future isolated Function Grants.

## Decisions

- **Code-performed Invocations with strict JSON data.** Every Private or Shared Tool call crosses to Coral for policy
  and approval before executing in the Run Executor, taking at most one object argument and returning only strict JSON
  data (`null`, booleans, finite numbers, strings, arrays, plain objects). Coral rejects non-JSON values (functions,
  `Date`, `Map`, `Set`, `NaN`, cycles) with `invalid_input` or `invalid_tool_result` rather than silently coercing them
  like `JSON.stringify`. Nested Tool calls link to their parent Invocation; an open code-performed Invocation holds no
  Fan-out Limit slot so its children never deadlock behind it. Throws become `coral.ToolError` (`tool_failed`), while
  nested `ToolError`s keep their own code.
- **Private Tool policy.** Each Principal sees only their own Private Tools. A Workspace Owner can disable the Private
  Provider or set exact rules on their own and Agents' Private Tools (never Members' Private Tools, which Owners cannot
  read). In Programs, `getPolicy` reads exact rules across Provider Tools, Built-in Tools, Shared Tools and the
  caller's own Private Tools (including an invoking Agent's own); `updatePolicy` is Workspace Owner-only and excludes
  Built-in Tools (so a Program cannot weaken Workspace-admin approvals) and Agents' Private Tools (which Owners manage
  in Reef).
- **Owner-only Shared Tool publishing with immutable revisions.** Only a Workspace Owner publishes a Shared Tool (from
  their own or an Agent's Private Tool, never a Member's), in Reef, submitting the exact reviewed source/description
  and expected current revision. Each publish creates an immutable numbered revision; Runs pin the current revision at
  admission. Shared Tools run under the caller's authority, policy, Provider Accounts and `coral.private` namespace. The
  author is attribution only; removal is refused while another current Shared Tool calls it.
- **Built-in authoring verbs.** Private Tool authoring uses `coral.addCustomTool`, `coral.updateCustomTool` and
  `coral.removeCustomTool` ([ADR 0031](0031-agents-save-functions-inside-programs.md)), with an optional default Tool
  Access State (`enabled` when omitted on create; preserved when omitted on update; overridable by Owner rules).

## Considered options

- **Keeping Private Tools as plain linked functions while making only Shared Tools Invocations.** Rejected: plain
  functions can be synchronous or take callbacks, creating two contracts so sharing a function breaks callers and blocks
  uniform policy and future Function Grants.
- **Placing Shared Tools in the Built-in Provider.** Rejected: Coral replaces the Built-in Provider catalog on every
  boot ([ADR 0021](0021-admin-operations-as-a-built-in-provider.md)).
- **Positional parameters or silent `JSON.stringify` coercion.** Rejected: diverges from Provider Tool argument shapes,
  and silent loss (`Map` -> `{}`, `NaN` -> `null`) causes subtle bugs that explicit refusals avoid.
- **Banning Built-in or Private calls inside Shared Tool bodies.** Rejected: Shared Tools already run under the
  caller's authority and policy, and only Owners publish them.
- **Member publishing or a proposal queue.** Rejected initially: Owner-only publishing adds no new trust boundary and
  can be relaxed additively later.

## Consequences

- Every Private and Shared Tool call—including calls inside loops—is recorded as a Tool Invocation in Run history.
- Future Function Grants build directly on this contract (data-only boundary, parent-Invocation attribution, pinned
  revisions).
