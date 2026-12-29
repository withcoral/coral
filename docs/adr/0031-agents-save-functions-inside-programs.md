---
status: accepted
---

# Agents author their Private Tools from inside Programs

Agents create, update and remove their own Private Tools through the Built-in Tools `coral.addCustomTool`,
`coral.updateCustomTool` and `coral.removeCustomTool` inside Programs, not through separate MCP tools. Alongside
[ADR 0026](0026-agents-discover-tools-inside-programs.md), this keeps Coral's MCP surface focused solely on running
Programs, observing Runs and ending Tasks, with one authoring and discovery contract for all Principals (Agents
included). Benchmarks showed MCP tools and Built-in Tools tied on reuse and turns while eliminating a second contract.

## Decisions

- **Save by function reference, not string.** A Program declares a top-level function, can call and test it in the same
  Run, and passes the function reference as `source` to `addCustomTool` or `updateCustomTool`. No string form exists:
  string sources caused template-literal escaping failures in agent-written Programs.
- **Admission extracts the module.** At Program admission, Coral locates literal `coral.addCustomTool` and
  `coral.updateCustomTool` calls (in the Program and in linked Private Tools), extracts the referenced top-level
  function and all transitively reachable top-level declarations in source order as a self-contained module with a
  default export, and hands only that extracted module to the Tool host. Invalid literal calls fail at admission with
  authored locations, whereas computed paths that admission cannot read fail when invoked; type errors in the saved
  module remain advisory ([ADR 0020](0020-saved-functions-are-typed-from-the-callers-declarations.md)).
- **Built-in Tools can declare a default Tool Access State.** Because authoring Tools are non-read-only, hints alone
  would
  require approval, even though they affect only the caller's own Private Tools. Coral's Built-in catalog declares them
  `enabled` by default (overridable by Workspace Owners via exact rules). Alongside Private Tool authors and Shared
  Tool publishers ([ADR 0034](0034-every-callable-is-a-tool.md)), Coral's Built-in catalog may declare defaults;
  external Providers cannot.

## Considered options

- **Keeping MCP `save_function`/`delete_function` tools, or serving both surfaces.** Rejected: measured no gain over
  Built-in Tools while maintaining two authoring contracts.
- **A `save` flag on `exec`.** Rejected: conflates a Program body with a reusable module and prevents testing a
  function before saving it.
- **Passing `source` as a string.** Rejected: forces nested escaping inside TypeScript Programs and performed worse in
  agent trials.

## Consequences

- Authoring actions are recorded as normal Tool Invocations with Run Trace attribution rather than separate Task
  Interactions.
- A saved Private Tool cannot be called by its new `coral.private` path in the same Run (admission links Private Tools
  before execution); it is callable starting from the next Program.
- A committed save outlives its Run. Coral checks whether the Run is still current after compiling and before the write
  transaction, so a Run that ended during compilation writes nothing, while a cancellation after that check can still
  leave a committed save. Because a save compiles
  while its Run is open, compilation uses the Run Executor's separate compile room
  ([ADR 0027](0027-run-executors-compile-and-execute-programs.md)) so a single-slot executor cannot deadlock on itself.
- A client operating without code mode cannot author Private Tools, just as it cannot discover via `coral.search`.
