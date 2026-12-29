---
status: accepted
---

# Agents discover Tools from inside Programs

Agents discover Provider, Private and Shared Tools by calling the Built-in Tool `coral.search` inside Programs rather
than through MCP `search` and `describe` tools. One discovery operation in `coral-search` serves both ranked search
and exact Call Path Authoring Descriptions from a single read snapshot, typed for the Program. Alongside
[ADR 0031](0031-agents-save-functions-inside-programs.md), this keeps Coral's MCP surface focused on executing Programs,
observing Runs and ending Tasks. Measured ablations showed in-Program discovery plus starting Tasks in `exec` cut model
turns and prompt tokens without changing ranking quality, while leaving one discovery contract to evolve.

## Considered options

- **MCP `search` and `describe` tools, or serving both surfaces based on client detection.** Rejected: cost extra turns
  and tokens, duplicated the discovery contract, and introduced brittle client detection.
- **Dynamic `coral.call(path, args)`.** Rejected: encourages calling Tools without inspecting their declarations.

## Consequences

- Discovery calls are recorded as normal Tool Invocations inside their Run rather than separate Task history entries.
- Program admission rejects invalid literal Call Paths with nearby Discoverable Call Paths (`tool_not_found`), and
  rejects computed Private and Shared Tool paths. Computed Provider Tool paths remain validated at call time.
- Coral's Sub-agent keeps its own `search` tool calling the same core search module outside Programs to shield trained
  models from `coral.search` changes
  ([ADR 0040](0040-a-sub-agent-does-data-work-for-the-agent-that-calls-it.md)).
- A client operating without code mode has no discovery surface until explicitly designed.
