---
status: accepted
---

# Task coordinates attributed work above the operation domains

A **Task** represents an agent's goal and its history. Task-attributed orchestration sits strictly above the operation
domains (Tools, Search and Run), which know nothing about Tasks—no Task identifiers, callbacks or generic context fields
appear in their interfaces or execution context. Instead, they expose transaction-compatible writes, and `coral-task`
commits each mutation and its
Task association atomically. Rejected: embedding Task recording inside operation domains or adding a separate activity
orchestration layer.

## Consequences

- Tasks are an MCP concept; human work in Reef starts standalone Runs with no synthetic Task.
- Agents start a Task by passing a `goal` directly to `exec` (saving a round-trip start call); Coral never infers Task
  membership—every call names an existing Task or a new goal.
- Ending a Task rejects new work without canceling accepted Runs; first completion wins, goal success is never inferred
  from a Run's outcome, and completion feedback is recorded with Task completion.
- A Task and its history expire together after inactivity, never while any of its Runs is nonterminal or a Sub-agent
  Turn is active; standalone Runs expire independently.
