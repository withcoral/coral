---
status: accepted
---

# Provider Tool calls return only Declared Successes

Returning every upstream HTTP status as a normal result produced wide union types that TypeScript could not narrow,
causing agents to cast results to `any` (#2508). A Provider Tool call now returns only a **Declared Success**—for HTTP,
a 2xx response declared by the Tool (plus an untyped fallback for a final 2xx after a followed redirect with no
declared success), shaped as `{ status, data, metadata }` so checking `status` narrows `data`; for MCP, a tool result
without `isError: true`. Every other outcome—including non-2xx responses, undeclared statuses/media types and decode
failures—rejects with `coral.ToolError`.

## Considered options

- **Return all responses and rely on narrowing.** Rejected: requires boilerplate guards on every call that agents skip.
- **Separate error classes for upstream vs transport failures.** Rejected: agents conflate two error classes; presence
  of `data` on `coral.ToolError` already distinguishes a known upstream answer from an indeterminate failure.
- **Throw on response schema mismatch.** Rejected: inaccurate OpenAPI documents would break usable Tools; schema
  mismatches remain Declared Successes with decode diagnostics in `metadata`.

## Consequences

- Classification applies only when delivering results to the Program; Invocation records still store the complete
  Upstream Outcome and count it toward the Run Output Budget.
- Uncaught upstream errors fail the Run with trusted host fields (code, HTTP status, bounded data prefix) preserved in
  the diagnostic ([ADR 0001](0001-program-failure-diagnostics.md)).
