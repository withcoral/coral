---
status: accepted
---

# Record the reported OAuth grant verbatim

Coral previously parsed the token endpoint's `scope` field and rejected authorization with `insufficient_scope` if any
requested scope was missing. That broke real services: scope names are not complete permission checks, delimiters vary
by provider (e.g., commas on GitHub and Slack), and MCP servers advertise `scopes_supported` as a list to request rather
than a grant to verify.

Coral now stores the returned scope string verbatim as the **Reported Grant** (falling back to the requested scopes when
omitted, per RFC 6749 §5.1), displays it to people, and never parses or compares it against the request. Insufficient
grants surface on the affected Tool's upstream failure so the user can reconnect; MCP discovery-time
`insufficient_scope` challenges still escalate requested scopes. Rejected: per-service delimiter maps or comparing only
Recipe-authored scopes.
