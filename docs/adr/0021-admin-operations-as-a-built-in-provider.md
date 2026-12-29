---
status: accepted
---

# Admin actions are a Built-in Provider

Every Workspace has one **Built-in Provider** whose Tools live directly on `coral` (e.g., `coral.addProvider`,
`coral.search`, `coral.addCustomTool`) and are performed in Rust by Coral itself. Making admin and built-in capabilities
a real Provider with a real Materialized Tool Catalog lets them reuse search, `describe`, Tool Access States, Approval
Requests and Invocation history unchanged. Each Provider row stores its full Provider Call Root (`coral` or
`coral.providers.<namespace>`), avoiding reserved-namespace special cases.

Rejected: a separate `coral.admin` surface (duplicates catalog, policy and approval) or a reserved `workspace`
namespace under `coral.providers`.

## Coral updates the Built-in Provider at boot

Workspace Owners may only enable/disable the Built-in Provider and configure its Tools' policy; renaming,
reconfiguration, accounts and removal are refused. At boot, before serving requests, Coral ensures every Workspace has
the Built-in Provider and serves the current binary's catalog directly (unversioned/unordered, so rollbacks and rolling deploys move Workspaces
cleanly to whichever binary boots rather than leaving stale catalogs; during rolling overlap, an older Coral Instance
rejects calls to newer Tools it cannot perform with `tool_unavailable`). A Workspace whose boot update fails keeps its
previous catalog until the next boot.
