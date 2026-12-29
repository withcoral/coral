---
status: accepted
---

# Keep Providers and Accounts Workspace-local

Each Provider belongs to one Workspace, with its own namespace, catalog, account setting, Tool policy and lifecycle.
Organization-wide Providers and shared cross-Workspace credentials were deferred because their ownership, availability,
account-selection and update semantics add disproportionate complexity; no dormant scaffolding for them is kept.

A Provider uses no account, one shared Provider Account, or one Provider Account per caller (User or Agent). An Account
is a local credential record rather than a verified upstream identity; multiple simultaneous accounts for the same
caller require separate Providers, and removing a namespace carries over no identity, policy or accounts. Coral keeps no
dormant credentials: switching a Provider's account setting clears the previous setting's credentials once the new
authorization succeeds, and temporary discovery credentials become a runtime Account only when explicitly kept.
