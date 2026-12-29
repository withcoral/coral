---
status: accepted
---

# A Provider Generation keeps its Provider Credential Contract once

Coral requests all scopes an upstream provider advertises without an arbitrary cap
([#2988](https://github.com/withcoral/coral/pull/2988)). Storing a copy of the Provider Credential Contract on every
materialized HTTP Tool caused storage and load work to grow as Tools × scopes for large OpenAPI catalogs.

Each Provider Generation therefore stores its Provider Credential Contract once, and each HTTP Tool's execution
definition stores only its security scheme name, sharing one in-memory contract copy when loaded (any legacy embedded
copy on older rows is ignored). Generation fingerprints include the contract once so unchanged Providers still reuse
Generations.

## Considered options

- **Capping OAuth scope counts for OpenAPI.** Rejected: blocks real providers to accommodate an inefficient storage
  layout.
- **Dual storage (embedded for small contracts, Generation-level for large).** Rejected: permanent format complexity.

## Consequences

- MCP Tools continue carrying their own contracts, as MCP discovery metadata bounds their size.
