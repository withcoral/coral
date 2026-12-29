---
status: accepted
---

# Credential Fields read from a Secret Store by reference

Self-hosted deployments can keep static Provider credentials in an external **Secret Store** instead of Coral's
database. A Credential Field may hold a **Secret Reference**: Coral resolves it on demand for each upstream dispatch
after the Policy Enforcement Point permits the Invocation, holds the value only in memory for that call, and never
stores a copy. Denied Invocations never touch the store.

## Decisions

- **Read-only references, static credentials only.** Coral never writes secrets to a customer's store. Writing personal
  User OAuth tokens to a shared store would rely on store-side sharing rules Coral cannot inspect, risk losing rotated
  refresh tokens on store errors, and leave orphaned tokens on cleanup. OAuth Accounts therefore stay in Coral's
  database (customer-controlled encryption via a customer-held KMS key is the path for OAuth if needed).
- **One reference per field, always reading latest.** A reference addresses a single field value rather than a whole
  Account object, so stores with single-value secrets (Azure Key Vault, GCP Secret Manager, Conjur) work the same way as
  key-value stores (Vault, 1Password). References always resolve the latest secret version: changing a reference creates
  a new Account authorization version and stops pending approvals, whereas in-store secret rotation behaves like a
  routine token refresh under the same authorization.
- **Operator-defined stores granted per Workspace; store policy is the boundary.** Operators declare Secret Stores at
  bootstrap with backend-specific settings (using workload identity for external stores; Coral stores no store
  credentials). An Organization Owner grants or revokes stores per Workspace
  ([ADR 0015](0015-workspace-authority-from-membership.md)); revoking a grant or removing a store makes its Accounts
  unusable without deleting references. Each store is one least-privilege trust boundary owned by the customer's secrets
  policy—Coral enforces no generic backend-independent path-prefix check (which varies by backend and creates a false
  sense of isolation), while the `env` kind enforces its own operator-configured variable prefix.
- **Core extension point plus `env`; enterprise kinds in `ee/`.** Core owns Secret Stores, grants, references, and the
  `env` kind (the one exception reading process environment after bootstrap, strictly under an operator-chosen prefix
  that cannot overlap `CORAL_` or `*_env` settings). Enterprise store kinds (such as Vault KV v2) live in `ee/` and
  check the Edition on every read ([ADR 0033](0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md)).
  A build lacking a configured store kind still boots and marks only that store unavailable, preserving grants and
  references.
- **Only Workspace Owners in Reef set references; fail closed.** References are allowed only on shared (`fixed`) or
  Agent (`caller`) Accounts—never User Accounts (where a User could probe another person's path), discovery-only Setup,
  or Programs. References must resolve when saved; at dispatch any store error fails the Invocation as an unusable
  Account without leaking the path or falling back. References stay out of Programs, Agents, telemetry and errors.

## Considered options

- **Coral writing credentials into the customer's store.** Rejected: Coral would need write access, cannot verify
  per-User privacy inside shared stores, and adds write-failure modes to OAuth token rotation and Member removal.
- **Customer-held KMS key instead of references.** Rejected as the answer for static credentials because Coral would
  still store copies of secrets already managed externally; still suited to OAuth later.
- **Workspace Owners granting stores themselves, or Coral-enforced path prefixes.** Rejected: lets a Workspace Owner
  self-grant any store, and path prefixes do not generalize across non-hierarchical stores.
- **Pinning store addresses in the database.** Rejected: breaks routine store migrations while still unable to detect
  DNS repointing or rotated contents.

## Consequences

- Rotating a secret in the store to a different upstream account is not detected by an in-flight Invocation Approval,
  nor is repointing an existing store name to a new address (operators define a new store name for a new trust
  boundary).
- Hosted Coral is out of scope, as it would require network access and stored credentials to customer secret stores.
