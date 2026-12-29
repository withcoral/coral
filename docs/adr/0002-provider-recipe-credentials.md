---
status: accepted
---

# Offer Provider Recipe authentication as named options with typed methods

A Provider Recipe describes authentication as named options, each with a label and one typed method from a fixed set
(`none`, `bearer`, `header_credentials`, `basic_auth`, `query_credentials`, and OAuth authorization-code, device-code
and discovery flows). The owner picks one option when adding the Provider, and it becomes the Provider Credential
Contract; options are never a runtime fallback, per-account choice, or Program menu.

Coral's host owns every position a credential occupies: Recipes never contain credentials, no method places a
credential in a URL path, and credentials never appear in stored config, URL previews, diagnostics or telemetry. Any
half-credential value (such as Jira's account email) is a Credential Field of the Account rather than a Provider-wide
input.
The Provider Credential Contract binds the authority-bearing facts—credential method, field names and placement, OAuth
flow/endpoints/audience/client ownership/PKCE, requested scopes, and credential-receiving destinations—while UI
metadata (labels, descriptions, masking) lives beside it so cosmetic updates do not invalidate existing Accounts. In OAuth device-code flows, the server polls
the token endpoint so tokens never reach Reef. AWS SigV4 is deferred until its signing and temporary-credential
lifecycle are designed.

## Considered options

- **An `obtain`/`send` split.** Rejected: allowed invalid combinations (e.g., OAuth sent as HTTP Basic) and mismatched
  the server's typed-method model.
- **A credential template language.** Rejected: hands credential placement to recipe authors when a small fixed set of
  named methods covers real services.
