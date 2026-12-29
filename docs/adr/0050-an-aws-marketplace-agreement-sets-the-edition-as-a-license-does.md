---
status: accepted
---

# An AWS Marketplace Agreement sets the Edition as a License does

Extending [ADR 0038](0038-a-license-covers-builds-released-before-it-expires.md), a self-hosted Enterprise deployment
bought through AWS Marketplace can establish its Edition from AWS License Manager instead of a signed License
([#3267](https://github.com/withcoral/coral/issues/3267)).

## Decisions

- **Opt-in, strict issuer trust, immediate check-in.** Coral calls AWS License Manager only when explicitly enabled in
  `config.toml`, using the host's ambient AWS identity ([ADR 0041](0041-aws-credential-lookup-sits-outside-the-outbound-policy.md))
  so AWS scopes entitlement by caller account. Because AWS Marketplace licenses share one issuer and return unsigned
  answers, released builds accept only the Coral Enterprise listing from real AWS License Manager. Each check
  immediately returns the single license unit so multiple Coral Instances can verify without blocking each other.
- **Same Release Date rule, cached in the database.** An agreement covers builds whose Release Date is on or before the
  agreement's end date, regardless of the wall clock. Coral persists the agreement end in the shared database
  ([ADR 0033](0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md)) so Coral Instances can start
  on the cached end (with a warning) during AWS outages. Without a covering end, Coral refuses to start rather than
  silently dropping to Community Edition. Core owns the marketplace-agnostic rule and cache; only the AWS check is
  provider-specific.
- **Coexistence with Licenses.** A License and an AWS Marketplace Agreement may be configured together (neither beside
  `[cloud]`): Enterprise is enabled if either covers the build, and an agreement outlasts an Evaluation License. A
  configuration error in either source still fails startup so broken config is never masked until the other source
  lapses.

## Considered options

- **Holding the license unit between checks, or caching the end only in memory.** Rejected: blocks multi-instance
  startups and prevents starting new Coral Instances during transient AWS outages.
- **Falling back to Community on check failure, or comparing against wall clock.** Rejected for the same reasons as
  [ADR 0038](0038-a-license-covers-builds-released-before-it-expires.md).
- **Requiring an AWS account ID in config.** Rejected: redundant with IAM caller identity and error-prone.

## Consequences

- A running Coral never stops or drops to Community when a License Manager check fails; AWS remains the source of
  record and Coral stores only the agreement end date.
- Simultaneous cold starts on a fresh multi-instance install can race for the single unit until one checks it back in,
  resolving on restart.
