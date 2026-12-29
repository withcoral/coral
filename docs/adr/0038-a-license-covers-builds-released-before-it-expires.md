---
status: accepted
---

# A License covers builds released before it expires

Self-hosted Enterprise Edition deployments verify a **License** offline with no license server, phone-home or online
revocation. A License is a single-line PASETO `v4.public` (Ed25519) token carrying its kind (`commercial` or
`evaluation`), customer label, issue time, expiry calendar date (not PASETO's wall-clock `exp` claim), and PASERK key
ID, with an implicit assertion preventing cross-protocol token reuse. It sets only the Edition (no Organization binding,
seat counts or feature tiers).

## Decisions

- **Commercial Licenses check the build's Release Date, not the clock.** A Commercial License covers any build whose
  Release Date (UTC) is on or before its expiry date. Non-renewing customers keep Enterprise Features on builds they
  already run; builds released after expiry refuse to start rather than silently falling back to Community Edition
  (which during a rolling deploy would pass health checks, replace the working build, and silently break Enterprise
  Features like Secret Stores or SAML).
- **Evaluation Licenses also check the wall clock and stop on expiry.** Unpaid trials must not run indefinitely on old
  builds. Coral checks the UTC date at startup and periodically while running; when an Evaluation License expires,
  Coral logs why and exits rather than degrading to Community Edition.
- **Release Date comes from the merge-base with `main`.** Release builds embed the committer date of the merge-base
  between the release tag and `main`, so security backports cherry-picked onto an older release line keep that line's
  Release Date and remain covered by Licenses that covered the line.
- **Separate production and test public keys.** Published builds (those with a Release Date) trust only production
  public keys; source/development builds trust only a test public key whose private key stays in staging AWS KMS (never
  in the repo or CI). Unit tests needing custom Licenses sign with ephemeral keys passed directly to verification.
  Multiple trusted keys and a compiled-in revoked-key list allow rotating out a leaked signing key in subsequent builds
  (including backports).

## Considered options

- **Phone-home or short-lived server-renewed licenses.** Rejected: breaks air-gapped deployments, leaks telemetry, and
  adds a licensing service to operate.
- **Wall-clock expiry for Commercial Licenses, or falling back to Community on expiry.** Rejected: wall-clock expiry
  cuts off paid deployments harshly; silent fallback to Community breaks running Enterprise Features during upgrades.
- **Build-time clock or release-commit date as Release Date.** Rejected: rebuilding an old tag or cherry-picking a
  security fix would push the date past existing customers' expiries.
- **JWT (EdDSA) or custom signed JSON.** Rejected: JWT invites algorithm-confusion and default wall-clock `exp`
  validation pitfalls; custom formats require ad-hoc cryptographic review where PASETO fixes both algorithm and framing.

## Consequences

- A leaked License unlocks Enterprise Features on builds released up to its expiry; contractual terms cover misuse and
  binary tampering, and must grant post-term use on covered builds and backports.
- Revoking a leaked signing key takes effect only in builds that list it as revoked; already-released binaries keep
  trusting it.
- Setting the server clock back can extend an unpaid Evaluation License, which we accept for short trials.
- [ADR 0050](0050-an-aws-marketplace-agreement-sets-the-edition-as-a-license-does.md) extends Edition resolution with
  AWS Marketplace Agreements under the same Release Date rule.
