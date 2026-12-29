---
status: accepted
---

# DCR clients may authenticate with `client_secret_post`

Coral's authorization server previously allowed only public OAuth Clients, blocking clients like Slackbot that register
via Dynamic Client Registration with `client_secret_post` and cannot be switched to CIMD
([#2823](https://github.com/withcoral/coral/issues/2823)). DCR now accepts both public and `client_secret_post`
clients; CIMD clients stay public. A confidential client receives its secret once at registration, and Coral stores
only a verifier.

## Decisions

- **Strict per-client matching.** Every client must authenticate using exactly the method it registered (public clients
  sending a secret, confidential clients sending no/wrong/other credentials, and unknown clients are all refused
  identically).
- **Authenticate before spending, including web sessions.** The OAuth client module in `coral-auth` owns all client
  authentication rules (HTTP handlers only parse one presented credential and reject multiple, RFC 6749 §2.3) and
  returns typed proof required by every operation that spends an authorization code, refreshes/revokes a Refresh Grant,
  or starts a Web Session. A leaked confidential refresh token therefore cannot be spent, revoked, or exchanged for a
  Reef session without the secret.
- **No secret lifecycle and no elevated trust.** Secrets do not expire or rotate (no RFC 7592 endpoint); a client that
  loses its secret re-registers against shared DCR capacity. A client secret proves only possession by the registrant,
  not identity or elevated trust.

## Considered options

- **Forcing CIMD or manual OAuth setup.** Rejected: Slackbot chooses DCR regardless of metadata, and manual setup
  forces every workspace admin to copy client credentials by hand.
- **Accepting `client_secret_post` while recording a public client.** Rejected: breaks the security guarantee promised
  at registration.
- **Also supporting `client_secret_basic`.** Rejected until a client needs it; strict matching refuses it meanwhile.
  `private_key_jwt` for CIMD ([#2666](https://github.com/withcoral/coral/issues/2666)) plugs into the same `coral-auth`
  seam.
