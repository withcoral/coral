# Public Principal authentication

The Workspace MCP endpoint path is `/workspaces/{workspace_id}/mcp`.
Its URL fixes the Workspace, not the Principal or authority. The Organization
MCP Endpoint path is `/mcp`; there the credential fixes the Workspace (see
[below](#organization-mcp-endpoint)). Both endpoints ignore a URL query; OAuth
resources, token audiences, and protected-resource metadata use the configured
address without one.

- Auth-disabled serving is loopback-only. Missing credentials map to the implicit
  local Organization Owner through normal domain authorization. A presented
  credential is never ignored: it must authenticate an Agent Registration.
- Remote User clients use Coral's OAuth authorization server, backed by the
  configured OIDC provider. Coral-issued User tokens for a Workspace MCP
  endpoint are bound to its exact resource URL. Protected-resource metadata and
  the authentication challenge advertise that URL and the configured
  authorization server.
- Agents present their Registration bearer credential at the same endpoint.
  Agent-kind JWT claims are not Registration authentication.

`coral-auth::PrincipalAuthentication` owns credential verification into canonical
Principal evidence, including private JWT checks and current authority lookup.
`WorkspaceAuthentication` is the thin MCP Adapter: it supplies the exact resource
URL and projects safe errors and OAuth metadata. Bootstrap supplies resolved
signing configuration and authority Modules. Login HTTP orchestration remains here.

Every HTTP request verifies its credential again. Coral keeps no MCP session
([ADR 0029](../../../../docs/adr/0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)):
each request's credential and endpoint fix its Workspace and canonical
Principal, and a session header or `clientInfo` cannot select another actor.
Domain Modules read current Coral-owned Organization Membership or
Agent/Registration state on every request rather than a retained role.

Every User access token that Coral issues—for the Organization MCP Endpoint, for
a Workspace MCP endpoint, for Reef, for registered resources, and for the
private `mcp` and `reef` audiences, whether from code redemption, refresh, or a
Web Session—carries the User's identity at the identity provider when the User's
sign-in recorded one:

- `idp_iss`: the issuer of the identity provider.
- `idp_sub`: the User's subject at that provider.

A token's `sub` is Coral's own User ID, which has meaning only within one
deployment; `idp_iss` and `idp_sub` let a reverse proxy or resource server that
knows people by their identity at the provider tell who a token is for without a
mapping table. Agent Registration credentials are not User access tokens and do
not change. Coral never authenticates on an upstream identifier: verification
ignores `idp_iss` and `idp_sub` and authenticates on `sub` alone, and both
claims are optional when read so tokens minted without them remain valid.

## Organization MCP Endpoint

`/mcp` serves the Workspace its credential names, for clients that can store
only one fixed URL.

- A User token for `/mcp` has `aud = {listeners.mcp.public_url}/mcp` and a
  signed `workspace_id`. It does not work at a Workspace MCP endpoint, and a
  Workspace MCP token does not work at `/mcp`. `auth.allowed_audiences` cannot
  name `/mcp`, and `coral_audience` cannot be redeemed for it.
- The sign-in goes to the identity provider first. After the callback, the
  approval page also lists the User's active Workspace Memberships, and Coral
  issues the code only when they allow the client with one picked. So the
  approval comes after sign-in at `/mcp`, and a trusted client sees it too. The
  callback provisions the User as any sign-in does, but the pending approval is
  sealed into the form and bound to the approval cookie, so no authorization
  state is stored before the pick. The submission rechecks the choice. The page
  names the account when the identity provider supplies an email or name. With
  no Workspace, Coral issues no code. The page says to create a workspace, links
  to the web interface when one is configured, and offers Back, which ends the
  sign-in with `access_denied`.
  Nothing is preselected; the browser requires a pick before Connect, and the
  server refuses a submission without one.
- An Agent Registration credential works at `/mcp`. Coral finds the
  Registration by its verifier alone and serves its Workspace.
- Each request rechecks current authority. A lost Membership or an archived
  Workspace answers 401 with `error="invalid_token"` and the `/mcp` metadata
  challenge, so an OAuth client signs in again and the User can pick another.
  `serverInfo.title` names the Workspace.
- Protected-resource metadata is at `/.well-known/oauth-protected-resource/mcp`.
- Auth-disabled local mode serves `/mcp` to Agent credentials only. A request
  without a credential gets a 401 that points to the Workspace MCP URL.

## OAuth client registration: DCR and CIMD

An OAuth-capable User client can start with only a Workspace MCP URL. Protected-resource
metadata identifies Coral's authorization server. Authenticated deployments advertise
`client_id_metadata_document_supported: true`,
`authorization_response_iss_parameter_supported: true` (RFC 9207), and an absolute
`registration_endpoint` at `{listeners.auth.public_url}/oauth/register`. Every redirect
back to an OAuth Client — on success and on error, across the authorize request, the
approval decision, the identity provider's callback, and the Workspace choice — carries
`iss` equal to `issuer` (`listeners.auth.public_url`) once.
Auth-disabled local mode serves neither User OAuth nor registration.

Two client identity paths share the same authorization flow:

- **CIMD:** the client supplies its canonical metadata-document URL as `client_id`.
  Coral retains hardened fetching, the operator's outbound destination policy,
  the five-second timeout, and the 5 KiB response bound. A document is published
  for every authorization server, so Coral drops redirect URIs it cannot use and
  fails only when none remain.
- **DCR (RFC 7591):** the client sends a JSON object to `POST /oauth/register` without an
  existing token, client ID, or initial access token. Coral validates and commits
  the registration before returning HTTP 201, an opaque `dcr_` client ID, and the
  actual accepted metadata. Responses use JSON and `Cache-Control: no-store`.
  Registration never fetches URLs. Only URL client IDs enter the CIMD fetcher;
  unknown or malformed opaque IDs fail closed.

OAuth client registrations describe deployment-level client software or instances.
They are not Users, Agents, Agent Registrations, Workspace Memberships, or access
credentials. They do not grant Workspace access. Store the returned client ID for
reuse; do not register again for each connection. Registrations survive Coral restart
on SQLite and Postgres and do not use the five-minute OAuth handshake lifetime.

### Accepted registration metadata

Coral supports authorization-code grants with `code` responses, for public clients
and for confidential clients that use `client_secret_post`. Any other method, such as
`client_secret_basic` or `private_key_jwt`, fails. If the method is omitted, Coral
explicitly overrides RFC 7591's confidential default by returning
`token_endpoint_auth_method: "none"`
([ADR 0030](../../../../docs/adr/0030-dcr-clients-may-authenticate-with-client-secret-post.md)). Omitted grants and response types use the RFC
`authorization_code` and `code` defaults. Requests containing those supported values
are accepted; the response contains only that supported subset. A request that lists
`refresh_token` is registered for it, so Pi's `["authorization_code", "refresh_token"]`
request gets refresh tokens. A request with no usable supported flow fails.

- Supply 1–8 redirect URIs, each at most 2,048 UTF-8 bytes. Coral accepts HTTPS,
  explicit loopback HTTP, and native-app reverse-domain schemes such as
  `com.example.app:/oauth` (RFC 8252 §7.1). Other schemes, wildcards, credentials,
  fragments, control characters, and OAuth response-parameter collisions fail.
- Matching remains strict except for the existing HTTP loopback **port** variation.
  The actual requested redirect URI, including its port, binds the authorization code.
- An optional client name must be nonempty, trimmed, at most 255 UTF-8 bytes, and
  contain no control or bidirectional formatting characters. An absent name becomes
  `Unnamed OAuth client`. The consent page escapes names and identifies them as
  self-asserted. No supplied name, software identifier, metadata URL, or redirect
  origin acquires Reef's first-party identity or a trusted-client exception.
- Grant and response lists contain at most eight entries of at most 64 bytes each.
  Unrecognized metadata is ignored rather than stored. Coral does not fetch or render
  client logos, homepages, or other optional URLs. Requested scopes grant nothing;
  the accepted response explicitly returns an empty `scope`.
- A `client_secret_post` registration returns a `dcrs_` `client_secret` and
  `client_secret_expires_at: 0`. Coral returns the secret only in this response:
  it stores only the secret's SHA-256 verifier and cannot show it again. The secret never
  expires or rotates, and there is no RFC 7592 management endpoint. A client that
  loses its secret registers again, which counts against the registration capacity.
- A confidential client sends `client_secret` in the form body at `/oauth/token`, for
  both grants, at `/oauth/revoke`, and at the `/oauth/session` endpoints. A client must use the
  method it registered. A public client that sends any secret, even an empty one, and
  a confidential client that sends none, the wrong one, or an HTTP Basic header all
  get `invalid_client`. So does an unknown client. A refusal spends no code and ends
  no grant. CIMD clients stay public: a document that declares a secret method fails.
- A secret proves only that the caller holds it, so whoever holds it authenticates as
  that client. It changes no consent, client label, or trust, and it is never a Coral
  credential.
- No registration access token, access token, or refresh token is issued by
  registration. Malformed/unsupported requests return
  `invalid_client_metadata`; invalid redirect lists return `invalid_redirect_uri`.

Every new DCR client requires ordinary Coral consent, upstream OIDC sign-in, and
normal User/Workspace authorization. S256 PKCE remains mandatory. Code redemption
checks the exact client ID, actual redirect, verifier, and resource. A successful
exchange consumes the code once. Registration changes no access-token lifetime,
private first-party audience rule, or Agent Registration behavior.

### Anonymous admission and recovery

The registration body is limited to **5 KiB before parsing**, independently of
Content-Length. The deployment accepts at most **60 registrations per 60-second
fixed window** and retains at most **1,024 registrations**. One database admission
row serializes checks and inserts across concurrent requests and independent pools
on both supported databases. The rate clock and registry are durable; restarting
Coral or changing client identities cannot reset them. A backwards host clock does
not reopen the current window. There is no IP/header-derived exemption.

Throttling returns HTTP 429 with `temporarily_unavailable` and `Retry-After: 60`.
Wait before trying again. Full storage returns HTTP 503 with
`temporarily_unavailable`; it never silently evicts working registrations. Existing
IDs continue to resolve at capacity. Invalid requests and failed transactions leave
no partial registration.

Coral keeps no server state for a sign-in until the person signs in at the
identity provider, so anonymous authorization requests cost no storage and have
no shared budget to exhaust. The pending consent travels in the consent form and the sign-in
in a browser cookie. Both are sealed with AES-256-GCM under keys derived from the
session signing key. Authorization codes are stored in the database for five
minutes. Every Coral process that shares the signing key and the database can
therefore finish a sign-in that another process started and redeem its code, once.

At capacity, the operator must review registrations before reclaiming space. V1 has
no registration-management endpoint or UI. Stop every Coral process using the database,
back up the database, and remove only reviewed obsolete rows from `oauth_clients` by
exact `client_id` using the database's administration tools. Leave the singleton
`oauth_registration_admission` row intact. Capacity is counted from surviving rows;
restart does not require a counter repair. Removed clients must register and obtain
consent again. Do not delete User, Workspace, or Agent Registration records to recover
OAuth client capacity. Restoring the database also restores its registrations.

Keep registration bodies, callback queries, names, and credentials out of operational
logs. DCR emits no raw payload telemetry. Configure an ingress proxy's independent
connection limits for anonymous traffic without trusting arbitrary forwarding headers.

## Listener configuration

Normal runtime startup serves distinct MCP, auth-support, and private native
gRPC listeners. Reef runs as the separate Coral web HTTP process, not a route on
MCP or gRPC. Omitting the following sections selects ephemeral loopback binds;
it does not disable any listener. Startup failure tears down the already
started listeners rather than leaving a partial runtime. Local auth-support has
its own configurable loopback listener, with no User OAuth routes.

```toml
[listeners.grpc]
bind = "127.0.0.1:14555"

[listeners.mcp]
bind = "127.0.0.1:14556"

[listeners.auth]
bind = "127.0.0.1:9080"
```

With `[auth]`, both `listeners.mcp.public_url` and `listeners.auth.public_url`
are required. They name the public MCP origin and Coral OAuth issuer,
independently of the bind addresses. Without `[auth]`, auth-support must bind
loopback and cannot advertise a public OAuth URL. Authentication policy remains
under `[auth]`, `[auth.session]`, and `[auth.provider]`; manual client-consent
exceptions are `auth.trusted_clients`.

Every `[auth]` deployment publishes the public part of the ES256 signing key
that signs Coral User access tokens, with no setting:

- `GET /.well-known/jwks.json` on the auth listener returns the JWK Set
  (RFC 7517) holding that one public P-256 key (`alg = "ES256"`, `use = "sig"`),
  whose `kid` is the RFC 7638 SHA-256 thumbprint carried in each access token's
  header.
- Authorization-server metadata at `/.well-known/oauth-authorization-server`
  carries `jwks_uri` set to `{listeners.auth.public_url}/.well-known/jwks.json`.
- Auth-disabled local mode has no signing key and serves neither endpoint.

## Hosted web interface

Declare the operator-controlled web interface once in Coral's configuration:

```toml
[listeners.web]
public_url = "https://coral.example.com"
```

With `[auth]` configured, Coral registers this origin as a web resource and
trusts its exact `/.well-known/oauth-client` client ID when it returns to the
derived `/auth/callback` login redirect. Only that pairing skips Coral's client
consent screen, and it must use the web origin as its resource. The same client
ID returning to any other redirect its metadata document names is an ordinary
client request: Coral checks the redirect against the document and the resource
against the registered resources, and the user confirms it. Reef makes such a
request with its Provider Setup callback when a workspace adds another
workspace's MCP server on the same deployment. Listing the web client ID in
`auth.trusted_clients` would skip consent on every callback, so do not repeat
it there. Metadata validation, PKCE, upstream sign-in, Organization admission,
and normal domain authorization still run on both paths. Other clients,
including clients on the same host, still require consent unless independently
listed in `auth.trusted_clients`. Do not repeat the web origin in
`auth.allowed_audiences` either; both settings remain available for other
explicit registrations.

For hosted web-client registration, `public_url` must be an HTTPS origin with
no path, query, credentials, or fragment. It may use a private-network hostname.
The web process must configure `CORAL_WEB_PUBLIC_URL` to the same origin. This
setting does not launch a web process or change listener binds.

The same origin's `/.well-known/oauth-client` is also the Client ID Metadata
Document Coral presents to upstream Provider authorization servers. Whether a
new automatic MCP Provider sign-in uses that document or Dynamic Client
Registration is governed by `outbound.mcp_oauth_client_bootstrap`; by default Coral
prefers the document only when the hostname resolves to public addresses. See
[Provider OAuth client identity](../../../../docs/development.md#provider-oauth-client-identity)
for the values, the split-DNS limitation and troubleshooting. Web and MCP may
share a public origin behind a reverse proxy while retaining separate internal
listeners. MCP uses this explicit web destination for absolute human-review links,
never the incoming Host header or the MCP origin.

Every served deployment must declare a human-interface destination. Explicit
loopback HTTP origins are accepted for navigation, but do not register an OAuth
audience or grant web-client trust. Loopback OAuth development must register its
audience/client separately.

Local Desktop omits `[listeners.web]` and `[auth]`. Its launcher passes the actual
loopback navigation-bridge origin through `CORAL_LOCAL_WEB_URL` before starting
Coral. Local web launchers can supply their actual Reef origin the same way.
This bootstrap-only variable is rejected with `[auth]` or `[listeners.web]`;
missing or invalid destinations fail startup instead of producing relative links.
Desktop uses the implicit local User and needs no client consent. Desktop must
be running on the browser's machine for its loopback Run links to work.

### Private web origins

Each HTTPS origin in `auth.allowed_audiences` (including the derived web
resource) authorizes fetching that origin's exact `/.well-known/oauth-client` metadata document over private
networks, including a tailnet. This is an operator-selected destination, not
an origin-wide or network-wide SSRF exception. Other client IDs retain public
URL and DNS restrictions; Workspace MCP origins do not grant this permission.
The fetch still verifies TLS, rejects redirects, and enforces the five-second
request timeout and 5 KiB response limit. `trusted_clients` remains a separate
choice to skip the login approval page for other clients. An additional audience
alone does not imply client trust, and client trust grants no Principal authority.

## Organization admission and initial Owner

An eligible first OIDC login atomically provisions a stable Coral User and an
Organization Member. Set `auth.provider.bootstrap_owner_subject` to the exact
upstream `sub` **before that identity's first Coral login** to provision the
initial Organization Owner. The configured provider issuer must also match.
When that Owner signs in and the Organization has zero Workspaces, Coral also
creates an active `General` Workspace with that User as designated Workspace
Owner in the same transaction.
This is an operator selection, not first-login-wins or an email/client claim.

Subsequent logins do not overwrite roles or re-enable disabled Users, even if
the bootstrap setting names them. Role changes and disablement belong to
`coral_workspace::OrganizationModule`, including last-enabled-Owner protection
and atomic Administrative Lifecycle Events.

### Inbound lifecycle sync and Owner recovery

An `[auth]` deployment may enable `[listeners.lifecycle]` to synchronize upstream
directory suspension (`upstream_disabled`) and designate replacement Organization
Owners:

```toml
[listeners.lifecycle]
bind = "127.0.0.1:9082"
# Required (even on loopback). Accepts one variable name or a two-element
# array during secret rotation.
token_env = "CORAL_LIFECYCLE_TOKEN"
```

When omitted, no lifecycle socket or route is exposed. Every `POST` must carry a
valid `Authorization: Bearer …` header and `Content-Type: application/json`, and
requests carrying browser `Origin` or `Sec-Fetch-Site` headers are rejected with
`403 Forbidden`. Each request targets a person by `(idp_iss, idp_sub)`,
`name_id`, or `email` (never mixing OIDC and SAML identifiers):

- `POST /lifecycle/v1/members/sync` (`{ idp_iss?, idp_sub?, name_id?, email?, upstream_disabled, removed? }`) sets `upstream_disabled` without altering manual Owner disablement, revokes the User's active Refresh Grants and Web Sessions on suspension while preserving Workspace Memberships, Provider Accounts, Private Tools, and history, and removes unjoined email invitations when `removed = true` (unless the unjoined User is already the sole designated Owner of a Workspace, in which case they are suspended instead).
- `POST /lifecycle/v1/owners/designate` (`{ idp_iss?, idp_sub?, name_id?, email?, name? }`) ensures the User holds `role = owner` and `upstream_disabled = false` (creating a pre-provisioned User by email when needed).

For Google Workspace, an example provider section is:

```toml
[auth.provider]
issuer = "https://accounts.google.com"
client_id = "your-google-client-id"
client_secret_env = "GOOGLE_CLIENT_SECRET"
bootstrap_owner_subject = "the-initial-owners-exact-google-sub"

[auth.provider.required_claims]
hd = "example.com"
```

### Trusted profiles and Workspace email lookup

`auth.provider.name_claim`, `email_claim`, and `email_verified_claim` default to
`name`, `email`, and `email_verified`. They are read separately from the verified
ID token. The older `display_name_claim` remains private authentication metadata
and is not assumed to be a person's name. Profile refresh preserves the stable
Coral User, roles, and disabled state; out-of-order logins cannot restore an older
profile. Names and emails are mutable and non-unique under OIDC, never merging two
Users who already hold User Identifiers. An unjoined current Member holding neither
a User Identifier nor a Sign-in Credential joins on first OIDC sign-in when the
login email uniquely matches their stored email and is verified, or when
`email_verified` is omitted and `auth.provider.trust_emails = true` (off by
default; an explicit `false` never counts).

Coral adds no email-verification ceremony. Google Workspace admission uses the
signed `hd` claim above, and Workspace email grants use the signed `email_verified`
evidence (or an Owner-written email before first sign-in). Other providers'
missing/false verification evidence prevents Workspace email lookup, not otherwise
eligible open login or existing access. Explicit operator-required admission claims
remain independent of this lookup policy.

Workspace Owners can see names and emails in People and retained Agent
creator attribution. Members can see themselves and the designated Owners only.
Exact email lookup is Owner-only in an active Workspace, trims surrounding whitespace,
and ignores ASCII case without alias rewriting. Multiple eligible matches return no
candidate list or grant. Confirmation rechecks the selected stable User and reviewed
profile evidence, ambiguity, eligibility, and current authority in the grant transaction.
A changed selection must be looked up and confirmed again; a committed request replay
never grants to a different User. Profiles can remain stale until the next login;
Coral does not synchronize an external directory or resolve account collisions.

### WorkOS and upstream access-token admission

WorkOS Connect returns identity claims in the ID token, but its selected
Organization is the `org_id` claim of the access token. Configure a confidential
Connect OAuth application (not the AuthKit environment's client ID) and opt in
to access-token admission to restrict the installation to one WorkOS Organization:

```toml
[auth.provider]
issuer = "https://your-environment.authkit.app"
client_id = "client_your_connect_application"
client_secret_env = "WORKOS_CONNECT_CLIENT_SECRET"
bootstrap_owner_subject = "user_the_initial_owner"

[auth.provider.access_token]
# With no resource indicator requested, WorkOS Connect uses the environment's
# client ID as its access-token audience, not the Connect application's ID.
audience = "client_your_authkit_environment"

[auth.provider.access_token.required_claims]
org_id = "org_your_organization"
```

This optional, provider-neutral policy requires an RS256 JWT access token from
that same code exchange. Coral verifies it with the configured provider's
JWKS, checks issuer, exact single audience, expiration/issuance/not-before times,
and the same subject as the independently verified ID token. Required
access-token claims use exact JSON equality. A missing, opaque, invalid, or
nonmatching access token fails login before User provisioning or code issuance.
The upstream access token is discarded, never persisted or forwarded to Reef or
MCP. Its roles do not become Coral roles. Without this policy, ordinary OIDC
sign-in still requires only a valid ID token; Google and other providers need
not issue JWT access tokens.

This is login admission, not external membership synchronization: removing a
WorkOS membership does not itself revoke an existing Coral session. Use Coral
Organization disablement to block current Coral authority.

Register `{listeners.auth.public_url}/auth/oidc/callback` as the callback
URL at the identity provider. Coral derives that URL; it is not a separate
`redirect_uri` setting. OIDC identity always uses the verified issuer and `sub`,
not a configurable Principal claim. Discovery metadata is cached for five minutes.

The browser that starts a sign-in receives a five-minute `coral_oauth_signin_*`
cookie, with the `__Host-` prefix on HTTPS. The cookie carries the sealed sign-in,
so only that browser can finish it. If the identity provider's sign-in link is
opened in another browser, the callback fails with `invalid_request` before Coral
contacts the identity provider. A proxy in front of Coral must pass this cookie through to the
callback.

- A client's `client_id`, `redirect_uri`, and `state` together may be at most
  1,536 bytes, so that the sign-in fits in one cookie. At `/mcp` the client's
  name counts too, because the sign-in carries it. A longer request, or one
  whose sign-in does not fit for another reason such as a long resource, fails
  with `invalid_request` before the consent page.
- A new sign-in ends the browser's oldest sign-ins beyond three. For resources of
  at most 350 bytes, this keeps the sign-in cookies inside the 8 KB header limit of
  common proxies, unless the browser holds other large cookies for this host. Sign-ins started at
  the same moment can briefly exceed three until they finish or expire.
- Each sign-in issues at most one authorization code. A replayed callback gets an
  error and no code.
- Rotating the session signing key ends the sign-ins in progress. Start them again.

A sign-in that fails at the code exchange or at token validation logs one
warning. Its `error.type` names the step that failed: `token_exchange`, `jwks`
when the provider's keys cannot be fetched or parsed, or the check that refused
a token, such as `id_token_audience`, `id_token_required_claim` or
`access_token_required_claim`. `TokenRejection` lists the checks. The record
carries that fixed code and nothing the provider sent, and the browser gets the
same `server_error` for all of them.

The remaining authorization-server, signing-key, and MCP listener settings are
still required. Google domain admission validates the signed `hd` claim; an
email suffix or login-screen hint is not sufficient. With Okta, configure its
OIDC issuer and application assignments, plus required claims when appropriate.

SAML and external membership synchronization are not implemented here. Removing
access at the identity provider does not immediately invalidate existing Coral
access. Coral-side disablement blocks subsequent authenticated requests and
later Run dispatches without deleting retained history or disabling Agents
merely because that User created or provisioned them. It does not retroactively
undo a permitted dispatch or introduce a new Run-termination policy.

## Listener health and private audiences

HTTP listeners expose unauthenticated `/healthz` (process liveness) and `/readyz`
(listener readiness). Private gRPC uses `grpc.health.v1.Health/Check`: the empty
service name is liveness and `coral.readiness` is private-listener readiness.
Readiness probes are bounded, cached, and coalesced before they reach the database.
Auth-support also requires composed login dependencies in authenticated mode.
Reef bounds its private gRPC readiness check and returns a safe HTTP 503 on failure;
its liveness stays healthy. Neither Workspace catalog state, upstream Provider
health, nor telemetry export decides listener readiness. Operators terminate public
TLS and isolate private gRPC on loopback or an internal network (optional operator
mTLS). No auth-disabled listener may bind off loopback.

A first-party User client redeems its normal OAuth authorization code and PKCE
verifier at `/oauth/token`, with the original `resource` and an optional
`coral_audience=mcp|reef` form parameter. This is a private first-party extension,
not token exchange or client-credentials authentication:

- Omit it for the unchanged public URL-audience token.
- `mcp` requires an exact resource in the configured Workspace MCP URL family.
  The signed token carries `aud=mcp` and that exact `workspace_id`.
- `reef` requires an explicitly registered resource in `auth.allowed_audiences`,
  not a Workspace MCP resource. The signed token carries `aud=reef`; each method
  still authorizes its requested Workspace. Configure only Reef resources in this
  explicit registry; MCP resources already belong to the Workspace URL family.
- An unrecognized or incompatible selection fails with `invalid_target`. The
  resource approved at login cannot be replaced at redemption. The code fixes
  the User and client identifier; a request cannot supply a Principal or role.

Private RPCs require `authorization: Bearer …` and `coral-audience: mcp|reef`.
The metadata selects the expected audience; it cannot override the signed one.
Public URL tokens do not authenticate private gRPC. MCP User tokens must contain
matching signed Workspace scope. Agents use their existing exact Workspace-bound
Registration credential, admitted only as `mcp`; Coral issues no second Agent or
workload credential. Local missing credentials select the implicit User, still
subject to method reachability and normal domain authorization. Malformed,
duplicated, or invalid credentials never fall back to local authority.
