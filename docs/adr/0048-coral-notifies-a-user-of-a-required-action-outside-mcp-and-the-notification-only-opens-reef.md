---
status: accepted
---

# Coral notifies a User of a Required Action outside MCP, and the notification only opens Reef

An Agent has no chat in which to ask a Workspace Owner for approval, and a User may step away from their AI app while a
Run waits. Coral therefore delivers **Required Action Notifications** through Web Push and Coral Desktop. Clicking a
notification opens the same Reef page as the assistant's link; Reef enforces access and remains the sole decision
surface, and MCP remains stateless with no notifications
([ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)).
[#3853](https://github.com/withcoral/coral/issues/3853) and [#3758](https://github.com/withcoral/coral/issues/3758) hold
the product spec and research.

## Decisions

- **Dynamic audience and lock-screen-safe content.** Coral derives recipients from current Required Actions rather than
  snapshotting them at creation, so role or policy changes immediately affect eligibility. Coral owns timing (immediate
  for Agent requests, briefly delayed for a User's own request so quick link actions avoid duplicate alerts) and wording.
  Notification text uses only Coral labels (Provider, Call Path, actor, Workspace)—never arguments, comments, Account
  details, Run intent or upstream/Program text—and never offers inline Approve/Decline actions.
- **Web Push uses durable, conditionally claimed deliveries.** A Notification Subscription belongs to one User and
  browser profile, survives Web Session expiry (when notifications matter most), and is cleared on sign-out,
  Organization Membership removal (Workspace Membership removal only changes which requests the User can see), User
  Disablement, or a new Sign-in Credential. A periodic pass records deliveries for subscribed Users (no backlog for
  newly enabled browsers), and any Coral Instance claims due deliveries via conditional DB writes. Acceptance or a
  permanent refusal from the push service ends retries (and a gone endpoint removes the subscription); a crash after
  acceptance before recording it can cause a duplicate. Payloads carry full encrypted display text and path so
  closed/unauthenticated browsers display them without fetching Reef; Coral sends no clearing push (open Reef pages
  dismiss stale alerts locally). Push endpoints are browser-supplied, so built-in vendor hosts must resolve to public
  addresses regardless of `[outbound]`, while operator-added push hosts follow
  [ADR 0008](0008-outbound-network-permissions.md).
- **Coral Desktop diffs a loopback Reef stream in memory.** Desktop's main process reads the local Organization Owner's
  current notifications over a guarded loopback Reef stream
  ([ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md)), showing delayed entries and closing removed ones where
  the OS allows, with no durable delivery state, credentials or gRPC client.

## Consequences

- Web Push and Desktop intentionally do not share a show-and-clear delivery abstraction: Web Push requires durable
  delivery state for closed browsers and cannot remotely clear, whereas Desktop recovers the full current list on
  reconnect.
- A notification can arrive late, twice (after a post-acceptance crash), or after another person decided, while a
  permanent push-service refusal stops delivery; Reef always checks current state and authority, and no notification
  link grants access.
