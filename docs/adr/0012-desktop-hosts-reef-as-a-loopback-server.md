---
status: accepted
---

# Desktop hosts Reef as a loopback server

Coral Desktop runs Reef's bundled server in an Electron utility process on `127.0.0.1` with auth disabled, and loads
that URL directly in its window. Reef ships one build for every deployment with no Desktop marker, preload or bridge;
Desktop is purely a supervisor with no product logic.

Rejected: the former `coral-app://` custom scheme rendered in Electron's main process, which required Desktop-only
headers, CSP/Origin workarounds and manual dependency packaging untested by other deployments.

## Consequences

- **DNS-rebinding protection.** Because auth is disabled on loopback and React Router derives origin from `Host`, Reef
  returns `421` unless `Host` matches its own loopback listener; do not remove this check while auth can be disabled.
- **External browser handoffs.** Run Status Page links (preserved via a stable Reef port across launches) and Provider
  consent redirects open in the system browser rather than through a Desktop bridge.
- **Native notifications.** Desktop reads current notifications over a guarded loopback Reef stream without any Desktop
  branching in Reef ([ADR 0048](0048-coral-notifies-a-user-of-a-required-action-outside-mcp-and-the-notification-only-opens-reef.md)).
