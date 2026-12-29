---
status: accepted
---

# Desktop keeps serving in the background; the runtime is not an OS service

Agent clients hold Coral's MCP URL and fail when Coral stops. Closing Desktop's window (and Command+Q on macOS)
therefore leaves Desktop supervising both `coral` and Reef in the background; only an explicit Quit stops them, and
Desktop can optionally launch at login without opening a window.

Rejected: installing `coral` as a standalone OS service (`launchd`, `systemd --user`, Task Scheduler) that Desktop
attaches to. MCP links resolve on Reef (hosted by Electron's Node per
[ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md)), auto-updates replace the packaged binary across platforms
(including ephemeral AppImage mounts and locked Windows binaries), and attaching to an external runtime would add three
OS service backends and a second lifecycle model.

## Consequences

- When no window is open on macOS, Desktop hides from the Dock/app switcher and stays accessible via the menu bar.
- Desktop never auto-restarts Coral to install updates, avoiding mid-task agent interruptions.
- Loopback listeners remain open for the login session ([ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md));
  headless or pre-login serving requires Docker or the `coral` binary directly.
