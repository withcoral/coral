---
status: accepted
---

# A signed-in User can decide an Approval Request from Web Push

[ADR 0048](0048-coral-notifies-a-user-of-a-required-action-outside-mcp-and-the-notification-only-opens-reef.md)
required every notification to open Reef before a person could decide. A Run can reach its deadline while
the person switches back to Reef. A browser that supports notification actions now lets the invoking User,
or a Workspace Owner for an Agent's Run, approve or decline directly. The notification body still opens the
Approvals Page for review.

We accept that a person can approve without seeing the arguments and that Android can show the buttons on
a locked phone. Arguments stay out of the notification. The buttons send no comment. Account Connection
Requests still open the account page. Coral Desktop still opens Reef.
[#4049](https://github.com/withcoral/coral/issues/4049) records the trade-offs.

A notification can outlive a session or a person's authority. It identifies the request and grants no access.
Reef requires the current Web Session and Coral checks the person's authority at decision time. The Service
Worker has no page token to protect against cross-site requests, so Reef requires both the exact Reef origin
and the browser's confirmation that the request came from the same origin. A missing confirmation fails
the check. Other mutations keep their existing protection.

The assistant can only pass on a link. The decision goes through Reef and leaves MCP sessionless
([ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)).

## Delivery outside MCP

Coral derives the audience from the current Required Actions in Reef. Recording the audience only when a
request starts would miss changes in Membership or policy. An Agent's request is eligible immediately.
A User's own request waits briefly to allow an answer through the assistant's link. Coral supplies the
timing, the Reef path and a summary limited to its own labels for the Provider, call path, actor and Workspace.

A browser may be closed. Web Push therefore keeps durable delivery state. A Notification Subscription
belongs to one User and survives Web Session expiry. Sign-out ends it in that browser. Organization
Membership removal, User Disablement and a new Sign-in Credential end all of that User's subscriptions.
Coral checks the browser's endpoint at registration and at send time under
[ADR 0008](0008-outbound-network-permissions.md).

Each subscription present at first observation gets a separate delivery. Before each attempt Coral checks
the current audience, subscription and operator setting. Push service acceptance ends retries. A crash
can cause a duplicate. A request that leaves the queue stops being eligible and can notify again if it
returns. A page can dismiss stale notifications locally. Web Push sends no clearing message.

Coral Desktop instead reads the complete current list over a guarded local Reef stream
([ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md)). It can recover that list on reconnect
and needs no subscription or delivery records. It keeps the last list in memory and pauses new
notifications while disconnected.
