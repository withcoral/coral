---
status: superseded by ADR-0051
---

# Coral notifies a User of a Required Action outside MCP, and the notification only opens Reef

An Agent has no chat in which to ask a Workspace Owner for approval. A User can also leave the AI app while a
Run is waiting for them. In both cases the Run can reach its deadline before anyone sees the request.

Coral offers a **Required Action Notification** through Web Push and Coral Desktop. A click opens the same Reef
page as the assistant's link. Reef checks access and remains the only place to decide. MCP keeps no session and
carries no notification ([ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)).
The [spec](https://github.com/withcoral/coral/issues/3853) gives the product rules and the
[map](https://github.com/withcoral/coral/issues/3758) holds the research.

## Shared rules

Coral derives the audience from the current Required Actions in Reef. A role or policy change can put a request
in someone's queue or take it out without a write to the request. Recording recipients when a request starts
would miss these changes.

Coral owns the timing, words and Reef path for each kind of Required Action. An Agent's request is eligible
immediately. A User's own request waits briefly so a quick answer through the assistant's link avoids a redundant
notification. A request that leaves the queue stops being eligible. If it returns, it can notify again.

A lock screen can show a notification. Its summary uses only Coral's labels for the Provider, call path, actor
and Workspace. It excludes arguments, comments, Account details, Run intent and text from a Provider or Program.
An Approval Request opens with the exact arguments in view. An Account Connection Request opens the Provider's
account page. Neither notification offers Approve or Decline.

## Web Push

A **Notification Subscription** belongs to a User and identifies one browser profile across Workspaces. A Web
Session can age out while a User is away, precisely when a notification helps. The subscription survives that
expiry. Sign-out ends it in that browser. Organization Membership removal, User Disablement and a new Sign-in
Credential end all the User's subscriptions. One endpoint belongs to one User.

A periodic pass finds current requests for subscribed Users. When Coral first sees a request for a User, it
records a delivery for each of that User's current subscriptions. Browsers enabled later get no backlog.
Each delivery can retry independently. Before each attempt, Coral checks that the request is still in the
User's queue, the subscription still belongs to that User and Web Push is enabled.

Any Coral Instance can claim a due delivery with a conditional database write. A claim expires if the sender
stops. Acceptance by the push service ends retries. A crash after acceptance but before recording it can cause
a duplicate. Electing a single sender would still leave this gap. A request that ends before delivery needs
no retry. Once a request leaves the queue, Coral can discard its delivery records without tracking its later fate.

A browser supplies the endpoint, so any User could otherwise direct a POST into the operator's network. Coral
checks the allowed host at registration and at send time. Built-in vendor hosts require public addresses
regardless of Provider permissions. Hosts the operator adds follow the operator's outbound policy
([ADR 0008](0008-outbound-network-permissions.md)). Coral generates its own VAPID key and uses the public
HTTPS URL of Reef as its contact.

The encrypted payload includes the complete display text and path. The browser can therefore show the
notification without fetching anything from Reef, even if Reef is slow or the Web Session has expired.
Coral sends no clearing push. An open Reef page can dismiss stale notifications locally.
A notification may remain on a closed browser's device. The page reached by a click checks the current state.

## Coral Desktop

The main process reads the local Organization Owner's current notifications over a guarded loopback Reef
stream ([ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md)). Coral supplies the current requests,
their summaries and the delay for each. Desktop compares complete lists by request identity, shows entries
after that delay and closes removed ones where the OS allows. If the stream disconnects, Desktop keeps the
last list and pauses new notifications until it receives a complete list again. Desktop keeps this state in
memory, so a restart can show a current request again. It needs no credential, gRPC client, Notification
Subscription or delivery acknowledgement.

## Consequences

- Web Push needs durable delivery state because the browser can be closed. Desktop can recover the current list
  on reconnect. A shared show-and-clear interface would require Web Push to acknowledge a dismissal it cannot
  perform, and Desktop to report state that only its own process uses.
- A notification can arrive late, twice or after another person answered. Reef always enforces the current
  User's authority. No link grants authority.
- An operator can turn off Web Push. A deployment that cannot reach push services has no browser delivery.
  Desktop works locally with all windows closed while Coral runs. Its window never sends browser notifications.
