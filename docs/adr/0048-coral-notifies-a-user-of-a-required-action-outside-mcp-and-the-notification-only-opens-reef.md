---
status: accepted
---

# Coral notifies a User of a Required Action outside MCP, and the notification only opens Reef

[ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)
first rejected notifications: the person was assumed to be at the AI app, reading the assistant's link. Use showed two
cases the link cannot reach. A Run that an Agent invoked names any Workspace Owner, and no assistant can tell an
Owner. A person who leaves the AI app misses the link, and the Run ends `TimedOut`. Coral now sends a **Required
Action Notification** to each **Notification Subscription** of the User: a browser, through Web Push, or Coral
Desktop, as a native notification. ADR 0029's rules stay. MCP keeps no session and carries no notification, the
assistant's link is unchanged, and Reef is the only place where a person decides. The map that decided this is
[#3758](https://github.com/withcoral/coral/issues/3758), and its
[spec](https://github.com/withcoral/coral/issues/3853) holds the detail.

## The decision

- **One core owns the rules, and a channel only delivers.** One module decides who is told, when, with what words
  and when a notification is no longer current. Web Push and Coral Desktop each show what they are given. A later
  channel adds a delivery and no rule.
- **Who can see a Required Action in Reef is who is told.** Notifications add no second audience rule. The core
  reads each User's queue with the rule that Reef's list applies, at send time, so a lost role or Workspace stops
  the notifications with no extra write.
- **A notification is derived, then recorded.** A Required Action is not stored; Coral derives it at read time, and
  it can enter a person's queue with no write to the request, by a policy or a role change. So no transaction that
  creates a request writes a notification. A periodic pass compares the queues with a table of notifications and
  records what is new. The row keeps Coral from recording a second notification when the Required Action leaves the
  queue and returns.
- **One Coral Instance sends, at least once.** A lease elects the sender, as it elects the Run sweeper. The lease is
  not the guard: each delivery to each Notification Subscription is marked by a conditional write after the channel
  accepts it. A crash between the send and the mark sends again with the same id. No path loses a send.
- **A User's own Run waits a short time first.** The person is probably at the AI app, and the assistant's link is
  in front of them. If the Required Action is gone after the wait, Coral sends nothing. An Agent's Run sends at
  once. Coral does not try to learn whether anyone is at the assistant, because MCP keeps no session.
- **A notification carries a safe summary and a Reef path, and nothing else.** The summary holds only labels that
  Coral holds: the Provider, the call path, who started the Run and the Workspace. It never holds arguments,
  comments, Account details, the Run's intent, or text that a Provider or a Program wrote, because it passes through
  a vendor's push service and shows on a lock screen. It has no Approve or Decline: a person acts on the Reef page,
  signed in — for an Approval Request, with the exact arguments in view; for an Account Connection Request, on the
  Provider's account page.
- **The Web Push payload holds all that the notification shows.** Coral sends the Declarative Web Push shape to
  every browser, and the Service Worker fetches nothing. Safari must show a notification at once, and a browser
  that knows the shape needs no Service Worker.
- **Coral sends no push that clears or replaces a notification.** No browser offers a silent push, so a stale
  notification may stay on a web device until an open Reef page closes it. A click on one opens the request's page,
  which shows its settled state. Coral Desktop clears as far as each OS allows.
- **A Notification Subscription belongs to the User, not to a Web Session.** A Web Session that ends by age does not
  end it: the push carries only the safe summary, and a click needs a sign-in before the person sees or decides
  anything. The events that end a User's authority end the subscriptions too: sign-out in that browser, Organization
  Membership removal, User Disablement and a new Sign-in Credential. One push endpoint names one User.
- **Coral sends only to an allowed push host.** A push endpoint is a URL that any User's browser supplies. Coral
  accepts it only when its host is a built-in vendor push host or one the operator added, and checks again at each
  send. For a built-in host the send is public-address-only and ignores `[outbound]`, because `[outbound]` is trust
  in Provider administrators ([ADR 0008](0008-outbound-network-permissions.md)) and this URL comes from any User. A
  host the operator added follows `[outbound]`, because the operator wrote it.
- **Coral makes and keeps its own VAPID key.** The operator supplies nothing. Web Push exists only where Reef's
  public URL is `https:`, and that URL is the key's contact claim.
- **Coral Desktop reads; the core does not push to it.** Desktop has no credential and no gRPC client
  ([ADR 0012](0012-desktop-hosts-reef-as-a-loopback-server.md)). Its main process reads its own notifications from a
  loopback Reef route, guarded as Reef's other loopback routes are, and reports each one shown.

## Consequences

- **A notification can be late, double or stale, and never wrong about who is told.** The pass follows the change
  signal with a cadence as its backstop, and reads the audience rule at send time. A rare double is accepted, most of
  all on Safari, which does not replace by tag.
- **A Required Action kind that joins the queue is notified.** No kind opts in or out. The core keeps the words for
  each kind and names every kind, so a new kind does not compile without its words.
- **A deployment that cannot reach the vendor push services gets no browser notifications**, and Coral does not
  detect it: one behind an egress proxy, or one with no egress. A User finds out with the test notification. Coral
  Desktop covers local use.
- **The summaries pass through a vendor's push service**, encrypted for the browser. An operator who does not want
  that turns Web Push off for the deployment.
- **Coral Desktop's window never notifies**, and a browser tab on the loopback address is its own Notification
  Subscription. A User who turns on both gets both.

## Rejected

- **An outbox row written in the transaction that creates the request.** A Required Action has no creation point,
  and the audience changes with no write to the request.
- **Any public HTTPS host as a push endpoint**, as the client metadata fetch allows. Any User could make Coral POST
  to any public site.
- **The Provider outbound client for a push send.** Where the operator admits loopback or private networks, a User
  could aim Coral at the inside network.
- **A subscription tied to the Web Session.** Notifications would stop each time a session ended by age, which is
  when a person is away and needs them.
- **A push that tells the Service Worker to fetch the text.** Safari shows nothing when the fetch is slow, and
  Declarative Web Push runs no Service Worker.
- **Approve and Decline on the notification.** It would decide without the arguments in view, outside a signed-in
  page.
- **A browser `Notification` from an open Reef tab** where Web Push cannot work. It needs a secure context as Web
  Push does, and helps only a Coral that cannot reach the push services while a tab is open.
- **An operator-supplied VAPID key.** It adds a setup step that no operator needs.
- **A public watch endpoint for clients that are not browsers**, and channels such as a webhook or a chat app. They
  are later efforts; the core keeps them possible.
