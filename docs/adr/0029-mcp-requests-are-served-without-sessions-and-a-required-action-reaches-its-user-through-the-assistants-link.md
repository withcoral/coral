---
status: accepted
---

# MCP requests are served without sessions, and a Required Action reaches its User through the assistant's link

Coral used to keep per-client in-memory RMCP sessions so a waiting Run could send an in-band MCP elicitation. That
broke horizontal scaling across Coral Instances, while live client checks showed elicitation was poorly supported, hid
the prompt from the client's model, and outlived the Run's deadline
([#2732](https://github.com/withcoral/coral/issues/2732), [#2734](https://github.com/withcoral/coral/issues/2734),
[#2735](https://github.com/withcoral/coral/issues/2735)). MCP revision 2026-07-28 likewise removed sessions and
server-initiated requests.

Coral now serves every MCP request statelessly: no session ID is issued, no session state is held between requests, and
nothing is sent to a client outside the response to its own request. Each request's credential and endpoint determine
its Principal and Workspace.

## Decisions

- **Required Actions reach Users via the assistant's link, and decide only in Reef.** A wait for an Approval Request or
  Account Connection Request is a **Required Action**. Because MCP clients differ in what they show mid-turn, Coral
  surfaces the link three complementary ways without holding session state:
  1. Structured Required Action fields on every Run Update (kind, Provider, waiting Tool if single, actor, deadline, and
     a short Reef link to the exact request), paired with tool descriptions instructing the assistant to show the link
     and keep waiting via `wait` until the Required Action list changes or the Run ends.
  2. A single progress message carrying the link on a waiting call's own response stream when the client supplies a
     progress token and a Required Action awaits the invoking User.
  3. A dedicated read-only MCP App tool (`show_required_actions`) linked to a `ui://` resource for clients that render
     MCP Apps inline while condensing assistant text. Observing tools do not link the app directly so hosts do not
     render it on every poll.

  Coral sends no MCP elicitation regardless of protocol revision or declared capabilities. Outside MCP, Required Action
  Notifications reach Users away from the AI app and Workspace Owners for Agent-invoked Runs
  ([ADR 0048](0048-coral-notifies-a-user-of-a-required-action-outside-mcp-and-the-notification-only-opens-reef.md)).
  Reef is the only place to approve, decline, or connect an Account; the assistant can only relay the link.
- **One unpaused clock.** The **Run Deadline** (execution start time plus timeout, bounded by a deployment-wide max;
  queue wait never consumes the timeout) bounds every wait for a person and is never paused or extended. Approval Requests have no separate deadline of their
  own; Account Connection Requests keep their own cross-Run expiry, capped by the Run Deadline in Run Updates.
- **Delivery channel is never policy.** Tool Access State (`enabled`, `approval_required`, `disabled`) never governs how
  or where a person is prompted.

## Considered options

- **Load-balancer session affinity, shared session store, or cross-instance MCP routing.** Rejected: couples deployments
  to ingress affinity or adds a routing layer to preserve in-band elicitation, which clients barely support and the
  protocol dropped.
- **Per-client MCP elicitation.** Rejected: renders reliably in almost no clients, blinds models to the prompt/outcome,
  and outlives the Run Deadline.
- **Ending the assistant's turn on each Required Action.** Rejected: leaves the Run unmonitored until the person replies
  back in chat.
- **Pausing the Run Deadline while waiting.** Rejected: keeps isolates and leases open indefinitely and makes recorded
  deadlines drift.
- **Pre-scanning Programs for needed approvals/connections.** Rejected: Coral asks only when an Invocation actually
  requires it.
- **Letting the assistant approve or treating the AI client's tool-call prompt as approval.** Rejected: the assistant
  holds the User's credential, so only a signed-in Reef page is a trusted decision path.

## Consequences

- Any Coral Instance that has the MCP role
  ([ADR 0043](0043-an-operator-composes-coral-from-instance-roles-and-upgrades-it-one-process-at-a-time.md)) serves any
  MCP request; load balancers need no affinity and rolling deploys drop no MCP sessions. Stale session headers are
  ignored, and standalone client streams are not served.
- Unread Required Actions time out at the Run Deadline and the person reruns (or enables notifications per ADR 0048).
- Future interactive waits (such as a Provider's own question to the User) share the same Required Action shape: one
  actor, one deadline, one Reef link, first decision wins.
