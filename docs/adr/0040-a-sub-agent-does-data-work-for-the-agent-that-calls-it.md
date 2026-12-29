---
status: accepted
---

# A Sub-agent does data work for the agent that calls it

Teams that want provider data kept in-house can delegate data work from a lead agent (such as Claude Code) to a Coral
**Sub-agent** backed by a configured model. Every Coral build includes the Sub-agent; an Organization Owner configures
the Organization's single model in Reef, and each Workspace Owner explicitly enables `coral.agent` for their Workspace
to consent to sending Workspace data to that model destination. The tickets of
[#3198](https://github.com/withcoral/coral/issues/3198) and [#3664](https://github.com/withcoral/coral/issues/3664) hold
the details.

## Decisions

- **One isolated crate behind two Built-in Tools.** `coral-agent` sits behind a core trait that `coral-run` calls to
  perform `coral.agent` and `coral.cancelAgent`. Every binary registers the Sub-agent factory directly (not via `ee/`),
  keeping the trait boundary so moving it to `ee/` stays cheap. Both Tools appear in the Built-in Provider catalog only
  while an Organization model is configured (removing the model removes both Tools), and `coral.agent` starts off in
  every Workspace until its Workspace Owner turns it on for the current model. A Run started by a Sub-agent cannot
  invoke either Tool.
- **Organization model settings with Workspace Owner consent.** An Organization Owner configures at most one Sub-agent
  model in Reef (`coral-agent-model`), with its API key sealed to the model's ID and base URL (no `[sub_agent]` section
  in `config.toml`; configuring one fails startup). A model's ID represents its destination: changing the base URL (or
  removing and re-creating the model) issues a new ID, drops the sealed key, and turns `coral.agent` off in every
  Workspace in the same transaction so Workspace Owners must consent to the new destination.
- **Caller permissions, caller Task, verifiable Runs.** A Sub-agent has no identity or permissions of its own: it runs
  under its caller's authority inside the caller's Task, recording provenance (`sub_agent_id`, turn) as plain data on
  Run submission without coupling `coral-task`, `coral-run` or `coral-grpc` to `coral-agent`. `coral.agent` returns the
  Sub-agent's steps with each started `run_id` so the lead can inspect Runs directly via `wait`.
- **Direct module calls and crate-owned model contract.** The Sub-agent calls core's Task, Run and Search modules
  directly instead of going through MCP handlers, and owns its system prompt, tool definitions (including its own
  `search` tool outside Programs), result schemas and failure wording. This shields RL-trained models from churn in
  core's MCP surface and `coral.search`, at the cost of duplicating a few small handler rules (defaults, bounds, error
  mapping) in `coral-agent`. Core's MCP tools and search implementation stay unchanged; a Sub-agent's Program may still
  call any Built-in Tool its caller is permitted to use (except `coral.agent` and `coral.cancelAgent`).
- **Thin in-house wire codecs over `coral-outbound`.** One model client wraps three thin codecs—`chat_completions`,
  `openai_responses` (for OpenAI reasoning with tools and caching), and `anthropic` (for prompt caching and signed
  thinking replay)—storing conversations in Coral's own protocol-neutral block format. Model requests go through
  `coral-outbound` under `[outbound]` ([ADR 0008](0008-outbound-network-permissions.md)), because the Organization sets
  the URL.
- **Single-instance Turns, never resumed.** Each Turn runs as a background task in the Coral Instance handling the call,
  with state stored in the database under a lease so any Coral Instance can answer follow-ups or cancellations
  ([ADR 0029](0029-mcp-requests-are-served-without-sessions-and-a-required-action-reaches-its-user-through-the-assistants-link.md)).
  Because Coral stores no caller credential, an interrupted Turn is never resumed on another instance; the lead starts a
  new Turn over the stored conversation.
- **No separate Sub-agent activity or usage view in Reef.** Sub-agent Tools appear on the Tools page with other
  Built-in Tools, and Sub-agent Runs already appear and count as the caller's Runs.

## Considered options

- **Top-level MCP `agent` tool wrapping core's surface.** Rejected: duplicated task/wait/cancel plumbing and needed its
  own enable switch; Built-in Tools reuse the calling Run's Task and Workspace Tool policy.
- **Shipping `coral-agent` as an Enterprise Feature in `ee/`.** Rejected for now so source builds can run and test it;
  the single-trait boundary preserves the option.
- **Sharing core's MCP handler logic or calling MCP JSON.** Rejected: would bind an RL-trained model to core's MCP
  schemas and failure wording.
- **Blocking Built-in Tools in Sub-agent Programs by text matching.** Rejected: misses dynamic Call Paths and promises
  more than it enforces; caller policy already governs what the Program can do.
- **Multi-provider LLM crates (`rig-core`, `genai`) or shipping a model gateway.** Rejected: `rig-core` adds massive
  pre-1.0 surface for three non-streaming JSON codecs; `genai` bypasses `coral-outbound`'s URL/DNS/body guards; operators
  can already place a gateway in front of the model URL.
- **Chat Completions only, or Responses API only.** Rejected: OpenAI reasoning models require Responses with tools,
  Claude loops need Anthropic prompt caching, and vLLM/OpenAI-compatible servers expect Chat Completions.
- **Config-file `[sub_agent]` setup.** Replaced by Reef-managed Organization model settings with per-Workspace Owner
  consent so operators can manage models without restarts and Workspace Owners approve where their Workspace's data
  goes.

## Consequences

- Each wait on a running Turn is a Run holding one Fan-out Limit slot. A Turn outlives its calling Run unless that Run
  is canceled while waiting, or the Turn hits its own time/step limit or `coral.cancelAgent`.
- A Sub-agent can call other Built-in Tools when its caller can; narrower Sub-agent permissions are left to future work
  ([#3358](https://github.com/withcoral/coral/issues/3358)).
- Reaching a private-network model requires opening `[outbound]` for that network, which also applies to Providers.
- Program diagnostics and Tool declarations still come from core, so changes there still reach the model.
- During a rolling upgrade from an older Coral Instance, the recursion guard accepts both committed Run origin and the
  legacy Sub-agent Run record.
