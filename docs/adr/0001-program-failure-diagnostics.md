---
status: accepted
---

# Return the Program's own failure to the agent

Replacing a thrown error with a generic rejection left agents unable to see why a Program failed. A failed Run therefore
returns the thrown error directly through `exec` and `wait`—including its name, message, authored source locations,
cause chain and `AggregateError` members—so agents can fix Programs without opening Reef.

The security boundary is the V8 isolate: diagnostics expose only what the Program itself could see (authored source,
never host stacks, Rust errors, internal causes or credentials), while keeping trusted Coral fields (such as a
`coral.ToolError`'s code and status) distinct from Program-controlled text. Because thrown messages can carry upstream
data, access follows Run visibility (just like explicit Program output), diagnostics stay out of telemetry, and every
field is bounded.

Run Updates report Run state on every page but carry the terminal outcome (failure or Final Value) only on the final
page (`has_more` stays true until Events and outcome are delivered), preventing a repeated outcome from displacing
Events that fit on earlier pages.
