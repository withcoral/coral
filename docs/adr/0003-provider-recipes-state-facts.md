---
status: accepted
---

# State facts about an Upstream Service in a Provider Recipe, not opinions about its use

A Provider Recipe pre-fills Provider Configuration during setup and speaks with Coral's voice about an external service.
A Recipe therefore records only objective facts about the Upstream Service—descriptor location, server-declaration
destinations (including by document pointer for multi-host APIs, where a broken pointer is a review error), required
headers, and authorization options—and nothing about Coral's own config (redirect URI, client secret, User-Agent) or
which parts of the service are worth using.

In particular, a Recipe never selects a subset of Provider Tools (no `include` list), assigns custom Tool names, sets
Provider Tool parameter defaults, or hardcodes pagination/response shaping. Shipping a curated subset would hide the
rest of an API
as though Coral did not support it; deselection belongs visibly to the Owner adding the Provider, and descriptor-driven
behavior is inferred so Recipes do not silently rot. The format carries no fields Coral does not act on.
