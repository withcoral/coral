---
status: accepted
---

# Tasks and Runs are named with four words, stored as the identifier

New Task and Program Run identifiers are four random hyphen-joined common words (e.g., `height-word-database-library`),
stored directly as the primary key with no underlying UUID (parsers continue accepting legacy UUIDs and five-word
identifiers for future growth; [#2412](https://github.com/withcoral/coral/issues/2412)). Agents copy Task and Run
identifiers into almost every MCP call, where UUIDs cost 22–32 tokens and invite transcription errors, whereas four
common words cost ~3–8 tokens and copy reliably (outperforming base32 and adjective-animal names).

## Consequences

- **Deployment-wide uniqueness** on the primary key (retrying on insert collision), avoiding composite keys and
  duplicate names in logs/support.
- **No security by obscurity:** four-word identifiers are guessable, so unauthorized lookups must always answer
  identically to missing records.
- **Word list can evolve freely** because parsers never validate stored IDs against the list
  ([identifier README](../../crates/coral-identifier/README.md)).
