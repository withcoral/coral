# Documentation guidance

- Public pages are MDX with YAML frontmatter. Navigation, redirects, and
  Mintlify settings live in `docs.json`.
- Document public behavior and the minimum operational knowledge that readers
  need. Prefer the best existing page over a new page, and do not publish
  internal agent process.
- The site is organized into **Quick starts** (Desktop app and Shared server),
  **Learn** (concepts in learning-graph order with one home per fact),
  **Guides** (single-task instructions), and **Reference** (hand-written entries
  checked against source).
- Keep one home per fact and link to it instead of restating. Link every
  inline-code export mention (MCP tools, `coral.*` runtime APIs, `coral` CLI
  subcommands, `config.toml` tables, and `coral.*` metrics) in Quick starts,
  Learn, and Guides to its entry in Reference, and link every Reference page
  and entry back to Learn.
- Use simple declarative second-person English, root-relative internal links,
  explicit language tags on code blocks, and alt text on images.
- Public terminology conventions (faithful to `GLOSSARY.md` senses):
  - Lowercase core nouns: `workspace`, `provider`, `tool`, `program`, `run`,
    `task`, `account`, `account setting`, `secret store`, `custom tool`,
    `private tool`, `shared tool`, `agent`, `agent API key`, `usage reports`.
  - Capitalized proper product names and UI labels: `Coral UI`, `Allow`, `Ask`,
    `Block`, `Built-in Sign-in`, `Credential Link`, `Run Executor`,
    `Universal Search`, `Community Edition`, `Enterprise Edition`,
    `Enterprise Features`, `License`, `Marketplace Agreement`.
- Run `make docs-checks` after editing docs or public config/CLI/MCP/metric
  surfaces. When adding, renaming, or moving pages or headings, run
  `node scripts/check-docs.mjs --write-urls` to update `apps/docs/urls.txt`, and
  add a redirect in `docs.json` (for removed pages) or an anchor alias
  (`<div id="old-anchor" />`, placed outside `<Tab>` panels) for removed
  headings.

## Publishing

- The live site deploys from the long-lived `docs` branch, not from `main`.
- `main` still owns docs freshness. A merge to `main` does not publish the site.
- The release workflow advances `docs` only after it publishes the matching
  release. There is no separate immediate path for a docs-only release.
