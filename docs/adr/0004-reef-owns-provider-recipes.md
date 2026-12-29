---
status: accepted
---

# Keep Provider Recipes in Reef and define their format in TypeScript

Reef owns Provider Recipes, shipping a checked-in library and defining its schema in TypeScript. No Rust code reads Recipes and Coral exposes no server API for them: Recipes exist solely to pre-fill Reef's
Add Provider form, and agents do not need them.

- **Recipes pre-fill; the server decides.** Reef builds Add Provider from the capabilities the Coral server reports,
  applying Recipes best-effort so version skew between Reef and Coral never blocks setup (unknown methods or settings
  are skipped and logged, never sent).
- **The format is decoupled from wire and form types.** The Recipe schema describes only the hand-authored files and
  maps explicitly into form state, so refactoring internal types cannot silently alter the file format. Because the
  library ships with its parser, unknown fields are rejected.
- **Bundled OpenAPI exception.** For services that publish no OpenAPI document (e.g., Google Discovery APIs), a Recipe
  may bundle a mechanically converted OpenAPI snapshot alongside the Recipe that Reef uploads to Coral, without
  selecting or filtering Provider Tools. Rejected: hosting converted documents at public Coral URLs.
