# User-facing copy

Applies to every surface a person reads: Reef (`apps/reef/app/`, `apps/reef/public/sw.js`), Desktop (`apps/desktop/src/main/`), push and desktop notifications (`crates/coral-run/src/required_actions.rs`, `crates/coral-notifications/src/delivery.rs`), and standalone auth and MCP HTML pages (`crates/coral-app/src/auth/`, `crates/coral-mcp/src/app/`).

## Principles

- **Lead with the goal, then the action.** State the outcome before the instruction: "To connect, sign in to Linear." rather than "Sign in to Linear to connect."
- **One action per prompt.** Build each sentence, button, and modal around a single call to action (avoid compound buttons like "Save and connect").
- **Cut ruthlessly.** Keep sentences under 20 words with one idea each, in active voice and present tense, addressing the reader as "you". Keep every push and desktop notification title strictly under 40 characters.
- **Write in plain language.** Omit HTTP status codes (`403`, `404`), internal codenames (`Reef`, `setup` as a noun), and developer jargon (`accepted source`, `dispatch`, `upstream`, `control characters`, `coral.providers.` in notification bodies). Skip behind-the-scenes narration ("Coral could not…", "Coral sends…", "Coral then returns you here.").
- **Use positive phrasing.** Avoid double negatives ("Keep my subscription" instead of "Do not unsubscribe").
- **Stay factually accurate.** State consequences only when the reader must act or could lose something. Never misattribute local, policy, or server errors to network connectivity, and keep exact binary size units (`MiB`, `KiB`) when enforcing binary byte limits.

## Tone by moment

| Moment | Tone | Example |
|---|---|---|
| Onboarding | Clear and encouraging | "You're one step away from finishing setup." |
| Feature announcement | Helpful and confident | "Meet your new dashboard." |
| Nudge or reminder | Friendly and supportive | "3 days left in your trial. Ready to pick a plan?" |
| Error or friction | Calm and reassuring | "Couldn't save your changes. Try again in a moment." |
| Confirmation | Direct and safe | "Provider disabled. Calls already sent can finish, and new calls are blocked." |

## Format

- **Tooltips**: contextual guidance on a specific control without blocking the screen.
- **Banners and toasts**: low-priority confirmations, status notices, and inline errors.
- **Modals**: critical alerts or destructive actions requiring an immediate decision.
- **Progress**: short status ending with an ellipsis ("Completing sign-in…", "Loading activity…").

## Consistency

- **Glossary labels**: Follow `_In Reef_` entries in `GLOSSARY.md` (`Allow`/`Ask`/`Block`, `No account`/`One shared account`/`Individual accounts`, `OAuth application` — never "app" for an OAuth client).
- **Canonical UI terms**: Reuse established labels (`Refresh tools`, `Next page`, `Program source`, `All statuses`, `Back to …`, `Billing & usage`). Keep domain nouns (`provider`, `workspace`, `organization`, `tool`, `program`, `account`, `sign in`) lowercase in prose.
- **Casing and punctuation**: Use sentence case for menus, navigation items, tabs, headings, and buttons. Use natural contractions (`Couldn't`, `Don't`, `Isn't`, `You're`) with straight ASCII apostrophes.
- **Shared Reef copy**: Import repeated Reef strings (outage, permission denied, CSRF failure, conflict reload, `All statuses`, `Next page`, archived-workspace restore prompts) from `apps/reef/app/lib/copy.ts` instead of duplicating literals.
