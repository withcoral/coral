// Writes recipes/gmail/openapi.json from Google's Gmail Discovery document,
// folding per-method scopes into the unique smallest scope set that satisfies
// every Gmail method so all tools share one credential.

import { writeGoogleDiscoveryOpenApi } from './google-discovery-openapi.ts'

await writeGoogleDiscoveryOpenApi({
  discoveryUrl: 'https://gmail.googleapis.com/$discovery/rest?version=v1',
  recipeId: 'gmail',
  scopeMode: 'minimal-cover',
})
