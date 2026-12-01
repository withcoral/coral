import { test } from 'vitest'

import { installJourney } from './journey.ts'

// An upgrade rehearsal runs the journey itself, before the upgrade and after
// the rollback: see upgrade.test.ts.
test.skipIf(Boolean(process.env.E2E_INSTALL_UPGRADE_FROM))(
  'An Install from the chart signs a user in, adds a provider and runs a program',
  async (context) => {
    await installJourney(context)
  },
)
