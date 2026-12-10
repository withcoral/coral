import assert from 'node:assert/strict'
import { test } from 'node:test'

import { playwright } from '@vitest/browser-playwright'
import type { Plugin } from 'vite'
import { createVitest } from 'vitest/node'

import { vitestBrowserReconnect } from './vitest-browser-reconnect.ts'

/** Ends the first tester socket before it upgrades, as a failed attempt does. */
function dropFirstTesterSocket() {
  const drops = { count: 0 }
  const plugin: Plugin = {
    name: 'drop-first-tester-socket',
    configureServer(server) {
      server.httpServer?.prependListener('upgrade', (request, socket) => {
        const url = new URL(request.url ?? '/', 'http://localhost')
        if (
          drops.count === 0 &&
          url.pathname === '/__vitest_browser_api__' &&
          url.searchParams.get('type') === 'tester'
        ) {
          drops.count += 1
          socket.destroy()
        }
      })
    },
  }
  return { drops, plugin }
}

// Catches: a story file that fails with "Cannot connect to the server in 60 seconds"
// because its page waited on a failed socket attempt, not on the reconnect that opened
// (https://github.com/vitest-dev/vitest/issues/10166).
test('a page whose first socket fails runs its file once the reconnect opens', async (t) => {
  const { drops, plugin: dropFirstSocket } = dropFirstTesterSocket()
  const vitest = await createVitest(
    {
      browser: {
        enabled: true,
        headless: true,
        instances: [{ browser: 'chromium' }],
        provider: playwright(),
      },
      config: false,
      include: ['vitest-browser-reconnect.fixture.ts'],
      root: import.meta.dirname,
      watch: false,
    },
    { plugins: [vitestBrowserReconnect(), dropFirstSocket] },
  )
  t.after(() => vitest.close())

  const { testModules, unhandledErrors } = await vitest.start()

  assert.equal(drops.count, 1)
  assert.deepEqual(unhandledErrors, [])
  assert.deepEqual(
    testModules.map((module) => module.state()),
    ['passed'],
  )
})
