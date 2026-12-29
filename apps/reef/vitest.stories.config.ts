/// <reference types="vitest/config" />

// Stories run in their own Vitest process. The Storybook plugin loads `.env` into
// process.env, which would leak local settings into the Node test projects.

import { availableParallelism } from 'node:os'
import path from 'node:path'

import { storybookTest } from '@storybook/addon-vitest/vitest-plugin'
import { playwright } from '@vitest/browser-playwright'
import { defineConfig } from 'vite'

import { vitestBrowserReconnect } from './vitest-browser-reconnect.ts'
import { shared } from './vitest.config.ts'

const dirname = import.meta.dirname

export default defineConfig({
  ...shared,
  plugins: [
    ...shared.plugins,
    storybookTest({ configDir: path.join(dirname, '.storybook') }),
    vitestBrowserReconnect(),
  ],
  test: {
    // addon-vitest turns these off unless set. `app/wax/storybook/browser.ts` needs both for
    // CDP. The API server listens on localhost only.
    api: { allowExec: true, allowWrite: true },
    // Renders every story in Chromium and runs its play function.
    browser: {
      enabled: true,
      headless: true,
      instances: [{ browser: 'chromium' }],
      provider: playwright(),
    },
    css: true,
    // Storybook cleans up between stories. Reuse each worker's iframe so a
    // new WebSocket handshake per file cannot stall the run for 60 seconds.
    isolate: false,
    // One Node process serves every page and relays each real key press. Past four
    // pages it falls behind, and stories that press keys time out.
    maxWorkers: Math.min(4, availableParallelism()),
    name: 'storybook',
  },
})
