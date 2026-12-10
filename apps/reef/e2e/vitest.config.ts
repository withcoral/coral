import { defineConfig } from 'vitest/config'
import { checkSuiteDatabase, reefRoot } from './support/config.ts'

const suite = process.env.E2E_SUITE || 'main'
const database = process.env.E2E_DATABASE || 'sqlite'
const probes = process.env.E2E_HARNESS_PROBES === '1'
checkSuiteDatabase(suite, database, probes)

export default defineConfig({
  root: reefRoot,
  test: {
    environment: 'node',
    projects: [
      {
        extends: true,
        test: {
          name: probes ? 'harness' : suite === 'main' ? `main-${database}` : suite,
          include: probes
            ? ['e2e/probes/*.probe.ts']
            : suite === 'local-mode' && process.env.E2E_BASE_URL
              ? ['e2e/scenarios/local-mode/entry.test.ts']
              : suite === 'desktop' && process.platform === 'darwin'
                ? ['e2e/scenarios/desktop/window-controls.test.ts']
                : [`e2e/scenarios/${suite}/**/*.test.ts`],
          globalSetup: ['e2e/global-setup.ts'],
        },
      },
    ],
    fileParallelism: false,
    maxWorkers: 1,
    // A desktop scenario launches the app up to twice and reads the OS process
    // and socket tables up to three times. On the Windows runner that takes
    // about 40 s, and a slow runner there doubles it.
    testTimeout: suite === 'desktop' ? 120_000 : 60_000,
    hookTimeout: 90_000,
    teardownTimeout: 30_000,
    // `expect.poll` waits 1 s by default, less than a Reef action and Coral
    // round trip takes on a starved runner. Match the 5 s that browser
    // sessions give each Playwright action (`setDefaultTimeout`).
    expect: { poll: { timeout: 5_000 } },
    retry: 0,
    reporters: ['default', './e2e/support/scenario-reporter.ts'],
  },
})
