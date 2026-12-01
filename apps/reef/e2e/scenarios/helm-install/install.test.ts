import { expect, inject, test } from 'vitest'

import { installJourney } from './journey.ts'
import { linkedSpan, telemetrySink } from './telemetry.ts'

// An upgrade rehearsal runs the journey itself, before the upgrade and after
// the rollback: see upgrade.test.ts.
test.skipIf(Boolean(inject('reel').upgradeFrom))(
  'An Install from the chart signs a user in, adds a provider and runs a program, and sends its telemetry to the Collector',
  async (context) => {
    const received = await telemetrySink(context)
    await installJourney(context)
    // The Collector batches, and coral sends its metrics every few seconds.
    await expect
      .poll(
        () => ({
          metric: received.metrics.some(
            ({ service, name }) => service === 'coral' && name === 'coral.request.duration',
          ),
          // A coral-web request's call to coral joins its trace.
          linked: Boolean(linkedSpan(received, 'coral-web', 'coral')),
        }),
        { timeout: 60_000, interval: 1000 },
      )
      .toEqual({ metric: true, linked: true })
  },
  // The journey, then up to a minute for the telemetry.
  120_000,
)
