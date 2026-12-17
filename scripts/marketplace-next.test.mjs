import assert from 'node:assert/strict'
import test from 'node:test'

import { nextPush } from './marketplace-next.mjs'

const stable = (version) => ({ tag: `v${version}`, prerelease: false, shipped: true })

// A listing that is on, starts at 1.18.0 and has no versions or change sets.
const listing = (overrides = {}) => ({
  enabled: true,
  from: '1.18.0',
  versions: [],
  changeSets: [],
  ...overrides,
})

test('picks the oldest shipped stable release not yet on the listing', () => {
  const choice = nextPush({
    releases: [stable('1.20.0'), stable('1.18.0'), stable('1.19.1'), stable('1.17.3')],
    listings: { community: listing({ versions: ['1.18.0'] }) },
  })
  assert.deepEqual(choice, { listing: 'community', version: '1.19.1' })
})

test('skips prereleases and releases that promote has not shipped', () => {
  const choice = nextPush({
    releases: [
      { tag: 'v1.18.0-beta.1', prerelease: true, shipped: true },
      { tag: 'v1.18.0', prerelease: true, shipped: true },
      { tag: 'v1.18.1', prerelease: false, shipped: false },
      stable('1.18.2'),
    ],
    listings: { community: listing() },
  })
  assert.deepEqual(choice, { listing: 'community', version: '1.18.2' })
})

test('skips a version whose change set failed, unless forced', () => {
  const state = {
    releases: [stable('1.18.0'), stable('1.18.1')],
    listings: {
      community: listing({
        changeSets: [
          // Another listing's failure, and a cancel, leave 1.18.0 to retry.
          { name: 'coral-enterprise-1.18.0', status: 'FAILED' },
          { name: 'coral-community-1.18.0', status: 'CANCELLED' },
          { name: 'coral-community-1.18.0', status: 'FAILED' },
        ],
      }),
    },
  }
  assert.deepEqual(nextPush(state), { listing: 'community', version: '1.18.1' })
  assert.deepEqual(nextPush({ ...state, force: true }), { listing: 'community', version: '1.18.0' })
})

test('pushes nothing to a listing while a change set runs on its product', () => {
  for (const status of ['PREPARING', 'APPLYING']) {
    const choice = nextPush({
      releases: [stable('1.18.0')],
      listings: { community: listing({ changeSets: [{ name: 'someone-elses-change', status }] }) },
    })
    assert.equal(choice, null, status)
  }
})

test('pushes to Community before Enterprise', () => {
  const releases = [stable('1.18.0')]
  const busy = [{ name: 'coral-community-1.18.0', status: 'APPLYING' }]
  const cases = [
    ['both need 1.18.0', listing(), { listing: 'community', version: '1.18.0' }],
    ['Community has it', listing({ versions: ['1.18.0'] }), { listing: 'enterprise', version: '1.18.0' }],
    ['Community is busy', listing({ changeSets: busy }), { listing: 'enterprise', version: '1.18.0' }],
  ]
  for (const [name, community, expected] of cases) {
    // Enterprise comes first in the input, so the order is the choice's own.
    const choice = nextPush({ releases, listings: { enterprise: listing(), community } })
    assert.deepEqual(choice, expected, name)
  }
})

test('pushes nothing to a listing that is switched off', () => {
  const releases = [stable('1.18.0')]
  const off = listing({ enabled: false })
  const cases = [
    ['Community off', { community: off, enterprise: listing() }, { listing: 'enterprise', version: '1.18.0' }],
    ['Enterprise off', { community: listing(), enterprise: off }, { listing: 'community', version: '1.18.0' }],
    ['both off', { community: off, enterprise: off }, null],
  ]
  for (const [name, listings, expected] of cases) {
    assert.deepEqual(nextPush({ releases, listings }), expected, name)
  }
})
