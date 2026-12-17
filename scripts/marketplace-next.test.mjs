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
  const releases = [stable('1.18.0'), stable('1.18.1')]
  const cases = [
    ['its own change set failed', 'coral-community-1.18.0', 'FAILED', false, '1.18.1'],
    ['forced', 'coral-community-1.18.0', 'FAILED', true, '1.18.0'],
    ["another listing's change set failed", 'coral-enterprise-1.18.0', 'FAILED', false, '1.18.0'],
    ['its own change set was canceled', 'coral-community-1.18.0', 'CANCELLED', false, '1.18.0'],
  ]
  for (const [name, changeSet, status, force, version] of cases) {
    const listings = { community: listing({ changeSets: [{ name: changeSet, status }] }) }
    assert.deepEqual(nextPush({ releases, listings, force }), { listing: 'community', version }, name)
  }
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

test('refuses a starting version that is not X.Y.Z', () => {
  for (const from of ['1.18', 'v1.18.0', '1.18.0-beta.1']) {
    assert.throws(
      () => nextPush({ releases: [stable('1.18.0')], listings: { community: listing({ from }) } }),
      /starting version/,
      from,
    )
  }
})
