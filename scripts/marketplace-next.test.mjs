import assert from 'node:assert/strict'
import test from 'node:test'

import { nextPushes } from './marketplace-next.mjs'

const stable = (version) => ({ tag: `v${version}`, prerelease: false, shipped: true })

// A listing that is on, starts at 1.18.0 and has no versions or change sets.
const listing = (overrides = {}) => ({
  enabled: true,
  from: '1.18.0',
  versions: [],
  changeSets: [],
  ...overrides,
})

const push = (name, version) => ({ listing: name, version, changeSet: `coral-${name}-${version}` })

test('picks the oldest shipped stable release not yet on the listing', () => {
  const choices = nextPushes({
    releases: [stable('1.20.0'), stable('1.18.0'), stable('1.19.1'), stable('1.17.3')],
    listings: { community: listing({ versions: ['1.18.0'] }) },
  })
  assert.deepEqual(choices, [push('community', '1.19.1')])
})

test('skips prereleases and releases that promote has not shipped', () => {
  const choices = nextPushes({
    releases: [
      { tag: 'v1.18.0-beta.1', prerelease: true, shipped: true },
      { tag: 'v1.18.0', prerelease: true, shipped: true },
      { tag: 'v1.18.1', prerelease: false, shipped: false },
      stable('1.18.2'),
    ],
    listings: { community: listing() },
  })
  assert.deepEqual(choices, [push('community', '1.18.2')])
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
    assert.deepEqual(nextPushes({ releases, listings, force }), [push('community', version)], name)
  }
})

test('pushes to each listing that can take a release, whatever the other does', () => {
  const releases = [stable('1.18.0'), stable('1.19.0')]
  const busy = (status) => listing({ changeSets: [{ name: 'someone-elses-change', status }] })
  const cases = [
    ['both need 1.18.0', listing(), listing(), [push('community', '1.18.0'), push('enterprise', '1.18.0')]],
    [
      'each needs its own version',
      listing({ versions: ['1.18.0'] }),
      listing(),
      [push('community', '1.19.0'), push('enterprise', '1.18.0')],
    ],
    ['Community is preparing', busy('PREPARING'), listing(), [push('enterprise', '1.18.0')]],
    ['Enterprise is applying', listing(), busy('APPLYING'), [push('community', '1.18.0')]],
    ['both are busy', busy('APPLYING'), busy('PREPARING'), []],
    ['Community has every release', listing({ versions: ['1.18.0', '1.19.0'] }), listing(), [push('enterprise', '1.18.0')]],
  ]
  for (const [name, community, enterprise, expected] of cases) {
    // Enterprise comes first in the input, so the order is the choices' own.
    assert.deepEqual(nextPushes({ releases, listings: { enterprise, community } }), expected, name)
  }
})

test('pushes nothing to a listing that is switched off', () => {
  const releases = [stable('1.18.0')]
  const off = listing({ enabled: false })
  const cases = [
    ['Community off', { community: off, enterprise: listing() }, [push('enterprise', '1.18.0')]],
    ['Enterprise off', { community: listing(), enterprise: off }, [push('community', '1.18.0')]],
    ['both off', { community: off, enterprise: off }, []],
  ]
  for (const [name, listings, expected] of cases) {
    assert.deepEqual(nextPushes({ releases, listings }), expected, name)
  }
})

test('refuses a starting version that is not X.Y.Z', () => {
  for (const from of ['1.18', 'v1.18.0', '1.18.0-beta.1']) {
    assert.throws(
      () => nextPushes({ releases: [stable('1.18.0')], listings: { community: listing({ from }) } }),
      /starting version/,
      from,
    )
  }
})
