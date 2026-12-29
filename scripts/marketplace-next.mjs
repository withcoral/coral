// Picks the next Coral release to push to each AWS Marketplace listing.
// .github/workflows/marketplace.yml gathers the state and acts on the choices.

import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

const STABLE = /^\d+\.\d+\.\d+$/

const parse = (version) => version.split('.').map(Number)

const compare = (a, b) => {
  const [x, y] = [parse(a), parse(b)]
  for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] - y[i]
  return 0
}

// The listings, in the order the choices list them.
export const LISTINGS = ['community', 'enterprise']

const RUNNING = ['PREPARING', 'APPLYING']

// Each listing's change set for a version is named for both, so AWS's verdict
// on it says which listing passed or failed.
export const changeSetName = (listing, version) => `coral-${listing}-${version}`

// One choice for each listing that can take a release now. The listings are
// separate products, so their change sets run side by side.
export function nextPushes({ releases, listings, force = false }) {
  // A stable release is vX.Y.Z, not marked prerelease, and shipped: promote
  // tagged its images, pushed its chart and attached images.txt.
  const versions = releases
    .filter((release) => /^v\d+\.\d+\.\d+$/.test(release.tag) && !release.prerelease && release.shipped)
    .map((release) => release.tag.slice(1))
    .sort(compare)
  const choices = []
  for (const name of LISTINGS) {
    const listing = listings[name]
    if (!listing?.enabled) continue
    // Any other value would compare as NaN, and the listing would get nothing.
    if (!STABLE.test(listing.from)) {
      throw new Error(`The ${name} listing's starting version, "${listing.from}", is not X.Y.Z.`)
    }
    // AWS runs one change set at a time on a product. A later run retries.
    if (listing.changeSets.some((changeSet) => RUNNING.includes(changeSet.status))) continue
    const failed = (version) =>
      listing.changeSets.some(
        (changeSet) => changeSet.name === changeSetName(name, version) && changeSet.status === 'FAILED',
      )
    const version = versions.find(
      (version) =>
        compare(version, listing.from) >= 0 && !listing.versions.includes(version) && (force || !failed(version)),
    )
    if (version) choices.push({ listing: name, version, changeSet: changeSetName(name, version) })
  }
  return choices
}

// Usage: node scripts/marketplace-next.mjs < state.json
//
// state.json is nextPushes's argument. Prints a `pushes=` line for
// $GITHUB_OUTPUT: the choices as a JSON array, empty when there is nothing to
// push.
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  console.log(`pushes=${JSON.stringify(nextPushes(JSON.parse(readFileSync(0, 'utf8'))))}`)
}
