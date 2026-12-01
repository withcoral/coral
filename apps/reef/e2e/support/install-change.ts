// How an upgrade rehearsal's scenario asks the host to change the Install:
// see INSTALL_CONTROL_DIRECTORY.
import { readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

import {
  INSTALL_CONTROL_DIRECTORY,
  type InstallChange,
  type InstallChangeResult,
} from './install.ts'

let requests = 0

/**
 * Asks the host to make `change`, and returns once it has, or throws with
 * the host's reason. The host's own `--timeout 20m` ends a change first.
 */
export async function changeInstall(change: InstallChange['change']) {
  const within = 25 * 60_000
  const name = String(++requests)
  const request = join(INSTALL_CONTROL_DIRECTORY, `${name}.json`)
  await writeFile(`${request}.tmp`, JSON.stringify({ change } satisfies InstallChange))
  await rename(`${request}.tmp`, request)
  const done = join(INSTALL_CONTROL_DIRECTORY, `${name}.done.json`)
  const until = Date.now() + within
  while (Date.now() < until) {
    // Only a missing answer means the host has not finished.
    const answer = await readFile(done, 'utf8').catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'ENOENT') return undefined
      throw error
    })
    if (answer !== undefined) {
      const result = JSON.parse(answer) as InstallChangeResult
      if (!result.ok) throw new Error(`The ${change} failed: ${result.error}`)
      return
    }
    await sleep(2000)
  }
  throw new Error(`The host did not finish the ${change} within ${within / 60_000} minutes`)
}
