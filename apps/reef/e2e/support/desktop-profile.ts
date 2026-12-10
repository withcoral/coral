// Where the desktop suite's Desktop keeps its data. Desktop finds its data
// folder as it does for a person, so the app has no test hook.
//
// On Linux and macOS each test gets a temporary home. On Windows the suite
// uses the user's real profile. macOS preferences may also be shared despite
// a temporary home, so both platforms need a disposable machine.
import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir, userInfo } from 'node:os'
import { join } from 'node:path'

import { DESKTOP_DATA, type DesktopApp } from './config.ts'

/** Where every launch in one test keeps Desktop's data. */
export interface DesktopProfile {
  /** The folder Electron's `app.getPath('appData')` names for this profile. */
  appData: string
  /** The variables that select this profile. */
  env: Record<string, string>
}

/** Fails the run before any test when a profile could hold a person's data. */
export function checkDesktopProfiles(desktop: DesktopApp): void {
  if (!['linux', 'win32', 'darwin'].includes(process.platform))
    throw new Error('The desktop suite runs on Linux, macOS and Windows')
  if (process.platform === 'linux') return
  if (process.platform === 'darwin' && process.env.E2E_DISPOSABLE_MACOS !== '1')
    throw new Error('Set E2E_DISPOSABLE_MACOS=1 only on a disposable Mac')
  const data = join(
    process.platform === 'darwin'
      ? join(userInfo().homedir, 'Library', 'Application Support')
      : windowsAppData(desktop),
    DESKTOP_DATA,
  )
  if (existsSync(data))
    throw new Error(`Desktop data exists at ${data}; run the desktop suite on a disposable machine`)
}

/**
 * Creates a profile that holds only a `desktop.json` with semantic search off.
 * `remove` deletes it; Windows has none, so the last test's data stays and the
 * Windows leg can check that uninstalling keeps it.
 */
export async function freshDesktopProfile(
  desktop: DesktopApp,
): Promise<{ profile: DesktopProfile; remove?: () => Promise<void> }> {
  if (process.platform === 'win32') {
    const appData = windowsAppData(desktop)
    // checkDesktopProfiles found no data here, so this run wrote what is here.
    await rm(join(appData, DESKTOP_DATA), { recursive: true, force: true })
    await turnSemanticSearchOff(appData)
    return { profile: { appData, env: {} } }
  }
  const home = await mkdtemp(join(tmpdir(), 'coral-desktop-'))
  if (process.platform === 'darwin') {
    // Foundation uses CFFIXED_USER_HOME; HOME alone leaves Electron's data in the real Library.
    const appData = join(home, 'Library', 'Application Support')
    await turnSemanticSearchOff(appData)
    return {
      profile: { appData, env: { HOME: home, CFFIXED_USER_HOME: home } },
      remove: () => rm(home, { recursive: true, force: true }),
    }
  }
  const appData = join(home, '.config')
  await turnSemanticSearchOff(appData)
  return {
    profile: {
      appData,
      env: {
        HOME: home,
        XDG_CONFIG_HOME: appData,
        XDG_CACHE_HOME: join(home, '.cache'),
        XDG_DATA_HOME: join(home, '.local', 'share'),
      },
    },
    remove: () => rm(home, { recursive: true, force: true }),
  }
}

/**
 * With semantic search on, each Desktop launch downloads the model (133 MB)
 * from GitHub and runs the Embedder.
 */
async function turnSemanticSearchOff(appData: string): Promise<void> {
  await mkdir(join(appData, DESKTOP_DATA), { recursive: true })
  await writeFile(
    join(appData, DESKTOP_DATA, 'desktop.json'),
    `${JSON.stringify({ search: { semantic: false } })}\n`,
  )
}

function windowsAppData(desktop: DesktopApp): string {
  const appData = desktop.env.APPDATA
  if (!appData) throw new Error('The desktop suite needs APPDATA on Windows')
  return appData
}
