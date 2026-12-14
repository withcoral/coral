import { execFileSync } from 'node:child_process'
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  renameSync,
  rmSync,
} from 'node:fs'
import { join, resolve } from 'node:path'
import electron from 'electron/package.json' with { type: 'json' }

import { APP_ID } from '../src/shared/app-id.ts'

// Electron's downloaded executable can run without a signed bundle, but
// macOS then refuses notification authorization. Give the development copy
// its own identity so it shares no permission with other Electron apps.
export function macDevelopmentElectron(executable, cache) {
  mkdirSync(cache, { recursive: true, mode: 0o700 })
  const info = lstatSync(cache)
  if (!info.isDirectory() || info.uid !== process.getuid() || (info.mode & 0o022) !== 0)
    throw new Error(`Expected a private development cache at ${cache}`)
  removeInterruptedCopies(cache)
  const directory = join(cache, `${APP_ID}.dev-${electron.version}-${process.arch}`)
  const binary = join(directory, 'Coral Dev.app/Contents/MacOS/Electron')
  if (existsSync(binary)) return binary

  // Publish only a complete bundle. Two concurrent launches can both sign,
  // but neither changes the copy the other one is running.
  const staging = mkdtempSync(join(cache, `building-${process.pid}-`))
  try {
    signDevelopmentCopy(executable, join(staging, 'Coral Dev.app'))
    try {
      renameSync(staging, directory)
    } catch (error) {
      if (!['EEXIST', 'ENOTEMPTY'].includes(error.code) || !existsSync(binary)) throw error
    }
    return binary
  } finally {
    rmSync(staging, { recursive: true, force: true })
  }
}

// Only staging directories belong to a single process. Signal 0 checks
// whether it still exists. Leave the copy alone if we cannot tell.
function removeInterruptedCopies(cache) {
  for (const entry of readdirSync(cache, { withFileTypes: true })) {
    const match = /^building-([1-9]\d*)-[a-zA-Z0-9]{6}$/.exec(entry.name)
    if (!entry.isDirectory() || !match) continue
    try {
      process.kill(Number(match[1]), 0)
    } catch (error) {
      if (error.code === 'ESRCH') rmSync(join(cache, entry.name), { recursive: true, force: true })
    }
  }
}

function signDevelopmentCopy(executable, bundle) {
  execFileSync('ditto', [resolve(executable, '../../..'), bundle])
  const plist = join(bundle, 'Contents/Info.plist')
  for (const [key, value] of Object.entries({
    CFBundleIdentifier: `${APP_ID}.dev`,
    CFBundleName: 'Coral Dev',
    CFBundleDisplayName: 'Coral Dev',
  })) {
    execFileSync('plutil', ['-replace', key, '-string', value, plist])
  }
  execFileSync('codesign', ['--force', '--deep', '--sign', '-', '--timestamp=none', bundle])
}
