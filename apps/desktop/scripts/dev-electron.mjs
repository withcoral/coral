import { execFileSync } from 'node:child_process'
import { join, resolve } from 'node:path'

import { APP_ID } from '../src/shared/app-id.ts'

// Electron's downloaded executable can run without a signed bundle, but
// macOS then refuses notification authorization. Give the development copy
// its own identity so it shares no permission with other Electron apps.
export function macDevelopmentElectron(executable, directory) {
  const bundle = join(directory, 'Coral Dev.app')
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
  return join(bundle, 'Contents/MacOS/Electron')
}
