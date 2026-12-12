import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { expect, it } from 'vitest'

import { macDevelopmentElectron } from './dev-electron.mjs'

it.runIf(process.platform === 'darwin')(
  'binds the dev app identity to the macOS signature for notifications',
  () => {
    const directory = mkdtempSync(join(tmpdir(), 'coral-electron-test-'))
    try {
      const binary = macDevelopmentElectron(createRequire(import.meta.url)('electron'), directory)
      const bundle = resolve(binary, '../../..')
      expect(bundle).toBe(join(directory, 'Coral Dev.app'))
      execFileSync('codesign', ['--verify', '--deep', '--strict', bundle])
      const id = execFileSync(
        'plutil',
        ['-extract', 'CFBundleIdentifier', 'raw', '-o', '-', join(bundle, 'Contents/Info.plist')],
        { encoding: 'utf8' },
      )
      expect(id.trim()).toBe('com.withcoral.app.dev')
    } finally {
      rmSync(directory, { recursive: true, force: true })
    }
  },
)
