import { execFileSync } from 'node:child_process'
import { existsSync, mkdtempSync, rmSync, statSync } from 'node:fs'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { expect, it } from 'vitest'

import { macDevelopmentElectron } from './dev-electron.mjs'

it.runIf(process.platform === 'darwin')(
  'reuses the signed Coral Dev bundle across launches',
  () => {
    const directory = mkdtempSync(join(tmpdir(), 'coral-electron-test-'))
    try {
      const electron = createRequire(import.meta.url)('electron')
      const binary = macDevelopmentElectron(electron, directory)
      const bundle = resolve(binary, '../../..')
      const original = statSync(binary, { bigint: true })
      // An interrupted launch left a partial copy. Another launch is still signing.
      const exited = execFileSync(process.execPath, ['-p', 'process.pid'], {
        encoding: 'utf8',
      }).trim()
      const abandoned = mkdtempSync(join(directory, `building-${exited}-`))
      const active = mkdtempSync(join(directory, `building-${process.pid}-`))
      const unrelated = mkdtempSync(join(directory, 'other-'))
      expect(macDevelopmentElectron(electron, directory)).toBe(binary)
      expect(existsSync(abandoned)).toBe(false)
      expect(existsSync(active)).toBe(true)
      expect(existsSync(unrelated)).toBe(true)
      expect(statSync(binary, { bigint: true }).ctimeNs).toBe(original.ctimeNs)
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
