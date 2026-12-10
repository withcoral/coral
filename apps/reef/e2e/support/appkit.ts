// AppKit owns the window controls, so the reader runs inside Desktop's main process.
import { execFile } from 'node:child_process'
import { join, resolve } from 'node:path'
import { promisify } from 'node:util'

import type { ElectronApplication } from 'playwright'

const exec = promisify(execFile)

export interface Box {
  x: number
  y: number
  width: number
  height: number
}
export interface WindowControls {
  buttons: Record<'close' | 'minimize' | 'zoom', Box & { visible: boolean }>
  contentWidth: number
  contentHeight: number
  fullScreen: boolean
}

let built: Promise<string> | undefined

/** Compiles the reader once per process; needs Xcode's command line tools. */
function reader(directory: string): Promise<string> {
  built ??= (async () => {
    const out = join(directory, 'appkit-window.node')
    // Node's own headers: an official Node and Homebrew's both keep them here.
    const headers = resolve(process.execPath, '..', '..', 'include', 'node')
    await exec('clang++', [
      '-std=c++17',
      '-bundle',
      '-undefined',
      'dynamic_lookup',
      `-I${headers}`,
      '-framework',
      'Cocoa',
      join(import.meta.dirname, 'appkit-window.mm'),
      '-o',
      out,
    ])
    return out
  })()
  return built
}

/** Reads the standard window buttons of Desktop's visible window. */
export async function windowControls(
  app: ElectronApplication,
  directory: string,
): Promise<WindowControls> {
  const addon = await reader(directory)
  return app.evaluate(({ BrowserWindow }, path) => {
    const state = globalThis as { reelAppKit?: { measure(handle: Buffer): unknown } }
    if (!state.reelAppKit) {
      const module = { exports: {} as { measure(handle: Buffer): unknown } }
      process.dlopen(module, path)
      state.reelAppKit = module.exports
    }
    const window = BrowserWindow.getAllWindows().find((w: { isVisible(): boolean }) =>
      w.isVisible(),
    )
    if (!window) throw new Error('Desktop shows no window')
    return state.reelAppKit.measure(window.getNativeWindowHandle())
  }, addon) as Promise<WindowControls>
}

/** The area two boxes share, zero when they do not meet. */
export function overlap(a: Box, b: Box): Box {
  const x = Math.max(a.x, b.x)
  const y = Math.max(a.y, b.y)
  return {
    x,
    y,
    width: Math.max(0, Math.min(a.x + a.width, b.x + b.width) - x),
    height: Math.max(0, Math.min(a.y + a.height, b.y + b.height) - y),
  }
}
