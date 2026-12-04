import { SURFACE } from '../../../reef/app/wax/theme/surface'

export { SURFACE }

/**
 * Maps a page's `<meta name="theme-color">` to Electron's `nativeTheme.themeSource`.
 * Reef emits a theme color only when the user overrides the system theme; `null`
 * (or any other color) leaves window chrome and vibrancy following the OS.
 */
export function themeSourceForColor(color: string | null): 'system' | 'light' | 'dark' {
  const normalized = color?.trim().toLowerCase()
  if (normalized === SURFACE.dark.toLowerCase()) return 'dark'
  if (normalized === SURFACE.light.toLowerCase()) return 'light'
  return 'system'
}
