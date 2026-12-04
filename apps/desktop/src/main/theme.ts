/**
 * Reef's main canvas surface (`theme.surface.mainContent` in Wax), used for
 * startup pages and `<meta name="theme-color">` overrides. Kept as plain
 * literals so Desktop's main-process bundle never pulls in Vanilla Extract.
 */
export const SURFACE = { light: '#FFFFFF', dark: '#131314' } as const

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
