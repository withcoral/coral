// @vitest-environment happy-dom

import { act, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test, vi } from 'vitest'

import { Layout, links } from './root'
import { THEME_COLORS, THEME_STORAGE_KEY, useTheme } from './wax/theme/theme-provider'

vi.mock('react-router', async (importOriginal) => {
  const actual = await importOriginal<typeof import('react-router')>()
  return {
    ...actual,
    Links: () => null,
    Meta: () => null,
    Scripts: () => null,
    ScrollRestoration: () => null,
  }
})

afterEach(() => {
  localStorage.clear()
  document.head.querySelectorAll('meta[name="theme-color"]').forEach((node) => node.remove())
})

function ThemeControls() {
  const { setTheme } = useTheme()
  return (
    <>
      <button onClick={() => setTheme('light')} type="button">
        Light
      </button>
      <button onClick={() => setTheme('dark')} type="button">
        Dark
      </button>
      <button onClick={() => setTheme('system')} type="button">
        System
      </button>
    </>
  )
}

const themeColorMeta = () =>
  document.head.querySelector<HTMLMetaElement>('meta[name="theme-color"]')

// Catches: an explicit appearance override failing to update `<meta name="theme-color">`,
// or switching back to `system` leaving a stale override tag behind in `<head>`.
test('ThemedBody syncs <meta name="theme-color"> across light, dark, and system preferences', async () => {
  const user = userEvent.setup()
  render(
    <Layout>
      <ThemeControls />
    </Layout>,
  )

  expect(themeColorMeta()).toBeNull()

  await user.click(screen.getByRole('button', { name: 'Light' }))
  expect(themeColorMeta()?.content).toBe(THEME_COLORS.light)

  await user.click(screen.getByRole('button', { name: 'Dark' }))
  expect(document.head.querySelectorAll('meta[name="theme-color"]')).toHaveLength(1)
  expect(themeColorMeta()?.content).toBe(THEME_COLORS.dark)

  await user.click(screen.getByRole('button', { name: 'System' }))
  expect(themeColorMeta()).toBeNull()
})

// Catches: the pre-hydration bootstrap script omitting `<meta name="theme-color">` on
// stored overrides or keeping a stale tag when the stored preference is `system`.
test('ThemeBootstrapScript applies stored theme-color overrides before hydration', () => {
  const { container } = render(
    <Layout>
      <div />
    </Layout>,
  )
  const script = container.querySelector('script')?.innerHTML
  expect(script).toBeTruthy()

  const runBootstrap = () => {
    act(() => {
      new Function(script!)()
    })
  }

  localStorage.setItem(THEME_STORAGE_KEY, JSON.stringify('dark'))
  runBootstrap()
  expect(themeColorMeta()?.content).toBe(THEME_COLORS.dark)

  localStorage.setItem(THEME_STORAGE_KEY, JSON.stringify('light'))
  runBootstrap()
  expect(document.head.querySelectorAll('meta[name="theme-color"]')).toHaveLength(1)
  expect(themeColorMeta()?.content).toBe(THEME_COLORS.light)

  localStorage.setItem(THEME_STORAGE_KEY, JSON.stringify('system'))
  runBootstrap()
  expect(themeColorMeta()).toBeNull()
})

// Catches: a page that names no manifest, so a browser cannot install Reef as
// Coral. server.test.mjs checks that the server serves this path.
test('every page links the web app manifest', () => {
  expect(links()).toContainEqual({ href: '/manifest.webmanifest', rel: 'manifest' })
})
