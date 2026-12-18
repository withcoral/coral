/** @vitest-environment happy-dom */

import { act, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'

import { CatalogToolbar } from './catalog'
import * as styles from './catalog.css'

const picker = () => screen.getByTestId('policy-picker')

afterEach(() => {
  vi.unstubAllGlobals()
})

// Catches: usePickerPlacement observing only the toolbar, so a picker that
// widens or narrows when its choice or counts change keeps stale placement.
it('remeasures placement when the picker changes width without a toolbar resize', () => {
  const observed = new Set<Element>()
  const callbacks = new Set<ResizeObserverCallback>()

  class MockResizeObserver {
    private readonly callback: ResizeObserverCallback
    constructor(callback: ResizeObserverCallback) {
      this.callback = callback
      callbacks.add(callback)
    }
    observe(target: Element) {
      observed.add(target)
    }
    unobserve(target: Element) {
      observed.delete(target)
    }
    disconnect() {
      callbacks.delete(this.callback)
    }
  }
  vi.stubGlobal('ResizeObserver', MockResizeObserver)

  let pickerWidth = 180
  const toolbarWidth = 500
  const titleWidth = 80

  const scrollWidthSpy = vi
    .spyOn(HTMLElement.prototype, 'scrollWidth', 'get')
    .mockImplementation(function (this: HTMLElement) {
      if (this.dataset.testid === 'policy-picker') return pickerWidth
      if (this.classList.contains(styles.toolbarTitle)) return titleWidth
      return 0
    })
  const clientWidthSpy = vi
    .spyOn(HTMLElement.prototype, 'clientWidth', 'get')
    .mockImplementation(function (this: HTMLElement) {
      if (this.classList.contains(styles.toolbar)) return toolbarWidth
      return 0
    })

  try {
    render(
      <CatalogToolbar
        title="Tools"
        picker={<div data-testid="policy-picker">Allow 2</div>}
        filter={{ label: 'Filter tools', value: '', onChange: () => {} }}
      />,
    )

    expect(observed.has(picker())).toBe(true)
    expect(picker().parentElement?.classList.contains(styles.toolbarPickerBelow)).toBe(false)

    // Picker widens past toolbar capacity (80 + 220 + 200 + 36 = 536 > 500) with no toolbar resize.
    pickerWidth = 220
    act(() => {
      const snapshot = Array.from(callbacks)
      for (const callback of snapshot) {
        callback([], {} as ResizeObserver)
      }
    })
    expect(picker().parentElement?.classList.contains(styles.toolbarPickerBelow)).toBe(true)
    // After moving below, the remounted picker remains observed so shrinking moves it back inline.
    expect(observed.has(picker())).toBe(true)

    pickerWidth = 160
    act(() => {
      const snapshot = Array.from(callbacks)
      for (const callback of snapshot) {
        callback([], {} as ResizeObserver)
      }
    })
    expect(picker().parentElement?.classList.contains(styles.toolbarPickerBelow)).toBe(false)
  } finally {
    scrollWidthSpy.mockRestore()
    clientWidthSpy.mockRestore()
  }
})
