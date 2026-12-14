import type { Meta, StoryObj } from '@storybook/react-vite'

import { useState, type ReactNode } from 'react'
import { expect, fn, waitFor, within } from 'storybook/test'

import { darkTheme } from '@/wax/theme/theme-dark.css'
import { clickAt, inTestBrowser, movePointer, press, resizeViewport } from '@/wax/storybook/browser'
import { Seeker, SeekerSettingsContext, type SeekerItem } from './seeker'
import { SEEKER_DEFAULTS } from './seeker-arc'

const KEY = (batch: number, index: number) => `batch-${batch}/item-${index}`
const SIZE = 8
const BATCHES = 24

/** Batches of 8 items about 1.5 px apart, with 30 px or more between batches at 900 px wide. */
const batchItems = (batches: number): SeekerItem[] =>
  Array.from({ length: batches }, (_, batch) =>
    Array.from({ length: SIZE }, (_unused, index) => ({
      key: KEY(batch + 1, index),
      position: 0.03 + batch * 0.04 + index * 0.0017,
      label: `Item ${index} · Batch ${batch + 1}`,
      glyph:
        index % 3 === 0
          ? ({ icon: 'Search' } as const)
          : index % 3 === 1
            ? ({ letter: 'L' } as const)
            : ({ icon: 'Plus' } as const),
    })),
  ).flat()

function Fixture({
  items = batchItems(BATCHES),
  onKeyDown,
  onPick = () => {},
}: {
  items?: SeekerItem[]
  onKeyDown?: (event: KeyboardEvent) => void
  onPick?: (key: string) => void
}) {
  const [selected, select] = useState<string | null>(null)
  return (
    <div
      onKeyDown={onKeyDown && ((event) => onKeyDown(event.nativeEvent))}
      style={{ padding: '120px 24px 160px', width: '100%' }}
    >
      <Seeker
        items={items}
        label="Items on the strip"
        noun="item"
        selected={selected}
        onPick={(key) => {
          select(key)
          onPick(key)
        }}
        renderCard={(key): ReactNode => <span>{`Card for ${key}`}</span>}
      >
        <div
          role="slider"
          aria-label="Strip"
          aria-valuenow={0}
          style={{ border: '1px solid var(--line, #888)', height: 40, borderRadius: 4 }}
        />
      </Seeker>
    </div>
  )
}

const meta = {
  decorators: [
    (Story) => (
      <div className={darkTheme} style={{ minHeight: '100vh' }}>
        <Story />
      </div>
    ),
  ],
  parameters: { backgrounds: { default: 'dark' }, layout: 'fullscreen' },
  tags: ['autodocs'],
  title: 'Wax/Seeker',
} satisfies Meta

export default meta
type Story = StoryObj<typeof meta>

const middle = (element: Element) => {
  const box = element.getBoundingClientRect()
  return { x: box.left + box.width / 2, y: box.top + box.height / 2 }
}

const seekerOf = async (canvasElement: HTMLElement) => {
  const group = await within(canvasElement.ownerDocument.body).findByRole('group', {
    name: 'Items on the strip',
  })
  const dot = (batch: number, index: number) =>
    group.querySelector<HTMLElement>(`[data-seeker-item="${KEY(batch, index)}"]`)!
  const arc = group.querySelector<HTMLElement>('[data-seeker-arc]')!
  const lifted = () => [...group.querySelectorAll<HTMLElement>('[data-seeker-lifted]')]
  return {
    group,
    dot,
    dots: () => within(group).queryAllByRole('button'),
    lifted,
    liftedKeys: () => lifted().map((icon) => icon.dataset.seekerItem!),
    more: () =>
      [...group.querySelectorAll<HTMLElement>('[data-seeker-more]')].map((badge) =>
        badge.hidden ? '' : badge.textContent,
      ),
    arc,
    center: () => middle(arc).x,
    apex: () => lifted().find((icon) => Math.abs(middle(icon).x - middle(arc).x) < 1),
    strip: () => within(canvasElement.ownerDocument.body).getByRole('slider', { name: 'Strip' }),
    /** A place no dot is near: halfway between the third batch and the fourth. */
    emptyTime: () => (middle(dot(3, SIZE - 1)).x + middle(dot(4, 0)).x) / 2,
  }
}

const batch = (number: number) =>
  Array.from({ length: SIZE }, (_unused, index) => KEY(number, index))

export const Default: Story = {
  render: () => <Fixture />,
}

// Intent: the requested semicircle reference over the strip: the arc lifts the nearest items
// onto a 44 px circle, counts the rest, shows a card for the one under the pointer, and picks on click.
export const PointerChecks: Story = {
  render: () => <Fixture onPick={pick} />,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    pick.mockClear()
    const seeker = await seekerOf(canvasElement)
    expect(seeker.dots()).toHaveLength(BATCHES * SIZE)
    expect(seeker.arc).not.toBeVisible()

    // The dots keep a clear lane over the strip.
    const rest = middle(seeker.dot(10, 3))
    expect(seeker.strip().getBoundingClientRect().top - rest.y).toBeCloseTo(15, 0)

    // The arc lifts the 5 items nearest the pointer and counts the other 3 beside it.
    await movePointer(rest)
    await waitFor(() => expect(seeker.liftedKeys()).toEqual(batch(10).slice(1, 6)))
    expect(seeker.more()).toEqual(['+1', '+2'])
    expect(
      within(seeker.group)
        .getAllByRole('img', { name: /more item/ })
        .map((badge) => badge.getAttribute('aria-label')),
    ).toEqual(['1 more item on the left', '2 more items on the right'])
    expect(within(seeker.group).queryByRole('tooltip')).toBeNull()
    await waitFor(() => expect(seeker.arc).toBeVisible())
    const apex = await waitFor(() => {
      const top = seeker.apex()!
      expect(middle(top).y).toBeCloseTo(rest.y - 44, 0)
      return top
    })
    // The background ends 8 px past the icon at the top of the arc.
    await waitFor(() =>
      expect(apex.getBoundingClientRect().top - seeker.arc.getBoundingClientRect().top).toBeCloseTo(
        8,
        0,
      ),
    )

    // A hovered icon shows its card, and the others make a little room for it.
    await movePointer(middle(apex))
    const card = await within(seeker.group).findByRole('tooltip')
    expect(card).toHaveTextContent(`Card for ${apex.dataset.seekerItem}`)

    // Between two icons the pointer is over the arc's backdrop, and the arc holds its items.
    await movePointer({ x: seeker.center(), y: rest.y - 24 })
    await waitFor(() => expect(within(seeker.group).queryByRole('tooltip')).toBeNull())
    expect(seeker.liftedKeys()).toEqual(batch(10).slice(1, 6))

    // Leaving the seeker closes it.
    await movePointer({ x: rest.x, y: seeker.strip().getBoundingClientRect().bottom + 80 })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    await waitFor(() => expect(seeker.arc).not.toBeVisible())

    // A click on an icon picks it, marks it as current and closes the arc.
    await movePointer(rest)
    const icon = await waitFor(() => {
      const raised = seeker.apex()!
      expect(middle(raised).y).toBeCloseTo(rest.y - 44, 0)
      return raised
    })
    await clickAt(middle(icon))
    await waitFor(() => {
      expect(pick).toHaveBeenCalledTimes(1)
      expect(pick).toHaveBeenCalledWith(icon.dataset.seekerItem)
    })
    await waitFor(() => expect(icon).toHaveAttribute('aria-current', 'true'))
    expect(seeker.lifted()).toHaveLength(0)
  },
}
const pick = fn()

// Intent: the reported fault. Scrubbing to the next item lets one item off the arc and one on,
// each change in its turn, however crowded the dots are.
export const CrowdChecks: Story = {
  render: () => <Fixture />,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const dots = middle(seeker.dot(10, 3))
    await movePointer(dots)
    await waitFor(() => expect(seeker.liftedKeys()).toEqual(batch(10).slice(1, 6)))
    const changes: { at: number; keys: string[] }[] = [{ at: 0, keys: seeker.liftedKeys() }]
    const watch = new MutationObserver(() => {
      const keys = seeker.liftedKeys()
      if (keys.join() !== changes.at(-1)!.keys.join()) changes.push({ at: performance.now(), keys })
    })
    watch.observe(seeker.group, { subtree: true, attributeFilter: ['data-seeker-lifted'] })
    // A busy page: up to the first change, each frame's work starts 80 ms after the frame's
    // own time, so that change is drawn late and the ones after it on time.
    const frames = window.requestAnimationFrame
    window.requestAnimationFrame = (draw) =>
      frames.call(window, (time) => {
        const late = performance.now() + 80
        while (changes.length === 1 && performance.now() < late);
        draw(time)
      })
    try {
      await movePointer({ x: seeker.center() - 52, y: dots.y })
      await waitFor(() => expect(changes.length).toBeGreaterThan(3), { timeout: 4000 })
    } finally {
      window.requestAnimationFrame = frames
      watch.disconnect()
    }
    changes.slice(1).forEach(({ at, keys }, step) => {
      const before = changes[step]!.keys
      expect(keys.filter((key) => !before.includes(key)).length).toBeLessThanOrEqual(1)
      expect(before.filter((key) => !keys.includes(key)).length).toBeLessThanOrEqual(1)
      // 250 ms apart as drawn, less the jitter of the two clock readings.
      if (step) expect(at - changes[step]!.at).toBeGreaterThan(230)
    })
  },
}

// Intent: the reported fault. The circle's translation and the icons stay together.
export const SyncChecks: Story = {
  render: () => (
    <Fixture items={batchItems(BATCHES).filter((item) => item.key.endsWith('item-0'))} />
  ),
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const rest = middle(seeker.dot(10, 0))
    const y = seeker.strip().getBoundingClientRect().top + 8
    await movePointer({ x: rest.x - 6, y })
    await waitFor(() => expect(middle(seeker.lifted()[0]!).y).toBeCloseTo(rest.y - 44, 0))
    await waitFor(() => expect(seeker.center()).toBeCloseTo(rest.x - 6, 0))
    // Read in the very change that redraws the circle, before anything could ease after it.
    const path = seeker.group.querySelector('[data-seeker-path="arc"]')!
    const apart = new Promise<number[]>((resolve) => {
      const watch = new MutationObserver(() => {
        watch.disconnect()
        const drawn = path.getBoundingClientRect()
        const [, from, to] = /L ([\d.]+) [\d.]+ A [\d. ]+? 0 0 1 ([\d.]+)/.exec(
          path.getAttribute('d')!,
        )!
        const circle = seeker.group.getBoundingClientRect().left + (Number(from) + Number(to)) / 2
        resolve([drawn.height, middle(seeker.lifted()[0]!).x - circle, seeker.center() - circle])
      })
      watch.observe(path, { attributeFilter: ['d'] })
    })
    await movePointer({ x: rest.x + 6, y })
    const [height, icon, background] = await apart
    expect(height).toBeGreaterThan(40)
    expect(Math.abs(icon!)).toBeLessThan(0.5)
    expect(Math.abs(background!)).toBeLessThan(0.5)
  },
}

// Intent: a click on the dots' line, where the apex's item rests, picks that item.
export const LineChecks: Story = {
  render: () => (
    <Fixture
      items={batchItems(BATCHES).filter((item) => item.key.endsWith('item-0'))}
      onPick={pick}
    />
  ),
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    pick.mockClear()
    const seeker = await seekerOf(canvasElement)
    const dot = seeker.dot(10, 0)
    const rest = middle(dot)
    await movePointer(rest)
    await waitFor(() => expect(middle(dot).y).toBeCloseTo(rest.y - 44, 0))
    expect(seeker.liftedKeys()).toEqual([KEY(10, 0)])
    expect(seeker.more()).toEqual(['', ''])
    await clickAt(rest)
    await waitFor(() => {
      expect(pick).toHaveBeenCalledTimes(1)
      expect(pick).toHaveBeenCalledWith(KEY(10, 0))
    })
  },
}

// Intent: the strip scrubs where it lies under the arc, and over empty time nothing lifts.
export const StripChecks: Story = {
  render: () => <Fixture />,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const stripY = seeker.strip().getBoundingClientRect().top + 8
    await movePointer({ x: middle(seeker.dot(20, 3)).x, y: stripY })
    await waitFor(() =>
      expect(seeker.liftedKeys().every((key) => key.startsWith('batch-20/'))).toBe(true),
    )
    await expect(seeker.lifted()).toHaveLength(5)
    await movePointer({ x: seeker.emptyTime(), y: stripY })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    expect(seeker.arc).toBeVisible()
    expect(seeker.more()).toEqual(['', ''])
  },
}

/** The settings of the reference, as controls. The app keeps the defaults. */
export const Settings: StoryObj<typeof SEEKER_DEFAULTS> = {
  args: {
    ...SEEKER_DEFAULTS,
    circle: 'invisible',
    baseline: true,
    scrubOverlay: true,
    dismissWhenEmpty: true,
  },
  argTypes: {
    circle: {
      control: 'select',
      options: ['invisible', 'line', 'radial', 'dotted', 'halo', 'double'],
    },
  },
  render: (settings) => (
    <SeekerSettingsContext value={settings}>
      <Fixture />
    </SeekerSettingsContext>
  ),
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const dots = middle(seeker.dot(10, 3))
    const line = seeker.group.querySelector('[data-seeker-path="arc"]')!
    const baseline = seeker.group.querySelector('[data-seeker-path="baseline"]')!
    const scrub = seeker.group.querySelector('[data-seeker-scrub]')!
    await movePointer(dots)
    await waitFor(() => expect(seeker.lifted()).toHaveLength(5))
    // The icons lift with no circle, over the line that opens under them and the scrub strip.
    expect(line).not.toBeVisible()
    expect(baseline.getAttribute('d')!.match(/M/g)).toHaveLength(2)
    expect(scrub).toBeVisible()
    // Over empty time there is nothing to show.
    await movePointer({ x: seeker.emptyTime(), y: dots.y + 20 })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    await waitFor(() => expect(seeker.arc).not.toBeVisible())
  },
}

// Intent: the requested keys: one Tab stop, arrows, Home, End, Enter, and Escape. Escape puts
// away the card alone, so a dialog around the seeker does not hear it.
export const KeyboardChecks: Story = {
  render: () => <Fixture onKeyDown={heard} onPick={pick} />,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    pick.mockClear()
    heard.mockClear()
    const seeker = await seekerOf(canvasElement)
    const dots = () => seeker.dots()
    const stops = () => dots().filter((dot) => dot.tabIndex === 0)
    expect(stops()).toEqual([dots()[0]])
    // Focus as Tab would bring it, so the browser shows it as keyboard focus.
    dots()[0]!.focus({ focusVisible: true } as FocusOptions)
    await press('{ArrowRight}')
    await expect(dots()[1]).toHaveFocus()
    const card = await within(seeker.group).findByRole('tooltip')
    await waitFor(() => expect(dots()[1]).toHaveAttribute('data-seeker-lifted'))
    expect(seeker.lifted()).toHaveLength(5)
    expect(dots()[1]).toHaveAttribute('aria-describedby', card.id)
    expect(stops()).toEqual([dots()[1]])
    await press('{End}')
    await expect(dots().at(-1)).toHaveFocus()
    await press('{ArrowLeft}')
    await expect(dots().at(-2)).toHaveFocus()
    await press('{Home}')
    await expect(dots()[0]).toHaveFocus()
    await press('{ArrowRight}')
    await within(seeker.group).findByRole('tooltip')
    heard.mockClear()
    await press('{Escape}')
    await waitFor(() => expect(within(seeker.group).queryByRole('tooltip')).toBeNull())
    expect(heard.mock.calls.filter(([event]) => event.key === 'Escape')).toHaveLength(0)
    await expect(dots()[1]).toHaveFocus()
    const picked = dots()[1]!.dataset.seekerItem
    await press('{Enter}')
    await waitFor(() => {
      expect(pick).toHaveBeenCalledTimes(1)
      expect(pick).toHaveBeenCalledWith(picked)
    })
  },
}
const heard = fn<(event: KeyboardEvent) => void>()

// Intent: the arc stays with its items when they are laid out again, as work in progress does.
// A dot that moves while its icon is lifted takes the icon and the circle with it.
export const LiveChecks: Story = {
  render: function Live() {
    const [shift, setShift] = useState(0)
    return (
      <>
        <button type="button" onClick={() => setShift(-0.03)}>
          Move
        </button>
        <Fixture
          items={batchItems(BATCHES).map((item) =>
            item.key.startsWith('batch-10/') ? { ...item, position: item.position + shift } : item,
          )}
        />
      </>
    )
  },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const dot = seeker.dot(10, 3)
    const rest = dot.offsetLeft
    await movePointer(middle(dot))
    await waitFor(() => expect(dot).toHaveAttribute('data-seeker-lifted'))
    await userEvent.click(
      within(canvasElement.ownerDocument.body).getByRole('button', { name: 'Move' }),
    )
    await waitFor(() => expect(rest - dot.offsetLeft).toBeGreaterThan(20))
    await waitFor(() => expect(dot).toHaveAttribute('data-seeker-lifted'))
  },
}

// Intent: the requested circle stays with its item, when the page changes width too.
export const ResizeChecks: Story = {
  render: () => <Fixture />,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const dot = seeker.dot(10, 3)
    // Where the dot rests on the line, which lifting it does not move, against the circle.
    const off = () => seeker.center() - seeker.group.getBoundingClientRect().left - dot.offsetLeft
    dot.focus({ focusVisible: true } as FocusOptions)
    await waitFor(() => expect(Math.abs(off())).toBeLessThan(1.5))
    const rest = dot.offsetLeft
    await resizeViewport(1200, 900)
    await waitFor(() => expect(rest - dot.offsetLeft).toBeGreaterThan(20))
    await waitFor(() => expect(Math.abs(off())).toBeLessThan(1.5))
  },
}
