import type { Meta, StoryObj } from '@storybook/react-vite'
import { useMemo, useState } from 'react'
import { expect, userEvent, waitFor, within } from 'storybook/test'

import { click, drag, hover, paintedPixels, press, resizeViewport } from '@/wax/storybook/browser'
import * as Timeline from './index'
import { minSpan } from './range'

interface Span {
  label: string
  from: number
  to: number | null
  color?: Timeline.BarColor
  end?: Timeline.BarEnd
  wait?: number
  /** A parent's bracket around the bar, as a waterfall draws it through a child's track. */
  band?: boolean
  marks?: { at: number; shape: Timeline.MarkShape; label: string }[]
}

const seconds = (time: number) => `${(time / 1000).toFixed(2)}s`

/** A few intervals on one axis, with the controls a caller puts around them. */
function Demo({ spans, end, folded }: { spans: Span[]; end: number; folded: boolean }) {
  const busy = useMemo(
    () => spans.map((span) => ({ from: span.from, to: span.to ?? end })),
    [spans, end],
  )
  const scale = useMemo(() => {
    const range = { from: 0, to: end }
    return folded ? Timeline.foldedScale(range, busy) : Timeline.wallScale(range)
  }, [folded, busy, end])
  const controller = Timeline.useTimeline(scale)
  const { view } = Timeline.useTimelineView(controller)
  const shown = `${seconds(scale.toTime(view.from))} – ${seconds(scale.toTime(view.to))}`
  return (
    <Timeline.Root controller={controller} style={{ display: 'grid', gap: 8, padding: 24 }}>
      <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
        <button type="button" onClick={() => controller.zoom(1 / 2)}>
          Zoom in
        </button>
        <button type="button" onClick={() => controller.zoom(2)}>
          Zoom out
        </button>
        <button type="button" onClick={() => controller.fit()}>
          Fit
        </button>
        <button type="button" onClick={() => controller.focus({ from: 2_000, to: 3_000 })}>
          Show 2 s to 3 s
        </button>
        <output aria-label="Shown range">{shown}</output>
      </div>
      <Timeline.Minimap
        controller={controller}
        label="Visible time range"
        valueText={shown}
        description={`${spans.length} intervals.`}
      >
        {spans.map((span, index) => (
          <Timeline.MinimapSpan
            key={span.label}
            from={scale.toAxis(span.from)}
            to={span.to === null ? scale.extent : scale.toAxis(span.to)}
            lane={index}
            lanes={spans.length}
            color={span.color}
            end={span.end}
            flagged={span.color === 'red'}
          />
        ))}
      </Timeline.Minimap>
      <div style={{ height: 24 }}>
        <Timeline.Track>
          <Timeline.Axis controller={controller} format={seconds} />
        </Timeline.Track>
      </div>
      {spans.map((span) => (
        <div key={span.label} style={{ height: 24 }} aria-label={span.label} role="group">
          <Timeline.Track>
            {span.band && (
              <Timeline.BranchBand
                from={scale.toAxis(span.from)}
                to={span.to === null ? scale.extent : scale.toAxis(span.to)}
                color={span.color ?? 'blue'}
                end={span.end ?? 'ended'}
                top
                bottom
              />
            )}
            <Timeline.Bar
              from={scale.toAxis(span.from)}
              to={span.to === null ? scale.extent : scale.toAxis(span.to)}
              color={span.color}
              end={span.end}
              title={span.label}
            />
            {span.wait !== undefined && (
              <Timeline.Bar wait from={scale.toAxis(span.from)} to={scale.toAxis(span.wait)} />
            )}
            {span.marks?.map((mark) => (
              <Timeline.Mark
                key={mark.label}
                at={scale.toAxis(mark.at)}
                shape={mark.shape}
                label={mark.label}
              />
            ))}
          </Timeline.Track>
        </div>
      ))}
    </Timeline.Root>
  )
}

const meta = {
  title: 'Wax/Timeline',
  component: Demo,
  parameters: { layout: 'fullscreen' },
} satisfies Meta<typeof Demo>
export default meta
type Story = StoryObj<typeof meta>

const spans: Span[] = [
  { label: 'Whole', from: 0, to: 10_000, color: 'purple' },
  { label: 'First call', from: 500, to: 2_500, wait: 1_200 },
  {
    label: 'Second call',
    from: 3_000,
    to: 9_000,
    marks: [
      { at: 4_000, shape: 'circle', label: 'log' },
      { at: 6_000, shape: 'diamond', label: 'emission' },
      { at: 8_000, shape: 'triangle', label: 'cancellation' },
    ],
  },
  // A hundredth of a millisecond: it still shows.
  { label: 'Instant', from: 5_000, to: 5_000.01, color: 'green' },
]

const range = (canvasElement: HTMLElement) =>
  within(canvasElement).getByRole('status', { name: 'Shown range' })

export const WaitingWidth: Story = {
  args: {
    spans: [{ label: 'Tool call', from: 4_500, to: 5_500, wait: 4_570 }],
    end: 10_000,
    folded: false,
  },
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(800, 600))) return
    const canvas = within(canvasElement)
    const wait = canvas
      .getByRole('group', { name: 'Tool call' })
      .querySelector('[data-timeline-bar="wait"]')!
    const fill = wait.querySelector('[data-timeline-wait-fill]')!
    expect(wait.getBoundingClientRect().width).toBeLessThan(8)
    await expect(fill).not.toBeVisible()
    await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
    await waitFor(() => {
      expect(wait.getBoundingClientRect().width).toBeGreaterThanOrEqual(8)
      expect(fill).toBeVisible()
    })
  },
}
/**
 * How many stripes a row of pixels crosses, and how far the lightest pixel lies from the darkest.
 * A hatch that blurs or does not paint shows fewer crossings or less contrast.
 */
function stripeTrace(row: number[]) {
  const light = Array.from({ length: row.length / 4 }, (_, pixel) => row[pixel * 4 + 1])
  const low = Math.min(...light)
  const high = Math.max(...light)
  const middle = (low + high) / 2
  const crossings = light.filter((value, i) => i > 0 && value > middle !== light[i - 1] > middle)
  return { contrast: high - low, crossings: crossings.length, pixels: light.length }
}

/** The wait's hatch looks the same at every zoom, down to the deepest. */
export const WaitingHatchAtDeepZoom: Story = {
  args: {
    spans: [{ label: 'Tool call', from: 500, to: 9_800, wait: 9_800 }],
    end: 10_000,
    folded: false,
  },
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(800, 600))) return
    const canvas = within(canvasElement)
    const group = canvas.getByRole('group', { name: 'Tool call' })
    const fill = group.querySelector('[data-timeline-wait-fill]')!
    const track = group.querySelector('[data-timeline-track]')!
    const stripes = async () => {
      const shown = fill.getBoundingClientRect()
      const trackBox = track.getBoundingClientRect()
      const left = Math.max(shown.left, trackBox.left) + 8
      const row = new DOMRect(left, shown.top + shown.height / 2, 200, 1)
      const [bytes] = (await paintedPixels(group, [row]))!
      const origin = group.getBoundingClientRect().left
      const scale = window.devicePixelRatio
      const rowPixels =
        Math.floor((row.right - origin) * scale) - Math.ceil((row.left - origin) * scale)
      return stripeTrace(bytes.slice(0, rowPixels * 4))
    }
    const fit = await stripes()
    expect(fit.contrast).toBeGreaterThan(40)
    let zoomed = 0
    for (const clicks of [12, 20]) {
      for (; zoomed < clicks; zoomed++) {
        await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
      }
      await waitFor(async () => {
        const deep = await stripes()
        expect(deep.contrast).toBeGreaterThan(fit.contrast * 0.8)
        expect(Math.abs(deep.crossings - fit.crossings)).toBeLessThanOrEqual(2)
      })
    }
  },
}
/** A bar that covers the shown range spans its track at every zoom, down to the deepest. */
export const BarsAtDeepZoom: Story = {
  args: {
    spans: [
      { label: 'Tool call', from: 500, to: 9_800, wait: 9_800, band: true },
      { label: 'Middle', from: 4_999.9975, to: 5_000.0025, color: 'green' },
    ],
    end: 10_000,
    folded: false,
  },
  play: async ({ args, canvasElement }) => {
    const canvas = within(canvasElement)
    const [, middle] = args.spans
    const group = canvas.getByRole('group', { name: 'Tool call' })
    const track = group.querySelector('[data-timeline-track]')!
    const boxes = [...group.querySelectorAll('[data-timeline-bar], [data-timeline-branch]')]
    expect(boxes).toHaveLength(3)
    // Each click halves the view around its middle, until it is the shortest span it can be.
    const clicks = Math.ceil(Math.log2(args.end / minSpan(args.end)))
    for (let step = 0; step < clicks; step++) {
      await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
      await waitFor(() => {
        const shown = track.getBoundingClientRect()
        for (const box of boxes) {
          const drawn = box.getBoundingClientRect()
          expect(drawn.left).toBeLessThanOrEqual(shown.left)
          expect(drawn.right).toBeGreaterThanOrEqual(shown.right)
        }
      })
    }
    // The middle interval fills this share of its track only once the view is the shortest.
    await waitFor(() => {
      const [from, to] = barShares(canvas.getByRole('group', { name: middle.label }))
      expect(to - from).toBeCloseTo((middle.to! - middle.from) / minSpan(args.end), 2)
    })
  },
}
/** Where a bar starts and ends, as shares of its track's width. */
function barShares(group: HTMLElement) {
  const track = group.querySelector('[data-timeline-track]')!.getBoundingClientRect()
  const bar = group.querySelector('[data-timeline-bar]')!.getBoundingClientRect()
  return [(bar.left - track.left) / track.width, (bar.right - track.left) / track.width]
}

/** Bars sit where their times are, and every way to move the view keeps the label true. */
export const ZoomAndPan: Story = {
  args: { spans, end: 10_000, folded: false },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const first = canvas.getByRole('group', { name: 'First call' })
    const [from, to] = barShares(first)
    expect(from).toBeCloseTo(0.05, 2)
    expect(to).toBeCloseTo(0.25, 2)
    // An interval far shorter than a pixel keeps a visible width.
    const instant = canvas
      .getByRole('group', { name: 'Instant' })
      .querySelector('[data-timeline-bar]')!
    expect(instant.getBoundingClientRect().width).toBeGreaterThanOrEqual(3)
    await expect(range(canvasElement)).toHaveTextContent('0.00s – 10.00s')

    await userEvent.click(canvas.getByRole('button', { name: 'Show 2 s to 3 s' }))
    await expect(range(canvasElement)).toHaveTextContent('1.92s – 3.08s')
    // The first call ends at 2.5 s: half way across the 2 s to 3 s the view shows.
    await waitFor(() => expect(barShares(first)[1]).toBeCloseTo(0.5, 1))

    // The window of the minimap takes the keys: arrows pan, + and − zoom, Home fits.
    const window = canvas.getByRole('slider', { name: 'Visible time range' })
    window.focus()
    await press('{ArrowRight}')
    await expect(range(canvasElement)).toHaveTextContent('2.04s – 3.20s')
    expect(window).toHaveAttribute('aria-valuetext', '2.04s – 3.20s')
    await press('-')
    await expect(range(canvasElement)).toHaveTextContent('1.75s – 3.49s')
    await press('{Home}')
    await expect(range(canvasElement)).toHaveTextContent('0.00s – 10.00s')

    // A wheel with Ctrl zooms around the pointer, which stays over the same time.
    const track = first.querySelector('[data-timeline-track]')!
    const box = track.getBoundingClientRect()
    track.dispatchEvent(
      new WheelEvent('wheel', {
        bubbles: true,
        cancelable: true,
        ctrlKey: true,
        deltaY: -100,
        clientX: box.left + box.width * 0.25,
        clientY: box.top + 4,
      }),
    )
    // 2.5 s was a quarter of the way along, and still is.
    await waitFor(() => expect(barShares(first)[1]).toBeCloseTo(0.25, 2))
    // A wheel with Shift pans.
    const before = range(canvasElement).textContent
    track.dispatchEvent(
      new WheelEvent('wheel', { bubbles: true, cancelable: true, shiftKey: true, deltaY: 200 }),
    )
    await waitFor(() => expect(range(canvasElement).textContent).not.toBe(before))
  },
}

/** Panning over surrounding text never selects it; an ordinary text drag still does. */
export const DragWithoutTextSelection: Story = {
  args: { spans, end: 10_000, folded: false },
  render: (args) => (
    <>
      <Demo {...args} />
      <p>Text outside the minimap remains selectable after dragging.</p>
    </>
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
    const slider = canvas.getByRole('slider', { name: 'Visible time range' })
    const before = slider.getAttribute('aria-valuenow')
    const box = slider.getBoundingClientRect()
    const text = canvas.getByText('Text outside the minimap remains selectable after dragging.')
    const target = text.getBoundingClientRect()
    const selection = canvasElement.ownerDocument.getSelection()!
    selection.removeAllRanges()
    expect(getComputedStyle(slider).userSelect).toBe('none')
    if (
      !(await drag(
        { x: box.left + box.width / 2, y: box.top + box.height / 2 },
        { x: target.left + 100, y: target.top + target.height / 2 },
      ))
    )
      return
    await waitFor(() => expect(slider.getAttribute('aria-valuenow')).not.toBe(before))
    expect(selection.toString()).toBe('')
    await expect(slider).toHaveFocus()
    // Releasing the minimap must not leave the rest of the document unselectable.
    await drag(
      { x: target.left + 2, y: target.top + target.height / 2 },
      { x: target.left + 100, y: target.top + target.height / 2 },
    )
    expect(selection.toString()).not.toBe('')
    selection.removeAllRanges()
  },
}

function GestureDemo() {
  const scale = useMemo(() => Timeline.wallScale({ from: 0, to: 10_000 }), [])
  const controller = Timeline.useTimeline(scale)
  const { view } = Timeline.useTimelineView(controller)
  const [commits, setCommits] = useState<string[]>([])
  return (
    <Timeline.Root controller={controller} style={{ padding: 24 }}>
      <button type="button" onClick={() => controller.zoom(0.5)}>
        Zoom in
      </button>
      <output aria-label="Gesture commits">{JSON.stringify(commits)}</output>
      <output aria-label="Gesture view">{JSON.stringify(view)}</output>
      <Timeline.Minimap
        controller={controller}
        label="Gesture window"
        valueText={`${view.from} to ${view.to}`}
        onPanCommit={(state, interaction) =>
          setCommits((previous) => [
            ...previous,
            `${interaction}:${state.view.from}:${state.view.to}`,
          ])
        }
      />
    </Timeline.Root>
  )
}

/** A commit says what the reader did, even when no horizontal movement was possible. */
export const MinimapGestureCommits: Story = {
  args: { spans, end: 10_000, folded: false },
  render: () => <GestureDemo />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const slider = canvas.getByRole('slider', { name: 'Gesture window' })
    const commits = () =>
      JSON.parse(canvas.getByLabelText('Gesture commits').textContent!) as string[]
    const view = () =>
      JSON.parse(canvas.getByLabelText('Gesture view').textContent!) as Timeline.Interval
    const center = () => {
      const box = slider.getBoundingClientRect()
      return { x: box.left + box.width / 2, y: box.top + box.height / 2 }
    }
    // A full window cannot pan, but a click must still activate it, exactly once.
    if (!(await click(slider))) return
    await waitFor(() => expect(commits()).toEqual(['click:0:10000']))
    for (const key of ['{Enter}', ' ']) {
      await press(key)
      await waitFor(() => expect(commits().at(-1)).toBe('click:0:10000'))
    }
    expect(commits()).toHaveLength(3)
    await click(canvas.getByRole('button', { name: 'Zoom in' }))
    const initial = view()
    const point = center()
    // Exactly four pixels is click jitter, not a pan or a drag.
    await drag(point, { x: point.x + 4, y: point.y })
    await waitFor(() => expect(commits()).toHaveLength(4))
    expect(view()).toEqual(initial)
    expect(commits().at(-1)).toBe(`click:${initial.from}:${initial.to}`)
    // Crossing the threshold vertically is still a drag, even with an unchanged time window.
    await drag(point, { x: point.x, y: point.y + 5 })
    await waitFor(() => expect(commits()).toHaveLength(5))
    expect(view()).toEqual(initial)
    expect(commits().at(-1)).toBe(`drag:${initial.from}:${initial.to}`)
    await drag(point, { x: point.x + 40, y: point.y })
    await waitFor(() => expect(commits()).toHaveLength(6))
    expect(view().from).toBeGreaterThan(initial.from)
    expect(commits().at(-1)).toBe(`drag:${view().from}:${view().to}`)
    await expect(slider).toHaveFocus()
    // Arrow panning is distinct from the Enter/Space activation above.
    await press('{ArrowLeft}')
    await waitFor(() => expect(commits()).toHaveLength(7))
    expect(commits().at(-1)).toBe(`keyboard:${view().from}:${view().to}`)
    // A press on the strip outside the window recenters, and reports a click, not a drag.
    const strip = slider.parentElement!.getBoundingClientRect()
    const outside = { x: strip.left + 2, y: strip.top + strip.height / 2 }
    await drag(outside, outside)
    await waitFor(() => expect(commits()).toHaveLength(8))
    expect(view().from).toBe(0)
    expect(commits().at(-1)).toBe(`click:${view().from}:${view().to}`)
    const unchanged = view()
    // Activation also works without changing a zoomed window, not only at Fit.
    for (const key of ['{Enter}', ' ']) await press(key)
    await waitFor(() => expect(commits()).toHaveLength(10))
    expect(commits().slice(-2)).toEqual([
      `click:${unchanged.from}:${unchanged.to}`,
      `click:${unchanged.from}:${unchanged.to}`,
    ])
    expect(view()).toEqual(unchanged)
  },
}

/** Timing uses the same popup as other Wax hints, never a native title. */
export const BarTooltip: Story = {
  args: {
    spans: [{ label: 'Exact timing: 500ms to 2500ms', from: 500, to: 2500 }],
    end: 10_000,
    folded: false,
  },
  play: async ({ canvasElement }) => {
    const bar = canvasElement.querySelector('[data-timeline-bar]')!
    expect(bar).not.toHaveAttribute('title')
    expect(bar).toHaveAttribute('aria-description', 'Exact timing: 500ms to 2500ms')
    if (!(await hover(bar))) return
    await waitFor(() =>
      expect(within(document.body).getByText('Exact timing: 500ms to 2500ms')).toBeVisible(),
    )
  },
}

/** A long gap folds to a shaded band on every track. The label still reads true time. */
export const Folded: Story = {
  args: {
    end: 600_000,
    folded: true,
    spans: [
      { label: 'Early', from: 0, to: 4_000 },
      { label: 'Late', from: 596_000, to: 600_000, color: 'purple' },
    ],
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const early = canvas.getByRole('group', { name: 'Early' })
    await waitFor(() =>
      expect(
        getComputedStyle(early.querySelector('[data-timeline-track]')!).backgroundImage,
      ).toContain('linear-gradient'),
    )
    await expect(range(canvasElement)).toHaveTextContent('0.00s – 600.00s')
    // Both bars keep their length: each is 4 s of the 8 s the axis spends on work.
    const first = barShares(early)
    const late = barShares(canvas.getByRole('group', { name: 'Late' }))
    expect(first[1] - first[0]).toBeCloseTo(late[1] - late[0], 2)
    expect(first[1] - first[0]).toBeGreaterThan(0.4)
  },
}

/**
 * How an interval ends reads from its shape: closed, open while work goes on, or unknown.
 * In the overview a success is solid, a failure is solid with a tick at its start, work
 * that goes on is dashed up to the end of the axis, and an unknown end is dotted over only
 * what is known.
 */
export const Ends: Story = {
  args: {
    end: 10_000,
    folded: false,
    spans: [
      { label: 'Ended', from: 0, to: 4_000, color: 'green' },
      { label: 'Ongoing', from: 2_000, to: null, end: 'ongoing', color: 'neutral' },
      { label: 'Unknown', from: 6_000, to: 6_000, end: 'unknown', color: 'neutral' },
      { label: 'Failed', from: 1_000, to: 3_000, color: 'red' },
    ],
  },
  play: async ({ canvasElement }) => {
    const kinds = [...canvasElement.querySelectorAll('[data-timeline-bar]')].map((bar) =>
      bar.getAttribute('data-timeline-bar'),
    )
    // The tracks draw each end's own shape.
    expect(kinds.slice(-4)).toEqual(['ended', 'ongoing', 'unknown', 'ended'])
    // The overview draws the same ends by shape, and a tick across the line that needs a
    // look, so neither reads from colour alone. Its lines are shapes with no role.
    const lines = [...canvasElement.querySelectorAll<HTMLElement>('[data-timeline-span]')]
    expect(lines.map((line) => line.dataset.timelineSpanEnd)).toEqual([
      'ended',
      'ongoing',
      'unknown',
      'ended',
    ])
    const [ended, ongoing, unknown, failed] = lines.map((line) => getComputedStyle(line))
    // Ended lines are solid.
    for (const line of [ended, failed]) {
      expect(line!.backgroundColor).not.toBe('rgba(0, 0, 0, 0)')
      expect(line!.backgroundImage).toBe('none')
    }
    // Open and unknown ends draw their gaps, with dashes longer than the dots.
    expect(ongoing!.backgroundImage).toContain('repeating-linear-gradient')
    expect(unknown!.backgroundImage).toContain('repeating-linear-gradient')
    expect(ongoing!.backgroundImage).not.toBe(unknown!.backgroundImage)
    // Work that goes on reaches the end of the axis; an unknown end claims no time.
    const strip = lines[0]!.parentElement!.getBoundingClientRect()
    const reach = (line: HTMLElement) => line.getBoundingClientRect().right
    expect(Math.abs(reach(lines[1]!) - strip.right)).toBeLessThanOrEqual(2)
    expect(lines[2]!.getBoundingClientRect().width).toBeLessThanOrEqual(2)
    // A failure has a visible vertical tick at its start; nothing masks it away.
    const tick = getComputedStyle(lines[3]!, '::before')
    expect(tick.height).toBe('8px')
    expect(tick.backgroundColor).not.toBe('rgba(0, 0, 0, 0)')
    expect(failed!.maskImage).toBe('none')
    expect(getComputedStyle(lines[0]!, '::before').content).toBe('none')
    expect(failed!.minWidth).toBe('4px')
    // What the lines cannot say one by one, the window says in words.
    await expect(
      within(canvasElement).getByRole('slider', { name: 'Visible time range' }),
    ).toHaveAccessibleDescription('4 intervals.')
  },
}
