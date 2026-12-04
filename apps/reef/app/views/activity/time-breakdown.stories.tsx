import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, waitFor, within } from 'storybook/test'
import { resizeViewport } from '@/wax/storybook/browser'
import { TimeBreakdown } from './time-breakdown'

const meta = {
  title: 'Activity/Time breakdown',
  component: TimeBreakdown,
  args: {
    root: 'example',
    announced: false,
    summary: {
      state: 'ready',
      total: 12_000,
      programs: 3_000,
      discovery: 160,
      calls: 2_160,
      waiting: 80,
      agentModel: 6_600,
      ongoing: false,
      unknownEnds: 0,
    },
  },
} satisfies Meta<typeof TimeBreakdown>
export default meta
type Story = StoryObj<typeof meta>

export const Ready: Story = {
  play: async ({ canvasElement, userEvent }) => {
    const canvas = within(canvasElement)
    const ring = canvas.getByRole('button', { name: 'Programs · 3.16s · 26%' })
    await userEvent.hover(ring.querySelector('span')!)
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.unhover(ring.querySelector('span')!)
    // The parts and their explanations come before the ring.
    for (const part of ['Programs', 'Provider calls', 'Outside Coral']) {
      await userEvent.tab()
      await expect(canvas.getByRole('button', { name: `About ${part}` })).toHaveFocus()
    }
    await userEvent.tab()
    await expect(ring).toHaveFocus()
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.keyboard('{Escape}')
    await userEvent.pointer({ keys: '[TouchA]', target: ring.querySelector('span')! })
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.keyboard('{Escape}')
    await userEvent.click(canvas.getByRole('button', { name: 'About Outside Coral' }))
    const explanation = await within(document.body).findByRole('dialog', {
      name: 'About Outside Coral',
    })
    await waitFor(() => expect(explanation).toBeVisible())
    expect(explanation).toHaveTextContent(
      'Time waiting before calls start, or with no recorded Coral activity.',
    )
    expect(explanation).toHaveTextContent(
      'This can include approvals, agent or client work, network delays, or idle time.',
    )
  },
}
export const Loading: Story = { args: { summary: { state: 'loading' } } }
export const Failed: Story = { args: { summary: { state: 'failed' } } }
export const Unavailable: Story = { args: { summary: { state: 'unavailable' } } }
export const Zero: Story = {
  args: {
    summary: {
      state: 'ready',
      total: 0,
      programs: 0,
      discovery: 0,
      calls: 0,
      waiting: 0,
      agentModel: 0,
      ongoing: false,
      unknownEnds: 0,
    },
  },
}
export const Ongoing: Story = {
  args: { summary: { ...meta.args.summary, ongoing: true, unknownEnds: 1 } },
}
export const SinglePart: Story = {
  args: {
    summary: {
      ...meta.args.summary,
      programs: 0,
      discovery: 0,
      waiting: 0,
      agentModel: 0,
      calls: 12_000,
    },
  },
}

/** The 24px round badges retain a 6px edge gap, including across twelve o'clock. */
const separatedBadges: Story['play'] = async ({ canvasElement, userEvent }) => {
  const chart = within(canvasElement).getByRole('group', { name: 'Time breakdown chart' })
  const segments = within(chart).getAllByRole('button', { name: / · / })
  expect(segments).toHaveLength(3)
  for (const width of [900, 390]) {
    await resizeViewport(width, 700)
    const badges = segments.map((segment) => segment.lastElementChild!)
    const boxes = badges.map((badge) => badge.getBoundingClientRect())
    for (let i = 0; i < boxes.length; i++) {
      for (let j = i + 1; j < boxes.length; j++) {
        const a = boxes[i]!
        const b = boxes[j]!
        const distance = Math.hypot(
          a.x + a.width / 2 - b.x - b.width / 2,
          a.y + a.height / 2 - b.y - b.height / 2,
        )
        expect(distance - (a.width + b.width) / 2).toBeGreaterThanOrEqual(6)
      }
    }
    for (const [i, badge] of badges.entries()) {
      const box = boxes[i]!
      expect(
        document
          .elementFromPoint(box.x + box.width / 2, box.y + box.height / 2)
          ?.closest('[role="button"]'),
      ).toBe(segments[i])
      const description = segments[i]!.getAttribute('aria-label')!
      await userEvent.hover(badge)
      await waitFor(() => expect(within(document.body).getByText(description)).toBeVisible())
      await userEvent.unhover(badge)
      segments[i]!.focus()
      await waitFor(() => expect(within(document.body).getByText(description)).toBeVisible())
      await userEvent.keyboard('{Escape}')
      await userEvent.pointer({ keys: '[TouchA]', target: badge })
      await waitFor(() => expect(within(document.body).getByText(description)).toBeVisible())
      await userEvent.keyboard('{Escape}')
      segments[i]!.blur()
    }
  }
}

export const TwoTinyParts: Story = {
  args: {
    summary: {
      ...meta.args.summary,
      total: 5_000,
      programs: 11,
      discovery: 0,
      calls: 1,
      waiting: 0,
      agentModel: 4_988,
    },
  },
  play: separatedBadges,
}

export const TinyPartsAcrossTop: Story = {
  args: {
    summary: {
      ...meta.args.summary,
      total: 5_000,
      programs: 1,
      discovery: 0,
      calls: 4_988,
      waiting: 0,
      agentModel: 11,
    },
  },
  play: separatedBadges,
}

export const ProgramsDominant: Story = {
  args: {
    summary: {
      ...meta.args.summary,
      total: 5_000,
      programs: 4_988,
      discovery: 0,
      calls: 11,
      waiting: 0,
      agentModel: 1,
    },
  },
  play: separatedBadges,
}
