import type { Meta, StoryObj } from '@storybook/react-vite'

import { Info } from 'lucide-react'
import { useRef, useState } from 'react'
import { expect, screen, userEvent, waitFor, within } from 'storybook/test'

import { IconButton } from '@/wax/components/button/icon-button'
import { Icon } from '@/wax/components/icon'
import { Pill } from '@/wax/components/pill/pill'

import { hover, press, unhover } from '@/wax/storybook/browser'

import { InfoTip } from './info-tip'
import { Tooltip } from './tooltip'

const meta: Meta<typeof Tooltip> = {
  argTypes: {
    side: {
      control: 'select',
      options: ['top', 'bottom', 'left', 'right'],
    },
  },
  component: Tooltip,
  title: 'Wax/Tooltip',
}

export default meta
type Story = StoryObj<typeof Tooltip>

export const Default: Story = {
  args: {
    children: <button style={{ padding: '8px 16px' }}>Hover me</button>,
    content: 'This is a tooltip',
    side: 'top',
  },
}

function SeparateAnchor({ align, tap }: { align: 'start' | 'end'; tap: boolean }) {
  const anchor = useRef<HTMLSpanElement>(null)
  return (
    <div style={{ padding: 80, display: 'flex', gap: 100 }}>
      <Tooltip
        anchor={anchor}
        align={align}
        side="bottom"
        content="Anchored explanation"
        openOnTap={tap}
      >
        <span tabIndex={0} role="button">
          Summary trigger
        </span>
      </Tooltip>
      <span ref={anchor} style={{ display: 'inline-block', width: 180 }}>
        Positioning anchor
      </span>
    </div>
  )
}

function separateAnchorStory(align: 'start' | 'end', tap = false): Story {
  return {
    render: () => <SeparateAnchor align={align} tap={tap} />,
    play: async ({ canvasElement }) => {
      const canvas = within(canvasElement)
      const trigger = canvas.getByRole('button', { name: 'Summary trigger' })
      const anchor = canvas.getByText('Positioning anchor')
      const checkPosition = async () => {
        await waitFor(() => {
          const popup = screen.getByText('Anchored explanation')
          expect(popup).toBeVisible()
          const box = popup.getBoundingClientRect()
          const target = anchor.getBoundingClientRect()
          expect(
            Math.abs(
              box[align === 'start' ? 'left' : 'right'] -
                target[align === 'start' ? 'left' : 'right'],
            ),
          ).toBeLessThan(2)
          expect(box.top).toBeGreaterThanOrEqual(target.bottom)
          expect(box.left).toBeGreaterThan(trigger.getBoundingClientRect().right)
        })
      }
      // The anchor positions only: it must not become the hover trigger.
      if (!(await hover(trigger))) return
      await checkPosition()
      await unhover(trigger)
      await waitFor(() =>
        expect(screen.queryByText('Anchored explanation')).not.toBeInTheDocument(),
      )
      if (tap) {
        await userEvent.pointer({ keys: '[TouchA]', target: trigger })
        await checkPosition()
        await press('{Escape}')
        trigger.blur()
        await waitFor(() =>
          expect(screen.queryByText('Anchored explanation')).not.toBeInTheDocument(),
        )
      }
      // Keyboard focus stays on the trigger, while the popup stays at the separate anchor.
      await press('{Tab}')
      trigger.focus()
      await expect(trigger).toHaveFocus()
      await checkPosition()
    },
  }
}

export const SeparateAnchorStart = separateAnchorStory('start')
export const SeparateAnchorEnd = separateAnchorStory('end')
export const TapSeparateAnchor = separateAnchorStory('start', true)

export const WithIcon: Story = {
  render: () => (
    <div style={{ alignItems: 'center', display: 'flex', gap: '8px' }}>
      <span>Metrics</span>
      <Tooltip content="View detailed metrics information">
        <button style={{ background: 'none', border: 'none', cursor: 'pointer', padding: 0 }}>
          <Info size={16} />
        </button>
      </Tooltip>
    </div>
  ),
}

export const WithInfoTip: Story = {
  render: () => (
    <div style={{ display: 'flex', gap: '24px', padding: '48px' }}>
      <InfoTip label="Workspace members">
        As a member, you see only yourself and the owners. Owners see all members.
      </InfoTip>
      <InfoTip ariaLabel="About the icon">Shows an icon alone when there is no label.</InfoTip>
    </div>
  ),
  // Checks that a touch press opens the explanation. A simulated tap also
  // focuses the trigger, and focus opens a Tooltip too, so this does not
  // catch a Tooltip-based InfoTip. Only real touch input does.
  play: async ({ canvas }) => {
    const target = canvas.getByRole('button', { name: 'Workspace members' })
    await userEvent.pointer({ keys: '[TouchA]', target })
    const text = await within(document.body).findByText(/Owners see all members\./)
    await waitFor(() => expect(text).toBeVisible())
    // An icon-only tip still has a name that says what it explains.
    await expect(canvas.getByRole('button', { name: 'About the icon' })).toBeInTheDocument()
  },
}

export const AllSides: Story = {
  render: () => (
    <div
      style={{
        alignItems: 'center',
        display: 'flex',
        gap: '48px',
        justifyContent: 'center',
        padding: '80px',
      }}
    >
      <Tooltip content="Top tooltip" side="top">
        <button style={{ padding: '8px 16px' }}>Top</button>
      </Tooltip>
      <Tooltip content="Bottom tooltip" side="bottom">
        <button style={{ padding: '8px 16px' }}>Bottom</button>
      </Tooltip>
      <Tooltip content="Left tooltip" side="left">
        <button style={{ padding: '8px 16px' }}>Left</button>
      </Tooltip>
      <Tooltip content="Right tooltip" side="right">
        <button style={{ padding: '8px 16px' }}>Right</button>
      </Tooltip>
    </div>
  ),
}

export const LongContent: Story = {
  args: {
    children: <button style={{ padding: '8px 16px' }}>Hover for more info</button>,
    content:
      'This is a longer tooltip that contains more information. It will wrap to multiple lines when the content exceeds the maximum width.',
    side: 'top',
  },
}

// Catches: a URL, which has no spaces, running past the tooltip's edge.
export const LongUnbrokenContent: Story = {
  args: {
    children: <button style={{ padding: '8px 16px' }}>Hover for the scope</button>,
    content: 'https://graph.microsoft.com/TeamSettings.ReadWrite.All',
    maxWidth: 200,
    side: 'top',
  },
  play: async ({ canvasElement }) => {
    await userEvent.hover(within(canvasElement).getByRole('button'))
    const popup = await waitFor(() => {
      const text = screen.getByText('https://graph.microsoft.com/TeamSettings.ReadWrite.All')
      return text.closest('[data-open]') ?? text
    })
    await expect(popup.scrollWidth).toBeLessThanOrEqual(popup.clientWidth)
  },
}

export const WithIconButton: Story = {
  render: () => (
    <div
      style={{
        alignItems: 'center',
        display: 'flex',
        gap: '16px',
        padding: '48px',
      }}
    >
      <IconButton name="Settings" tooltipText="Settings" variant="bare" />
      <IconButton name="Ellipsis" tooltipText="More options" variant="bare" />
      <IconButton name="X" tooltipText="Close" variant="bare" />
    </div>
  ),
}

export const WithPillButton: Story = {
  render: () => (
    <div
      style={{
        alignItems: 'center',
        display: 'flex',
        gap: '16px',
        padding: '48px',
      }}
    >
      <Tooltip content="Click to view all active alerts">
        <Pill as="button" color="red">
          <Icon color="error" name="TriangleAlert" size="16" />3 Alerts
        </Pill>
      </Tooltip>
      <Tooltip content="System is running normally">
        <Pill as="button" color="green">
          <Icon color="success" name="CircleCheck" size="16" />
          Healthy
        </Pill>
      </Tooltip>
      <Tooltip content="Click to filter by this tag">
        <Pill as="button" color="gray">
          production
        </Pill>
      </Tooltip>
    </div>
  ),
}

export const ShowOnlyWhenTruncated: Story = {
  render: () => (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '24px', padding: '48px' }}>
      <div>
        <p style={{ color: '#666', marginBottom: '8px' }}>Truncated text (tooltip shows):</p>
        <Tooltip content="This is the full text that was truncated" showOnlyWhenTruncated>
          <div
            style={{
              border: '1px solid #ccc',
              maxWidth: '150px',
              overflow: 'hidden',
              padding: '8px',
              textOverflow: 'ellipsis',
              whiteSpace: 'nowrap',
            }}
          >
            This is a very long text that will be truncated
          </div>
        </Tooltip>
      </div>
      <div>
        <p style={{ color: '#666', marginBottom: '8px' }}>Non-truncated text (no tooltip):</p>
        <Tooltip content="You should not see this tooltip" showOnlyWhenTruncated>
          <div
            style={{
              border: '1px solid #ccc',
              maxWidth: '300px',
              overflow: 'hidden',
              padding: '8px',
              textOverflow: 'ellipsis',
              whiteSpace: 'nowrap',
            }}
          >
            Short text
          </div>
        </Tooltip>
      </div>
    </div>
  ),
}

export const TruncationWithResize: Story = {
  render: function TruncationWithResizeStory() {
    const [width, setWidth] = useState(200)
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: '16px', padding: '48px' }}>
        <p style={{ color: '#666' }}>
          Drag the slider to resize the container. Tooltip appears only when text is truncated.
        </p>
        <input
          max={400}
          min={100}
          onChange={(e) => setWidth(Number(e.target.value))}
          style={{ width: '200px' }}
          type="range"
          value={width}
        />
        <span style={{ color: '#666' }}>Width: {width}px</span>
        <Tooltip
          content="This is the full text: A moderately long piece of text"
          showOnlyWhenTruncated
        >
          <div
            style={{
              border: '1px solid #ccc',
              maxWidth: `${width}px`,
              overflow: 'hidden',
              padding: '8px',
              textOverflow: 'ellipsis',
              whiteSpace: 'nowrap',
            }}
          >
            A moderately long piece of text
          </div>
        </Tooltip>
      </div>
    )
  },
}

export const MultiLineTruncation: Story = {
  render: () => (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '24px', padding: '48px' }}>
      <div>
        <p style={{ color: '#666', marginBottom: '8px' }}>Multi-line truncated (tooltip shows):</p>
        <Tooltip
          content="Full text: Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua."
          showOnlyWhenTruncated
        >
          <div
            style={{
              border: '1px solid #ccc',
              display: '-webkit-box',
              maxWidth: '200px',
              overflow: 'hidden',
              padding: '8px',
              WebkitBoxOrient: 'vertical',
              WebkitLineClamp: 2,
            }}
          >
            Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod tempor
            incididunt ut labore et dolore magna aliqua.
          </div>
        </Tooltip>
      </div>
      <div>
        <p style={{ color: '#666', marginBottom: '8px' }}>Multi-line not truncated (no tooltip):</p>
        <Tooltip content="You should not see this tooltip" showOnlyWhenTruncated>
          <div
            style={{
              border: '1px solid #ccc',
              display: '-webkit-box',
              maxWidth: '400px',
              overflow: 'hidden',
              padding: '8px',
              WebkitBoxOrient: 'vertical',
              WebkitLineClamp: 3,
            }}
          >
            Short text that fits.
          </div>
        </Tooltip>
      </div>
    </div>
  ),
}
