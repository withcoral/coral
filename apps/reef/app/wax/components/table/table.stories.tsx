import type { Meta, StoryObj } from '@storybook/react-vite'
import { useEffect, useRef, useState } from 'react'
import { expect, fn, userEvent, waitFor, within } from 'storybook/test'
import * as Button from '@/wax/components/button'
import { TextInput } from '@/wax/components/inputs/text/text-input'
import { darkTheme } from '@/wax/theme/theme-dark.css'
import { lightTheme } from '@/wax/theme/theme-light.css'
import { theme } from '@/wax/theme/theme.css'

import { clickAt, hover, paintedPixels, press, unhover } from '@/wax/storybook/browser'
import { AddRow } from './add-row'
import { Body } from './body'
import { Cell } from './cell'
import type { Column } from './columns'
import type { TableDensity, TableGroupHeadings } from './constants'
import { Container } from './container'
import { Head } from './head'
import { LoadMore } from './load-more'
import { Group, GroupToggle } from './group'
import { Heading } from './heading'
import { Row } from './row'
import { Record as RecordLabel } from './record'
import { Status } from './status'
import { CELL_HEIGHT_PX, GROUP_HEADING_HEIGHT_PX } from './constants'
import { useVirtualRows, VirtualRows } from './virtual'
import { Window as ReadingWindow, type WindowViewport } from './window'

const meta: Meta<typeof Container> = {
  component: Container,
  decorators: [
    (Story) => (
      <div style={{ backgroundColor: theme.surface.mainContent, padding: 24 }}>
        <Story />
      </div>
    ),
  ],
  title: 'Wax/Table',
}

export default meta
type Story = StoryObj<typeof Container>
type NestedGroupsStory = StoryObj<{ depth: number }>

const PEOPLE_COLUMNS: Column[] = [
  { label: 'Name', width: 'fill' },
  { label: 'Role', width: 'fill' },
  { align: 'right', label: 'Requests', width: 'content' },
]

const PROVIDERS = ['Linear', 'GitHub', 'Slack', 'Google Drive']
const TOOL_GROUPS = ['Issues', 'Projects', 'Comments', 'Search']
const TOOLS = ['list', 'get', 'search', 'create', 'update', 'archive', 'assign', 'watch']

function ExampleTable({ density }: { density: TableDensity }) {
  return (
    <Container columns={PEOPLE_COLUMNS} density={density}>
      <Head />
      <Body>
        <Row>
          <Cell>Ada Lovelace</Cell>
          <Cell>Admin</Cell>
          <Cell mono>24</Cell>
        </Row>
        <Row>
          <Cell>Grace Hopper</Cell>
          <Cell>User</Cell>
          <Cell mono>12</Cell>
        </Row>
      </Body>
    </Container>
  )
}

/** The same selector resolves within each row, including a pinned record heading. */
export const RowTooltipAnchors: Story = {
  render: () => (
    <div style={{ display: 'flex', height: 240 }}>
      <Container
        ariaLabel="Anchored records"
        layout="scroll"
        columns={[
          { label: 'Record', width: 'minmax(200px, 1fr)' },
          { label: 'Duration', width: 160 },
        ]}
      >
        <Head />
        <Body>
          <Row tooltip="First summary" tooltipAnchor="[data-summary-anchor]">
            <Cell>First record</Cell>
            <Cell>
              <span data-summary-anchor>First duration</span>
            </Cell>
          </Row>
          <Group
            label="Pinned record"
            heading={
              <>
                <Cell>Pinned record</Cell>
                <Cell>
                  <span data-summary-anchor>Pinned duration</span>
                </Cell>
              </>
            }
            headingRow={{
              recordKey: 'pinned',
              tooltip: 'Pinned summary',
              tooltipAnchor: '[data-summary-anchor]',
            }}
          >
            {recordRows('Child', 20)}
          </Group>
        </Body>
      </Container>
    </div>
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const table = canvas.getByRole('table', { name: 'Anchored records' })
    const check = async (name: string, summary: string) => {
      const nameCell = canvas.getByRole('cell', { name })
      const row = nameCell.closest<HTMLElement>('[role="row"]')!
      const cells = within(row).getAllByRole('cell')
      // Hover either end of the row, not merely the positioning anchor.
      for (const cell of cells) {
        if (!(await hover(cell))) return
        await waitFor(() => {
          const popup = within(document.body).getByText(summary)
          expect(popup).toBeVisible()
          const box = popup.closest('[data-open]')!.getBoundingClientRect()
          const anchor = row.querySelector('[data-summary-anchor]')!.getBoundingClientRect()
          expect(Math.abs(box.left - anchor.left)).toBeLessThan(2)
          expect(box.top).toBeGreaterThanOrEqual(anchor.bottom)
          expect(box.left).toBeGreaterThan(nameCell.getBoundingClientRect().left + 100)
        })
        await unhover(cell)
        await waitFor(() =>
          expect(within(document.body).queryByText(summary)).not.toBeInTheDocument(),
        )
      }
      await press('{Tab}')
      row.focus()
      await waitFor(() => expect(within(document.body).getByText(summary)).toBeVisible())
      // Base UI links no tooltip to its trigger: the row refers to its open summary itself.
      await waitFor(() => expect(row).toHaveAccessibleDescription(summary))
      row.blur()
      await waitFor(() =>
        expect(within(document.body).queryByText(summary)).not.toBeInTheDocument(),
      )
      // A closed summary leaves no reference to an element that is gone.
      expect(row).not.toHaveAttribute('aria-describedby')
    }
    await check('First record', 'First summary')
    table.scrollTop = 200
    await waitFor(() =>
      expect(canvas.getByText('Pinned record').getBoundingClientRect().top).toBeLessThan(
        canvas.getByText('Child 10').getBoundingClientRect().top,
      ),
    )
    await check('Pinned record', 'Pinned summary')
  },
}

function FocusExample({ scroll }: { scroll: boolean }) {
  const [state, setState] = useState<'rest' | 'selected' | 'active'>('rest')
  const [cursor, setCursor] = useState(0)
  const [opened, setOpened] = useState('none')
  return (
    <div
      onKeyDown={(event) => {
        if (event.key === 'ArrowDown') {
          event.preventDefault()
          setCursor((value) => Math.min(value + 1, 1))
          setState('active')
        }
        if (event.key === 'Enter' && state === 'active') setOpened(`Record ${cursor + 1}`)
      }}
    >
      <button type="button" onClick={() => setState('rest')}>
        Rest
      </button>
      <button type="button" onClick={() => setState('selected')}>
        Select
      </button>
      <output aria-label="Opened record">{opened}</output>
      <div style={{ display: 'flex', height: 200 }}>
        <Container
          ariaLabel="Focus records"
          focusable
          {...(scroll ? { layout: 'scroll' as const } : { layout: 'fixed' as const })}
          columns={[{ label: 'Record', width: 'fill' }]}
        >
          <Head />
          <Body>
            {[0, 1].map((index) => (
              <Row
                key={index}
                active={state === 'active' && index === cursor}
                selected={state === 'selected' && index === 0}
              >
                <Cell>Record {index + 1}</Cell>
              </Row>
            ))}
          </Body>
        </Container>
      </div>
    </div>
  )
}

function focusRingStory(scroll: boolean): Story {
  return {
    render: () => <FocusExample scroll={scroll} />,
    play: async ({ canvasElement }) => {
      const canvas = within(canvasElement)
      const table = canvas.getByRole('table', { name: 'Focus records' })
      const surfaces = scroll ? [table, table.parentElement!] : [table]
      const focus = async () => {
        if (!(await press('{Tab}'))) return false
        table.focus()
        expect(table).toHaveFocus()
        expect(table.matches(':focus-visible')).toBe(true)
        return true
      }
      if (!(await focus())) return
      // No row indicator yet: keyboard users still need the outer ring.
      for (const surface of surfaces)
        expect(getComputedStyle(surface).outlineStyle).not.toBe('none')
      await userEvent.click(canvas.getByRole('button', { name: 'Select' }))
      await focus()
      const selected = canvas.getByRole('row', { name: 'Record 1' })
      expect(selected).toHaveAttribute('aria-selected', 'true')
      expect(getComputedStyle(selected).boxShadow).not.toBe('none')
      for (const surface of surfaces) expect(getComputedStyle(surface).outlineStyle).toBe('none')
      // Suppressing a duplicate ring never disables the caller's arrow/Enter cursor.
      await press('{ArrowDown}')
      const active = canvas.getByRole('row', { name: 'Record 2' })
      await waitFor(() => expect(active).toHaveAttribute('data-active', 'true'))
      expect(getComputedStyle(active).boxShadow).not.toBe('none')
      for (const surface of surfaces) expect(getComputedStyle(surface).outlineStyle).toBe('none')
      expect(table).toHaveFocus()
      await press('{Enter}')
      expect(canvas.getByLabelText('Opened record')).toHaveTextContent('Record 2')
      await userEvent.click(canvas.getByRole('button', { name: 'Rest' }))
      await focus()
      for (const surface of surfaces)
        expect(getComputedStyle(surface).outlineStyle).not.toBe('none')
    },
  }
}

export const FixedTableRowFocus = focusRingStory(false)
export const ScrollTableRowFocus = focusRingStory(true)

export const Grouped: Story = {
  render: () => (
    <Container columns={PEOPLE_COLUMNS} layout="fixed">
      <Head />
      {PROVIDERS.map((provider, providerIndex) => (
        <Group key={provider} label={`${provider} provider`}>
          {TOOLS.map((tool, toolIndex) => (
            <Row key={tool}>
              <Cell>
                {provider.toLowerCase()}.{tool}
              </Cell>
              <Cell>Tool</Cell>
              <Cell mono>{providerIndex * 16 + toolIndex * 3}</Cell>
            </Row>
          ))}
        </Group>
      ))}
    </Container>
  ),
}

export const Compact: Story = {
  render: () => <ExampleTable density="compact" />,
}

export const Comfortable: Story = {
  render: () => <ExampleTable density="comfortable" />,
}

export const Default: Story = {
  render: () => <ExampleTable density="default" />,
}

export const RowStatusMarkers: Story = {
  render: () => (
    <Container
      columns={[
        { label: 'Record', width: 'fill' },
        { label: 'Duration', width: 88 },
      ]}
      density="compact"
    >
      <Head />
      <Body>
        <Row status={{ tone: 'success', label: 'succeeded' }}>
          <Cell>Completed execution</Cell>
          <Cell mono>24ms</Cell>
        </Row>
        <Row selected status={{ tone: 'error', label: 'failed' }}>
          <Cell>Selected failed execution</Cell>
          <Cell mono>16ms</Cell>
        </Row>
        <Row status={{ tone: 'warning', label: 'indeterminate' }}>
          <Cell>Uncertain dispatch</Cell>
          <Cell mono>2s</Cell>
        </Row>
        <Row status={{ tone: 'neutral', label: 'upstream outcome' }}>
          <Cell mono>coral.providers.linear.listIssues</Cell>
          <Cell mono>140ms</Cell>
        </Row>
      </Body>
    </Container>
  ),
}

// Both constrained-height arrangements. `maxRows` keeps the table heading
// outside its row scrollport; an ancestor scroll keeps the heading sticky.
const SCROLL_COLUMNS: Column[] = [
  { label: 'Name', width: 'fill' },
  { align: 'right', label: 'Requests', width: 'content' },
]

function ManyRows({ label = 'row', start = 0 }: { label?: string; start?: number }) {
  return (
    <Body>
      {Array.from({ length: 24 }, (_, index) => (
        <Row key={index}>
          <Cell mono>
            {label}_{index + start}
          </Cell>
          <Cell mono>{(index + start) * 7}</Cell>
        </Row>
      ))}
    </Body>
  )
}

export const ScrollingRowsInsideTable: Story = {
  render: () => (
    <Container columns={SCROLL_COLUMNS} density="compact" layout="fixed" maxRows={5} variant="card">
      <Head />
      <ManyRows />
    </Container>
  ),
  // Catches: a row cap that cuts the last row or shows part of the next one.
  play: async ({ canvas }) => {
    const port = canvas.getByRole('cell', { name: 'row_0' }).closest('[role=rowgroup]')!
    const bottom = port.getBoundingClientRect().bottom
    const top = (name: string) => canvas.getByRole('cell', { name }).getBoundingClientRect().top
    await expect(top('row_4') + CELL_HEIGHT_PX.compact).toBeCloseTo(bottom, 0)
    await expect(top('row_5')).toBeGreaterThanOrEqual(bottom - 1)
  },
}

function InspectorTable({ groupHeadings }: { groupHeadings?: TableGroupHeadings }) {
  return (
    <div style={{ height: 300, display: 'flex' }}>
      <Container
        ariaLabel="Records"
        groupHeadings={groupHeadings}
        layout="scroll"
        columns={[
          { label: 'Record', width: 'minmax(340px, 1fr)' },
          { label: 'Requests', width: 120, align: 'right' },
        ]}
      >
        <Head />
        {PROVIDERS.map((provider, providerIndex) => (
          <Group key={provider} label={`${provider} provider`}>
            {TOOL_GROUPS.map((group, groupIndex) => (
              <Group
                key={group}
                label={`${group} tool group`}
                heading={<Cell fullWidth>{group} tool group</Cell>}
              >
                {TOOLS.map((tool, toolIndex) => (
                  <Row key={tool}>
                    <Cell>
                      {provider.toLowerCase()}.{group.toLowerCase()}.{tool}
                    </Cell>
                    <Cell mono>{providerIndex * 100 + groupIndex * 10 + toolIndex}</Cell>
                  </Row>
                ))}
              </Group>
            ))}
          </Group>
        ))}
      </Container>
    </div>
  )
}

export const ScrollableInspector: Story = {
  render: () => <InspectorTable />,
}

// Taller headings, a provider on the deeper tint and its groups on the lighter one.
export const ProminentGroupHeadings: Story = {
  render: () => <InspectorTable groupHeadings="prominent" />,
}

// A table-wide status fills a scroll table below its head, whether it sits in
// the body or straight after the head.
export const ScrollTableStatus: Story = {
  render: () => (
    <div style={{ display: 'flex', gap: 16, height: 300 }}>
      {(['In the body', 'After the head'] as const).map((placement) => (
        <Container
          key={placement}
          ariaLabel={placement}
          layout="scroll"
          columns={[{ label: 'Record', width: 'minmax(240px, 1fr)' }]}
        >
          <Head />
          {placement === 'In the body' ? (
            <Body>
              <Status>No records yet.</Status>
            </Body>
          ) : (
            <Status>No records match.</Status>
          )}
        </Container>
      ))}
    </div>
  ),
  play: async ({ canvasElement }) => {
    for (const name of ['In the body', 'After the head']) {
      const table = within(canvasElement).getByRole('table', { name })
      const head = within(table).getAllByRole('rowgroup')[0].getBoundingClientRect()
      const box = table.getBoundingClientRect()
      const status = within(table)
        .getByText(/^No records/)
        .closest('[role="row"]')!
        .getBoundingClientRect()
      // The 1px border is the only space left under the status.
      await expect(Math.abs(status.top - head.bottom)).toBeLessThan(2)
      await expect(Math.abs(box.bottom - status.bottom)).toBeLessThan(2)
    }
  },
}

const recordCells = (time: string, label: string) => (
  <>
    <Cell mono>{time}</Cell>
    <Cell>{label}</Cell>
  </>
)
const recordRows = (prefix: string, count: number) =>
  Array.from({ length: count }, (_, index) => (
    <Row key={index}>
      {recordCells(`09:${String(index).padStart(2, '0')}`, `${prefix} ${index + 1}`)}
    </Row>
  ))
/**
 * Record headings: a group heading that is itself a record row. It keeps its
 * selection and status marker while pinned and takes no group indent, and a
 * nested record heading pins under it, then slides under it as its rows run out.
 */
export const RecordHeadings: Story = {
  render: () => (
    <div style={{ height: 300, display: 'flex' }}>
      <Container
        ariaLabel="Records"
        density="compact"
        layout="scroll"
        columns={[
          { label: 'Time', width: 96 },
          { label: 'Record', width: 'minmax(240px, 1fr)' },
        ]}
      >
        <Head />
        <Group label="Today">
          <Row>{recordCells('10:00', 'Plain record')}</Row>
          <Group
            label="Parent record"
            heading={recordCells('09:59', 'Parent record')}
            headingRow={{
              recordKey: 'parent',
              selected: true,
              status: { tone: 'success', label: 'succeeded' },
            }}
          >
            {recordRows('Parent child', 8)}
            <Group
              label="Nested record"
              heading={recordCells('09:30', 'Nested record')}
              headingRow={{ recordKey: 'nested', status: { tone: 'error', label: 'failed' } }}
            >
              {recordRows('Nested child', 20)}
            </Group>
            {recordRows('Later child', 20)}
          </Group>
        </Group>
      </Container>
    </div>
  ),
  play: async ({ canvasElement }) => {
    const table = within(canvasElement).getByRole('table', { name: 'Records' })
    const row = (label: string) =>
      within(table)
        .getAllByRole('row')
        .find((candidate) => within(candidate).queryByText(label))!
    const box = (label: string) => row(label).getBoundingClientRect()
    const contentTop = (label: string) =>
      box(label).top - table.getBoundingClientRect().top + table.scrollTop
    // Vitest owns what headingRow forwards; this checks layout only. Both headings
    // carry a status, so pinning here also proves the marker keeps them sticky.
    const parent = row('Parent record')

    // A record heading keeps its row layout: no group indent on its first cell.
    await expect(within(parent).getByText('09:59').getBoundingClientRect().left).toBe(
      within(row('Plain record')).getByText('10:00').getBoundingClientRect().left,
    )

    // The nested group does not pin, so measure its rows before scrolling.
    const nestedStart = contentTop('Nested child 1')
    table.scrollTop = nestedStart + 120
    await waitFor(() => expect(box('Nested record').top).toBe(box('Parent record').bottom))
    await expect(box('Parent record').top).toBe(box('Today').bottom)
    // Rows scroll under a pinned heading, so even a selected one must be opaque.
    await expect(getComputedStyle(parent).backgroundColor).not.toMatch(/\/|rgba|transparent/)

    // As the nested rows run out, its heading slides under the parent heading.
    table.scrollTop += box('Nested child 20').bottom - box('Parent record').bottom - 16
    await waitFor(() => expect(box('Nested record').top).toBeLessThan(box('Parent record').bottom))
    const pinned = box('Parent record')
    await expect(
      parent.contains(document.elementFromPoint(pinned.left + 120, pinned.bottom - 4)),
    ).toBe(true)
  },
}

/** A record heading pinned over its rows, as an expanded Task and Run show them. */
function PinnedRecordHeadings({ selected, active }: { selected?: boolean; active?: boolean }) {
  const status = { tone: 'success', label: 'succeeded' } as const
  return (
    <div style={{ height: 200, display: 'flex', flex: '1 1 0', minWidth: 0 }}>
      <Container
        ariaLabel="Records"
        density="compact"
        layout="scroll"
        focusable
        columns={[
          { label: 'Time', width: 96 },
          { label: 'Record', width: 'minmax(160px, 1fr)' },
        ]}
      >
        <Head />
        <Group label="Today">
          {/* One heading opens its record on a click, the other holds only a control,
            so each kind of row that shows hover is covered. */}
          <Group
            label="Task"
            heading={recordCells('09:59', 'Task')}
            headingRow={{ recordKey: 'task', selected, active, status, onClick: () => {} }}
          >
            <Group
              label="Run"
              heading={
                <>
                  <Cell mono>09:59</Cell>
                  <Cell>
                    <RecordLabel depth={1} expanded onToggle={() => {}}>
                      Run
                    </RecordLabel>
                  </Cell>
                </>
              }
              headingRow={{ recordKey: 'run', selected, active, status }}
            >
              {recordRows('Child', 30)}
            </Group>
          </Group>
        </Group>
      </Container>
    </div>
  )
}

const PINNED_HEADING_STATES = {
  rest: {},
  // The table holds focus and the cursor row shows where its keys act, as in Activity.
  cursor: { active: true },
  selected: { selected: true },
} as const

/** What `area` paints inside `parts` once its transitions, such as a scrollbar's fade, end. */
async function settledPixels(area: Element, parts: Element[]) {
  // An animation that fills forwards stays in the list once it finishes, so counting it
  // would keep the loop going forever.
  const running = () =>
    area.getAnimations({ subtree: true }).filter(({ playState }) => playState !== 'finished')
  // A transition can end canceled, which rejects its `finished`: a scroll shows a fading
  // scrollbar at once and cancels its fade. The change that cancels one can start
  // another, so look again.
  for (let animations = running(); animations.length > 0; animations = running())
    await Promise.allSettled(animations.map(({ finished }) => finished))
  return paintedPixels(area, parts)
}

/**
 * Scrolls `port`'s rows by 13 px, less than the shortest row's height, so other text
 * lies where a row's text was.
 */
async function scrollPartOfARow(port: HTMLElement) {
  const from = port.scrollTop
  port.scrollTop += 13
  await waitFor(() => expect(port.scrollTop).toBeGreaterThan(from))
}

/**
 * Pinned record headings in one state and one theme. Rows scroll under a pinned
 * heading, so it paints the same whatever row lies under it, under the pointer
 * too. Each screenshot and pointer move is a round trip to the test browser, and
 * a busy CI runner slows each one. So each state and theme has its own story,
 * and each play stays well inside the story runner's per-test timeout.
 */
function pinnedHeadingsHideTheirRows(
  themeClass: string,
  state: keyof typeof PINNED_HEADING_STATES,
): Story {
  return {
    render: () => (
      <div
        className={themeClass}
        style={{ display: 'flex', backgroundColor: theme.surface.mainContent }}
      >
        <PinnedRecordHeadings {...PINNED_HEADING_STATES[state]} />
      </div>
    ),
    // Catches: a hover colour that replaces a pinned heading's opaque fill, so the
    // rows under it show through.
    play: async ({ canvasElement }) => {
      const table = within(canvasElement).getByRole('table', { name: 'Records' })
      const labels = ['Task', 'Run']
      const pointers = [null, ...labels]
      const heading = (label: string) =>
        within(table)
          .getAllByRole('row')
          .find((row) => within(row).queryByText(label, { exact: true }))!
      if (state === 'cursor') table.focus()
      // The headings' cells, not their rows: the scroll area's own scrollbar shows
      // over a row's end under the pointer, and moves as the rows scroll.
      const cells = (label: string) => within(heading(label)).getAllByRole('cell')
      const paint = () => settledPixels(table, labels.flatMap(cells))
      // Every case, so a failure names all the pointers that show rows through.
      const changes = []
      for (const pointer of pointers) {
        // Both headings pin, the run's under the task's, with rows under each.
        table.scrollTop = 200
        await waitFor(() =>
          expect(heading('Run').getBoundingClientRect().top).toBe(
            heading('Task').getBoundingClientRect().bottom,
          ),
        )
        if (pointer && !(await hover(heading(pointer)))) return
        const before = await paint()
        await scrollPartOfARow(table)
        if (pointer) await expect(heading(pointer).matches(':hover')).toBe(true)
        const after = await paint()
        if (pointer) await unhover(heading(pointer))
        if (!before || !after) return
        // Each painted cell's heading, in the order `paint` measured them.
        const owners = labels.flatMap((label) => cells(label).map(() => label))
        for (const label of labels) {
          const changed = owners.reduce(
            (sum, owner, at) =>
              owner === label
                ? sum + before[at]!.filter((byte, offset) => byte !== after[at]![offset]).length
                : sum,
            0,
          )
          changes.push({ pointer, heading: label, changed })
        }
      }
      if (state === 'cursor') await expect(table).toHaveFocus()
      await expect(changes).toHaveLength(pointers.length * labels.length)
      await expect(changes.filter(({ changed }) => changed)).toEqual([])
    },
  }
}

export const PinnedHeadingsHideTheirRowsDarkRest = pinnedHeadingsHideTheirRows(darkTheme, 'rest')

export const PinnedHeadingsHideTheirRowsDarkCursor = pinnedHeadingsHideTheirRows(
  darkTheme,
  'cursor',
)

export const PinnedHeadingsHideTheirRowsDarkSelected = pinnedHeadingsHideTheirRows(
  darkTheme,
  'selected',
)

export const PinnedHeadingsHideTheirRowsLightRest = pinnedHeadingsHideTheirRows(lightTheme, 'rest')

export const PinnedHeadingsHideTheirRowsLightCursor = pinnedHeadingsHideTheirRows(
  lightTheme,
  'cursor',
)

export const PinnedHeadingsHideTheirRowsLightSelected = pinnedHeadingsHideTheirRows(
  lightTheme,
  'selected',
)

/**
 * A group heading built from several cells in a fragment. Only its first cell
 * takes the group indent, and a nested group indents it one step further.
 */
export const GroupHeadingCells: Story = {
  render: () => (
    <div style={{ height: 240, display: 'flex' }}>
      <Container
        ariaLabel="Records"
        layout="scroll"
        columns={[
          { label: 'Record', width: 'fill' },
          { label: 'Requests', width: 120, align: 'right' },
        ]}
      >
        <Head />
        <Group
          label="Linear provider"
          heading={
            <>
              <Cell>Linear provider</Cell>
              <Cell mono>24</Cell>
            </>
          }
        >
          <Group
            label="Issues tool group"
            heading={
              <>
                <Cell>Issues tool group</Cell>
                <Cell mono>12</Cell>
              </>
            }
          >
            <Row>
              <Cell>linear.issues.list</Cell>
              <Cell mono>7</Cell>
            </Row>
          </Group>
        </Group>
      </Container>
    </div>
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const inset = (text: string) =>
      parseFloat(
        getComputedStyle(canvas.getByText(text).closest('[role="cell"]')!).paddingInlineStart,
      )
    const provider = inset('Linear provider')
    await expect(provider).toBeGreaterThan(0)
    await expect(inset('24')).toBe(0)
    await expect(inset('Issues tool group')).toBe(2 * provider)
    await expect(inset('12')).toBe(0)
  },
}

/** A heading toggle collapses its group to the heading and expands it again. */
export const CollapsibleGroup: Story = {
  render: function Render() {
    const [collapsed, setCollapsed] = useState(false)
    return (
      <Container ariaLabel="Records" columns={[{ label: 'Record', width: 'fill' }]}>
        <Head />
        <Group
          label="Linear provider"
          collapsed={collapsed}
          heading={
            <Cell>
              <GroupToggle
                collapsed={collapsed}
                label="Linear provider"
                onToggle={() => setCollapsed(!collapsed)}
              />
              Linear provider
            </Cell>
          }
        >
          <Row>
            <Cell>linear.issues.list</Cell>
          </Row>
        </Group>
      </Container>
    )
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Collapse Linear provider' }))
    await expect(canvas.queryByText('linear.issues.list')).toBeNull()
    const expand = canvas.getByRole('button', { name: 'Expand Linear provider' })
    await expect(expand).toHaveAttribute('aria-expanded', 'false')
    await userEvent.click(expand)
    await expect(canvas.getByText('linear.issues.list')).toBeVisible()
  },
}

/**
 * The table reports which provider group holds the pinned heading; the label
 * above the table follows it. The empty provider shows a group-scoped status.
 */
export const PinnedGroupReadout: Story = {
  args: { onPinnedGroupChange: fn() },
  render: function Render({ onPinnedGroupChange }) {
    const [pinned, setPinned] = useState<string | null>(null)
    return (
      <div style={{ height: 300, display: 'flex', flexDirection: 'column', gap: 8 }}>
        <div data-testid="pinned">Pinned: {pinned ?? 'none'}</div>
        <Container
          ariaLabel="Records"
          layout="scroll"
          columns={[
            { label: 'Record', width: 'minmax(340px, 1fr)' },
            { label: 'Requests', width: 120, align: 'right' },
          ]}
          onPinnedGroupChange={(id) => {
            setPinned(id)
            onPinnedGroupChange?.(id)
          }}
        >
          <Head />
          {PROVIDERS.map((provider, providerIndex) => (
            <Group id={`provider-${provider}`} key={provider} label={`${provider} provider`}>
              {providerIndex === 1 ? (
                <Status scope="group">No matching tools.</Status>
              ) : (
                TOOLS.map((tool, toolIndex) => (
                  <Row key={tool}>
                    <Cell>
                      {provider.toLowerCase()}.{tool}
                    </Cell>
                    <Cell mono>{providerIndex * 100 + toolIndex}</Cell>
                  </Row>
                ))
              )}
            </Group>
          ))}
        </Container>
      </div>
    )
  },
  play: async ({ canvasElement, args }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByTestId('pinned')).toHaveTextContent('Pinned: provider-Linear')
    const table = canvas.getByRole('table', { name: 'Records' })
    // Scrolling within the first group must not report it again.
    table.scrollTop = 10
    table.dispatchEvent(new Event('scroll'))
    await expect(args.onPinnedGroupChange).toHaveBeenCalledTimes(1)
    table.scrollTop = table.scrollHeight
    table.dispatchEvent(new Event('scroll'))
    await waitFor(() =>
      expect(canvas.getByTestId('pinned')).toHaveTextContent(
        `Pinned: provider-${PROVIDERS[PROVIDERS.length - 1]}`,
      ),
    )
  },
}

/**
 * A scroll table too short to show a row under its pinned headings lets the headings
 * scroll with their rows instead, so every row can still show in full. Taller, they pin.
 */
export const ShortTableUnpinsHeadings: Story = {
  render: function Render() {
    const [height, setHeight] = useState(300)
    return (
      <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
        <button type="button" onClick={() => setHeight((value) => (value === 300 ? 120 : 300))}>
          Resize
        </button>
        <div style={{ height, display: 'flex', flexDirection: 'column' }}>
          <Container
            ariaLabel="Records"
            layout="scroll"
            columns={[
              { label: 'Record', width: 'minmax(240px, 1fr)' },
              { label: 'Requests', width: 120, align: 'right' },
            ]}
          >
            <Head />
            <Group label="Linear provider">
              <Group label="Issue tools">
                {TOOLS.map((tool, index) => (
                  <Row key={tool}>
                    <Cell>linear.{tool}</Cell>
                    <Cell mono>{index}</Cell>
                  </Row>
                ))}
              </Group>
            </Group>
          </Container>
        </div>
      </div>
    )
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const table = canvas.getByRole('table', { name: 'Records' })
    const headings = () => [...table.querySelectorAll<HTMLElement>('[data-pinned-heading]')]
    const positions = () => headings().map((heading) => getComputedStyle(heading).position)
    await expect(positions()).toEqual(['sticky', 'sticky'])
    await userEvent.click(canvas.getByRole('button', { name: 'Resize' }))
    await waitFor(() => expect(positions()).toEqual(['static', 'static']))
    // Every row can scroll into view in full, below the column headings only.
    const head = table.querySelector('[role="columnheader"]')!.closest('[role="rowgroup"]')!
    for (const row of table.querySelectorAll<HTMLElement>(
      '[role="row"]:not([data-pinned-heading])',
    )) {
      if (head.contains(row)) continue
      row.scrollIntoView({ block: 'end' })
      const box = row.getBoundingClientRect()
      await expect(box.top).toBeGreaterThanOrEqual(head.getBoundingClientRect().bottom - 1)
      await expect(box.bottom).toBeLessThanOrEqual(table.getBoundingClientRect().bottom + 1)
    }
    await userEvent.click(canvas.getByRole('button', { name: 'Resize' }))
    await waitFor(() => expect(positions()).toEqual(['sticky', 'sticky']))
  },
}

function NestedGroups({ depth }: { depth: number }) {
  if (depth <= 0) {
    return (
      <Row>
        <Cell>final.tool</Cell>
        <Cell mono>1</Cell>
      </Row>
    )
  }

  return (
    <Group label={`Nested group ${depth}`}>
      <NestedGroups depth={depth - 1} />
    </Group>
  )
}

export const ControlledNestedGroups: NestedGroupsStory = {
  args: { depth: 4 },
  argTypes: {
    depth: {
      control: { min: 1, max: 12, step: 1, type: 'number' },
    },
  },
  render: ({ depth }) => (
    <Container
      columns={[
        { label: 'Record', width: 'fill' },
        { align: 'right', label: 'Requests', width: 'content' },
      ]}
      layout="fixed"
    >
      <Head />
      <NestedGroups depth={depth} />
    </Container>
  ),
}

export const StickyHeadingOnAncestorScroll: Story = {
  render: () => (
    <div style={{ maxHeight: 180, overflow: 'auto' }}>
      <Container columns={SCROLL_COLUMNS} density="compact" layout="fixed" variant="card">
        <Head />
        <ManyRows />
      </Container>
    </div>
  ),
}

// Every provider and tool-group heading mounts, so the sticky groups pin
// as usual; only the tool rows near the viewport mount.
const virtualCatalogSize = PROVIDERS.length * (1 + TOOL_GROUPS.length * 61)

function VirtualCatalog() {
  const scrollRef = useRef<HTMLDivElement>(null)
  const providers = PROVIDERS.map((provider, p) => ({
    provider,
    groups: TOOL_GROUPS.map((group, g) => ({
      group,
      rows: Array.from({ length: 60 }, (_row, i) => ({
        index: p * (1 + TOOL_GROUPS.length * 61) + 1 + g * 61 + 1 + i,
        name: `${group.toLowerCase()}.${TOOLS[i % TOOLS.length]}${Math.floor(i / TOOLS.length) + 1}`,
      })),
    })),
  }))
  const headings = new Set<number>()
  for (const { groups } of providers) {
    for (const { rows } of groups) headings.add(rows[0]!.index - 1)
  }
  for (let p = 0; p < PROVIDERS.length; p++) headings.add(p * (1 + TOOL_GROUPS.length * 61))
  const virtual = useVirtualRows({
    count: virtualCatalogSize,
    estimateSize: (index) =>
      headings.has(index) ? GROUP_HEADING_HEIGHT_PX.default : CELL_HEIGHT_PX.default,
    scrollRef,
  })
  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: 360 }}>
      <Container columns={SCROLL_COLUMNS} layout="scroll" ref={scrollRef}>
        <Head />
        {providers.map(({ provider, groups }) => (
          <Group key={provider} label={provider}>
            {groups.map(({ group, rows }) => (
              <Group key={group} label={group}>
                <VirtualRows rows={rows} virtual={virtual}>
                  {({ index, name }) => (
                    <Row key={name} data-index={index} ref={virtual.measureRow}>
                      <Cell mono>{name}</Cell>
                      <Cell mono>{index}</Cell>
                    </Row>
                  )}
                </VirtualRows>
              </Group>
            ))}
          </Group>
        ))}
      </Container>
    </div>
  )
}

export const VirtualRowsInNestedGroups: Story = {
  render: () => <VirtualCatalog />,
  play: async ({ canvas }) => {
    const table = canvas.getByRole('table')
    const height = table.scrollHeight
    const first = canvas.getByRole('cell', { name: '2' })
    const last = String(virtualCatalogSize - 1)
    await expect(canvas.queryByRole('cell', { name: last })).toBeNull()
    table.scrollTop = height
    await canvas.findByRole('cell', { name: last })
    await expect(first).not.toBeInTheDocument()
    await expect(table.scrollHeight).toBe(height)
  },
}

const FEATURE_COLUMNS: Column[] = [
  { label: 'Feature', width: 'fill' },
  { align: 'right', ariaLabel: 'Enabled', width: 96 },
]

export const Wrapping: Story = {
  render: () => (
    <Container columns={FEATURE_COLUMNS} layout="fixed">
      <Head />
      <Body>
        <Row>
          <Cell wrap>
            Long-form prose in a cell wraps onto as many lines as it needs, and the row grows with
            it.
          </Cell>
          <Cell mono>on</Cell>
        </Row>
        <Status>A status row stands in for the rows, and takes no hover.</Status>
      </Body>
    </Container>
  ),
}

// A bounded table once shrank every row to the shortest row's height, so a
// wrapped cell spilled over the next row and took its clicks.
export const BoundedWrapping: Story = {
  render: () => (
    <div style={{ display: 'flex', flexDirection: 'column', height: 240, width: 360 }}>
      <Container ariaLabel="Features" columns={FEATURE_COLUMNS} layout="fixed" bounded>
        <Head />
        <Body>
          {Array.from({ length: 20 }, (_, index) => (
            <Row key={index}>
              <Cell wrap>
                {index === 0
                  ? 'Long-form prose in a cell wraps onto as many lines as it needs, and the row grows with it.'
                  : `Feature ${index + 1}`}
              </Cell>
              <Cell mono>on</Cell>
            </Row>
          ))}
        </Body>
      </Container>
    </div>
  ),
  play: async ({ canvasElement }) => {
    const table = within(canvasElement).getByRole('table', { name: 'Features' })
    const rows = within(table).getAllByRole('row').slice(1)
    await expect(rows[0].getBoundingClientRect().height).toBeGreaterThan(
      rows[1].getBoundingClientRect().height,
    )
    for (const row of rows) {
      const bottom = row.getBoundingClientRect().bottom
      for (const cell of within(row).getAllByRole('cell'))
        await expect(cell.getBoundingClientRect().bottom).toBeLessThanOrEqual(bottom)
    }
  },
}

function ReadingExample() {
  const [grown, grow] = useState(false)
  const [hidden, hide] = useState(false)
  const [removed, remove] = useState(false)
  const [paused, pause] = useState(false)
  return (
    <>
      <Button.TextButton onClick={() => grow(true)}>Grow earlier row</Button.TextButton>
      <Button.TextButton onClick={() => remove(true)}>Remove visible anchor</Button.TextButton>
      <Button.TextButton onClick={() => hide(!hidden)}>Toggle visibility</Button.TextButton>
      <Button.TextButton onClick={() => pause(!paused)}>Toggle connection</Button.TextButton>
      <div style={{ display: hidden ? 'none' : 'flex', height: 240 }}>
        <Container
          ariaLabel="Reading window"
          columns={[{ label: 'Record', width: 'fill' }]}
          layout="scroll"
          readingKey="reading"
          readingPaused={paused}
          density="default"
        >
          <Head />
          <Body>
            {Array.from({ length: paused ? 0 : 30 }, (_, index) => index)
              .filter((index) => !removed || index !== 10)
              .map((index) => (
                <Row
                  key={index}
                  recordKey={String(index)}
                  style={{ minHeight: grown && index === 0 ? 160 : index % 2 ? 48 : 32 }}
                >
                  <Cell>Record {index}</Cell>
                </Row>
              ))}
          </Body>
        </Container>
      </div>
    </>
  )
}
export const LiveReadingWindow: Story = {
  render: () => <ReadingExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Reading window' })
    const target = canvas.getByText('Record 10').closest('[role=row]')!
    // Hide the preceding row completely under the sticky heading, so Record 10 really
    // is the first visible anchor (not a sliver of Record 9).
    const headingBottom = canvas
      .getByRole('columnheader', { name: 'Record' })
      .getBoundingClientRect().bottom
    port.scrollTop = target.getBoundingClientRect().top - headingBottom + 1
    port.dispatchEvent(new Event('scroll'))
    const survivor = canvas.getByText('Record 11').closest('[role=row]')!
    const offset = () => survivor.getBoundingClientRect().top - port.getBoundingClientRect().top
    const before = offset()
    await userEvent.click(canvas.getByRole('button', { name: 'Grow earlier row' }))
    await waitFor(() => expect(Math.abs(offset() - before)).toBeLessThan(1))
    await userEvent.click(canvas.getByRole('button', { name: 'Remove visible anchor' }))
    await waitFor(() => expect(Math.abs(offset() - before)).toBeLessThan(1))
    await userEvent.click(canvas.getByRole('button', { name: 'Toggle visibility' }))
    await userEvent.click(canvas.getByRole('button', { name: 'Toggle visibility' }))
    await waitFor(() => expect(Math.abs(offset() - before)).toBeLessThan(1))
    await userEvent.click(canvas.getByRole('button', { name: 'Toggle connection' }))
    await userEvent.click(canvas.getByRole('button', { name: 'Toggle connection' }))
    await waitFor(() =>
      expect(
        Math.abs(
          canvas.getByText('Record 11').closest('[role=row]')!.getBoundingClientRect().top -
            port.getBoundingClientRect().top -
            before,
        ),
      ).toBeLessThan(1),
    )
  },
}

function LoadMoreExample() {
  const [first, setFirst] = useState(0)
  const [last, setLast] = useState(19)
  const [attempts, setAttempts] = useState(0)
  const [visible, setVisible] = useState<string[]>([])
  // The first older load fails, so the story shows the retry.
  const failed = attempts === 1
  const loadOlder = () => {
    setAttempts((count) => count + 1)
    if (attempts !== 0) setLast((index) => index + 10)
  }
  return (
    <>
      <output aria-label="Records on screen">{visible.join(' ')}</output>
      <div style={{ height: 300, display: 'flex' }}>
        <Container
          ariaLabel="Loading reading"
          columns={[{ label: 'Record', width: 'fill' }]}
          density="compact"
          layout="scroll"
          readingKey="loading"
          onVisibleRecordsChange={setVisible}
        >
          <Head />
          <Body>
            {first > -10 && (
              <LoadMore
                onLoad={() => setFirst((index) => index - 10)}
                retryLabel="Try again"
                loadingLabel="Loading newer records…"
              >
                Load newer records
              </LoadMore>
            )}
            {Array.from({ length: last - first + 1 }, (_, index) => first + index).map((index) => (
              <Row key={index} recordKey={String(index)}>
                <Cell>Record {index}</Cell>
              </Row>
            ))}
            {last < 39 && (
              <LoadMore
                automatic
                onLoad={loadOlder}
                error={failed && 'The records did not load.'}
                retryLabel="Try again"
                loadingLabel="Loading older records…"
              >
                Load older records
              </LoadMore>
            )}
          </Body>
        </Container>
      </div>
    </>
  )
}
/**
 * Rows load at either end of a reading table. Near the end, the older rows load by
 * themselves; a failed load waits for a retry. Rows that load above do not move the
 * rows on screen, and the table reports which records are on screen.
 */
export const LoadMoreRows: Story = {
  render: () => <LoadMoreExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Loading reading' })
    const onScreen = () => canvas.getByRole('status', { name: 'Records on screen' }).textContent
    const row = (index: number) => canvas.getByText(`Record ${index}`).closest('[role=row]')!
    await waitFor(() => expect(onScreen()).toMatch(/^0 1 2 /))
    // Scroll Record 10 to the top, just under the column heading.
    const headingBottom = canvas
      .getByRole('columnheader', { name: 'Record' })
      .getBoundingClientRect().bottom
    port.scrollTop += row(10).getBoundingClientRect().top - headingBottom
    await waitFor(() => expect(onScreen()).toMatch(/^10 11 /))

    // Focus scrolls the button into view; the rows then on screen must stay put.
    canvas.getByRole('button', { name: 'Load newer records' }).focus()
    const offset = () => row(5).getBoundingClientRect().top - port.getBoundingClientRect().top
    const before = offset()
    await userEvent.keyboard('{Enter}')
    await canvas.findByText('Record -1')
    await waitFor(() => expect(Math.abs(offset() - before)).toBeLessThan(1))
    await expect(canvas.queryByRole('button', { name: 'Load newer records' })).toBeNull()

    port.scrollTop = port.scrollHeight
    await expect(await canvas.findByRole('alert')).toHaveTextContent('The records did not load.')
    await expect(canvas.queryByText('Record 20')).toBeNull()
    await userEvent.click(canvas.getByRole('button', { name: 'Try again' }))
    await canvas.findByText('Record 29')
    port.scrollTop = port.scrollHeight
    await canvas.findByText('Record 39')
    await waitFor(() =>
      expect(canvas.queryByRole('button', { name: 'Load older records' })).toBeNull(),
    )
  },
}

function LoadMoreFocusExample() {
  const [loading, setLoading] = useState(false)
  return (
    <div style={{ height: 160, display: 'flex' }}>
      <Container
        ariaLabel="Loading focus"
        columns={[{ label: 'Record', width: 'fill' }]}
        density="compact"
        layout="scroll"
      >
        <Head />
        <Body>
          <Row>
            <Cell>Record 1</Cell>
          </Row>
          <LoadMore
            loading={loading}
            onLoad={() => {
              setLoading(true)
              setTimeout(() => setLoading(false), 300)
            }}
            retryLabel="Try again"
            loadingLabel="Loading older records…"
          >
            Load older records
          </LoadMore>
        </Body>
      </Container>
    </div>
  )
}
/**
 * A load in flight is a spinner, not a button; a screen reader reads its label. A
 * keyboard user who starts it keeps focus on the row: on the status while it loads,
 * then on the button again.
 */
export const LoadMoreFocus: Story = {
  render: () => <LoadMoreFocusExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    canvas.getByRole('button', { name: 'Load older records' }).focus()
    await userEvent.keyboard('{Enter}')
    const status = await canvas.findByRole('status')
    await expect(status).toHaveTextContent('Loading older records…')
    // Sighted readers see only the spinner: the label takes no visible space.
    await expect(
      canvas.getByText('Loading older records…').getBoundingClientRect().width,
    ).toBeLessThanOrEqual(1)
    await expect(canvas.queryByRole('button', { name: /records/ })).toBeNull()
    await expect(status).toHaveFocus()
    await waitFor(() =>
      expect(canvas.getByRole('button', { name: 'Load older records' })).toHaveFocus(),
    )
  },
}

function PinnedReadingExample() {
  const [inserted, insert] = useState(0)
  const [reveal, setReveal] = useState<string>()
  return (
    <>
      <Button.TextButton onClick={() => insert((count) => count + 5)}>
        Insert earlier children
      </Button.TextButton>
      <Button.TextButton onClick={() => setReveal('parent')}>Reveal the parent</Button.TextButton>
      <Button.TextButton onClick={() => setReveal('Child 30')}>Reveal Child 30</Button.TextButton>
      <div style={{ height: 300, display: 'flex' }}>
        <Container
          ariaLabel="Pinned reading"
          columns={[{ label: 'Record', width: 'fill' }]}
          density="compact"
          layout="scroll"
          readingKey="pinned"
          revealRecord={reveal}
        >
          <Head />
          <Body>
            <Row recordKey="before">
              <Cell>Before</Cell>
            </Row>
            <Group
              label="Parent"
              heading={<Cell>Parent</Cell>}
              headingRow={{ recordKey: 'parent' }}
            >
              {[
                ...Array.from({ length: inserted }, (_, index) => `Earlier ${index + 1}`),
                ...Array.from({ length: 40 }, (_, index) => `Child ${index + 1}`),
              ].map((label) => (
                <Row key={label} recordKey={label}>
                  <Cell>{label}</Cell>
                </Row>
              ))}
            </Group>
            {Array.from({ length: 20 }, (_, index) => (
              <Row key={index} recordKey={`after-${index}`}>
                <Cell>After {index + 1}</Cell>
              </Row>
            ))}
          </Body>
        </Container>
      </div>
    </>
  )
}
/**
 * A pinned record heading stays put while its rows move, so reading position must not
 * anchor on it, and revealing it scrolls to where its record starts. A row revealed
 * from under the heading comes out just beneath it.
 */
export const PinnedReadingAnchor: Story = {
  render: () => <PinnedReadingExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Pinned reading' })
    const top = (text: string) =>
      within(port)
        .getAllByRole('row')
        .find((row) => within(row).queryByText(text))!
        .getBoundingClientRect().top - port.getBoundingClientRect().top
    // Scroll into the group so its heading pins over Child 20 and its neighbours.
    port.scrollTop += top('Child 20') - 120
    port.dispatchEvent(new Event('scroll'))
    await waitFor(() => expect(top('Parent')).toBeLessThan(top('Child 20')))
    const before = top('Child 20')
    await userEvent.click(canvas.getByRole('button', { name: 'Insert earlier children' }))
    await waitFor(() => expect(Math.abs(top('Child 20') - before)).toBeLessThan(1))

    // Leave the group, then reveal it: its first rows come into view, not its last.
    port.scrollTop = port.scrollHeight
    port.dispatchEvent(new Event('scroll'))
    await userEvent.click(canvas.getByRole('button', { name: 'Reveal the parent' }))
    await waitFor(() => expect(within(port).getByText('Earlier 1')).toBeVisible())
    await waitFor(() => expect(top('Earlier 1')).toBeLessThan(port.clientHeight))
    await expect(top('Earlier 1')).toBeGreaterThan(0)

    // Child 30 sits under the pinned heading. Revealing it moves it out, and no further.
    port.scrollTop += top('Child 30') - top('Parent')
    port.dispatchEvent(new Event('scroll'))
    const heading = () =>
      within(port)
        .getAllByRole('row')
        .find((row) => within(row).queryByText('Parent'))!
    const beneath = () =>
      heading().getBoundingClientRect().bottom - port.getBoundingClientRect().top
    await waitFor(() => expect(top('Child 30')).toBeLessThan(beneath() - 4))
    await userEvent.click(canvas.getByRole('button', { name: 'Reveal Child 30' }))
    await waitFor(() => expect(top('Child 30')).toBeGreaterThanOrEqual(beneath()))
    await expect(top('Child 30')).toBeLessThanOrEqual(beneath() + 1)
  },
}

function ResizedPortExample({
  sideways = false,
  narrows = false,
}: {
  /** Too narrow for its column, so it scrolls sideways at either height. */
  sideways?: boolean
  /** Narrow too when short, so it scrolls sideways only then. */
  narrows?: boolean
}) {
  const [height, setHeight] = useState(300)
  const [reveal, setReveal] = useState<string>()
  const narrow = sideways || (narrows && height !== 300)
  return (
    <>
      <Button.TextButton onClick={() => setReveal('Record 30')}>Reveal Record 30</Button.TextButton>
      <Button.TextButton onClick={() => setHeight((value) => (value === 300 ? 140 : 300))}>
        Resize
      </Button.TextButton>
      <div style={{ height, display: 'flex', width: narrow ? 300 : narrows ? 500 : undefined }}>
        <Container
          ariaLabel="Resized reading"
          columns={[{ label: 'Record', width: sideways || narrows ? 400 : 'fill' }]}
          density="compact"
          layout="scroll"
          readingKey="resized"
          revealRecord={reveal}
        >
          <Head />
          <Body>
            {Array.from({ length: 60 }, (_, index) => (
              <Row key={index} recordKey={`Record ${index + 1}`}>
                <Cell>Record {index + 1}</Cell>
              </Row>
            ))}
          </Body>
        </Container>
      </div>
    </>
  )
}
/**
 * A port that changes size, as when a panel docks beside it, never cuts the record it
 * revealed while that record is on screen. A record the reader scrolled away from stays
 * away.
 */
export const RevealedSurvivesResize: Story = {
  render: () => <ResizedPortExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Resized reading' })
    const row = () => within(port).getByText('Record 30').closest('[role=row]')!
    const box = () => {
      const [record, view] = [row().getBoundingClientRect(), port.getBoundingClientRect()]
      return { top: record.top - view.top, bottom: record.bottom - view.top }
    }
    const resize = () => userEvent.click(canvas.getByRole('button', { name: 'Resize' }))
    // How tall the port is when small.
    await resize()
    await waitFor(() => expect(port.clientHeight).toBeLessThan(200))
    const small = port.clientHeight
    await resize()
    await waitFor(() => expect(port.clientHeight).toBeGreaterThan(200))
    await userEvent.click(canvas.getByRole('button', { name: 'Reveal Record 30' }))
    await waitFor(() => expect(box().bottom).toBeLessThanOrEqual(port.clientHeight + 1))
    // The reader leaves it where the last line of the small port cuts it in two.
    port.scrollTop += (box().top + box().bottom) / 2 - small
    port.dispatchEvent(new Event('scroll'))
    await resize()
    await waitFor(() => expect(port.clientHeight).toBe(small))
    await waitFor(() => expect(box().bottom).toBeLessThanOrEqual(small + 1))
    await expect(box().top).toBeGreaterThan(0)

    // The reader scrolls away from it. A resize then leaves the port where it is.
    port.scrollTop = 0
    port.dispatchEvent(new Event('scroll'))
    await resize()
    await waitFor(() => expect(port.clientHeight).toBeGreaterThan(200))
    await resize()
    await waitFor(() => expect(port.clientHeight).toBe(small))
    await expect(port.scrollTop).toBe(0)
  },
}

/**
 * In a table that scrolls sideways, a lane at the foot hides the rows under it. A
 * revealed record that the reader left under the lane is off screen, so a resize
 * leaves it there.
 */
export const RevealedUnderTheLaneStaysAway: Story = {
  render: () => <ResizedPortExample sideways />,
  // Catches: a resize that scrolls back to a revealed record that the lane hid.
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Resized reading' })
    await waitFor(() => expect(port.scrollWidth).toBeGreaterThan(port.clientWidth))
    const record = () => within(port).getByText('Record 30').closest('[role=row]')!
    const foot = () => port.getBoundingClientRect().top + port.clientTop + port.clientHeight
    await userEvent.click(canvas.getByRole('button', { name: 'Reveal Record 30' }))
    await waitFor(() =>
      expect(record().getBoundingClientRect().bottom).toBeLessThanOrEqual(foot() - 19),
    )
    // The reader scrolls until the record's top lies under the lane, 10 px above the foot.
    port.scrollTop += record().getBoundingClientRect().top - (foot() - 10)
    port.dispatchEvent(new Event('scroll'))
    const scrolled = port.scrollTop
    await userEvent.click(canvas.getByRole('button', { name: 'Resize' }))
    await waitFor(() => expect(port.clientHeight).toBeLessThan(200))
    // The port's resize observer runs in a frame after the new layout.
    for (let frame = 0; frame < 2; frame++)
      await new Promise((resolve) => requestAnimationFrame(resolve))
    await expect(port.scrollTop).toBe(scrolled)
  },
}

/**
 * A port that shrinks and starts to scroll sideways gains a lane at its foot as it
 * resizes. A revealed record that the reader left on screen ends above the lane.
 */
export const RevealedClearsAnArrivingLane: Story = {
  render: () => <ResizedPortExample narrows />,
  // Catches: a resize that misses the lane Base UI marks a render after it, or that
  // compares the port's heights without their lanes, and so leaves the record under the
  // lane.
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Resized reading' })
    const record = () => within(port).getByText('Record 30').closest('[role=row]')!
    const foot = () => port.getBoundingClientRect().top + port.clientTop + port.clientHeight
    await expect(port.scrollWidth).toBeLessThanOrEqual(port.clientWidth)
    await userEvent.click(canvas.getByRole('button', { name: 'Reveal Record 30' }))
    await waitFor(() => expect(record().getBoundingClientRect().bottom).toBeLessThanOrEqual(foot()))
    // The reader leaves its top 10 px above the foot, where the tall port shows it.
    port.scrollTop += record().getBoundingClientRect().top - (foot() - 10)
    port.dispatchEvent(new Event('scroll'))
    await userEvent.click(canvas.getByRole('button', { name: 'Resize' }))
    await waitFor(() => expect(port.scrollWidth).toBeGreaterThan(port.clientWidth))
    await waitFor(() =>
      expect(record().getBoundingClientRect().bottom).toBeLessThanOrEqual(foot() - 19),
    )
    await expect(record().getBoundingClientRect().top).toBeGreaterThanOrEqual(
      port.getBoundingClientRect().top,
    )
  },
}

const SIDEWAYS_RECORDS = Array.from({ length: 60 }, (_, index) => ({
  index,
  name: `Record ${index + 1}`,
  started: `09:${String(index).padStart(2, '0')}`,
}))

// Too narrow for its columns, so it scrolls sideways and shows a horizontal scrollbar.
function SidewaysRecordsExample() {
  const scrollRef = useRef<HTMLDivElement>(null)
  const [cursor, setCursor] = useState(0)
  const [selected, setSelected] = useState<string>()
  const [opened, setOpened] = useState('Nothing')
  const [onScreen, setOnScreen] = useState<string[]>([])
  const virtual = useVirtualRows({
    count: SIDEWAYS_RECORDS.length,
    density: 'compact',
    estimateSize: () => CELL_HEIGHT_PX.compact,
    scrollRef,
  })
  const { revealIndex, scrollToIndex } = virtual
  useEffect(() => {
    revealIndex(cursor)
    // oxlint-disable-next-line react-hooks/exhaustive-deps, react/exhaustive-effect-dependencies -- A cursor move, not a new range of mounted rows, reveals the cursor row.
  }, [cursor])
  return (
    <div
      onKeyDown={(event) => {
        if (event.key !== 'ArrowDown') return
        event.preventDefault()
        setCursor((value) => Math.min(value + 1, SIDEWAYS_RECORDS.length - 1))
      }}
    >
      <Button.TextButton onClick={() => setSelected('Record 20')}>
        Select Record 20
      </Button.TextButton>
      {/* As Activity's minimap shows a record. */}
      <Button.TextButton onClick={() => scrollToIndex(20, { keepVisible: true })}>
        Show Record 21
      </Button.TextButton>
      <output aria-label="Opened record">{opened}</output>
      <output aria-label="Last record on screen">{onScreen.at(-1)}</output>
      <div style={{ display: 'flex', height: 300, width: 360 }}>
        <Container
          ariaLabel="Sideways records"
          columns={[
            { label: 'Record', width: 240 },
            { label: 'Started', width: 240 },
          ]}
          density="compact"
          focusable
          layout="scroll"
          onVisibleRecordsChange={setOnScreen}
          readingKey="sideways"
          ref={scrollRef}
          revealRecord={selected}
        >
          <Head />
          <Body>
            <VirtualRows rows={SIDEWAYS_RECORDS} virtual={virtual}>
              {({ index, name, started }) => (
                <Row
                  key={name}
                  active={index === cursor}
                  data-index={index}
                  onClick={() => setOpened(name)}
                  recordKey={name}
                  ref={virtual.measureRow}
                  selected={name === selected}
                >
                  <Cell>{name}</Cell>
                  <Cell mono>{started}</Cell>
                </Row>
              )}
            </VirtualRows>
          </Body>
        </Container>
      </div>
    </div>
  )
}

/**
 * A table that scrolls sideways has a horizontal scrollbar, which takes the pointer
 * across the table's foot while the pointer is over the table. A row that the keyboard
 * cursor or a selection reveals stops above that foot, so a click on it opens it. Rows
 * scroll under the foot, so none shows where a click would reach the scrollbar, and a
 * row there counts as off screen. A click on the part of a row that shows above the foot
 * opens it.
 */
export const SidewaysTableFootKeepsRowClicks: Story = {
  render: () => <SidewaysRecordsExample />,
  // Catches: a reveal that leaves a row's name where the scrollbar takes its click, which
  // then scrolls the table sideways; rows that show where the scrollbar takes the click; or
  // a row under the foot that counts as on screen.
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const table = canvas.getByRole('table', { name: 'Sideways records' })
    await waitFor(() => expect(table.scrollWidth).toBeGreaterThan(table.clientWidth))
    const area = table.parentElement!
    const scrollbar = () => area.querySelector<HTMLElement>('[data-orientation="horizontal"]')
    // The pointer rests over the table, as a person's does, so its scrollbars take it.
    const pointAtTable = async () => {
      if (!(await hover(table))) return false
      await waitFor(() => expect(scrollbar()).toHaveAttribute('data-hovering'))
      return true
    }
    const clickName = async (name: string, point?: { x: number; y: number }) => {
      const box = within(table).getByText(name).getBoundingClientRect()
      await clickAt(point ?? { x: box.left + box.width / 2, y: box.top + box.height / 2 })
      await waitFor(() =>
        expect(canvas.getByRole('status', { name: 'Opened record' })).toHaveTextContent(name),
      )
      await expect(table.scrollLeft).toBe(0)
    }

    // The Down key moves the cursor to Record 13, below the rows on screen.
    table.focus()
    for (let step = 0; step < 12; step++) if (!(await press('{ArrowDown}'))) return
    const cursorRow = canvas.getByRole('row', { name: /Record 13/ })
    await waitFor(() => expect(cursorRow).toHaveAttribute('data-active', 'true'))
    await waitFor(() =>
      expect(cursorRow.getBoundingClientRect().bottom).toBeLessThanOrEqual(
        area.getBoundingClientRect().bottom,
      ),
    )
    if (!(await pointAtTable())) return
    await clickName('Record 13')

    // A selection reveals Record 20, below the rows on screen.
    await userEvent.click(canvas.getByRole('button', { name: 'Select Record 20' }))
    const selectedRow = canvas.getByRole('row', { name: /Record 20/ })
    await waitFor(() =>
      expect(selectedRow.getBoundingClientRect().bottom).toBeLessThanOrEqual(
        area.getBoundingClientRect().bottom,
      ),
    )
    await pointAtTable()
    await clickName('Record 20')

    // Record 21 lies under the foot, 10 px above it. It does not show, so showing it
    // scrolls it into view.
    const portFoot = table.getBoundingClientRect().top + table.clientTop + table.clientHeight
    table.scrollTop +=
      canvas.getByRole('row', { name: /Record 21/ }).getBoundingClientRect().top - (portFoot - 10)
    await waitFor(() =>
      expect(canvas.getByRole('status', { name: 'Last record on screen' })).toHaveTextContent(
        /^Record 20$/,
      ),
    )
    await userEvent.click(canvas.getByRole('button', { name: 'Show Record 21' }))
    await pointAtTable()
    await clickName('Record 21')

    // Where the scrollbar takes the pointer: up from the foot, across the table's middle.
    const box = area.getBoundingClientRect()
    const middle = box.left + box.width / 2
    let top = box.bottom
    while (scrollbar()!.contains(document.elementFromPoint(middle, top - 1))) top--
    // The probe below reads at least one line of pixels above the table's border.
    await expect(box.bottom - top).toBeGreaterThan(1)
    // Inside the table's rounded corners, and clear of the vertical scrollbar, which
    // shows while the rows scroll.
    const probe = document.createElement('div')
    Object.assign(probe.style, {
      position: 'fixed',
      left: `${box.left + 16}px`,
      top: `${top}px`,
      width: `${box.width - 48}px`,
      height: `${box.bottom - 1 - top}px`,
      pointerEvents: 'none',
    })
    document.body.append(probe)
    try {
      await unhover(table)
      await waitFor(() => expect(scrollbar()).not.toHaveAttribute('data-hovering'))
      // The scrollbars fade as the pointer leaves and as the rows scroll.
      const before = await settledPixels(area, [probe])
      await scrollPartOfARow(table)
      await expect(await settledPixels(area, [probe])).toEqual(before)
    } finally {
      probe.remove()
    }

    // A scroll, with no reveal after it, leaves a row's bottom on the port's foot.
    const footRow = [...table.querySelectorAll<HTMLElement>('[role=row][data-index]')].find(
      (row) =>
        row.getBoundingClientRect().top < portFoot - 1 &&
        row.getBoundingClientRect().bottom >= portFoot - 1,
    )!
    table.scrollTop += footRow.getBoundingClientRect().bottom - portFoot
    await waitFor(() => expect(footRow.getBoundingClientRect().bottom).toBeCloseTo(portFoot, 0))
    const name = footRow.querySelector('[role=cell]')!.textContent!
    const nameBox = within(footRow).getByText(name).getBoundingClientRect()
    const x = nameBox.left + nameBox.width / 2
    // With the pointer off the table, the row shows wherever it is the topmost element.
    let shownBottom = footRow.getBoundingClientRect().bottom
    while (
      shownBottom > footRow.getBoundingClientRect().top &&
      !footRow.contains(document.elementFromPoint(x, shownBottom - 1))
    )
      shownBottom--
    await expect(shownBottom).toBeGreaterThan(footRow.getBoundingClientRect().top)
    await pointAtTable()
    await clickName(name, { x, y: (footRow.getBoundingClientRect().top + shownBottom) / 2 })
  },
}

function ContinuousExample({ total = 350 }: { total?: number }) {
  const [offset, setOffset] = useState(0)
  const [revision, setRevision] = useState(0)
  const [requests, setRequests] = useState(0)
  const port = useRef<HTMLDivElement>(null)
  const items = Array.from({ length: Math.min(100, total - offset) }, (_, index) => ({
    key: String(offset + index),
    index: offset + index,
    content: (
      <Row recordKey={String(offset + index)}>
        <Cell>Record {offset + index}</Cell>
      </Row>
    ),
  }))
  return (
    <>
      <output aria-label="Window requests">{requests}</output>
      <Button.TextButton
        onClick={() => {
          port.current!.scrollTop = port.current!.scrollHeight
          setRevision((value) => value + 1)
        }}
      >
        Scroll and update
      </Button.TextButton>
      <div style={{ height: 360, display: 'flex' }}>
        <Container
          ariaLabel="Continuous records"
          ref={port}
          columns={[{ label: 'Record', width: 'fill' }]}
          layout="scroll"
          readingKey="continuous"
        >
          <Head />
          <Body>
            <ReadingWindow
              label={`Children ${revision}`}
              total={total}
              size={100}
              onViewportChange={(viewport) => {
                setRequests((value) => value + 1)
                setOffset(viewport.offset)
              }}
              items={items}
            />
          </Body>
        </Container>
      </div>
    </>
  )
}
export const ContinuousHistory: Story = {
  render: () => <ContinuousExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Continuous records' })
    await userEvent.click(canvas.getByRole('button', { name: 'Scroll and update' }))
    await waitFor(() => expect(canvas.getByText('Record 349')).toBeVisible())
    expect(port.querySelectorAll('[data-record-key]').length).toBeLessThanOrEqual(100)
    port.scrollTop = 0
    port.dispatchEvent(new Event('scroll'))
    await waitFor(() => expect(canvas.getByText('Record 0')).toBeVisible())
    expect(port.querySelectorAll('[data-record-key]').length).toBeLessThanOrEqual(100)
    const frame = () => new Promise<void>((resolve) => requestAnimationFrame(() => resolve()))
    await frame()
    await frame()
    const requests = canvas.getByLabelText('Window requests').textContent
    port.scrollTop = 120
    port.dispatchEvent(new Event('scroll'))
    await frame()
    await frame()
    expect(canvas.getByLabelText('Window requests').textContent).toBe(requests)
  },
}

export const VeryLongHistory: Story = {
  render: () => <ContinuousExample total={5_000_000} />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Continuous records' })
    await userEvent.click(canvas.getByRole('button', { name: 'Scroll and update' }))
    await waitFor(() => expect(canvas.getByText('Record 4999999')).toBeVisible())
    expect(port.querySelectorAll('[data-record-key]').length).toBeLessThanOrEqual(100)
    expect(port.scrollHeight).toBeLessThan(600_000)
  },
}

// A Run remains expanded outside its parent's ordinary materialized window.
function NestedHistoryExample() {
  const [followStart, setFollowStart] = useState(true)
  const [loaded, setLoaded] = useState({ task: 0, run: 0 })
  const pending = useRef<ReturnType<typeof setTimeout>>(undefined)
  const viewports = useRef<Record<string, WindowViewport>>({})
  useEffect(() => () => clearTimeout(pending.current), [])
  const request = (parent: string, value: WindowViewport) => {
    viewports.current = { ...viewports.current, [parent]: value }
    clearTimeout(pending.current)
    pending.current = setTimeout(
      () =>
        setLoaded({
          task: viewports.current.task?.offset ?? 0,
          run: viewports.current.run?.offset ?? 0,
        }),
      150,
    )
  }
  const { task: taskOffset, run: runOffset } = loaded
  const port = useRef<HTMLDivElement>(null)
  const outputs = Array.from({ length: Math.min(100, 300 - runOffset) }, (_, index) => ({
    key: `output-${runOffset + index}`,
    index: runOffset + index,
    content: (
      <Row recordKey={`output-${runOffset + index}`}>
        <Cell>Emission {runOffset + index}</Cell>
      </Row>
    ),
  }))
  const run = (
    <>
      <Row recordKey="run">
        <Cell>Expanded run</Cell>
      </Row>
      <ReadingWindow
        label="Execution output"
        total={300}
        size={100}
        onViewportChange={(value) => request('run', value)}
        items={outputs}
      />
    </>
  )
  const indexes = [
    ...new Set([
      ...Array.from({ length: Math.min(100, 351 - taskOffset) }, (_, index) => taskOffset + index),
      200,
    ]),
  ]
  return (
    <div style={{ height: 360, display: 'flex' }}>
      <Container
        ariaLabel="Nested history"
        ref={port}
        columns={[{ label: 'Record', width: 'fill' }]}
        layout="scroll"
        readingKey="nested"
        readingFollowStart={followStart}
        onReadingStartChange={setFollowStart}
      >
        <Head />
        <Body>
          <Row recordKey="task">
            <Cell>Task</Cell>
          </Row>
          <ReadingWindow
            label="Task attempts"
            total={351}
            size={100}
            onViewportChange={(value) => request('task', value)}
            items={indexes.map((index) => ({
              key: index === 200 ? 'run' : `attempt-${index}`,
              index,
              content:
                index === 200 ? (
                  run
                ) : (
                  <Row recordKey={`attempt-${index}`}>
                    <Cell>Attempt {index}</Cell>
                  </Row>
                ),
            }))}
          />
        </Body>
      </Container>
    </div>
  )
}
export const NestedContinuousHistory: Story = {
  render: () => <NestedHistoryExample />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const port = canvas.getByRole('table', { name: 'Nested history' })
    const run = canvas.getByText('Expanded run')
    run.scrollIntoView({ block: 'nearest' })
    port.dispatchEvent(new Event('scroll'))
    await new Promise<void>((resolve) => requestAnimationFrame(() => resolve()))
    const output = canvas.getByRole('rowgroup', { name: 'Execution output' })
    port.scrollTop +=
      output.getBoundingClientRect().bottom -
      port.getBoundingClientRect().top -
      port.clientHeight +
      80
    port.dispatchEvent(new Event('scroll'))
    await waitFor(() => expect(canvas.getByText('Emission 299')).toBeVisible())
    expect(port.querySelectorAll('[data-record-key]').length).toBeLessThanOrEqual(202)
  },
}

// A caller renders its own heading row when a label cannot express it.
export const CustomHeadings: Story = {
  render: () => (
    <Container columns={SCROLL_COLUMNS} density="compact">
      <Head>
        <Row>
          <Heading>Name (custom)</Heading>
          <Heading>Requests</Heading>
        </Row>
      </Head>
      <ManyRows />
    </Container>
  ),
}

// Rows of bare inputs read as a table. Each row's actions show under the pointer
// or focus, and the last row adds a row.
export const EditableRows: Story = {
  render: function EditableRows() {
    const [names, setNames] = useState(['dd-api-key', 'dd-application-key'])
    return (
      <Container
        ariaLabel="Headers"
        variant="card"
        columns={[
          { label: 'Header', width: 'fill' },
          { ariaLabel: 'Actions', width: 44 },
        ]}
      >
        <Head />
        <Body>
          {names.map((name, index) => (
            <Row key={index}>
              <Cell control>
                <TextInput
                  bare
                  ariaLabel="Header"
                  value={name}
                  onChange={(next) => setNames(names.map((old, at) => (at === index ? next : old)))}
                />
              </Cell>
              <Cell actions>
                <Button.IconButton
                  name="Trash"
                  variant="bare"
                  tooltipText={`Remove ${name || 'header'}`}
                  onClick={() => setNames(names.filter((_name, at) => at !== index))}
                />
              </Cell>
            </Row>
          ))}
          <AddRow onClick={() => setNames([...names, ''])}>Add header</AddRow>
        </Body>
      </Container>
    )
  },
}
