/** @vitest-environment happy-dom */
import { render, screen, within } from '@testing-library/react'
import { expect, it } from 'vitest'
import { TimeBreakdown } from './time-breakdown'
import { T0, traceCall, traceRun, traceStore, traceTask } from './trace-fixtures'
import { timeSummary, type TimeSummary } from './trace-summary'
import type { ActivityRow } from './types'

it('groups the interval-union summary into Programs, Provider calls and Outside Coral without changing the total', () => {
  render(
    <TimeBreakdown
      root="root"
      announced
      summary={{
        state: 'ready',
        total: 12_000,
        programs: 2_000,
        discovery: 1_000,
        calls: 4_000,
        waiting: 2_000,
        agentModel: 3_000,
        ongoing: false,
        unknownEnds: 0,
      }}
    />,
  )
  const parts = within(screen.getByRole('list', { name: 'Time by part' }))
  expect(parts.getAllByRole('listitem')).toHaveLength(3)
  for (const [label, duration] of [
    ['Programs', '3.00s'],
    ['Provider calls', '4.00s'],
    ['Outside Coral', '5.00s'],
  ]) {
    expect(parts.getByText(label!).closest('li')).toHaveTextContent(duration!)
  }
  // The whole time shows in the ring, and in the line that stands in where no ring fits.
  expect(screen.getAllByText('12.0s')).toHaveLength(2)
})

const empty: TimeSummary = {
  state: 'ready',
  total: 0,
  programs: 0,
  discovery: 0,
  calls: 0,
  waiting: 0,
  agentModel: 0,
  ongoing: false,
  unknownEnds: 0,
}

it.each([{ ...empty }, { ...empty, total: 0.4, calls: 0.4 }])(
  'keeps zero categories and precise sub-millisecond values without invalid arcs: $total',
  (summary) => {
    const { container } = render(<TimeBreakdown root="empty" summary={summary} announced />)
    const chart = screen.getByRole('group', { name: 'Time breakdown chart' })
    expect(within(chart).getAllByRole('listitem')).toHaveLength(3)
    expect(container.innerHTML).not.toMatch(/NaN|Infinity/)
    if (summary.total === 0) {
      expect(within(chart).getAllByText('0ms')).toHaveLength(5)
      expect(within(chart).queryByRole('button', { name: / · / })).not.toBeInTheDocument()
    } else {
      expect(
        within(chart).getByRole('button', { name: 'Provider calls · 0ms · 100%' }),
      ).toBeInTheDocument()
    }
  },
)

it('states no placeholder values while loading and announces loading only when needed', () => {
  const { rerender } = render(
    <TimeBreakdown root="pending" summary={{ state: 'loading' }} announced={false} />,
  )
  const chart = screen.getByRole('group', { name: 'Time breakdown chart' })
  expect(chart).toHaveAttribute('aria-busy', 'true')
  expect(chart.textContent).not.toMatch(/\d/)
  expect(screen.getByRole('status')).toHaveTextContent('Loading records…')
  rerender(<TimeBreakdown root="pending" summary={{ state: 'loading' }} announced />)
  expect(screen.queryByRole('status')).not.toBeInTheDocument()
})

// Intent: an open Task that ran for days says how long it has worked while its records load.
// Catches: no time at all until the last record loads, a partial total in the chart, and a
// second line under the empty place of the note of work in progress.
it('says how long an open Task has worked in the place of its progress note', () => {
  const props = {
    root: 'open',
    rootRow: traceTask({
      outcome: 'open',
      startedAt: '2026-12-18T16:24:35.741Z',
      endedAt: null,
      lastActivityAt: '2026-12-23T09:30:00.000Z',
    }),
    announced: true,
  }
  const { rerender } = render(<TimeBreakdown {...props} summary={{ state: 'loading' }} />)
  const chart = screen.getByRole('group', { name: 'Time breakdown chart' })
  expect(chart.textContent).not.toMatch(/\d/)
  const note = 'Still open. 4d 17h from start to latest activity.'
  const progress = 'Still in progress. Updates automatically.'
  expect(screen.getByText(note)).not.toHaveAttribute('aria-hidden')
  expect(screen.queryByText(progress)).not.toBeInTheDocument()
  rerender(<TimeBreakdown {...props} summary={empty} />)
  expect(screen.queryByText(note)).not.toBeInTheDocument()
  expect(screen.getByText(progress)).toHaveAttribute('aria-hidden', 'true')
})

it.each([
  ['failed', "Couldn't calculate time because some records failed to load."],
  ['unavailable', 'Time breakdown unavailable because some records are missing.'],
] as const)('states why %s values cannot show', (state, message) => {
  render(<TimeBreakdown root="missing" summary={{ state }} announced />)
  expect(screen.getByText(message)).toBeInTheDocument()
  expect(screen.queryByRole('group', { name: 'Time breakdown chart' })).not.toBeInTheDocument()
})

// The stacked drawer layout (#3717): the drawer's header states how long its Task took.
// Catches: a Task losing its own recorded time because its records did not load.
it.each(['failed', 'unavailable'] as const)(
  'keeps the whole time of a Task whose records are %s',
  (state) => {
    render(<TimeBreakdown root="missing" summary={{ state }} rootRow={traceTask()} announced />)
    expect(screen.getByText(/^Total time/)).toHaveTextContent('Total time 1m 0s')
  },
)

it('holds departed notes for the same root and resets their places for a new root', () => {
  const props = { root: 'live', announced: true }
  const { rerender } = render(
    <TimeBreakdown {...props} summary={{ ...empty, ongoing: true, unknownEnds: 1 }} />,
  )
  expect(screen.getByRole('status')).toHaveTextContent('Still in progress. Updates automatically.')
  rerender(<TimeBreakdown {...props} summary={empty} />)
  expect(screen.getByText('Still in progress. Updates automatically.')).toHaveAttribute(
    'aria-hidden',
    'true',
  )
  expect(screen.getByText(/1 record is missing an end time/)).toHaveAttribute('aria-hidden', 'true')
  rerender(<TimeBreakdown {...props} root="other" summary={empty} />)
  expect(screen.queryByText('Still in progress. Updates automatically.')).not.toBeInTheDocument()
  expect(screen.queryByText(/missing an end time/)).not.toBeInTheDocument()
})

const lostRun = (task: string) =>
  traceRun('lost', 0, null, { state: 'unknown', task, durationNanos: '0' })
const endedTask = traceTask()
const openTask = traceTask({ outcome: 'open', endedAt: null })
const endedRun = traceRun('ended', 0, 9_000, { task: '' })

// Catches: a note that says Outside Coral holds time after a missing end where measured time stops.
it.each([
  [
    'a standalone Run with no recorded end',
    lostRun(''),
    () => ({ [lostRun('').name]: [traceCall(lostRun(''), 'c', [1_000, 1_000, 2_000])] }),
    '1 record is missing an end time and is measured up to its last activity.',
  ],
  [
    'an open Task whose Run has no recorded end',
    openTask,
    () => ({ [openTask.name]: [lostRun(openTask.name)], [lostRun(openTask.name).name]: [] }),
    '1 record is missing an end time and is measured up to its last activity.',
  ],
  [
    'an ended Task whose Run has no recorded end',
    endedTask,
    () => ({ [endedTask.name]: [lostRun(endedTask.name)], [lostRun(endedTask.name).name]: [] }),
    '1 record is missing an end time. Time after its last activity is counted under Outside Coral.',
  ],
  [
    'an ended standalone Run whose sent call has no recorded end',
    endedRun,
    () => ({
      [endedRun.name]: [traceCall(endedRun, 'lost', [0, 4_000, null], { state: 'ended' })],
    }),
    '1 record is missing an end time and is measured up to its last activity.',
  ],
] as const)('states what %s means for the parts', (_, root, children, note) => {
  const store = traceStore(root, children() as Record<string, ActivityRow[]>)
  render(
    <TimeBreakdown
      root={root.name}
      summary={timeSummary(store, T0 + 500_000)}
      rootRow={root}
      announced
    />,
  )
  expect(screen.getByText(note)).toBeInTheDocument()
})
