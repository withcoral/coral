/** @vitest-environment happy-dom */
import { act, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { RecordTooltip } from './record-tooltip'
import { traceCall, traceEvent, traceRun, traceTask, traceTool } from './trace-fixtures'

const task = traceTask()
const run = traceRun('inspect', 1000, 4000, { intent: 'Inspect support batch 1' })
const value = (label: string) => screen.getByText(label, { selector: 'dt' }).nextElementSibling!

describe('Activity record tooltip', () => {
  it('keeps a tool summary compact while retaining its nearest container, status, context and waiting', () => {
    const call = traceCall(run, 'list', [2000, 2200, 3000], { contextImpactBytes: '-3200' })
    render(<RecordTooltip row={call} parents={[run, task]} />)
    expect(screen.getByText('Inspect support batch 1')).toBeInTheDocument()
    expect(screen.queryByText(task.intent)).not.toBeInTheDocument()
    expect(screen.getByText('completed')).toBeInTheDocument()
    expect(value('Context impact')).toHaveTextContent('−3.2 kB')
    expect(value('Duration')).toHaveTextContent('1.0s')
    expect(value('Waiting')).toHaveTextContent('200ms')
    for (const label of ['Status', 'Admitted', 'Ended', 'Before dispatch', 'Dispatched'])
      expect(screen.queryByText(label, { selector: 'dt' })).not.toBeInTheDocument()
    expect(screen.queryByText(/payload bytes|nanoseconds|from task start/)).not.toBeInTheDocument()
  })

  it('distinguishes unknown completion and missing context from a call that is running', () => {
    render(<RecordTooltip row={traceTool('search', 'search', 1000, null)} />)
    expect(screen.getByText('result unknown')).toBeInTheDocument()
    expect(value('Duration')).toHaveTextContent('Unavailable')

    expect(value('Context impact')).toHaveTextContent('Unavailable')
    expect(screen.queryByText('In progress')).not.toBeInTheDocument()
  })

  it('states partial Task context and genuinely ongoing work without inventing an end', () => {
    render(
      <RecordTooltip
        row={traceTask({
          endedAt: null,
          outcome: 'open',
          contextImpactBytes: '2000',
          contextImpactPartial: true,
        })}
      />,
    )
    expect(value('Context impact')).toHaveTextContent('+2 kB so far')
    expect(value('When')).toHaveTextContent('2026-09-18 · 14:00:00 UTC · In progress')
    expect(value('Duration')).toHaveTextContent('In progress')
  })

  it('qualifies the recorded start, not the missing end, with its time zone', () => {
    render(<RecordTooltip row={traceTask({ endedAt: null })} />)
    expect(value('When')).toHaveTextContent('2026-09-18 · 14:00:00 UTC · End time unknown')
    expect(value('When').querySelectorAll('time')).toHaveLength(1)
  })

  it('keeps a sub-millisecond duration truthful when projected timestamps are equal', () => {
    render(
      <RecordTooltip
        row={traceCall(run, 'tiny', [2000, 2000, 2000], { durationNanos: '450000' })}
      />,
    )
    expect(value('Duration')).toHaveTextContent('<1ms')
    expect(screen.queryByText(/450,000/)).not.toBeInTheDocument()
  })

  it('presents output as an instant rather than inventing a duration or completion', () => {
    render(
      <RecordTooltip
        row={traceEvent(run, 1, 2500, 'program.emitted', '0')}
        parents={[run, task]}
      />,
    )
    expect(screen.getByText('Event')).toBeInTheDocument()
    expect(screen.getByText('Recorded')).toBeInTheDocument()
    expect(value('Occurred')).toHaveTextContent('14:00:02.500 UTC')
    expect(screen.queryByText('Duration')).not.toBeInTheDocument()
    expect(screen.queryByText('Ended')).not.toBeInTheDocument()
  })

  it.each([
    [
      'same day',
      '2026-09-18T14:00:00.000Z',
      '2026-09-18T14:01:00.000Z',
      '2026-09-18 · 14:00:00 – 14:01:00 UTC',
    ],
    [
      'across midnight',
      '2026-09-18T23:59:00.000Z',
      '2026-09-19T00:01:00.000Z',
      '2026-09-18 · 23:59:00 – 2026-09-19 · 00:01:00 UTC',
    ],
  ])(
    'keeps the full Task name and an unambiguous compact range %s',
    (_case, startedAt, endedAt, expected) => {
      const intent = 'A complete Task name that the selection table may truncate'
      render(
        <RecordTooltip
          row={traceTask({ intent, startedAt, endedAt, contextImpactBytes: '-3200' })}
        />,
      )
      expect(screen.getByText(intent)).toBeInTheDocument()
      expect(screen.getByText('success')).toBeInTheDocument()
      expect(value('When')).toHaveTextContent(expected)
      expect(value('When').querySelectorAll('time')).toHaveLength(2)
      expect(screen.queryByText('Task')).not.toBeInTheDocument()
      expect(screen.queryByText('Started')).not.toBeInTheDocument()
      expect(screen.queryByText('Ended')).not.toBeInTheDocument()
    },
  )

  // Intent: the task filter says in a Task's tooltip what matched in its Runs.
  // Catches: a Task listed for a Run with nothing that says which Run, a count that
  // includes the Run shown, or a match claimed for a Task that has none.
  it.each<[name: string, count: number | undefined, more: string | undefined]>([
    ['several Runs', 3, 'and 2 more'],
    ['one Run', 1, undefined],
    ['no Run', undefined, undefined],
  ])('says what the filter matched in a Task with %s that match', (_, count, more) => {
    const matchingRun = count ? { intent: 'Export invoices', count } : undefined
    render(<RecordTooltip row={traceTask({ matchingRun })} />)
    expect(screen.queryByText('Matching run') !== null).toBe(Boolean(count))
    expect(screen.queryByText('Export invoices') !== null).toBe(Boolean(count))
    expect(screen.queryByText(/ more$/)?.textContent).toBe(more)
  })

  it('omits a zero wait after dispatch instead of adding an empty metadata row', () => {
    render(<RecordTooltip row={traceCall(run, 'immediate', [2000, 2000, 3000])} />)
    expect(screen.queryByText('Waiting')).not.toBeInTheDocument()
  })

  it('counts a pending wait and freezes the recorded wait once dispatched', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'performance'] })
    try {
      const call = traceCall(run, 'waiting', [2000, null, null])
      const { rerender, unmount } = render(<RecordTooltip row={call} />)
      expect(value('Waiting')).toHaveTextContent('0s')
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2000)
      })
      expect(value('Waiting')).toHaveTextContent('2s')
      rerender(
        <RecordTooltip
          row={{
            ...call,
            state: 'dispatching',
            dispatchedAt: '2026-09-18T14:00:04.000Z',
            waitingNanos: '2000000000',
            durationNanos: '2000000000',
          }}
        />,
      )
      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000)
      })
      expect(value('Waiting')).toHaveTextContent('2.0s')
      unmount()
    } finally {
      vi.useRealTimers()
    }
  })
})
