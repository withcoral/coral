/** @vitest-environment happy-dom */
import { render, screen, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { RecordTooltip } from './record-tooltip'
import { traceCall, traceEvent, traceRun, traceTask, traceTool } from './trace-fixtures'

const task = traceTask()
const run = traceRun('inspect', 1000, 4000, { intent: 'Inspect support batch 1' })
const value = (label: string) => screen.getByText(label, { selector: 'dt' }).nextElementSibling!

describe('Activity record tooltip', () => {
  it('names a nested tool, its containing Run and Task, and keeps status, exact context and timing aligned', () => {
    const call = traceCall(run, 'list', [2000, 2200, 3000], { contextImpactBytes: '-3200' })
    render(<RecordTooltip row={call} parents={[run, task]} />)
    const parents = within(screen.getByRole('list', { name: 'Containing records' })).getAllByRole(
      'listitem',
    )
    expect(parents[0]).toHaveTextContent('Inspect support batch 1')
    expect(parents[1]).toHaveTextContent(task.intent)
    expect(value('Status')).toHaveTextContent('completed')
    expect(value('Context impact')).toHaveTextContent('−3.2 kB')
    expect(value('Context impact')).toHaveTextContent('3,200 payload bytes · not tokens')
    expect(value('Duration')).toHaveTextContent('1.0s')
    expect(value('Duration')).toHaveTextContent('1,000,000,000 ns')
    expect(value('Admitted')).toHaveTextContent('14:00:02.000 UTC')
    expect(value('Admitted')).toHaveTextContent('+2.0s from task start')
    expect(value('Ended')).toHaveTextContent('14:00:03.000 UTC')
    expect(value('Before dispatch')).toHaveTextContent('200ms')
    expect(value('Dispatched')).toHaveTextContent('14:00:02.200 UTC')
  })

  it('distinguishes unknown completion and missing context from a call that is running', () => {
    render(<RecordTooltip row={traceTool('search', 'search', 1000, null)} />)
    expect(value('Status')).toHaveTextContent('result unknown')
    expect(value('Duration')).toHaveTextContent('Unavailable')
    expect(value('Ended')).toHaveTextContent('No recorded end')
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
    expect(value('Context impact')).toHaveTextContent('added so far')
    expect(value('Ended')).toHaveTextContent('In progress')
  })

  it('keeps a sub-millisecond duration truthful when projected timestamps are equal', () => {
    render(
      <RecordTooltip
        row={traceCall(run, 'tiny', [2000, 2000, 2000], { durationNanos: '450000' })}
      />,
    )
    expect(value('Duration')).toHaveTextContent('<1ms')
    expect(value('Duration')).toHaveTextContent('450,000 ns')
  })

  it('presents output as an instant rather than inventing a duration or completion', () => {
    render(
      <RecordTooltip
        row={traceEvent(run, 1, 2500, 'program.emitted', '0')}
        parents={[run, task]}
      />,
    )
    expect(value('Status')).toHaveTextContent('Point event')
    expect(value('Occurred')).toHaveTextContent('14:00:02.500 UTC')
    expect(screen.queryByText('Duration')).not.toBeInTheDocument()
    expect(screen.queryByText('Ended')).not.toBeInTheDocument()
  })
})
