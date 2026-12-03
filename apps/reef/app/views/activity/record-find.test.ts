// Find in task, the request to search inside an open task, mark the matches and step
// through them: what typed text matches and where a step lands.

import { describe, expect, it } from 'vitest'
import { filterQuery } from '@/wax/utils/filter-query'
import { findRecords, findStatus, foundLabel, matchFrom, stepMatch } from './record-find'
import { waterfall } from './trace'
import { traceCall, traceEvent, traceRun, traceStore, traceTask, traceTool } from './trace-fixtures'

const providers = [
  { callRoot: 'coral.providers.linear', displayName: 'Linear Cloud' },
  { callRoot: 'coral', displayName: 'Workspace' },
]

const task = traceTask()
const run = traceRun('a', 1_000, 9_000, { intent: 'Check the onboarding list' })
const call = traceCall(run, 'inv-7', [2_000, 2_000, 3_000])

describe('what a record is found by', () => {
  const submitted = traceRun('b', 0, 9, {
    intent: 'Retry the export',
    submission: traceTool('sub', 'exec', 0, 1, { intent: 'Summarize interviews' }),
  })

  it.each([
    ['a tool path inside its provider, in any case', call, 'LISTiss', 'listIssues'],
    ['the provider and tool, which a logo stands for', call, 'linear.list', 'linear.listIssues'],
    ['the provider display name', call, 'cloud', 'Linear Cloud · listIssues'],
    ['the full path once the text says coral.', call, 'coral.prov', call.callPath],
    ['not the full path before that', call, 'coral', null],
    ['not the start every provider path shares', call, 'providers', null],
    [
      'not a built-in call by its path before that',
      { ...call, callPath: 'coral.search' },
      'l.sea',
      null,
    ],
    ['not its ID', call, 'inv-7', null],
    ['a run intent', run, 'onboarding', 'Check the onboarding list'],
    ['the label a run shows', submitted, 'interviews', 'Summarize interviews'],
    ['a run intent its label leaves out', submitted, 'export', 'Retry the export'],
    [
      'a tool intent',
      traceTool('s', 'search', 0, 1, { intent: 'Look for refunds' }),
      'refunds',
      'Look for refunds',
    ],
    ['not the open task heading', task, 'invoices', null],
  ])('finds %s', (_, row, text, found) => {
    expect(foundLabel(filterQuery(text), row, providers)).toBe(found)
  })
})

const first = traceRun('first', 100, 900, { intent: 'alpha sweep' })
const quiet = traceRun('quiet', 1_000, 2_000, { intent: 'beta' })
const last = traceRun('last', 3_000, 4_000, { intent: 'alpha report' })
const log = traceEvent(quiet, 2, 1_500)
const holder = traceCall(quiet, 'q', [1_100, 1_100, 1_200])
const { rows } = waterfall(
  traceStore(task, {
    [task.name]: [first, quiet, last],
    [quiet.name]: [holder, log],
  }),
  new Set<string>(),
  0,
)
const names = (matches: ReturnType<typeof findRecords>) => matches.map((match) => match.row.name)
const found = (text: string) => findRecords(rows, filterQuery(text), providers)

describe('the matches of a task', () => {
  it('lists them in the order of the rows, and none for no text', () => {
    expect(names(found('alpha'))).toEqual([first.name, last.name])
    expect(found('  ')).toEqual([])
  })

  it('leaves out the generated name of a mark', () => {
    expect(found('log #2')).toEqual([])
  })

  it.each([
    ['forward from a match', first.name, 1, last.name],
    ['forward past the last, to the first', last.name, 1, first.name],
    ['back past the first, to the last', first.name, -1, last.name],
    ['forward from a record between matches', quiet.name, 1, last.name],
    ['back from a record between matches', quiet.name, -1, first.name],
    ['from the record that holds a mark', log.name, 1, last.name],
    ['forward from nowhere', undefined, 1, first.name],
    ['back from nowhere', undefined, -1, last.name],
  ] as const)('steps %s', (_, at, by, to) => {
    expect(stepMatch(rows, found('alpha'), at, by)?.row.name).toBe(to)
  })

  it('steps back from a mark to the matching record that holds it', () => {
    // The call holds the mark, and it is not the first match.
    expect(stepMatch(rows, found('l'), log.name, -1)?.row.name).toBe(holder.name)
  })

  it.each([
    ['the match you are on', 'alpha', last.name, last.name],
    ['the next one below you', 'alpha', quiet.name, last.name],
    ['the first when you are nowhere', 'alpha', undefined, first.name],
    ['the first when none is below you', 'sweep', last.name, first.name],
  ])('goes, as you type, to %s', (_, text, at, to) => {
    expect(matchFrom(rows, found(text), at)?.row.name).toBe(to)
  })
})

it.each([
  [0, -1, true, 'No matches'],
  [0, -1, false, 'No matches yet'],
  [24, 2, true, '3 of 24'],
  [24, 2, false, '3 of 24 so far'],
  [1, -1, true, '1 match'],
  [1_204, -1, false, '1,204 matches so far'],
])('says of %i matches at %i, complete %s: %s', (count, current, complete, status) => {
  expect(findStatus(count, current, complete)).toBe(status)
})
