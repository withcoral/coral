/** @vitest-environment happy-dom */
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createRef } from 'react'
import { createRoutesStub } from 'react-router'
import { describe, expect, it, vi } from 'vitest'

import { Cell } from './cell'
import { Container } from './container'
import { Row } from './row'
import { useRowCursor } from './row-cursor'
import { RowLink } from './row-link'

function renderRow(onButton = vi.fn(), active = false) {
  const Stub = createRoutesStub([
    {
      path: '/',
      Component: () => (
        <Container columns={[{ label: 'Name' }, { ariaLabel: 'Actions' }]}>
          <Row to="/detail" active={active}>
            <Cell>Linear</Cell>
            <Cell>
              <button type="button" onClick={onButton}>
                Connect
              </button>
            </Cell>
          </Row>
        </Container>
      ),
    },
    { path: '/detail', Component: () => <h1>Detail</h1> },
  ])
  render(<Stub initialEntries={['/']} />)
}

describe('Table Row with a link', () => {
  // A row that only follows its link from the name reads as broken.
  it('follows the link from a click anywhere in the row', async () => {
    renderRow()
    await userEvent.click(screen.getByRole('cell', { name: 'Linear' }))
    expect(await screen.findByRole('heading', { name: 'Detail' })).toBeInTheDocument()
  })

  // Catches: the cursor row's own tabindex read as a control, so a click in it
  // goes nowhere.
  it('follows the link from a click in the cursor row', async () => {
    renderRow(vi.fn(), true)
    await userEvent.click(screen.getByRole('cell', { name: 'Linear' }))
    expect(await screen.findByRole('heading', { name: 'Detail' })).toBeInTheDocument()
  })

  it('leaves a click on a control in the row to the control', async () => {
    const onButton = vi.fn()
    renderRow(onButton)
    await userEvent.click(screen.getByRole('button', { name: 'Connect' }))
    expect(onButton).toHaveBeenCalledOnce()
    expect(screen.queryByRole('heading', { name: 'Detail' })).not.toBeInTheDocument()
  })
})

/** Every id `row` refers to for its description is in the document. */
function references(row: HTMLElement) {
  const ids = row.getAttribute('aria-describedby')?.split(/\s+/) ?? []
  for (const id of ids) expect(document.getElementById(id)).not.toBeNull()
  return ids
}
// A row's element mounts again when its summary comes or goes, so query it each time.
const lookupRow = () => screen.getByRole('row', { name: 'Lookup' })
const lookupCell = () => screen.getByRole('cell', { name: 'Lookup' })

describe('Table Row tooltip refs', () => {
  // Catches: a closed summary leaving an id that points at nothing, a hover card that
  // describes nothing, and a status lost once the summary describes the row.
  it('describes the row by its status while closed and by status and summary while open', async () => {
    render(
      <Row status={{ tone: 'warning', label: 'result unknown' }} tooltip="Loaded summary facts">
        <Cell>Lookup</Cell>
      </Row>,
    )
    // Role queries resolve Testing Library's top-level dom-accessibility-api (0.5), which
    // ignores aria-description, so this query filters by name only. jest-dom's matchers
    // resolve their own nested dom-accessibility-api (0.6), which reads aria-description.
    const row = screen.getByRole('row', { name: 'Lookup' })
    expect(row).toHaveAccessibleDescription('result unknown')
    expect(row).toHaveAttribute('aria-description', 'result unknown')
    expect(row).not.toHaveAttribute('aria-describedby')
    expect(row).not.toHaveAttribute('title')

    await userEvent.hover(screen.getByRole('cell', { name: 'Lookup' }))
    await waitFor(() =>
      expect(screen.getByRole('tooltip')).toHaveTextContent('Loaded summary facts'),
    )
    await waitFor(() =>
      expect(row).toHaveAccessibleDescription('result unknown Loaded summary facts'),
    )
    expect(screen.getByRole('row', { name: 'Lookup' })).toBe(row)

    await userEvent.unhover(screen.getByRole('cell', { name: 'Lookup' }))
    await waitFor(() => expect(row).not.toHaveAttribute('aria-describedby'))
    expect(row).toHaveAccessibleDescription('result unknown')
  })

  // Catches: a summary removed while open, which Base UI does not report as closed, so the
  // row given its summary back refers to a summary that is not there.
  it('refers to no summary after it is removed while open and given back closed', async () => {
    const status = { tone: 'warning', label: 'result unknown' } as const
    const view = (tooltip?: string) => (
      <Row status={status} tooltip={tooltip}>
        <Cell>Lookup</Cell>
      </Row>
    )
    const { rerender } = render(view('Loaded summary facts'))

    await userEvent.hover(lookupCell())
    await waitFor(() =>
      expect(lookupRow()).toHaveAccessibleDescription('result unknown Loaded summary facts'),
    )
    expect(references(lookupRow())).toHaveLength(2)

    // The summary goes while it is open, then comes back with no hover to open it.
    rerender(view())
    expect(lookupRow()).not.toHaveAttribute('aria-describedby')
    expect(lookupRow()).toHaveAccessibleDescription('result unknown')
    rerender(view('Restored summary facts'))
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()
    expect(lookupRow()).not.toHaveAttribute('aria-describedby')
    expect(lookupRow()).toHaveAttribute('aria-description', 'result unknown')
    expect(lookupRow()).toHaveAccessibleDescription('result unknown')

    // A new hover opens the restored summary, and the row refers to it again.
    await userEvent.unhover(lookupCell())
    await userEvent.hover(lookupCell())
    await waitFor(() =>
      expect(lookupRow()).toHaveAccessibleDescription('result unknown Restored summary facts'),
    )
    expect(references(lookupRow())).toHaveLength(2)
    await userEvent.unhover(lookupCell())
    await waitFor(() => expect(lookupRow()).not.toHaveAttribute('aria-describedby'))
  })

  it.each(['callback', 'object'] as const)(
    'preserves a %s measurement ref when adding an anchor and tooltip',
    (kind) => {
      const callback = vi.fn()
      const object = createRef<HTMLDivElement>()
      const ref = kind === 'callback' ? callback : object
      const { rerender, unmount } = render(
        <Row ref={ref} tooltip="Summary" tooltipAnchor="[data-anchor]" data-index={7}>
          <Cell>
            <span data-anchor>Measured record</span>
          </Cell>
        </Row>,
      )
      const row = screen.getByRole('row', { name: 'Measured record' })
      const measured = () =>
        kind === 'callback' ? callback.mock.calls.at(-1)?.[0] : object.current
      expect(measured()).toBe(row)
      expect(row).toHaveAttribute('data-index', '7')
      rerender(
        <Row ref={ref} tooltip="Updated summary" tooltipAnchor="[data-other-anchor]" data-index={8}>
          <Cell>
            <span data-other-anchor>Measured record</span>
          </Cell>
        </Row>,
      )
      expect(measured()).toBe(row)
      expect(row).toHaveAttribute('data-index', '8')
      unmount()
      expect(measured()).toBeNull()
    },
  )
})

function CursorTable() {
  const table = useRowCursor({ filterId: 'f' })
  return (
    <>
      <a href="/elsewhere">Sidebar</a>
      <input id="f" aria-label="Filter" />
      <Container ref={table} columns={[{ label: 'Name' }, { ariaLabel: 'Actions' }]}>
        {['linear', 'github'].map((key) => (
          <Row key={key} to={`/${key}`}>
            <Cell>
              <RowLink to={`/${key}`}>{key}</RowLink>
            </Cell>
            <Cell control>
              <button type="button">{`Connect ${key}`}</button>
            </Cell>
          </Row>
        ))}
      </Container>
    </>
  )
}

function renderCursorTable() {
  const Stub = createRoutesStub([
    { path: '/', Component: CursorTable },
    { path: '/github', Component: () => <h1>GitHub</h1> },
  ])
  render(<Stub initialEntries={['/']} />)
  return screen.getByRole('textbox', { name: 'Filter' })
}

describe('Table row cursor', () => {
  // Tab and the arrows must land on the same row, so the arrows move real focus.
  it('moves focus from the filter down the rows, and Enter opens the focused row', async () => {
    await userEvent.click(renderCursorTable())
    await userEvent.keyboard('{ArrowDown}{ArrowDown}')
    expect(screen.getByRole('link', { name: 'github' })).toHaveFocus()
    await userEvent.keyboard('{Enter}')
    expect(await screen.findByRole('heading', { name: 'GitHub' })).toBeInTheDocument()
  })

  // The arrows reach the rows from wherever focus was left, such as the link
  // that opened the page, and step on from a button in a row.
  it.each([
    ['the page', () => {}, 'linear'],
    [
      'a link outside the table',
      () => screen.getByRole('link', { name: 'Sidebar' }).focus(),
      'linear',
    ],
    [
      'a button in a row',
      () => screen.getByRole('button', { name: 'Connect linear' }).focus(),
      'github',
    ],
  ])('moves focus with ↓ from %s', async (_, focus, expected) => {
    renderCursorTable()
    focus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: expected })).toHaveFocus()
  })

  it('returns focus to the filter from the first row', async () => {
    const filter = renderCursorTable()
    await userEvent.click(filter)
    await userEvent.keyboard('{ArrowDown}{ArrowUp}')
    expect(filter).toHaveFocus()
  })

  // Intent: the Approvals page moves through its cards, then its history rows, with the arrows.
  it('steps from a control in a list item to the next item, then on to the table rows', async () => {
    const Stub = createRoutesStub([{ path: '/', Component: CardsAboveTable }])
    render(<Stub initialEntries={['/']} />)
    screen.getByRole('button', { name: 'Decide first' }).focus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'Review second' })).toHaveFocus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'history' })).toHaveFocus()
    await userEvent.keyboard('{ArrowUp}{ArrowUp}')
    expect(screen.getByRole('link', { name: 'Review first' })).toHaveFocus()
  })

  // Intent: a card under a drawer is inert, and the arrows must skip it instead of stalling on it.
  it('skips an inert list item and goes on to the next row', async () => {
    const Stub = createRoutesStub([{ path: '/', Component: CardsAboveTable }])
    render(<Stub initialEntries={['/']} />)
    document.querySelectorAll('[data-row-item]')[1].setAttribute('inert', '')
    screen.getByRole('button', { name: 'Decide first' }).focus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'history' })).toHaveFocus()
  })

  // Intent: a card whose Review is covered but whose Decide button is exposed keeps its place, so
  // ↓ from that button goes to the next card, not to the first link on the page.
  it('steps on from an exposed button whose own link is inert', async () => {
    const Stub = createRoutesStub([{ path: '/', Component: CardsAboveTable }])
    render(<Stub initialEntries={['/']} />)
    screen.getByRole('link', { name: 'Review first' }).setAttribute('inert', '')
    screen.getByRole('button', { name: 'Decide first' }).focus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'Review second' })).toHaveFocus()
  })

  // A tab panel kept mounted while hidden must not take the arrows from the visible one.
  it('leaves ↓ to the visible table when another table is hidden', async () => {
    const Stub = createRoutesStub([{ path: '/', Component: HiddenAndVisible }])
    render(<Stub initialEntries={['/']} />)
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'visible' })).toHaveFocus()
  })

  // A page whose other controls own the arrows lets them reach the rows from its background only.
  it('with background reach, takes ↓ from the page background but not from another control', async () => {
    const Stub = createRoutesStub([{ path: '/', Component: BackgroundReach }])
    render(<Stub initialEntries={['/']} />)
    const other = screen.getByRole('button', { name: 'Other' })
    other.focus()
    await userEvent.keyboard('{ArrowDown}')
    expect(other).toHaveFocus()
    other.blur()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'first' })).toHaveFocus()
    await userEvent.keyboard('{ArrowDown}')
    expect(screen.getByRole('link', { name: 'second' })).toHaveFocus()
  })
})

function CardsAboveTable() {
  const list = useRowCursor()
  return (
    <div ref={list}>
      <ul>
        {['first', 'second'].map((name) => (
          <li key={name} data-row-item>
            <button type="button">{`Decide ${name}`}</button>
            <a href={`/${name}`} data-row-link>
              {`Review ${name}`}
            </a>
          </li>
        ))}
      </ul>
      <Container columns={[{ label: 'Name' }]}>
        <Row to="/history">
          <Cell>
            <RowLink to="/history">history</RowLink>
          </Cell>
        </Row>
      </Container>
    </div>
  )
}

function BackgroundReach() {
  const table = useRowCursor({ reach: 'background' })
  return (
    <>
      <button type="button">Other</button>
      <Container ref={table} columns={[{ label: 'Name' }]}>
        {['first', 'second'].map((name) => (
          <Row key={name} to={`/${name}`}>
            <Cell>
              <RowLink to={`/${name}`}>{name}</RowLink>
            </Cell>
          </Row>
        ))}
      </Container>
    </>
  )
}

function LinkTable({ name }: { name: string }) {
  const table = useRowCursor()
  return (
    <Container ref={table} columns={[{ label: 'Name' }]}>
      <Row to={`/${name}`}>
        <Cell>
          <RowLink to={`/${name}`}>{name}</RowLink>
        </Cell>
      </Row>
    </Container>
  )
}

function HiddenAndVisible() {
  return (
    <>
      <div hidden>
        <LinkTable name="hidden" />
      </div>
      <LinkTable name="visible" />
    </>
  )
}
