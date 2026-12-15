import { useEffect, useLayoutEffect, useRef } from 'react'

const ROW_LINK = '[data-row-link]'
/** What an arrow steps from: a table row, or a list item marked `data-row-item`, such as a card. */
const ROW = '[role="row"], [data-row-item]'

// Controls that read the arrows themselves keep them. A text field keeps them
// too, except the table's own filter.
const ARROW_CONTROLS =
  'input, textarea, select, [contenteditable="true"], [role="menu"], [role="menubar"], [role="listbox"], [role="combobox"], [role="radiogroup"], [role="slider"], [role="tablist"], [role="tree"], [role="grid"], [role="dialog"], [role="alertdialog"]'

/**
 * Lets ↑ and ↓ move keyboard focus between the `Table.RowLink`s of a table, and between the
 * `data-row-link` controls inside an element marked `data-row-item`, such as a card in a
 * list above a table.
 * From a row, or a control in it, they step to the next row; from the filter
 * field, ↓ reaches the first row; from anywhere else on the page, ↓ reaches
 * the first row and ↑ the last. Enter is the link's own, and the row with the
 * focused link shows it, so Tab and the arrows share one cursor.
 * Pass the returned ref to `Table.Container`, or to an element around several
 * tables to move through their rows as one list. A table inside a `hidden`
 * element ignores the arrows.
 *
 * `onStep` hears the row link an arrow moved focus to, for a page that opens each row
 * as the arrows reach it.
 *
 * `reach: 'background'` is for a page whose other controls keep the arrows: from outside
 * the table, the arrows then reach the rows only while nothing on the page has focus.
 */
export function useRowCursor({
  filterId,
  reach = 'page',
  onStep,
}: {
  filterId?: string
  reach?: 'page' | 'background'
  onStep?: (link: HTMLElement) => void
} = {}) {
  const table = useRef<HTMLDivElement>(null)
  const stepped = useRef(onStep)
  useLayoutEffect(() => {
    stepped.current = onStep
  })
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.isComposing) return
      if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return
      const step = event.key === 'ArrowDown' ? 1 : event.key === 'ArrowUp' ? -1 : 0
      const target = event.target
      if (step === 0 || !table.current || !(target instanceof Element)) return
      // A table kept mounted in a hidden panel leaves the arrows to the visible one.
      if (table.current.closest('[hidden]')) return
      const links = [...table.current.querySelectorAll<HTMLElement>(ROW_LINK)]
      // An inert link, such as one under a drawer, cannot take focus. Its row still holds the
      // place of a control that stays reachable, so only the destination skips it.
      const reachable = (from: number) => {
        for (let i = from; i >= 0 && i < links.length; i += step)
          if (!links[i].closest('[inert]')) return links[i]
        return undefined
      }
      const filter = filterId ? document.getElementById(filterId) : null
      const row = table.current.contains(target) ? target.closest(ROW) : null
      const at = row ? links.findIndex((link) => row.contains(link)) : -1
      let next: HTMLElement | null | undefined
      if (at >= 0) next = reachable(at + step) ?? (step < 0 ? filter : undefined)
      else if (filter && target === filter) next = step > 0 ? reachable(0) : undefined
      else if (
        reach === 'page'
          ? !target.closest(ARROW_CONTROLS)
          : target === document.body || target === document.documentElement
      )
        next = step > 0 ? reachable(0) : reachable(links.length - 1)
      // At either end with nowhere to go, the key keeps its default.
      if (!next) return
      event.preventDefault()
      next.focus()
      if (next !== filter) stepped.current?.(next)
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [filterId, reach])
  return table
}
