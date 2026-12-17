import { atom, useAtomValue } from 'jotai'
import { unwrap } from 'jotai/utils'
import { useCallback, useMemo, useEffect, useRef, useState, type ReactNode } from 'react'
import * as Button from '@/wax/components/button'
import { CodeBlock } from './code-block'
import { capped, FRAME_PADDING, prettyAction, prettyBar, prettyBlock } from './code-block.css'
import { PRINT_WIDTH } from './print-width'

/** The narrowest width a block is printed at, so a narrow drawer still reads as code. */
const MIN_WIDTH = 40
/** A resize that stops this long reformats, so dragging a panel formats once. */
const REFIT_DELAY_MS = 150
/** A monospace glyph is about this many font sizes wide. */
const GLYPH_EM = 0.6

/**
 * What Prettier makes of `code` at `width` columns: `undefined` while it works
 * or while `width` is unknown, `null` when it leaves the code as written or
 * cannot parse it, and the formatted code otherwise. Prettier loads on first
 * use and only in the browser.
 */
export function useFormatted(code: string, width: number | null = PRINT_WIDTH) {
  const result = useMemo(
    () =>
      width === null
        ? idle
        : unwrap(
            atom(async () => {
              if (typeof window === 'undefined') return null
              const formatter = await import('./format-typescript').catch(() => null)
              const formatted = await formatter?.formatTypeScript(code, undefined, 1, width)
              return formatted?.code ?? null
            }),
            // A new width or code waits for its own result, never shows the last one.
            () => undefined,
          ),
    [code, width],
  )
  return useAtomValue(result)
}
const idle = atom<undefined>(undefined)

/**
 * The columns of code that fit in the element at `ref` less `reserve` columns
 * that something else takes, between 40 and 120, or `null` before it is measured. An element with no layout counts 120.
 */
export function useFitWidth(ref: React.RefObject<HTMLElement | null>, reserve = 0) {
  const [width, setWidth] = useState<number | null>(null)
  const measure = useCallback(() => {
    const element = ref.current
    if (!element) return PRINT_WIDTH
    // A probe in the code's own type style, since the element may hold none.
    const probe = document.createElement('span')
    probe.className = capped
    element.appendChild(probe)
    const glyph = parseFloat(getComputedStyle(probe).fontSize) * GLYPH_EM
    probe.remove()
    const columns = Math.floor((element.clientWidth - 2 * FRAME_PADDING) / glyph) - reserve
    return Number.isFinite(columns) && columns > 0
      ? Math.min(PRINT_WIDTH, Math.max(MIN_WIDTH, columns))
      : PRINT_WIDTH
  }, [ref, reserve])
  useEffect(() => {
    // Measure once after layout; an observer reports the first size too, so this
    // only matters where it never reports.
    const first = setTimeout(() => setWidth((current) => current ?? measure()), 0)
    const element = ref.current
    if (!element || typeof ResizeObserver === 'undefined') return () => clearTimeout(first)
    let timer: ReturnType<typeof setTimeout> | undefined
    let reported = false
    const observer = new ResizeObserver(() => {
      clearTimeout(timer)
      // The first report is the initial size; later ones wait for the resize to stop.
      timer = setTimeout(() => setWidth(measure()), reported ? REFIT_DELAY_MS : 0)
      reported = true
    })
    observer.observe(element)
    return () => {
      clearTimeout(first)
      clearTimeout(timer)
      observer.disconnect()
    }
  }, [measure, ref])
  return width
}

export interface PrettySource {
  /** Put on the element whose width the formatted code fits. */
  ref: React.RefObject<HTMLDivElement | null>
  /** The code to show: formatted while `pretty`, as written otherwise. */
  shown: string
  pretty: boolean
  /** Formatting runs, so the button waits. */
  pending: boolean
  /** Prettier changes the code, so a button can switch the view. */
  canFormat: boolean
  toggle: () => void
}

/**
 * A source that opens formatted when Prettier changes it, and as written
 * otherwise. The reader's press holds while `code` stays the same.
 */
export function usePrettySource(code: string): PrettySource {
  const ref = useRef<HTMLDivElement>(null)
  const width = useFitWidth(ref)
  const formatted = useFormatted(code, width)
  const [choice, setChoice] = useState<{ code: string; pretty: boolean } | null>(null)
  const canFormat = typeof formatted === 'string'
  const pretty = canFormat && (choice?.code === code ? choice.pretty : true)
  return {
    ref,
    shown: pretty ? formatted : code,
    pretty,
    pending: formatted === undefined,
    canFormat,
    toggle: () => setChoice({ code, pretty: !pretty }),
  }
}

/** The Braces button that switches a source between formatted and as written. */
export function PrettyButton({
  view,
  label = 'Pretty-print source',
}: {
  view: Pick<PrettySource, 'pretty' | 'pending' | 'canFormat' | 'toggle'>
  label?: string
}) {
  if (!view.canFormat && !view.pending) return null
  return (
    <Button.IconButton
      name="Braces"
      size="22"
      variant="bare"
      ariaLabel={label}
      aria-pressed={view.pretty}
      disabled={view.pending}
      tooltipText={view.pending ? 'Formatting…' : view.pretty ? 'Show original source' : label}
      onClick={view.toggle}
    />
  )
}

/**
 * TypeScript source in a framed block with the pretty-print button above it.
 * Formatted code wraps a string that is wider than the box.
 */
export function PrettyCodeBlock({
  view,
  maxLines,
  heading,
  button = true,
}: {
  view: PrettySource
  maxLines?: number
  /** Shown at the start of the bar, so the button sits on the heading's row. */
  heading?: ReactNode
  /** False when the caller places `PrettyButton` in its own heading row. */
  button?: boolean
}) {
  return (
    <div ref={view.ref} className={prettyBlock}>
      {(button || heading) && (
        <div className={prettyBar}>
          {heading}
          {button && (
            <span className={prettyAction}>
              <PrettyButton view={view} />
            </span>
          )}
        </div>
      )}
      <CodeBlock
        value={view.shown}
        format="typescript"
        framed
        wrap={view.pretty}
        maxLines={maxLines}
      />
    </div>
  )
}
