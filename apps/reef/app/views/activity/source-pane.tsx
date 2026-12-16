import { atom, useAtomValue } from 'jotai'
import { unwrap } from 'jotai/utils'
import { useMemo, useState } from 'react'
import { downloadText } from '@/wax/utils/download'
import { payloadQuery } from '@/wax/utils/filter-query'
import * as Button from '@/wax/components/button'
import { CopyButton } from '@/wax/components/button/copy-button'
import { AnnotatedCodeBlock, sourceLines } from '@/wax/components/code-block'
import * as Dialog from '@/wax/components/dialog'
import { FindControls } from '@/wax/components/find-controls'
import type { Highlight } from '@/wax/components/highlighted-matches'
import { Icon } from '@/wax/components/icon'
import { findMatches, lineUnits } from '@/wax/components/payload-viewer/payload-search'
import { Typography } from '@/wax/components/typography'
import { useActivityInspect } from './live'
import {
  ACCEPTED_PROGRAM_DOCUMENT_ID,
  type SourceDocument,
  type SourceLocation,
} from './source-location'
import * as styles from './source-pane.css'

function LocationLabel({ line }: { line?: number }) {
  if (!line) return null
  return (
    <span className={styles.location} role="status">
      <Icon name="MapPin" size="14" color="inherit" />
      Line {line}
    </span>
  )
}

// Both viewers share the result for this selection. Only a formatted view reads it.
function formattedSource(code: string, line?: number, column?: number) {
  return unwrap(
    atom(async () => {
      if (typeof window === 'undefined') return null
      const formatter = await import('@/wax/components/code-block/format-typescript').catch(
        () => null,
      )
      return formatter?.formatTypeScript(code, line, column) ?? null
    }),
  )
}

const original = atom(undefined)

interface Source {
  document: SourceDocument
  title: string
  location: SourceLocation | null
  revealKey: string
  formatted: ReturnType<typeof formattedSource>
}

function useSourceView(source: Source, initialPretty: boolean) {
  const [pretty, setPretty] = useState(initialPretty)
  const formatted = useAtomValue(pretty ? source.formatted : original)
  const line = formatted?.line ?? source.location?.line
  return {
    pretty,
    line,
    block: {
      code: formatted?.code ?? source.document.code,
      highlight: line ? { startLine: line, endLine: line } : null,
      revealKey: `${source.revealKey}:${formatted ? 'formatted' : 'raw'}`,
    },
    toggle: formatted === null ? undefined : () => setPretty(!pretty),
    pending: pretty && formatted === undefined,
  }
}

/**
 * The persistent, read-only accepted-source pane: one document over Wax's
 * `AnnotatedCodeBlock` for line numbers, syntax highlighting, the highlighted
 * range, and its reveal whenever `revealKey` changes. A Private Tool
 * snapshot is named; the accepted program is the pane's default and is not.
 * An explicit "no recorded location" message replaces a guessed one when the
 * selected record has a call but no mapped range.
 *
 * Show one-line programs and saved tools formatted by default. The dialog starts in the
 * current view and keeps its own setting. Copy and Download always use the original source.
 */
export function SourcePane({
  document,
  location,
  missingLocationMessage,
  revealKey,
}: {
  document: SourceDocument
  location: SourceLocation | null
  missingLocationMessage?: string
  revealKey: string
}) {
  const inspect = useActivityInspect()
  const title = document.label ?? 'Accepted source'
  const formatted = useMemo(
    () => formattedSource(document.code, location?.line, location?.column),
    [document.code, location?.line, location?.column],
  )
  const source = { document, title, formatted, location, revealKey }
  const singleLine = useMemo(() => sourceLines(document.code.trim()).length === 1, [document.code])
  // A saved tool opens formatted whenever Prettier changes it; the accepted program only when it is one line.
  const view = useSourceView(
    source,
    document.id === ACCEPTED_PROGRAM_DOCUMENT_ID ? singleLine : true,
  )
  const missing = missingLocationMessage && (
    <div className={styles.missing} role="status">
      <Icon name="MapPinOff" size="14" color="inherit" />
      <Typography.BodySmall>{missingLocationMessage}</Typography.BodySmall>
    </div>
  )
  return (
    <div className={styles.root}>
      <div className={styles.header}>
        {document.label && (
          <Typography.BodySmallStrong>{document.label}</Typography.BodySmallStrong>
        )}
        <LocationLabel line={view.line} />
        <SourceActions source={source} view={view}>
          <Dialog.Expand label={title} onExpandedChange={inspect}>
            <ExpandedSource source={source} initialPretty={view.pretty} missing={missing} />
          </Dialog.Expand>
        </SourceActions>
      </div>
      {missing}
      <AnnotatedCodeBlock {...view.block} language="typescript" followHighlight />
    </div>
  )
}

function SourceActions({
  source: { document, title },
  view,
  children,
}: {
  source: Source
  view: ReturnType<typeof useSourceView>
  children?: React.ReactNode
}) {
  return (
    <div className={styles.actions} role="group" aria-label="Source actions">
      {view.toggle && (
        <Button.IconButton
          name="Braces"
          size="22"
          variant="bare"
          ariaLabel="Pretty-print source"
          aria-pressed={view.pretty && !view.pending}
          disabled={view.pending}
          tooltipText={
            view.pending
              ? 'Formatting…'
              : view.pretty
                ? 'Show original source'
                : 'Pretty-print source'
          }
          onClick={view.toggle}
        />
      )}
      <CopyButton
        size="22"
        variant="bare"
        ariaLabel={`Copy ${title}`}
        tooltipText="Copy"
        textToCopy={document.code}
      />
      <Button.IconButton
        name="Download"
        size="22"
        variant="bare"
        ariaLabel={`Download ${title}`}
        tooltipText="Download"
        onClick={() => downloadText(document.code, document.fileName, 'text/plain')}
      />
      {children}
    </div>
  )
}

function ExpandedSource({
  source,
  initialPretty,
  missing,
}: {
  source: Source
  initialPretty: boolean
  missing: React.ReactNode
}) {
  const view = useSourceView(source, initialPretty)
  const { code } = view.block
  const [query, setQuery] = useState('')
  const [current, setCurrent] = useState(0)
  const lines = useMemo(() => lineUnits(code), [code])
  const { matches } = useMemo(() => findMatches(lines, payloadQuery(query)), [lines, query])
  // A match past the end, as after the source changes, gives way to the last one.
  const at = Math.min(current, matches.length - 1)
  /** By line number, the parts of its text each match found. */
  const marks = useMemo(() => {
    const byLine = new Map<number, Highlight[]>()
    matches.forEach(({ ranges, units: [line] }, index) => {
      const { start } = lines[line!]!
      const list = byLine.get(line! + 1) ?? []
      for (const [from, to] of ranges)
        list.push({ range: [from - start, to - start], current: index === at })
      byLine.set(line! + 1, list)
    })
    return byLine
  }, [matches, lines, at])
  const status = !query.trim()
    ? ''
    : matches.length
      ? `${at + 1} of ${matches.length}`
      : 'No matches'
  return (
    <>
      <div className={styles.header}>
        <Typography.BodySmall variant="tertiary">TypeScript</Typography.BodySmall>
        <LocationLabel line={view.line} />
        <FindControls
          label={source.title}
          query={query}
          onQueryChange={(next) => {
            setQuery(next)
            setCurrent(0)
          }}
          status={status}
          count={matches.length}
          onStep={(by) =>
            setCurrent(matches.length ? (at + by + matches.length) % matches.length : 0)
          }
        />
        <SourceActions source={source} view={view} />
      </div>
      {missing}
      <div className={styles.expandedCode}>
        <AnnotatedCodeBlock {...view.block} language="typescript" followHighlight marks={marks} />
      </div>
    </>
  )
}
