import { useMemo, useState } from 'react'
import { downloadText } from '@/wax/utils/download'
import { payloadQuery } from '@/wax/utils/filter-query'
import * as Button from '@/wax/components/button'
import { CopyButton } from '@/wax/components/button/copy-button'
import { sourceLines, useFormattedTypeScript } from '@/wax/components/code-block'
import { AnnotatedCodeBlock } from '@/wax/components/code-block/annotated-code-block'
import * as Dialog from '@/wax/components/dialog'
import { FindControls } from '@/wax/components/find-controls'
import type { Highlight } from '@/wax/components/highlighted-matches'
import { Icon } from '@/wax/components/icon'
import { findMatches, lineUnits } from '@/wax/components/payload-viewer/payload-search'
import { Typography } from '@/wax/components/typography'
import { useActivityInspect } from './live'
import type { SourceDocument, SourceHighlight } from './source-location'
import * as styles from './source-pane.css'

function LocationLabel({ highlight }: { highlight: SourceHighlight | null }) {
  if (!highlight) return null
  // The highlighted line in words, so it is not told by color alone.
  return (
    <span className={styles.location} role="status">
      <Icon name="MapPin" size="14" color="inherit" />
      {highlight.startLine === highlight.endLine
        ? `Line ${highlight.startLine}`
        : `Lines ${highlight.startLine}–${highlight.endLine}`}
    </span>
  )
}

/**
 * The persistent, read-only accepted-source pane: one document over Wax's
 * `AnnotatedCodeBlock` for line numbers, syntax highlighting, the highlighted
 * range, and its reveal whenever `revealKey` changes. A Private Tool
 * snapshot is named; the accepted program is the pane's default and is not.
 * An explicit "no recorded location" message replaces a guessed one when the
 * selected record has a call but no mapped range.
 *
 * Show one-line programs formatted by default. The dialog starts in the current view and
 * keeps its own setting. Copy and Download always use the original source.
 */
export function SourcePane({
  document,
  highlight,
  column,
  missingLocationMessage,
  revealKey,
}: {
  document: SourceDocument
  highlight: SourceHighlight | null
  /** 1-based UTF-16 column of `highlight` in the retained source. */
  column?: number
  missingLocationMessage?: string
  revealKey: string
}) {
  const inspect = useActivityInspect()
  const formatted = useFormattedTypeScript(document.code, highlight?.startLine, column)
  const source = { document, formatted, highlight, revealKey }
  const singleLine = useMemo(() => sourceLines(document.code.trim()).length === 1, [document.code])
  const view = useSourceView(source, singleLine)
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
        <LocationLabel highlight={view.highlight} />
        {view.actions(
          <Dialog.Expand label={view.title} onExpandedChange={inspect}>
            <ExpandedSource source={source} initialPretty={view.pretty} missing={missing} />
          </Dialog.Expand>,
        )}
      </div>
      {missing}
      <AnnotatedCodeBlock
        code={view.code}
        language="typescript"
        highlight={view.highlight}
        followHighlight
        revealKey={view.revealKey}
      />
    </div>
  )
}

interface SourceView {
  document: SourceDocument
  formatted: ReturnType<typeof useFormattedTypeScript>
  highlight: SourceHighlight | null
  revealKey: string
}

function useSourceView(
  { document, formatted, highlight, revealKey }: SourceView,
  initialPretty: boolean,
) {
  const title = document.label ?? 'Accepted source'
  const [pretty, setPretty] = useState(initialPretty)
  const active = pretty ? formatted : null
  const code = active?.code ?? document.code
  const displayedHighlight = active?.line
    ? { startLine: active.line, endLine: active.line }
    : highlight
  const viewRevealKey = `${revealKey}:${active ? 'formatted' : 'raw'}`

  const actions = (expand?: React.ReactNode) => (
    <div className={styles.actions} role="group" aria-label="Source actions">
      {formatted && (
        <Button.IconButton
          name="Braces"
          size="22"
          variant="bare"
          ariaLabel="Pretty-print source"
          aria-pressed={pretty}
          tooltipText={pretty ? 'Show original source' : 'Pretty-print source'}
          onClick={() => setPretty((value) => !value)}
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
      {expand}
    </div>
  )
  return { title, pretty, code, highlight: displayedHighlight, revealKey: viewRevealKey, actions }
}

function ExpandedSource({
  source,
  initialPretty,
  missing,
}: {
  source: SourceView
  initialPretty: boolean
  missing: React.ReactNode
}) {
  const { title, code, highlight, revealKey, actions } = useSourceView(source, initialPretty)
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
        <LocationLabel highlight={highlight} />
        <FindControls
          label={title}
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
        {actions()}
      </div>
      {missing}
      <div className={styles.expandedCode}>
        <AnnotatedCodeBlock
          code={code}
          language="typescript"
          highlight={highlight}
          followHighlight
          revealKey={revealKey}
          marks={marks}
        />
      </div>
    </>
  )
}
