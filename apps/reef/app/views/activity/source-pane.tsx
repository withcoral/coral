import { useMemo, useState } from 'react'
import { downloadText } from '@/wax/utils/download'
import { payloadQuery } from '@/wax/utils/filter-query'
import * as Button from '@/wax/components/button'
import { CopyButton } from '@/wax/components/button/copy-button'
import { formatTypeScript, type FormattedTypeScript } from '@/wax/components/code-block'
import { AnnotatedCodeBlock } from '@/wax/components/code-block/annotated-code-block'
import * as Dialog from '@/wax/components/dialog'
import { FindControls } from '@/wax/components/find-controls'
import type { Highlight } from '@/wax/components/highlighted-matches'
import { Icon } from '@/wax/components/icon'
import { findMatches, lineUnits } from '@/wax/components/payload-viewer/payload-search'
import { SegmentedControl } from '@/wax/components/segmented-control'
import { Typography } from '@/wax/components/typography'
import { useActivityInspect } from './live'
import type { SourceDocument, SourceHighlight } from './source-location'
import * as styles from './source-pane.css'

type ViewMode = 'raw' | 'formatted'

const VIEW_OPTIONS = [
  { value: 'raw', label: 'Raw' },
  { value: 'formatted', label: 'Formatted' },
] as const

interface CachedFormat {
  source: string
  result: FormattedTypeScript
}

function mapHighlight(
  highlight: SourceHighlight | null,
  column: number | undefined,
  formatted: FormattedTypeScript | null,
): SourceHighlight | null {
  if (!highlight || !formatted) return highlight
  const startLine = formatted.mapLine(highlight.startLine, column ?? 1)
  const endLine =
    highlight.endLine === highlight.startLine ? startLine : formatted.mapLine(highlight.endLine, 1)
  return { startLine, endLine }
}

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
 * Opens in Raw view showing Coral's exact retained source. Choosing Formatted
 * pretty-prints the document on demand via Prettier standalone and maps the
 * highlighted line onto the formatted view. Copy and Download always take the
 * document exactly as Coral retained it. Expand opens it in a tall dialog at
 * the same range, with Find over every line, and live mode holds the record
 * meanwhile.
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
  const title = document.label ?? 'Accepted source'
  const inspect = useActivityInspect()
  const [mode, setMode] = useState<ViewMode>('raw')
  const [cached, setCached] = useState<CachedFormat | null>(null)
  const [formattingSource, setFormattingSource] = useState<string | null>(null)

  const formatting = formattingSource === document.code
  const activeFormatted =
    mode === 'formatted' && cached?.source === document.code ? cached.result : null
  const effectiveMode: ViewMode = activeFormatted ? 'formatted' : 'raw'
  const displayedCode = activeFormatted ? activeFormatted.code : document.code
  const displayedHighlight = useMemo(
    () => mapHighlight(highlight, column, activeFormatted),
    [highlight, column, activeFormatted],
  )
  const viewRevealKey = `${revealKey}:${effectiveMode}`

  const handleModeChange = async (next: ViewMode) => {
    if (next === 'raw') {
      setMode('raw')
      return
    }
    if (cached?.source === document.code) {
      setMode('formatted')
      return
    }
    const target = document.code
    setFormattingSource(target)
    try {
      const result = await formatTypeScript(target)
      setCached({ source: target, result })
      setMode('formatted')
    } finally {
      setFormattingSource((current) => (current === target ? null : current))
    }
  }

  const actions = (expand?: React.ReactNode) => (
    <div className={styles.actions} role="group" aria-label="Source actions">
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
        <LocationLabel highlight={displayedHighlight} />
        <div className={styles.controls}>
          {document.code.trim().length > 0 && (
            <SegmentedControl
              label="View"
              size="small"
              options={VIEW_OPTIONS}
              value={effectiveMode}
              disabled={formatting}
              onChange={(next) => {
                void handleModeChange(next)
              }}
            />
          )}
          {actions(
            <Dialog.Expand label={title} onExpandedChange={inspect}>
              <ExpandedSource
                label={title}
                rawCode={document.code}
                initialCached={cached}
                initialMode={effectiveMode}
                highlight={highlight}
                column={column}
                revealKey={revealKey}
                actions={actions()}
                missing={missing}
              />
            </Dialog.Expand>,
          )}
        </div>
      </div>
      {missing}
      <AnnotatedCodeBlock
        code={displayedCode}
        language="typescript"
        highlight={displayedHighlight}
        followHighlight
        revealKey={viewRevealKey}
      />
    </div>
  )
}

/** The source expanded: its language, location, view toggle, Find, actions, then code. */
function ExpandedSource({
  label,
  rawCode,
  initialCached,
  initialMode,
  highlight,
  column,
  revealKey,
  actions,
  missing,
}: {
  label: string
  rawCode: string
  initialCached: CachedFormat | null
  initialMode: ViewMode
  highlight: SourceHighlight | null
  column?: number
  revealKey: string
  actions: React.ReactNode
  missing: React.ReactNode
}) {
  const [mode, setMode] = useState<ViewMode>(initialMode)
  const [cached, setCached] = useState<CachedFormat | null>(initialCached)
  const [formattingSource, setFormattingSource] = useState<string | null>(null)
  const [query, setQuery] = useState('')
  const [current, setCurrent] = useState(0)

  const formatting = formattingSource === rawCode
  const activeFormatted = mode === 'formatted' && cached?.source === rawCode ? cached.result : null
  const effectiveMode: ViewMode = activeFormatted ? 'formatted' : 'raw'
  const code = activeFormatted ? activeFormatted.code : rawCode
  const displayedHighlight = useMemo(
    () => mapHighlight(highlight, column, activeFormatted),
    [highlight, column, activeFormatted],
  )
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

  const handleModeChange = async (next: ViewMode) => {
    if (next === 'raw') {
      setMode('raw')
      setCurrent(0)
      return
    }
    if (cached?.source === rawCode) {
      setMode('formatted')
      setCurrent(0)
      return
    }
    const target = rawCode
    setFormattingSource(target)
    try {
      const result = await formatTypeScript(target)
      setCached({ source: target, result })
      setMode('formatted')
      setCurrent(0)
    } finally {
      setFormattingSource((prev) => (prev === target ? null : prev))
    }
  }

  return (
    <>
      <div className={styles.header}>
        <Typography.BodySmall variant="tertiary">TypeScript</Typography.BodySmall>
        <LocationLabel highlight={displayedHighlight} />
        {rawCode.trim().length > 0 && (
          <SegmentedControl
            label="View"
            size="small"
            options={VIEW_OPTIONS}
            value={effectiveMode}
            disabled={formatting}
            onChange={(next) => {
              void handleModeChange(next)
            }}
          />
        )}
        <FindControls
          label={label}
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
        <div className={styles.controls}>{actions}</div>
      </div>
      {missing}
      <div className={styles.expandedCode}>
        <AnnotatedCodeBlock
          code={code}
          language="typescript"
          highlight={displayedHighlight}
          followHighlight
          revealKey={`${revealKey}:${effectiveMode}`}
          marks={marks}
        />
      </div>
    </>
  )
}
