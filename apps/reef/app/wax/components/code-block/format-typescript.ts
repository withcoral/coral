import { useCallback, useSyncExternalStore } from 'react'
import type { SyntaxNode } from '@lezer/common'
import { parser as javascript } from '@lezer/javascript'
import { LINE_TERMINATOR } from './lines'

const TS_PARSER = javascript.configure({ dialect: 'ts' })

/** Past this size, skip formatting so an outsized program cannot stall the browser. */
const MAX_FORMAT_LENGTH = 200_000
/** Keeps already-clean ~100-column programs from rewrapping while breaking minified calls. */
const PRINT_WIDTH = 120
const MAX_CACHE_ENTRIES = 50
const WRAP_PREFIX = 'async function __coral__() {\n'
const WRAP_SUFFIX = '\n}\n'

/**
 * Tokens Prettier never drops or reorders (unlike parens, semicolons, trailing commas,
 * or quote style). Aligning these between retained and formatted source maps any recorded
 * `(line, column)` position onto its formatted line synchronously.
 */
const ANCHOR_TOKENS = new Set([
  'VariableName',
  'VariableDefinition',
  'PropertyName',
  'PropertyDefinition',
  'PrivatePropertyName',
  'PrivatePropertyDefinition',
  'TypeName',
  'TypeDefinition',
  'Number',
  'BooleanLiteral',
  'String',
  'TemplateString',
  'RegExp',
  'LineComment',
  'BlockComment',
  'Label',
  'this',
  'super',
  'null',
  'return',
  'await',
  'throw',
  'const',
  'let',
  'var',
  'if',
  'else',
  'for',
  'while',
  'do',
  'switch',
  'case',
  'default',
  'try',
  'catch',
  'finally',
  'function',
  'class',
  'new',
  'import',
  'export',
  'async',
  'yield',
  'break',
  'continue',
])

const ATOMIC_ANCHORS = new Set([
  'String',
  'TemplateString',
  'RegExp',
  'LineComment',
  'BlockComment',
])

export interface FormattedTypeScript {
  /** The Prettier-formatted source, or the original source when unchanged or unformattable. */
  code: string
  /** Whether formatting changed the source text. */
  changed: boolean
  /**
   * Maps a 1-based `(line, column)` position in the original source (UTF-16 code units)
   * to its 1-based line number in `code`.
   */
  mapLine: (line: number, column: number) => number
}

interface Anchor {
  kind: string
  from: number
  to: number
  startLine: number
  endLine: number
}

let prettierLoader: Promise<{
  format: typeof import('prettier/standalone').format
  plugins: import('prettier').Plugin[]
}> | null = null

function loadPrettier() {
  prettierLoader ??= Promise.all([
    import('prettier/standalone'),
    import('prettier/plugins/typescript'),
    import('prettier/plugins/estree'),
  ]).then(([standalone, typescript, estree]) => ({
    format: standalone.format,
    plugins: [typescript.default, estree.default],
  }))
  return prettierLoader
}

/**
 * Lazy-loads Prettier standalone and pretty-prints TypeScript on demand.
 * Bare top-level `return` program bodies (such as `return (await coral.addProvider(...))`)
 * are wrapped in a synthetic async function for Prettier's parser and unwrapped afterward.
 * Invalid or outsized source is returned unchanged.
 */
export async function formatTypeScript(source: string): Promise<FormattedTypeScript> {
  const unchanged = (): FormattedTypeScript => ({
    code: source,
    changed: false,
    mapLine: (line) => line,
  })
  if (source.length === 0 || source.length > MAX_FORMAT_LENGTH || !source.trim()) {
    return unchanged()
  }

  const { format, plugins } = await loadPrettier()
  const options = {
    parser: 'typescript' as const,
    plugins,
    printWidth: PRINT_WIDTH,
    tabWidth: 2,
  }

  let formatted: string
  try {
    formatted = (await format(source, options)).trimEnd()
  } catch {
    try {
      const wrapped = await format(`${WRAP_PREFIX}${source}${WRAP_SUFFIX}`, options)
      const lines = wrapped.trimEnd().split('\n')
      if (lines.length < 2) return unchanged()
      formatted = lines
        .slice(1, -1)
        .map((line) => (line.startsWith('  ') ? line.slice(2) : line))
        .join('\n')
    } catch {
      return unchanged()
    }
  }

  if (formatted === source) return unchanged()

  const origLineStarts = computeLineStarts(source)
  const fmtLineStarts = computeLineStarts(formatted)
  const origAnchors = collectAnchors(source, origLineStarts)
  const fmtAnchors = collectAnchors(formatted, fmtLineStarts)
  const mappedLines = alignAnchors(origAnchors, fmtAnchors)

  return {
    code: formatted,
    changed: true,
    mapLine: (line, column) =>
      mapOriginalPosition(source, origLineStarts, origAnchors, mappedLines, line, column),
  }
}

const formattedCache = new Map<string, FormattedTypeScript>()
const inFlight = new Map<string, Set<() => void>>()

function getCachedFormatted(source: string): FormattedTypeScript | null {
  return formattedCache.get(source) ?? null
}

function subscribeFormatted(source: string, listener: () => void): () => void {
  if (formattedCache.has(source)) return () => {}
  let listeners = inFlight.get(source)
  if (!listeners) {
    listeners = new Set()
    inFlight.set(source, listeners)
    void formatTypeScript(source).then((result) => {
      if (formattedCache.size >= MAX_CACHE_ENTRIES) {
        const oldest = formattedCache.keys().next().value
        if (oldest !== undefined) formattedCache.delete(oldest)
      }
      formattedCache.set(source, result)
      const waiting = inFlight.get(source)
      inFlight.delete(source)
      waiting?.forEach((notify) => notify())
    })
  }
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

const noopSubscribe = () => () => {}
const nullSnapshot = () => null

/**
 * Formats TypeScript asynchronously in the browser via Prettier standalone and caches
 * the result across renders and dialogs. Returns `null` during SSR and until the first
 * lazy format finishes, so hydration matches the server render with no effect hooks.
 */
export function useFormattedTypeScript(
  source: string,
  enabled: boolean,
): FormattedTypeScript | null {
  const subscribe = useCallback(
    (onStoreChange: () => void) =>
      enabled ? subscribeFormatted(source, onStoreChange) : noopSubscribe(),
    [source, enabled],
  )
  const getSnapshot = useCallback(
    () => (enabled ? getCachedFormatted(source) : null),
    [source, enabled],
  )
  return useSyncExternalStore(subscribe, getSnapshot, nullSnapshot)
}

function collectAnchors(code: string, lineStarts: number[]): Anchor[] {
  const anchors: Anchor[] = []
  const walk = (node: SyntaxNode) => {
    if (ANCHOR_TOKENS.has(node.name)) {
      anchors.push({
        kind: node.name,
        from: node.from,
        to: node.to,
        startLine: findLine(lineStarts, node.from),
        endLine: findLine(lineStarts, Math.max(node.from, node.to - 1)),
      })
      if (ATOMIC_ANCHORS.has(node.name)) return
    }
    for (let child = node.firstChild; child; child = child.nextSibling) {
      walk(child)
    }
  }
  walk(TS_PARSER.parse(code).topNode)
  return anchors
}

function alignAnchors(orig: Anchor[], fmt: Anchor[]): { startLine: number; endLine: number }[] {
  if (orig.length === fmt.length) {
    return fmt.map(({ startLine, endLine }) => ({ startLine, endLine }))
  }
  // Greedy forward match by token kind when Prettier drops/synthesizes a minor token.
  const mapped: { startLine: number; endLine: number }[] = []
  let j = 0
  for (let i = 0; i < orig.length; i++) {
    const kind = orig[i]!.kind
    let found = -1
    for (let k = j; k < fmt.length && k < j + 8; k++) {
      if (fmt[k]!.kind === kind) {
        found = k
        break
      }
    }
    if (found >= 0) {
      mapped.push({ startLine: fmt[found]!.startLine, endLine: fmt[found]!.endLine })
      j = found + 1
    } else {
      const fallback = fmt[Math.min(j, fmt.length - 1)]
      mapped.push(
        fallback
          ? { startLine: fallback.startLine, endLine: fallback.endLine }
          : { startLine: orig[i]!.startLine, endLine: orig[i]!.endLine },
      )
    }
  }
  return mapped
}

function computeLineStarts(source: string): number[] {
  const starts = [0]
  for (const match of source.matchAll(LINE_TERMINATOR)) {
    starts.push(match.index + match[0].length)
  }
  return starts
}

function findLine(lineStarts: number[], offset: number): number {
  let low = 0
  let high = lineStarts.length - 1
  while (low < high) {
    const mid = (low + high + 1) >> 1
    if (lineStarts[mid]! <= offset) low = mid
    else high = mid - 1
  }
  return low + 1
}

function mapOriginalPosition(
  source: string,
  lineStarts: number[],
  anchors: Anchor[],
  mapped: { startLine: number; endLine: number }[],
  line: number,
  column: number,
): number {
  if (anchors.length === 0) return line
  const clampedLine = Math.min(Math.max(1, line), lineStarts.length)
  const offset = lineStarts[clampedLine - 1]! + Math.max(0, column - 1)

  let low = 0
  let high = anchors.length
  while (low < high) {
    const mid = (low + high) >> 1
    if (anchors[mid]!.to <= offset) low = mid + 1
    else high = mid
  }

  const at = anchors[low]
  if (at && offset >= at.from && offset < at.to) {
    const target = mapped[low]!
    if (target.startLine === target.endLine) return target.startLine
    let extra = 0
    for (const _ of source.slice(at.from, offset).matchAll(LINE_TERMINATOR)) extra++
    return Math.min(target.endLine, target.startLine + extra)
  }

  if (at && at.startLine === clampedLine) return mapped[low]!.startLine
  const prev = anchors[low - 1]
  if (prev && prev.endLine === clampedLine) return mapped[low - 1]!.endLine
  return mapped[low]?.startLine ?? mapped[low - 1]?.endLine ?? 1
}
