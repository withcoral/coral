import babel from 'prettier/plugins/babel'
import estree from 'prettier/plugins/estree'
import { formatWithCursor } from 'prettier/standalone'
import { PRINT_WIDTH } from './print-width'
import { LINE_TERMINATOR, sourceLines } from './lines'

/** Coral stores one-based lines and columns. Prettier takes a UTF-16 offset. */
function offsetAt(source: string, line: number, column: number) {
  let start = 0
  for (const match of source.matchAll(LINE_TERMINATOR)) {
    if (--line === 0) break
    start = match.index + match[0].length
  }
  return start + column - 1
}

export async function formatTypeScript(
  source: string,
  line?: number,
  column = 1,
  printWidth = PRINT_WIDTH,
) {
  if (source.length > 200_000 || !source.trim()) return null
  try {
    const { formatted, cursorOffset } = await formatWithCursor(source, {
      parser: 'babel-ts',
      plugins: [babel, estree],
      // Leave room for readable calls around 100 columns without rewrapping them.
      printWidth,
      cursorOffset: line === undefined ? -1 : offsetAt(source, line, column),
    })
    const code = formatted.trimEnd()
    if (code === source.trimEnd()) return null
    if (line === undefined) return { code }
    if (cursorOffset < 0) return null

    // A statement's cursor can land just before the line break Prettier inserted.
    const next = formatted.slice(cursorOffset).search(/\S/)
    const end = cursorOffset + Math.max(0, next)
    return { code, line: sourceLines(code.slice(0, end)).length }
  } catch {
    // Invalid or unsupported TypeScript stays readable in the original view.
    return null
  }
}
