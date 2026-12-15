import { parser as javascript } from '@lezer/javascript'
import type { SyntaxNode } from '@lezer/common'
import { LINE_TERMINATOR } from './lines'

const TS_PARSER = javascript.configure({ dialect: 'ts' })

/** Past this size, source stays verbatim so an outsized program cannot stall a render. */
const MAX_FORMAT_LENGTH = 200_000
/** Soft column budget for breaking inline objects, arrays, argument and parameter lists. */
const MAX_LINE_WIDTH = 120
/** Multi-property objects break past this width when nested in a broken container or minified. */
const NESTED_OBJECT_BREAK_WIDTH = 40

/** Statements whose single-statement body may sit indented on the following line. */
const SINGLE_BODY_STATEMENTS = new Set([
  'IfStatement',
  'ForStatement',
  'WhileStatement',
  'WithStatement',
])
/** Bound indentation depth, matching `formatJson`, never the evidence itself. */
const MAX_INDENT_DEPTH = 40

/** Nodes emitted as exact slices without changing internal whitespace. */
const ATOMIC_NODES = new Set(['String', 'TemplateString', 'RegExp', 'LineComment', 'BlockComment'])

/** Brace-delimited statement/member bodies that always break when non-empty. */
const BLOCK_CONTAINERS = new Set(['Block', 'ClassBody', 'EnumBody'])

/** Brace-delimited comma/semicolon lists that keep spaces inside `{ ... }` when inline. */
const BRACE_LISTS = new Set([
  'ObjectExpression',
  'ObjectPattern',
  'ObjectType',
  'ImportGroup',
  'ExportGroup',
])

/** Bracket-delimited comma lists (`[...]`). */
const BRACKET_LISTS = new Set(['ArrayExpression', 'ArrayPattern', 'TupleType'])

/** Paren-delimited comma lists that may break onto multiple lines. */
const PAREN_LISTS = new Set(['ArgList', 'ParamList'])

/** Container types whose presence inside an object/array forces the outer container to break. */
const NESTED_BREAK_NODES = new Set([
  'ObjectExpression',
  'ObjectType',
  'ArrayExpression',
  'TupleType',
  'Block',
  'ArrowFunction',
  'FunctionExpression',
  'ClassExpression',
  'LineComment',
])

/** Symbolic unary operators that stay glued to their operand. */
const GLUED_UNARY_OPS = new Set(['!', '~', '+', '-', '++', '--'])

/** Keywords that take a single space before `(`. */
const SPACE_BEFORE_PAREN_KEYWORDS = new Set([
  'if',
  'for',
  'while',
  'switch',
  'catch',
  'with',
  'return',
  'throw',
  'await',
  'yield',
  'typeof',
  'void',
  'delete',
  'case',
  'of',
  'in',
  'new',
  'export',
  'default',
  'else',
  'extends',
  'implements',
  'as',
  'satisfies',
  'from',
])

/** Binary and assignment operators that take spaces on both sides. */
const BINARY_OP_NODES = new Set([
  'Equals',
  'ArithOp',
  'LogicOp',
  'BitOp',
  'CompareOp',
  'UpdateOp',
  'Arrow',
  'in',
  'instanceof',
  'of',
  'as',
  'satisfies',
  'extends',
  'implements',
])

export interface FormattedTypeScript {
  /** The pretty-printed source, or the original source when unchanged or unformattable. */
  code: string
  /** Whether formatting changed the source text. */
  changed: boolean
  /**
   * Maps a 1-based `(line, column)` position in the original source (UTF-16 code units)
   * to its 1-based line number in `code`.
   */
  mapLine: (line: number, column: number) => number
}

interface Segment {
  origFrom: number
  origTo: number
  startLine: number
  endLine: number
}

interface ListItem {
  nodes: SyntaxNode[]
  trailingComment: SyntaxNode | null
  separator: SyntaxNode | null
}

/**
 * Pretty-print TypeScript by changing whitespace only, never rewriting, dropping,
 * or synthesizing tokens. Exact numbers, duplicate keys, escapes, quotes, semicolons,
 * and comments stay verbatim. Code with syntax errors or past `MAX_FORMAT_LENGTH` is
 * returned unchanged.
 */
export function formatTypeScript(source: string): FormattedTypeScript {
  const unchanged = (): FormattedTypeScript => ({
    code: source,
    changed: false,
    mapLine: (line) => line,
  })
  if (source.length === 0 || source.length > MAX_FORMAT_LENGTH || !source.trim()) {
    return unchanged()
  }

  const tree = TS_PARSER.parse(source)
  if (hasSyntaxError(tree.topNode)) return unchanged()

  const lineStarts = computeLineStarts(source)
  const lineOfOffset = (offset: number) => findLine(lineStarts, offset)

  const out: string[] = []
  const segments: Segment[] = []
  let currentLine = 1
  let column = 0
  let lastOrigPos = 0

  const pushWhitespace = (ws: string) => {
    if (!ws) return
    out.push(ws)
    let nl = -1
    for (let i = 0; i < ws.length; i++) {
      if (ws[i] === '\n') {
        currentLine++
        nl = i
      }
    }
    column = nl >= 0 ? ws.length - nl - 1 : column + ws.length
  }

  const newline = (depth: number, blankLine = false) => {
    const indent = indentOf(depth)
    pushWhitespace((blankLine ? '\n\n' : '\n') + indent)
  }

  const emitSlice = (from: number, to: number) => {
    if (to <= from) return
    const text = source.slice(from, to)
    const startLine = currentLine
    let lastBreakEnd = -1
    for (const match of text.matchAll(LINE_TERMINATOR)) {
      currentLine++
      lastBreakEnd = match.index + match[0].length
    }
    const endLine = currentLine
    column = lastBreakEnd >= 0 ? text.length - lastBreakEnd : column + text.length
    out.push(text)
    segments.push({ origFrom: from, origTo: to, startLine, endLine })
    if (to > lastOrigPos) lastOrigPos = to
  }

  const emitGapIfNonWhitespace = (from: number, to: number) => {
    if (to <= from) return
    const gap = source.slice(from, to)
    if (!gap.trim()) return
    const trimmedStart = from + (gap.length - gap.trimStart().length)
    const trimmedEnd = to - (gap.length - gap.trimEnd().length)
    emitSlice(trimmedStart, trimmedEnd)
  }

  const hadBlankLineBetween = (prevTo: number, nextFrom: number): boolean => {
    if (nextFrom <= prevTo) return false
    const gap = source.slice(prevTo, nextFrom)
    let newlines = 0
    for (const _ of gap.matchAll(LINE_TERMINATOR)) {
      newlines++
      if (newlines >= 2) return true
    }
    return false
  }

  const hadNewlineBetween = (prevTo: number, nextFrom: number): boolean => {
    if (nextFrom <= prevTo) return false
    LINE_TERMINATOR.lastIndex = 0
    return LINE_TERMINATOR.test(source.slice(prevTo, nextFrom))
  }

  /** Estimate single-line rendered width of a node, returning Infinity if it must break. */
  const flatWidth = (node: SyntaxNode, budget = MAX_LINE_WIDTH + 1): number => {
    if (node.name === 'LineComment') return Infinity
    if (ATOMIC_NODES.has(node.name)) {
      const text = source.slice(node.from, node.to)
      LINE_TERMINATOR.lastIndex = 0
      if (LINE_TERMINATOR.test(text)) return Infinity
      return text.length
    }
    const children = childrenOf(node)
    if (children.length === 0) return node.to - node.from
    if (BLOCK_CONTAINERS.has(node.name) || node.name === 'SwitchBody') {
      return children.length <= 2 ? 2 : Infinity
    }
    let width = BRACE_LISTS.has(node.name) && children.length > 2 ? 2 : 0
    let prev: SyntaxNode | null = null
    for (let i = 0; i < children.length; i++) {
      const child = children[i]!
      if (prev) {
        if (needsSpaceBetween(node, prev, child, source)) width += 1
      }
      const childWidth = flatWidth(child, budget - width)
      if (!Number.isFinite(childWidth)) return Infinity
      width += childWidth
      if (width > budget) return width
      prev = child
    }
    return width
  }

  const emitStatementList = (nodes: SyntaxNode[], depth: number, inSwitch = false) => {
    let prev: SyntaxNode | null = null
    for (let i = 0; i < nodes.length; i++) {
      const child = nodes[i]!
      const isCaseLabel = inSwitch && (child.name === 'CaseLabel' || child.name === 'DefaultLabel')
      const itemDepth = inSwitch && !isCaseLabel ? depth + 1 : depth
      const isTrailingComment =
        prev !== null &&
        (child.name === 'LineComment' || child.name === 'BlockComment') &&
        lineOfOffset(prev.to) === lineOfOffset(child.from)

      if (prev === null) {
        if (currentLine > 1 || column > 0) {
          newline(itemDepth)
        }
      } else if (isTrailingComment) {
        pushWhitespace(' ')
      } else {
        newline(itemDepth, hadBlankLineBetween(prev.to, child.from))
      }

      formatNode(child, itemDepth)
      prev = child
    }
  }

  const groupListItems = (inner: SyntaxNode[], allowSemicolonSeparator: boolean): ListItem[] => {
    const items: ListItem[] = []
    let currentNodes: SyntaxNode[] = []

    const flush = (separator: SyntaxNode | null, trailingComment: SyntaxNode | null) => {
      if (currentNodes.length === 0 && !separator && !trailingComment) return
      items.push({ nodes: currentNodes, separator, trailingComment })
      currentNodes = []
    }

    for (let i = 0; i < inner.length; i++) {
      const node = inner[i]!
      const isSeparator = node.name === ',' || (allowSemicolonSeparator && node.name === ';')
      if (isSeparator) {
        const next = inner[i + 1]
        let trailingComment: SyntaxNode | null = null
        if (
          next &&
          (next.name === 'LineComment' || next.name === 'BlockComment') &&
          lineOfOffset(node.to) === lineOfOffset(next.from)
        ) {
          trailingComment = next
          i++
        }
        flush(node, trailingComment)
      } else if (
        (node.name === 'LineComment' || node.name === 'BlockComment') &&
        currentNodes.length === 0
      ) {
        items.push({ nodes: [node], separator: null, trailingComment: null })
      } else if (
        (node.name === 'LineComment' || node.name === 'BlockComment') &&
        lineOfOffset(currentNodes.at(-1)!.to) === lineOfOffset(node.from) &&
        i + 1 === inner.length
      ) {
        flush(null, node)
      } else {
        currentNodes.push(node)
      }
    }
    flush(null, null)
    return items
  }

  const formatDelimitedList = (
    node: SyntaxNode,
    children: SyntaxNode[],
    depth: number,
    options: {
      spaceInsideWhenInline: boolean
      allowSemicolonSeparator: boolean
      breakOnNested: boolean
      hugSingleContainer: boolean
    },
    insideBrokenContainer: boolean,
  ) => {
    const open = children[0]!
    const close = children.at(-1)!
    const inner = children.slice(1, -1)

    if (inner.length === 0) {
      emitSlice(open.from, open.to)
      emitSlice(close.from, close.to)
      return
    }

    const items = groupListItems(inner, options.allowSemicolonSeparator)

    // Check if the original source already broke between the delimiters and items.
    let originallyBroken = hadNewlineBetween(open.to, inner[0]!.from)
    if (!originallyBroken) {
      originallyBroken = hadNewlineBetween(inner.at(-1)!.to, close.from)
    }
    if (!originallyBroken) {
      for (let i = 1; i < items.length; i++) {
        const prevItem = items[i - 1]!
        const prevEnd =
          prevItem.trailingComment?.to ?? prevItem.separator?.to ?? prevItem.nodes.at(-1)!.to
        const nextStart = items[i]!.nodes[0]?.from ?? items[i]!.separator!.from
        if (hadNewlineBetween(prevEnd, nextStart)) {
          originallyBroken = true
          break
        }
      }
    }

    const hasComment = inner.some(
      (child) => child.name === 'LineComment' || child.name === 'BlockComment',
    )
    const hasNested = options.breakOnNested && containsNestedBreak(node, node)

    // For calls like `coral.addProvider({ ... })`, hug the single object/array/function
    // argument directly against `(` and `)` instead of indenting an extra level.
    const singleItem = items.length === 1 && !hasComment && !originallyBroken
    const canHugSingle =
      options.hugSingleContainer &&
      singleItem &&
      items[0]!.nodes.length === 1 &&
      !items[0]!.separator &&
      NESTED_BREAK_NODES.has(items[0]!.nodes[0]!.name)

    const estimated = flatWidth(node)
    const isObjectList = node.name === 'ObjectExpression' || node.name === 'ObjectType'
    const compactObject =
      isObjectList && items.length >= 2 && isCompactDelimited(source, open.to, close.from)
    const nestedMultiPropertyObject =
      isObjectList &&
      items.length >= 2 &&
      estimated > NESTED_OBJECT_BREAK_WIDTH &&
      (insideBrokenContainer || compactObject)
    const shouldBreak =
      !canHugSingle &&
      (originallyBroken ||
        hasComment ||
        hasNested ||
        nestedMultiPropertyObject ||
        !Number.isFinite(estimated) ||
        column + estimated > MAX_LINE_WIDTH)

    if (!shouldBreak) {
      emitSlice(open.from, open.to)
      if (options.spaceInsideWhenInline) pushWhitespace(' ')
      for (let i = 0; i < items.length; i++) {
        const item = items[i]!
        if (i > 0) pushWhitespace(' ')
        formatSequence(node, item.nodes, depth, insideBrokenContainer)
        if (item.separator) emitSlice(item.separator.from, item.separator.to)
      }
      if (options.spaceInsideWhenInline) pushWhitespace(' ')
      emitSlice(close.from, close.to)
      return
    }

    emitSlice(open.from, open.to)
    const itemDepth = depth + 1
    let prevEnd = open.to
    for (let i = 0; i < items.length; i++) {
      const item = items[i]!
      const itemStart = item.nodes[0]?.from ?? item.separator!.from
      newline(itemDepth, i > 0 && hadBlankLineBetween(prevEnd, itemStart))
      formatSequence(node, item.nodes, itemDepth, true)
      if (item.separator) emitSlice(item.separator.from, item.separator.to)
      if (item.trailingComment) {
        pushWhitespace(' ')
        emitSlice(item.trailingComment.from, item.trailingComment.to)
      }
      prevEnd = item.trailingComment?.to ?? item.separator?.to ?? item.nodes.at(-1)!.to
    }
    newline(depth)
    emitSlice(close.from, close.to)
  }

  const formatSequence = (
    parent: SyntaxNode,
    nodes: SyntaxNode[],
    depth: number,
    insideBrokenContainer = false,
  ) => {
    let prev: SyntaxNode | null = null
    for (let i = 0; i < nodes.length; i++) {
      const child = nodes[i]!
      if (prev) {
        emitGapIfNonWhitespace(prev.to, child.from)
        const preservedChainBreak =
          hadNewlineBetween(prev.to, child.from) &&
          (child.name === '.' ||
            child.name === '?.' ||
            (parent.name === 'BinaryExpression' && BINARY_OP_NODES.has(child.name)) ||
            (parent.name === 'ConditionalExpression' &&
              (child.name === '?' || child.name === ':')) ||
            (SINGLE_BODY_STATEMENTS.has(parent.name) &&
              child.name !== 'Block' &&
              child.name !== 'else' &&
              (prev.name === 'ParenthesizedExpression' ||
                prev.name === 'ForSpec' ||
                prev.name === 'ForInSpec' ||
                prev.name === 'ForOfSpec' ||
                prev.name === 'else')))

        if (child.name === 'LineComment' && hadNewlineBetween(prev.to, child.from)) {
          newline(depth, hadBlankLineBetween(prev.to, child.from))
        } else if (prev.name === 'LineComment') {
          newline(depth)
        } else if (preservedChainBreak) {
          newline(depth + 1)
        } else if (needsSpaceBetween(parent, prev, child, source)) {
          pushWhitespace(' ')
        }
      }
      formatNode(child, depth, insideBrokenContainer)
      prev = child
    }
  }

  const formatNode = (node: SyntaxNode, depth: number, insideBrokenContainer = false) => {
    if (ATOMIC_NODES.has(node.name)) {
      emitSlice(node.from, node.to)
      return
    }
    const children = childrenOf(node)
    if (children.length === 0) {
      emitSlice(node.from, node.to)
      return
    }

    if (node.name === 'Script') {
      emitStatementList(children, depth)
      return
    }

    if (BLOCK_CONTAINERS.has(node.name) || node.name === 'SwitchBody') {
      const open = children[0]!
      const close = children.at(-1)!
      const inner = children.slice(1, -1)
      emitSlice(open.from, open.to)
      if (inner.length > 0) {
        emitStatementList(inner, depth + 1, node.name === 'SwitchBody')
        newline(depth)
      }
      emitSlice(close.from, close.to)
      return
    }

    if (BRACE_LISTS.has(node.name)) {
      formatDelimitedList(
        node,
        children,
        depth,
        {
          spaceInsideWhenInline: true,
          allowSemicolonSeparator: node.name === 'ObjectType',
          breakOnNested: node.name === 'ObjectExpression' || node.name === 'ObjectType',
          hugSingleContainer: false,
        },
        insideBrokenContainer,
      )
      return
    }

    if (BRACKET_LISTS.has(node.name)) {
      formatDelimitedList(
        node,
        children,
        depth,
        {
          spaceInsideWhenInline: false,
          allowSemicolonSeparator: false,
          breakOnNested: true,
          hugSingleContainer: false,
        },
        insideBrokenContainer,
      )
      return
    }

    if (PAREN_LISTS.has(node.name)) {
      formatDelimitedList(
        node,
        children,
        depth,
        {
          spaceInsideWhenInline: false,
          allowSemicolonSeparator: false,
          breakOnNested: false,
          hugSingleContainer: true,
        },
        insideBrokenContainer,
      )
      return
    }

    // Preserve any leading/trailing non-whitespace text if Lezer ever omits a wrapper child.
    emitGapIfNonWhitespace(node.from, children[0]!.from)
    formatSequence(node, children, depth, insideBrokenContainer)
    emitGapIfNonWhitespace(children.at(-1)!.to, node.to)
  }

  formatNode(tree.topNode, 0)
  // Preserve a single trailing newline if the original source ended with one.
  if (hadNewlineBetween(lastOrigPos, source.length)) {
    pushWhitespace('\n')
  }

  const code = out.join('')
  if (code === source) return unchanged()

  return {
    code,
    changed: true,
    mapLine: (line, columnPos) =>
      mapOriginalPosition(source, lineStarts, segments, line, columnPos),
  }
}

/** True when a brace-delimited object lacks leading/trailing inner spaces (i.e. minified). */
function isCompactDelimited(source: string, openEnd: number, closeStart: number): boolean {
  if (closeStart <= openEnd) return false
  return !/\s/.test(source[openEnd]!) || !/\s/.test(source[closeStart - 1]!)
}

function indentOf(depth: number): string {
  return '  '.repeat(Math.min(Math.max(depth, 0), MAX_INDENT_DEPTH))
}

function childrenOf(node: SyntaxNode): SyntaxNode[] {
  const children: SyntaxNode[] = []
  for (let child = node.firstChild; child; child = child.nextSibling) {
    children.push(child)
  }
  return children
}

function containsNestedBreak(node: SyntaxNode, root: SyntaxNode): boolean {
  if (node !== root && NESTED_BREAK_NODES.has(node.name)) return true
  if (ATOMIC_NODES.has(node.name)) return node.name === 'LineComment'
  for (let child = node.firstChild; child; child = child.nextSibling) {
    if (containsNestedBreak(child, root)) return true
  }
  return false
}

function hasSyntaxError(root: SyntaxNode): boolean {
  const cursor = root.cursor()
  do {
    if (cursor.type.isError) return true
  } while (cursor.next())
  return false
}

function needsSpaceBetween(
  parent: SyntaxNode,
  prev: SyntaxNode,
  next: SyntaxNode,
  source: string,
): boolean {
  const prevName = prev.name
  const nextName = next.name

  // Comments always separate from surrounding tokens with a space when inline.
  if (prevName === 'BlockComment' || nextName === 'LineComment' || nextName === 'BlockComment') {
    return true
  }

  // Punctuation that never takes a space after it.
  if (
    prevName === '(' ||
    prevName === '[' ||
    prevName === '.' ||
    prevName === '?.' ||
    prevName === 'Spread' ||
    prevName === '@'
  ) {
    return false
  }

  // Punctuation that never takes a space before it.
  if (
    nextName === ')' ||
    nextName === ']' ||
    nextName === ',' ||
    nextName === ';' ||
    nextName === '.' ||
    nextName === '?.' ||
    nextName === 'Optional'
  ) {
    return false
  }

  // Angle brackets in TypeScript generic type arguments / parameters.
  if (
    (parent.name === 'TypeArgList' || parent.name === 'TypeParamList') &&
    (prevName === '<' || nextName === '>')
  ) {
    return false
  }

  // Postfix expressions (`i++`, `i--`, `x!`) never separate operand and operator.
  if (parent.name === 'PostfixExpression') return false

  // Prefix unary operators (`!x`, `-x`, `++i`) stay glued unless keyword (`typeof x`, `void 0`).
  if (parent.name === 'UnaryExpression' && prev.from === parent.from) {
    const op = source.slice(prev.from, prev.to)
    return !GLUED_UNARY_OPS.has(op)
  }

  // Member access and indexed/array types: `arr[0]`, `number[]`, `Obj[K]`.
  if (
    (parent.name === 'MemberExpression' ||
      parent.name === 'ArrayType' ||
      parent.name === 'IndexedType') &&
    nextName === '['
  ) {
    return false
  }

  // Generator stars: `yield* xs`, `function* gen()`, `async *gen()`.
  if (
    (parent.name === 'YieldExpression' ||
      parent.name === 'FunctionDeclaration' ||
      parent.name === 'FunctionExpression') &&
    nextName === 'Star'
  ) {
    return false
  }
  if ((parent.name === 'Property' || parent.name === 'MethodDeclaration') && prevName === 'Star') {
    return false
  }

  // Calls, generic instantiations, tagged templates, and function/method signatures.
  if (
    (parent.name === 'CallExpression' ||
      parent.name === 'NewExpression' ||
      parent.name === 'InstantiationExpression' ||
      parent.name === 'ParameterizedType') &&
    (nextName === 'ArgList' || nextName === 'TypeArgList')
  ) {
    return false
  }
  if (parent.name === 'TaggedTemplateExpression') return false
  if (
    (parent.name === 'FunctionDeclaration' ||
      parent.name === 'FunctionExpression' ||
      parent.name === 'MethodDeclaration' ||
      parent.name === 'Property') &&
    (nextName === 'ParamList' || nextName === 'TypeParamList')
  ) {
    // Keep `async () =>` / `function ()` without extra space after name, except `async (`
    return prevName === 'async' || prevName === 'get' || prevName === 'set' || prevName === '*'
  }

  // Type annotations (`x: string`) and optional markers (`x?: string`).
  if (nextName === 'TypeAnnotation') return false
  if (parent.name === 'TypeAnnotation' && prevName === ':') return true

  // Colons: space on both sides in ternary (`a ? b : c`), only after in labels/properties.
  if (
    parent.name === 'ConditionalExpression' &&
    (prevName === '?' || nextName === '?' || prevName === ':' || nextName === ':')
  ) {
    return true
  }
  if (nextName === ':') return false
  if (prevName === ':') return true

  // Commas and inline semicolons (e.g. inside `for (let i = 0; i < 3; i++)`).
  if (prevName === ',' || prevName === ';') return true

  // Binary / assignment / arrow operators always get spaces on both sides.
  if (BINARY_OP_NODES.has(prevName) || BINARY_OP_NODES.has(nextName)) return true

  // Keywords before `(` (e.g. `if (a)`, `for (...)`, `return (await ...)`).
  if (
    nextName === '(' ||
    nextName === 'ParenthesizedExpression' ||
    nextName === 'ForSpec' ||
    nextName === 'ForInSpec' ||
    nextName === 'ForOfSpec'
  ) {
    return SPACE_BEFORE_PAREN_KEYWORDS.has(prevName)
  }

  // Opening a block or expression after `)` or another token (e.g. `if (x) {`, `} else {`).
  if (
    nextName === 'Block' ||
    nextName === 'SwitchBody' ||
    nextName === 'ClassBody' ||
    nextName === 'ObjectType'
  ) {
    return true
  }

  // Space between `)` / `}` and a following keyword (`} else`, `} catch`, `} while`).
  if (prevName === ')' || prevName === '}') return true

  // Space after `{` / before `}` when inline (handled inside delimited lists, safe fallback).
  if (prevName === '{' || nextName === '}') return true

  // General adjacent words, keywords, identifiers, numbers, and expressions.
  return true
}

function computeLineStarts(source: string): number[] {
  const starts = [0]
  for (const match of source.matchAll(LINE_TERMINATOR)) {
    starts.push(match.index + match[0].length)
  }
  return starts
}

/** 1-based line number containing UTF-16 `offset`. */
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
  segments: Segment[],
  line: number,
  column: number,
): number {
  if (segments.length === 0) return line
  const clampedLine = Math.min(Math.max(1, line), lineStarts.length)
  const offset = lineStarts[clampedLine - 1]! + Math.max(0, column - 1)

  // Binary search for the first segment with origTo > offset.
  let low = 0
  let high = segments.length
  while (low < high) {
    const mid = (low + high) >> 1
    if (segments[mid]!.origTo <= offset) low = mid + 1
    else high = mid
  }

  const at = segments[low]
  if (at && offset >= at.origFrom && offset < at.origTo) {
    if (at.startLine === at.endLine) return at.startLine
    let extra = 0
    for (const _ of source.slice(at.origFrom, offset).matchAll(LINE_TERMINATOR)) extra++
    return at.startLine + extra
  }

  // Offset sits in whitespace: prefer a token later on the same original line (e.g. leading
  // indentation), otherwise the preceding token on the same line (e.g. end of line).
  if (at && findLine(lineStarts, at.origFrom) === clampedLine) {
    return at.startLine
  }
  const prev = segments[low - 1]
  if (prev && findLine(lineStarts, Math.max(prev.origFrom, prev.origTo - 1)) === clampedLine) {
    return prev.endLine
  }
  return at?.startLine ?? prev?.endLine ?? 1
}
