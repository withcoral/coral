// PROTOTYPE, throwaway. The rules of src/signature/nested.rs, without a page.
// A node is [name, optional, parent, object, prefix, suffix, literal].
const bytes = (text) => new TextEncoder().encode(text).length
const FILLER = ['a', 'an', 'the', 'of', 'in', 'for', 'to', 'by', 'and', 'or', 'with', 'on']

function wordsOf(text) {
  return new Set(
    text
      .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
      .toLowerCase()
      .split(/[^\p{L}\p{N}]+/u)
      .filter(Boolean)
      .map(singular),
  )
}
function singular(word) {
  if (word.length <= 3) return word
  if (word.endsWith('ies')) return word.slice(0, -3) + 'y'
  if (/(sses|xes|ches|shes)$/.test(word)) return word.slice(0, -2)
  if (/s$/.test(word) && !/(ss|us|is)$/.test(word)) return word.slice(0, -1)
  return word
}

const named = (name, wanted) => {
  const field = wordsOf(name)
  return field.size > 0 && [...field].every((word) => wanted.has(word))
}
/** `Also: ` and the paths that fit, or an empty text. */
function alsoLine(paths, cap = 200) {
  const kept = []
  for (const path of paths) {
    if (bytes(`Also: ${[...kept, path].join(', ')}`) > cap) break
    kept.push(path)
  }
  return kept.length ? `Also: ${kept.join(', ')}` : ''
}

/** The query's fields; if it names none that the line can open, nested fields within 200 bytes. */
function shortLine(tree, query, fallback) {
  const line = signatureLine(tree, query, 'matches', 512)
  return line.text === signatureLine(tree, query, 'marks', 512).text ? signatureLine(tree, query, fallback, 200) : line
}

/** @param show 'marks' | 'matches' | 'declared' | 'one' | 'both' */
function signatureLine(tree, query, show, cap) {
  const nodes = tree.nodes.map(([name, optional, parent, object, prefix, suffix, literal], index) => ({
    name, optional, parent, object, prefix, suffix, literal, index, children: [], shown: false, depth: 0,
  }))
  for (const node of nodes) {
    if (node.parent === null) continue
    nodes[node.parent].children.push(node.index)
    node.depth = nodes[node.parent].depth + 1
  }
  for (const root of tree.roots) nodes[root].shown = true
  const wanted = wordsOf(query)
  for (const word of FILLER) wanted.delete(word)
  const matched = nodes
    .filter((node) => node.parent !== null)
    .filter((node) => named(node.name, wanted))
    .sort((a, b) => a.depth - b.depth || a.index - b.index)

  const body = (index, name) => {
    const node = nodes[index]
    if (node.literal !== null) return node.literal
    const fields = node.children
      .filter((child) => nodes[child].shown)
      .map((child) => {
        const field = nodes[child]
        const label = name(field) + (field.optional ? '?' : '')
        return field.object ? `${label}: ${body(child, name)}` : label
      })
    if (fields.length > 0 && fields.length < node.children.length) fields.push('…')
    return node.prefix + (fields.length ? `{ ${fields.join('; ')} }` : '{…}') + node.suffix
  }
  const result = (name = (field) => field.name) =>
    tree.before + [...new Set(tree.roots.map((root) => body(root, name)))].join(' | ') + tree.after

  const mainResult = tree.main.slice(tree.input.length).replace(/^: /, '')
  const budget = Math.max(bytes(mainResult), Math.min(tree.left, cap))
  const fits = () => bytes(result()) <= budget
  const tryShow = (index) => {
    const added = []
    for (let at = index; at !== null; at = nodes[at].parent)
      if (!nodes[at].shown) (nodes[at].shown = true), added.push(at)
    if (fits()) return true
    for (const at of added) nodes[at].shown = false
    return false
  }
  const usesQuery = show === 'matches' || show === 'both'
  const top = tree.roots.flatMap((root) => nodes[root].children)
  for (const index of top) nodes[index].shown = true
  if (!fits()) {
    for (const index of top) nodes[index].shown = false
    const isMatch = (index) => matched.includes(nodes[index])
    const order = usesQuery ? [...top.filter(isMatch), ...top.filter((index) => !isMatch(index))] : top
    for (const index of order) {
      nodes[index].shown = true
      if (!fits()) {
        nodes[index].shown = false
        break
      }
    }
  }
  if (usesQuery) {
    for (const node of matched.slice(0, 400)) tryShow(node.index)
    for (const node of matched.slice(0, 400))
      if (node.shown) for (const child of node.children) if (!tryShow(child)) break
  }
  if (show === 'declared' || show === 'both' || show === 'one') {
    const rest = nodes.filter((node) => node.depth === 2 || (node.depth > 2 && show !== 'one')).sort((a, b) => a.depth - b.depth || a.index - b.index)
    for (const node of rest)
      if (!node.shown && nodes[node.parent].shown && !tryShow(node.index)) break
  }
  const kept = fits()
  const fullPath = (index) => {
    const names = []
    for (let at = index; at !== null; at = nodes[at].parent) {
      const list = at === index ? '' : nodes[at].prefix ? '[]' : nodes[at].suffix
      names.unshift((nodes[at].parent === null ? tree.start : nodes[at].name) + list)
    }
    return names.join('.')
  }
  const hiddenInputs = tree.hiddenInputs
    .filter(([name]) => named(name, wanted))
    .sort((a, b) => a[1] - b[1])
    .map(([, , path]) => path)
  const hiddenResults = matched.filter((node) => !node.shown).map((node) => fullPath(node.index))
  return {
    text: `${tree.input}: ${kept ? result() : mainResult}`,
    marked: kept ? result((field) => {
      if (usesQuery && matched.includes(field)) return `\u0001${field.name}\u0003`
      return field.depth >= 2 ? `\u0002${field.name}\u0003` : field.name
    }) : mainResult,
    hiddenInputs,
    hiddenResults,
    also: alsoLine([...hiddenInputs, ...hiddenResults]),
  }
}
if (typeof module !== 'undefined') module.exports = { signatureLine, shortLine, alsoLine, bytes }
