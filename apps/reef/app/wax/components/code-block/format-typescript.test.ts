import { expect, it } from 'vitest'
import { formatTypeScript } from './format-typescript'
import { sourceLines } from './lines'

it('maps repeated calls by their UTF-16 column after a CRLF', async () => {
  const body = 'const title="🐠";coral.emit({title});coral.emit({title});return title;'
  const source = '// test\r\n' + body
  const first = await formatTypeScript(source, 2, body.indexOf('emit') + 1)
  const second = await formatTypeScript(source, 2, body.lastIndexOf('emit') + 1)
  expect(first?.line).toBe(3)
  expect(second?.line).toBe(4)
  expect(sourceLines(second!.code)[3]).toContain('coral.emit')
})

it('highlights the statement after a line break inserted at the cursor', async () => {
  const source = 'const a=1;throw new Error("err");'
  const view = await formatTypeScript(source, 1, source.indexOf('throw') + 1)
  expect(view?.line).toBe(2)
})

it('prints a top-level return without merging unary signs or duplicating an arrow parameter', async () => {
  const view = await formatTypeScript('const x=- -n;return items.map(i=>i.id + +x);')
  expect(view?.code).toBe('const x = -(-n);\nreturn items.map((i) => i.id + +x);')
})

it.each([
  '',
  'const x = {{{',
  'return await coral.providers.github.issues.list({ owner: "withcoral", repo: "coral", state: "open", perPage: 50 });',
  'a'.repeat(200_001),
])(
  'keeps the original for empty, invalid, unchanged or oversized source (case %#)',
  async (source) => {
    expect(await formatTypeScript(source)).toBeNull()
  },
)

it('breaks a call at the print width it is given', async () => {
  const source = 'const a = foo(argumentNumberOne, argumentNumberTwo, argumentNumberThree);'
  expect(await formatTypeScript(source, undefined, 1, 120)).toBeNull()
  expect((await formatTypeScript(source, undefined, 1, 40))?.code).toBe(
    'const a = foo(\n  argumentNumberOne,\n  argumentNumberTwo,\n  argumentNumberThree,\n);',
  )
})
