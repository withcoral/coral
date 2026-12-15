import { describe, expect, it } from 'vitest'
import { formatTypeScript } from './format-typescript'

describe('formatTypeScript', () => {
  it('pretty-prints a minified single-line top-level return addProvider program', async () => {
    const raw =
      'return (await coral.addProvider({namespace:"lightyear",displayName:"Lightyear",source:{kind:"openapi_document",document:"{\\"openapi\\":\\"3.1.0\\"}"},credentialRoute:"fixed",tags:["a","b","c"]}))'

    const formatted = await formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toBe(
      [
        'return await coral.addProvider({',
        '  namespace: "lightyear",',
        '  displayName: "Lightyear",',
        '  source: { kind: "openapi_document", document: \'{"openapi":"3.1.0"}\' },',
        '  credentialRoute: "fixed",',
        '  tags: ["a", "b", "c"],',
        '});',
      ].join('\n'),
    )
    expect((await formatTypeScript(formatted.code)).changed).toBe(false)
  })

  it('pretty-prints module-style exported programs and control flow', async () => {
    const raw =
      'export default async function run(){const a=1;if(a>0){return await coral.providers.mail.send({to:"a@b.com",subject:"Hello",body:"World"});}return null;}'

    const formatted = await formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toContain('export default async function run() {')
    expect(formatted.code).toContain('  const a = 1;')
    expect(formatted.code).toContain('  if (a > 0) {')
    expect((await formatTypeScript(formatted.code)).changed).toBe(false)
  })

  it('maps original (line, column) positions accurately onto formatted lines', async () => {
    const raw =
      'const first=1;await coral.providers.mail.send({to:"a@b.com",subject:"hello",body:"world"});return first;'
    const formatted = await formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    const lines = formatted.code.split('\n')

    const sendCol = raw.indexOf('coral.providers.mail.send') + 1
    expect(lines[formatted.mapLine(1, sendCol) - 1]).toContain('coral.providers.mail.send')

    const subjectCol = raw.indexOf('subject:') + 1
    expect(lines[formatted.mapLine(1, subjectCol) - 1]).toContain('subject: "hello"')

    const returnCol = raw.indexOf('return first') + 1
    expect(lines[formatted.mapLine(1, returnCol) - 1]).toBe('return first;')
  })

  it('maps lines inside multi-line template strings and across top-level returns', async () => {
    const raw =
      'const t = `line1\nline2\nline3`;return (await coral.addProvider({namespace:"x",displayName:"X",credentialRoute:"fixed"}));'
    const formatted = await formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    const lines = formatted.code.split('\n')

    expect(formatted.mapLine(1, 1)).toBe(1)
    expect(formatted.mapLine(2, 1)).toBe(2)
    expect(formatted.mapLine(3, 1)).toBe(3)
    const callCol = raw.split('\n')[2]!.indexOf('coral.addProvider') + 1
    expect(lines[formatted.mapLine(3, callCol) - 1]).toContain('coral.addProvider')
  })

  it('returns invalid, empty, or outsized source unchanged', async () => {
    for (const source of ['', '   \n  ', 'const x = {{{', 'a'.repeat(200_001)]) {
      const formatted = await formatTypeScript(source)
      expect(formatted.changed).toBe(false)
      expect(formatted.code).toBe(source)
      expect(formatted.mapLine(1, 1)).toBe(1)
    }
  })
})
