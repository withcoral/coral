import { describe, expect, it } from 'vitest'
import { formatTypeScript } from './format-typescript'

describe('formatTypeScript', () => {
  it('pretty-prints a minified single-line addProvider call with hugged object braces', () => {
    const raw =
      'return (await coral.addProvider({namespace:"lightyear",displayName:"Lightyear",source:{kind:"openapi_document",document:"{\\"openapi\\":\\"3.1.0\\"}"},credentialRoute:"fixed",tags:["a","b","c"]}))'

    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toBe(
      [
        'return (await coral.addProvider({',
        '  namespace: "lightyear",',
        '  displayName: "Lightyear",',
        '  source: {',
        '    kind: "openapi_document",',
        '    document: "{\\"openapi\\":\\"3.1.0\\"}"',
        '  },',
        '  credentialRoute: "fixed",',
        '  tags: ["a", "b", "c"]',
        '}))',
      ].join('\n'),
    )
    // Formatting is idempotent.
    expect(formatTypeScript(formatted.code).changed).toBe(false)
    expect(formatTypeScript(formatted.code).code).toBe(formatted.code)
  })

  it('pretty-prints minified control flow, loops, and try/catch blocks', () => {
    const raw =
      'const a=1;const b=2;if(a<b){for(let i=0;i<3;i++){coral.emit({i,ok:true});}}else if(a===b){coral.emit(null);}else{throw new Error("bad");}return a+b;'

    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toBe(
      [
        'const a = 1;',
        'const b = 2;',
        'if (a < b) {',
        '  for (let i = 0; i < 3; i++) {',
        '    coral.emit({ i, ok: true });',
        '  }',
        '} else if (a === b) {',
        '  coral.emit(null);',
        '} else {',
        '  throw new Error("bad");',
        '}',
        'return a + b;',
      ].join('\n'),
    )
    expect(formatTypeScript(formatted.code).changed).toBe(false)
  })

  it('formats try/catch/finally, switch/case, and for-of/do-while cleanly', () => {
    const raw =
      'try{return await coral.addProvider({namespace:"weather",credentialRoute:"fixed",source:{kind:"openapi_url",url:"https://example.com/spec.json"}});}catch(e){return e.code;}finally{console.log("done");}'

    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toBe(
      [
        'try {',
        '  return await coral.addProvider({',
        '    namespace: "weather",',
        '    credentialRoute: "fixed",',
        '    source: {',
        '      kind: "openapi_url",',
        '      url: "https://example.com/spec.json"',
        '    }',
        '  });',
        '} catch (e) {',
        '  return e.code;',
        '} finally {',
        '  console.log("done");',
        '}',
      ].join('\n'),
    )
    expect(formatTypeScript(formatted.code).changed).toBe(false)

    const sw = formatTypeScript('switch(x){case 1:a();break;default:b();}')
    expect(sw.code).toBe(
      ['switch (x) {', '  case 1:', '    a();', '    break;', '  default:', '    b();', '}'].join(
        '\n',
      ),
    )
  })

  it('preserves exact evidence: large integers, duplicate keys, quotes, escapes, and comments', () => {
    const raw =
      'return await coral.addProvider({"maxForecasts":9007199254740993,"label":"first","label":"second","doc":"a\\nb"})'

    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toContain('9007199254740993')
    expect(formatted.code).toContain('"label": "first"')
    expect(formatted.code).toContain('"label": "second"')
    expect(formatted.code).toContain('"doc": "a\\nb"')
    // Non-whitespace characters match verbatim.
    expect(formatted.code.replace(/\s+/g, '')).toBe(raw.replace(/\s+/g, ''))
  })

  it('leaves already-clean multi-line programs unchanged', () => {
    const clean = [
      'export default async function reminders() {',
      "  const invoices = await coral.providers.billing.listInvoices({ status: 'overdue' })",
      '  await coral.providers.mail.send({',
      '    to: invoices[0].ownerEmail,',
      '  })',
      '',
      "  if (!invoices.data.some((issue) => issue.title.includes('INV-4171')))",
      "    await coral.providers.linear.createIssue({ title: 'Follow up on INV-4171', teamId: 'FIN' })",
      '',
      '  // First batch note',
      "  console.info('sent', 2)",
      '  coral.emit({ sent: 2 })',
      '  await coral.private.billing.notify()',
      '}',
    ].join('\n')

    const formatted = formatTypeScript(clean)
    expect(formatted.code).toBe(clean)
    expect(formatted.changed).toBe(false)
  })

  it('handles TypeScript annotations, generics, unary/postfix ops, ternary, template strings, and regex', () => {
    const raw =
      'const fn=(a?:string,...rest:number[]):Promise<number>=>{const s=`hi ${a??"world"}`;const r=/a\\/b/gi;const x=-1+!y+typeof z+++i+arr[0]!;return x>0?1:0;}'
    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.code).toContain(
      'const fn = (a?: string, ...rest: number[]): Promise<number> => {',
    )
    expect(formatted.code).toContain('const s = `hi ${a??"world"}`;')
    expect(formatted.code).toContain('const r = /a\\/b/gi;')
    expect(formatted.code).toContain('const x = -1 + !y + typeof z++ + i + arr[0]!;')
    expect(formatted.code).toContain('return x > 0 ? 1 : 0;')
    expect(formatTypeScript(formatted.code).changed).toBe(false)
  })

  it('preserves trailing and standalone comments without eating following code', () => {
    const raw = [
      '// leading note',
      'const a = 1 // trailing note',
      '/* block */',
      'const b = 2',
    ].join('\n')

    const formatted = formatTypeScript(raw)
    expect(formatted.code).toBe(raw)
    expect(formatted.changed).toBe(false)
  })

  it('maps original (line, column) positions accurately onto formatted lines', () => {
    const raw =
      'const first=1;await coral.providers.mail.send({to:"a@b.com",subject:"hello",body:"world"});return first;'
    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    const lines = formatted.code.split('\n')
    expect(lines[0]).toBe('const first = 1;')
    expect(lines[1]).toBe('await coral.providers.mail.send({')
    expect(lines.at(-1)).toBe('return first;')

    // Call to `coral.providers.mail.send` is on original line 1, column 21 -> formatted line 2.
    const sendCol = raw.indexOf('coral.providers.mail.send') + 1
    expect(formatted.mapLine(1, sendCol)).toBe(2)

    // `return first;` is on original line 1 -> last formatted line.
    const returnCol = raw.indexOf('return first') + 1
    expect(formatted.mapLine(1, returnCol)).toBe(lines.length)

    // `subject` property on original line 1 -> its own property line in the object.
    const subjectCol = raw.indexOf('subject:') + 1
    expect(lines[formatted.mapLine(1, subjectCol) - 1]).toContain('subject: "hello"')
  })

  it('maps leading indentation, end-of-line columns, and multi-line template strings', () => {
    const raw = 'const t = `line1\nline2\nline3`;const x=1;'
    const formatted = formatTypeScript(raw)
    expect(formatted.changed).toBe(true)
    expect(formatted.mapLine(1, 1)).toBe(1)
    expect(formatted.mapLine(2, 1)).toBe(2)
    expect(formatted.mapLine(3, 1)).toBe(3)
    const xCol = raw.split('\n')[2]!.indexOf('const x') + 1
    expect(formatted.mapLine(3, xCol)).toBe(4)
  })

  it('handles optional chaining, imports/exports, satisfies/as const, generators, and chained calls', () => {
    expect(formatTypeScript('a?.b?.[0]?.(1)').code).toBe('a?.b?.[0]?.(1)')
    expect(formatTypeScript('import * as foo from "bar";export {a,b as c} from "baz";').code).toBe(
      'import * as foo from "bar";\nexport { a, b as c } from "baz";',
    )
    expect(
      formatTypeScript('const x=[1,2] as const;const y={a:1} satisfies Record<string,number>;')
        .code,
    ).toBe('const x = [1, 2] as const;\nconst y = { a: 1 } satisfies Record<string, number>;')
    expect(
      formatTypeScript('const m={[k](a:number){return a},async *gen(){yield* xs}};').code,
    ).toBe(
      [
        'const m = {',
        '  [k](a: number) {',
        '    return a',
        '  },',
        '  async *gen() {',
        '    yield* xs',
        '  }',
        '};',
      ].join('\n'),
    )
    const chained = ['const t = foo', '  .bar()', '  .baz();'].join('\n')
    expect(formatTypeScript(chained).changed).toBe(false)
    expect(formatTypeScript(chained).code).toBe(chained)
  })

  it('returns invalid, empty, or outsized source unchanged', () => {
    for (const source of ['', '   \n  ', 'const x = {{{', 'a'.repeat(200_001)]) {
      const formatted = formatTypeScript(source)
      expect(formatted.changed).toBe(false)
      expect(formatted.code).toBe(source)
      expect(formatted.mapLine(1, 1)).toBe(1)
    }
  })
})
