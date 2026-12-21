/** @vitest-environment happy-dom */
import { render } from '@testing-library/react'
import { expect, it } from 'vitest'
import { CodeBlock } from './code-block'

// A literal script in a tool's source must remain readable and inert.
it('shows TypeScript verbatim and treats embedded markup as source text', () => {
  const source = 'const tag = "<script>alert(1)</script>"\nreturn tag'
  const { container } = render(<CodeBlock value={source} format="typescript" />)
  expect(container.textContent).toBe(source)
  expect(container.querySelector('script')).toBeNull()
})
