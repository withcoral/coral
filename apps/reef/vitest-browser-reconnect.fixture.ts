import { expect, test } from 'vitest'

test('runs in its page', () => {
  expect(document.body).not.toBeNull()
})
