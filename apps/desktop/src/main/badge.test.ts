import { expect, it, vi } from 'vitest'
import { createBadge } from './badge'

it('counts waiting requests first, marks a ready update with none, and redraws only on a change', () => {
  const show = vi.fn()
  const badge = createBadge(show)

  badge.setWaiting(0)
  expect(show).not.toHaveBeenCalled()

  badge.setUpdateReady(true)
  expect(show).toHaveBeenLastCalledWith({ text: '•', count: 1 })

  badge.setWaiting(2)
  expect(show).toHaveBeenLastCalledWith({ text: '2', count: 2 })
  badge.setWaiting(2)
  badge.setUpdateReady(false)
  expect(show).toHaveBeenCalledTimes(2)

  badge.setWaiting(0)
  expect(show).toHaveBeenLastCalledWith({ text: '', count: 0 })
})
