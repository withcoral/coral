import { expect, it, vi } from 'vitest'
import { createBadge } from './badge'

it('restores the ready update badge when the last waiting request leaves', () => {
  const show = vi.fn()
  const badge = createBadge(show)

  badge.setWaiting(0)
  expect(show).not.toHaveBeenCalled()

  badge.setUpdateReady(true)
  expect(show).toHaveBeenLastCalledWith({ text: '•', count: 1 })

  badge.setWaiting(2)
  expect(show).toHaveBeenLastCalledWith({ text: '2', count: 2 })

  badge.setWaiting(0)
  expect(show).toHaveBeenLastCalledWith({ text: '•', count: 1 })

  badge.setUpdateReady(false)
  expect(show).toHaveBeenLastCalledWith({ text: '', count: 0 })
})

it('does not redraw an unchanged count when the update status changes', () => {
  const show = vi.fn()
  const badge = createBadge(show)

  badge.setWaiting(2)
  badge.setWaiting(2)
  badge.setUpdateReady(true)
  badge.setUpdateReady(false)
  expect(show).toHaveBeenCalledExactlyOnceWith({ text: '2', count: 2 })
})
