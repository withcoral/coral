import { expect, waitFor, within } from 'storybook/test'

/**
 * The task drawer once it has slid in. Until then it lies partly off the window, where a
 * real pointer misses it and nothing in it has its place yet.
 */
export async function settledDrawer(document: Document) {
  const drawer = await within(document.body).findByRole('dialog', {
    name: 'Task activity',
    hidden: true,
  })
  await waitFor(() => {
    expect(drawer.getAnimations()).toEqual([])
    expect(drawer.getBoundingClientRect().right).toBeLessThanOrEqual(
      document.documentElement.clientWidth + 0.5,
    )
  })
  return drawer
}
