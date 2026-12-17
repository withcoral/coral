// Coral's icon carries one badge. The requests that wait for the person come
// first; with none, it marks an update that waits to install.

/** What the icon shows: `text` on the macOS Dock, `count` on a Linux launcher. */
export interface Badge {
  text: string
  count: number
}

export function createBadge(show: (badge: Badge) => void) {
  let waiting = 0
  let updateReady = false
  let shown = ''

  function sync() {
    const count = waiting || Number(updateReady)
    const text = waiting ? String(waiting) : updateReady ? '•' : ''
    if (text === shown) return
    shown = text
    show({ text, count })
  }

  return {
    /** The requests whose notification Coral has shown and that still wait. */
    setWaiting(count: number) {
      waiting = count
      sync()
    },
    setUpdateReady(ready: boolean) {
      updateReady = ready
      sync()
    },
  }
}
