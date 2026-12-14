import { useEffect, useState } from 'react'

/** The latest read of a streamed loader value that settled, and its value. A failed read
 * settles as null: the page shows it as unavailable, never as an empty value. Suspense would
 * hold the page's own update until the value settles, so the read settles in an effect, and
 * a read that a newer one replaced never shows.
 */
export function useSettled<T>(read: Promise<T>) {
  const [settled, setSettled] = useState<{ read: Promise<T>; value: T | null }>()
  useEffect(() => {
    let current = true
    const show = (value: T | null) => {
      if (current) setSettled({ read, value })
    }
    read.then(show, () => show(null))
    return () => {
      current = false
    }
  }, [read])
  return settled
}
