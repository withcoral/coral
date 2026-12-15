import { useMemo, useSyncExternalStore } from 'react'

type View = Awaited<ReturnType<typeof import('./format-typescript').formatTypeScript>>
const original = () => null

// One request per selection. Only the mounted viewer keeps the source and result.
function sourceView(source: string, line?: number, column?: number) {
  let view: View = null
  let pending: Promise<View> | undefined
  return {
    snapshot: () => view,
    subscribe(ready: () => void) {
      if (!source) return () => {}
      pending ??= import('./format-typescript')
        .then(({ formatTypeScript }) => formatTypeScript(source, line, column))
        .catch(() => null)
      let current = true
      void pending.then((result) => {
        view = result
        if (current) ready()
      })
      return () => {
        current = false
      }
    },
  }
}

/** Use the original during server render, while loading, and if formatting fails. */
export function useFormattedTypeScript(source: string, line?: number, column?: number) {
  const view = useMemo(() => sourceView(source, line, column), [source, line, column])
  return useSyncExternalStore(view.subscribe, view.snapshot, original)
}
