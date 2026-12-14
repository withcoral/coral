/**
 * Drives the test browser from a story's `play`, for behavior that depends on the
 * viewport, on user media preferences, on the real pointer, or on painted pixels.
 *
 * Under the Vitest story runner each call applies its change, checks the page sees
 * it, and throws if it cannot, so a play never passes without the change. Storybook's
 * own UI has no test browser: there each call resolves false (or null, for one that
 * reads) and changes nothing, and the play skips the steps that need it.
 */
async function browser() {
  if (!(globalThis as { __vitest_browser__?: unknown }).__vitest_browser__) return null
  return import('vitest/browser')
}

/** Waits until `applied` holds, or throws after two seconds. */
async function confirm(change: string, applied: () => boolean) {
  const deadline = performance.now() + 2000
  while (!applied()) {
    if (performance.now() > deadline) throw new Error(`The test browser did not apply: ${change}`)
    await new Promise((resolve) => setTimeout(resolve, 16))
  }
}

/** Resizes the story's viewport. addon-vitest restores its default before the next story. */
export async function resizeViewport(width: number, height: number) {
  const context = await browser()
  if (!context) return false
  await context.page.viewport(width, height)
  await confirm(
    `a ${width}×${height} viewport`,
    () => window.innerWidth === width && window.innerHeight === height,
  )
  // The window reports its new size before the page renders at it. A ResizeObserver reports
  // only the change between two renders, so a second resize before the next one would hide
  // both from it. The first frame runs ahead of that render and the second one after it.
  await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))
  return true
}

/** Turns `prefers-reduced-motion: reduce` on or off. Turn it off before the play ends. */
export async function emulateReducedMotion(reduce: boolean) {
  const context = await browser()
  if (!context) return false
  await context.cdp().send('Emulation.setEmulatedMedia', {
    features: [{ name: 'prefers-reduced-motion', value: reduce ? 'reduce' : 'no-preference' }],
  })
  await confirm(
    `prefers-reduced-motion: ${reduce ? 'reduce' : 'no-preference'}`,
    () => matchMedia('(prefers-reduced-motion: reduce)').matches === reduce,
  )
  return true
}

/**
 * Presses keys in the test browser itself, as a person would, so the browser moves
 * focus on Tab. Takes user-event's keyboard syntax, such as `{Shift>}{Tab}{/Shift}`.
 */
export async function press(keys: string) {
  const context = await browser()
  if (!context) return false
  await context.userEvent.keyboard(keys)
  return true
}

/** Whether a story runs in the test browser, where `press` reaches the page. */
export async function inTestBrowser() {
  return (await browser()) !== null
}

/** Clicks an element with the test browser's own mouse, so the browser moves focus. */
export async function click(element: Element) {
  const context = await browser()
  if (!context) return false
  await context.userEvent.click(element)
  return true
}

/** Clicks a point of the viewport with the test browser's own mouse, whatever lies there. */
export async function clickAt(at: { x: number; y: number }) {
  const context = await browser()
  if (!context) return false
  const cdp = context.cdp()
  const press = { ...at, button: 'left' as const, clickCount: 1 }
  await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', ...at })
  await cdp.send('Input.dispatchMouseEvent', { type: 'mousePressed', ...press, buttons: 1 })
  await cdp.send('Input.dispatchMouseEvent', { type: 'mouseReleased', ...press })
  return true
}

/** Scrolls over an element with the browser's native wheel, without assigning offsets. */
export async function wheel(element: Element, deltaY: number) {
  const context = await browser()
  if (!context) return false
  const box = element.getBoundingClientRect()
  await context.cdp().send('Input.dispatchMouseEvent', {
    type: 'mouseWheel',
    x: box.left + box.width / 2,
    y: box.top + box.height / 2,
    deltaX: 0,
    deltaY,
  })
  return true
}

/** Drags with the real mouse, including the browser's native text-selection behavior. */
export async function drag(from: { x: number; y: number }, to: { x: number; y: number }) {
  const context = await browser()
  if (!context) return false
  const cdp = context.cdp()
  await cdp.send('Input.dispatchMouseEvent', { type: 'mouseMoved', ...from })
  await cdp.send('Input.dispatchMouseEvent', {
    type: 'mousePressed',
    button: 'left',
    buttons: 1,
    clickCount: 1,
    ...from,
  })
  try {
    for (let step = 1; step <= 10; step++) {
      await cdp.send('Input.dispatchMouseEvent', {
        type: 'mouseMoved',
        button: 'left',
        buttons: 1,
        x: from.x + ((to.x - from.x) * step) / 10,
        y: from.y + ((to.y - from.y) * step) / 10,
      })
    }
  } finally {
    await cdp.send('Input.dispatchMouseEvent', { type: 'mouseReleased', button: 'left', ...to })
  }
  return true
}

/** Moves the test browser's own mouse to a point of the viewport. */
export async function movePointer(to: { x: number; y: number }) {
  const context = await browser()
  if (!context) return false
  await context.cdp().send('Input.dispatchMouseEvent', { type: 'mouseMoved', ...to })
  return true
}

/** Moves the test browser's own mouse onto an element, so CSS `:hover` applies to it. */
export async function hover(element: Element) {
  const context = await browser()
  if (!context) return false
  await context.userEvent.hover(element)
  await confirm('the pointer over the element', () => element.matches(':hover'))
  return true
}

/** Moves the test browser's own mouse off an element. */
export async function unhover(element: Element) {
  const context = await browser()
  if (!context) return false
  // The page's corner: its middle, which a plain unhover goes to, can lie on the element.
  await context.userEvent.hover(element.ownerDocument.body, { position: { x: 1, y: 1 } })
  await confirm('the pointer off the element', () => !element.matches(':hover'))
  return true
}

/**
 * What the test browser paints inside each of `parts`, an element or a box on the
 * page, as RGBA bytes, from one screenshot of `area`, which holds them all.
 */
export async function paintedPixels(area: Element, parts: (Element | DOMRectReadOnly)[]) {
  const context = await browser()
  if (!context) return null
  const base64 = await context.page.screenshot({ element: area, save: false })
  const png = Uint8Array.from(atob(base64), (character) => character.charCodeAt(0))
  const image = await createImageBitmap(new Blob([png], { type: 'image/png' }))
  const canvas = new OffscreenCanvas(image.width, image.height)
  const drawing = canvas.getContext('2d')!
  drawing.drawImage(image, 0, 0)
  const { data, width } = drawing.getImageData(0, 0, image.width, image.height)
  const origin = area.getBoundingClientRect()
  const scale = width / origin.width
  return parts.map((part) => {
    const box = part instanceof Element ? part.getBoundingClientRect() : part
    const left = Math.ceil((box.left - origin.left) * scale)
    const right = Math.floor((box.right - origin.left) * scale)
    const bytes: number[] = []
    for (
      let y = Math.ceil((box.top - origin.top) * scale);
      y < Math.floor((box.bottom - origin.top) * scale);
      y++
    )
      bytes.push(...data.slice((y * width + left) * 4, (y * width + right) * 4))
    return bytes
  })
}

/**
 * One Web Animation the page started: its element, its transforms in order, its timing,
 * and what the recorder's `note` read from the element as it started.
 */
export interface StartedAnimation<Note = undefined> {
  target: Element
  transforms: string[]
  options: KeyframeAnimationOptions | number | undefined
  animation: Animation
  note: Note
}

/**
 * Records every Web Animation the page starts with `Element.animate` until `stop`.
 * Each still plays as it would without the recording. `note` reads the element as the
 * animation starts, for what the page may change or remove before the play looks.
 */
export function recordAnimations<Note = undefined>(note?: (target: Element) => Note) {
  const started: StartedAnimation<Note>[] = []
  const animate = Element.prototype.animate
  Element.prototype.animate = function (this: Element, keyframes, options) {
    const animation = animate.call(this, keyframes, options)
    const frames = Array.isArray(keyframes) ? keyframes : []
    started.push({
      target: this,
      transforms: frames.map((frame) => String(frame.transform ?? '')),
      options,
      animation,
      note: note?.(this) as Note,
    })
    return animation
  }
  return {
    started,
    /** Forgets what it recorded so far. */
    clear: () => void started.splice(0),
    stop: () => {
      Element.prototype.animate = animate
    },
  }
}
