import { randomUUID } from 'node:crypto'
import { mkdir, rm } from 'node:fs/promises'
import { join, relative } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'

import {
  chromium,
  type Browser,
  type BrowserContext,
  type BrowserContextOptions,
  type Page,
} from 'playwright'
import { inject, type TestContext } from 'vitest'

import { exec, renderSession, slug, snapshotSource, type Result } from './artifacts.ts'
import { reefRoot, type Target } from './config.ts'
import { bounded } from './stack.ts'

export interface Session {
  page: Page
  target: Target
  step: (label: string, action: () => Promise<void>) => Promise<void>
}

/**
 * The recorded page and its session resources: an isolated Chromium context on
 * a worker-shared browser, or a Desktop app window and process tree.
 */
export interface SessionSurface {
  context: BrowserContext
  page: Page
  /** Ends the context (or quits Desktop), finalizing a film's video. */
  closeContext(): Promise<void>
  /** Saves the finalized video. Only a film records one. */
  saveVideo(path: string): Promise<void>
  /**
   * Ensures the session's owned resource is torn down: its Chromium context on
   * a shared worker browser, or the Desktop process tree. Safe to call again.
   */
  closeOwner(): Promise<void>
  /** Whether the session's owned resource is closed (its Chromium context, or the Desktop process). */
  ownerClosed(): boolean
}

export type OpenSurface = (recording: {
  baseURL: string
  videoDir: string
  size: { width: number; height: number }
  /** Records a video, slowed down for a person to watch. */
  film: boolean
}) => Promise<SessionSurface>

const sessionSequences = new WeakMap<TestContext['task'], number>()

export interface ClosingBrowserContext {
  context: BrowserContext
  target: Target
  storageState: BrowserContextOptions['storageState']
}

const SHARED_BROWSERS_SYMBOL = Symbol.for('coral.reel.sharedBrowsers')
const CONTEXT_CLOSING_LISTENERS_SYMBOL = Symbol.for('coral.reel.contextClosingListeners')
const CLEANUP_REGISTERED_SYMBOL = Symbol.for('coral.reel.browserCleanupRegistered')

type SharedBrowserGlobal = typeof globalThis & {
  [SHARED_BROWSERS_SYMBOL]?: Map<string, Promise<Browser>>
  [CONTEXT_CLOSING_LISTENERS_SYMBOL]?: Map<
    string,
    (closing: ClosingBrowserContext) => Promise<void> | void
  >
  [CLEANUP_REGISTERED_SYMBOL]?: boolean
}

const sharedBrowserGlobal = globalThis as SharedBrowserGlobal
const sharedBrowsers = (sharedBrowserGlobal[SHARED_BROWSERS_SYMBOL] ??= new Map())
const contextClosingListeners = (sharedBrowserGlobal[CONTEXT_CLOSING_LISTENERS_SYMBOL] ??=
  new Map())

/** Registers a hook invoked right before `withBrowserSession` closes its `BrowserContext`. */
export function onBrowserContextClosing(
  id: string,
  listener: (closing: ClosingBrowserContext) => Promise<void> | void,
) {
  contextClosingListeners.set(id, listener)
}

/** Closes every shared worker Chromium browser. Safe to call repeatedly. */
async function closeSharedBrowsers() {
  const pending = [...sharedBrowsers.values()]
  sharedBrowsers.clear()
  await Promise.allSettled(
    pending.map(async (launching) => {
      const browser = await launching.catch(() => undefined)
      await browser?.close()
    }),
  )
}

/**
 * Makes `goto` and `reload` return only once React has hydrated the page they
 * load. Reef's server markup shows first, and a key or click that lands before
 * hydration does nothing. Pages that React Router did not render, such as
 * fixture pages and resource routes, return at once.
 */
function waitForHydrationOnLoad(page: Page) {
  const hydrated = () =>
    page.waitForFunction(
      () => !('__reactRouterContext' in window) || 'hydrated' in document.documentElement.dataset,
    )
  const goto = page.goto.bind(page)
  page.goto = (async (url, options) => {
    const response = await goto(url, options)
    await hydrated()
    return response
  }) as Page['goto']
  const reload = page.reload.bind(page)
  page.reload = (async (options) => {
    const response = await reload(options)
    await hydrated()
    return response
  }) as Page['reload']
}

// Tests retain raw Playwright access. The only abstractions are resource/evidence
// ownership and the hydration wait; no product workflow or authorization rules
// live here.
export async function withBrowserSession(
  test: TestContext,
  body: (session: Session) => Promise<void>,
  options: {
    target?: Target
    storageState?: BrowserContextOptions['storageState']
    actor?: string
    label?: string
    purpose?: 'setup' | 'interaction'
    /** Records somewhere other than a fresh headless Chromium. */
    open?: OpenSurface
    /** SPKI SHA-256 hashes (base64) trusted for ephemeral native HTTPS fixtures. */
    spkiPins?: readonly string[]
    /** The headless shell denies notifications even when Playwright grants permission. */
    channel?: 'chromium'
  } = {},
) {
  const shared = inject('reel')
  const config = { ...shared, target: options.target ?? shared.target }
  const ffmpegBinary = config.ffmpegBinary
  const started = Date.now()
  const source = test.task.file.filepath
  const id = randomUUID()
  const sequence = (sessionSequences.get(test.task) ?? 0) + 1
  sessionSequences.set(test.task, sequence)
  const dir = join(config.runDir, config.target.name, test.task.id, 'sessions', id)
  const result: Result = {
    id,
    scenarioId: test.task.id,
    actor: options.actor,
    label: options.label ?? 'Reef interaction',
    purpose: options.purpose ?? 'interaction',
    sequence,
    attempt: 1 + (test.task.result?.retryCount ?? 0) + (test.task.result?.repeatCount ?? 0),
    scenario: test.task.name,
    source: relative(reefRoot, source),
    target: config.target.name,
    film: config.film,
    status: 'passed',
    startedAt: new Date(started).toISOString(),
    durationMs: 0,
    steps: [],
    warnings: [],
    browserClosed: false,
  }
  let surface: SessionSurface | undefined
  let page: Page | undefined
  let failure: unknown
  let finishing: Promise<void> | undefined

  const attempt = async (label: string, action: () => Promise<unknown>, ms = 10_000) => {
    try {
      await bounded(action(), ms, label)
      return true
    } catch (error) {
      const warning = `${label}: ${String(error)}`
      result.warnings.push(warning)
      console.warn(warning)
      return false
    }
  }
  const finish = (error?: string, skipped = false) => {
    finishing ??= (async () => {
      result.durationMs = Date.now() - started
      if (skipped) {
        result.status = 'skipped'
      } else if (error || failure || test.signal.aborted) {
        result.status = 'failed'
        result.failure = error || String(failure || test.signal.reason || 'Test aborted')
        if (page)
          await attempt(
            'Failure screenshot',
            () => page!.screenshot({ path: join(dir, 'failure.png'), timeout: 5000 }),
            6000,
          )
      }
      if (surface) {
        await attempt('Trace', async () => {
          await surface!.context.tracing.stop({ path: join(dir, 'trace.zip') })
          result.trace = 'trace.zip'
        })
        for (const listener of contextClosingListeners.values()) {
          await attempt('Context closing hook', async () => {
            await listener({
              context: surface!.context,
              target: config.target,
              storageState: options.storageState,
            })
          })
        }
        await attempt('Context close', () => surface!.closeContext())
        if (config.film)
          await attempt('Video', async () => {
            await surface!.saveVideo(join(dir, 'session.webm'))
            result.recording = 'session.webm'
            // Remove Playwright scratch files only after a durable WebM exists.
            await rm(join(dir, '.video'), { recursive: true, force: true })
          })
        await attempt('Browser close', () => surface!.closeOwner())
      }
      result.browserClosed = surface?.ownerClosed() ?? true
      if (result.recording && ffmpegBinary)
        await attempt(
          'Optional MP4 conversion (WebM retained)',
          async () => {
            try {
              await exec(
                ffmpegBinary,
                [
                  '-y',
                  '-i',
                  join(dir, 'session.webm'),
                  '-c:v',
                  'libx264',
                  '-preset',
                  'veryfast',
                  '-crf',
                  '26',
                  '-pix_fmt',
                  'yuv420p',
                  '-movflags',
                  '+faststart',
                  join(dir, 'session.mp4'),
                ],
                { timeout: 20_000, killSignal: 'SIGKILL' },
              )
              result.recording = 'session.mp4'
            } catch (conversionError) {
              await rm(join(dir, 'session.mp4'), { force: true })
              throw conversionError
            }
          },
          22_000,
        )
      const originalFailed = result.status === 'failed'
      const missingEvidence =
        (config.film && !result.recording) || !result.trace || !result.browserClosed
      if (result.status === 'passed' && missingEvidence) {
        result.status = 'failed'
        result.failure = 'Recording, trace, or browser cleanup failed; see artifact warnings'
      }
      const saved = await attempt('Result metadata and viewer', () => renderSession(dir, result))
      // Only optional transcoding is allowed to degrade a green recorded test.
      // Never replace a product assertion or timeout with an artifact error.
      if (!originalFailed && !skipped && (missingEvidence || !saved)) {
        throw new Error(result.failure || 'Could not save Reel metadata')
      }
    })()
    return finishing
  }

  // Unlike a bare finally, this hook runs even when Vitest times out a callback
  // waiting on an arbitrary, uncancellable promise. Finalization is idempotent.
  test.onTestFinished(async ({ task }) => {
    const errors = task.result?.errors?.map((error) => error.stack || error.message).join('\n')
    if (!finishing) {
      await finish(errors, task.result?.state === 'skip')
    } else {
      // A completed recording keeps its own outcome. The reporter captures
      // later assertion/cleanup failures on the parent scenario.
      try {
        await finishing
      } catch (error) {
        if (!errors) throw error
      }
    }
  }, 90_000)

  const active = () => {
    test.signal.throwIfAborted()
    if (finishing) throw new Error('Browser session already finalized')
  }
  try {
    await mkdir(dir, { recursive: true })
    await snapshotSource(source, join(dir, 'scenario.ts'))
    active()
    const open = options.open ?? openChromium(options)
    surface = await open({
      baseURL: config.target.baseURL,
      videoDir: join(dir, '.video'),
      size: { width: 1280, height: 800 },
      film: config.film,
    })
    const { context } = surface
    page = surface.page
    waitForHydrationOnLoad(page)
    context.on('page', waitForHydrationOnLoad)
    active()
    context.setDefaultTimeout(5000)
    context.setDefaultNavigationTimeout(10_000)
    await context.tracing.start({ screenshots: true, snapshots: true, sources: true })
    active()
    await body({
      page,
      target: config.target,
      async step(label, action) {
        active()
        await context.tracing.group(label)
        try {
          await action()
        } finally {
          if (!finishing) await attempt('Trace group close', () => context.tracing.groupEnd())
        }
        active()
        const screenshot = `${String(result.steps.length).padStart(2, '0')}-${slug(label)}.png`
        await page!.screenshot({ path: join(dir, screenshot), timeout: 5000 })
        result.steps.push({ label, screenshot, elapsedMs: Date.now() - started })
        if (config.film) await delay(1500, undefined, { signal: test.signal })
      },
    })
  } catch (error) {
    failure = error
    // Launch/context creation can finish after timeout teardown began. Close any
    // late-arriving resources as well, without replacing the original failure.
    if (finishing && surface) {
      await attempt('Late context close', () => surface!.closeContext())
      await attempt('Late browser close', () => surface!.closeOwner())
    }
    throw error
  } finally {
    // Normal completion closes now; the test-finish hook remains the fallback
    // for a timeout on an arbitrary promise that never reaches this finally.
    if (!test.signal.aborted && !finishing) await finish()
  }
}

function registerSharedBrowserCleanup() {
  const vitestWorker = Reflect.get(globalThis, '__vitest_worker__') as
    | { onCleanup?: (listener: () => unknown) => void }
    | undefined
  vitestWorker?.onCleanup?.(closeSharedBrowsers)
  if (!sharedBrowserGlobal[CLEANUP_REGISTERED_SYMBOL]) {
    sharedBrowserGlobal[CLEANUP_REGISTERED_SYMBOL] = true
    process.once('beforeExit', () => {
      void closeSharedBrowsers()
    })
  }
}

function normalizeSpkiPins(spkiPins?: readonly string[]): string[] {
  return spkiPins?.length ? [...new Set(spkiPins)].toSorted() : []
}

async function acquireChromium(
  film: boolean,
  spkiPins?: readonly string[],
  channel?: 'chromium',
): Promise<Browser> {
  registerSharedBrowserCleanup()
  const pins = normalizeSpkiPins(spkiPins)
  const key = JSON.stringify([film, pins, channel])
  const existing = sharedBrowsers.get(key)
  if (existing) {
    const browser = await existing.catch(() => undefined)
    if (browser?.isConnected()) return browser
    if (sharedBrowsers.get(key) === existing) sharedBrowsers.delete(key)
  }
  const launching = chromium.launch({
    channel,
    headless: true,
    slowMo: film ? 400 : 0,
    timeout: 15_000,
    ...(pins.length ? { args: [`--ignore-certificate-errors-spki-list=${pins.join(',')}`] } : {}),
  })
  sharedBrowsers.set(key, launching)
  try {
    const browser = await launching
    browser.once('disconnected', () => {
      if (sharedBrowsers.get(key) === launching) sharedBrowsers.delete(key)
    })
    return browser
  } catch (error) {
    if (sharedBrowsers.get(key) === launching) sharedBrowsers.delete(key)
    throw error
  }
}

async function createChromiumContext(
  options: BrowserContextOptions,
  film: boolean,
  spkiPins?: readonly string[],
  channel?: 'chromium',
) {
  const browser = await acquireChromium(film, spkiPins, channel)
  try {
    return { browser, context: await browser.newContext(options) }
  } catch (error) {
    if (browser.isConnected()) throw error
    const relaunched = await acquireChromium(film, spkiPins, channel)
    return { browser: relaunched, context: await relaunched.newContext(options) }
  }
}

function openChromium({
  storageState,
  spkiPins,
  channel,
}: {
  storageState?: BrowserContextOptions['storageState']
  spkiPins?: readonly string[]
  channel?: 'chromium'
}): OpenSurface {
  return async ({ baseURL, videoDir, size, film }) => {
    const { browser, context } = await createChromiumContext(
      {
        baseURL,
        viewport: size,
        colorScheme: 'dark',
        storageState,
        ...(film ? { recordVideo: { dir: videoDir, size } } : {}),
      },
      film,
      spkiPins,
      channel,
    )
    let contextClosed = false
    context.once('close', () => {
      contextClosed = true
    })
    const isContextClosed = () =>
      contextClosed || !browser.isConnected() || !browser.contexts().includes(context)
    const closeContext = async () => {
      if (!isContextClosed()) await context.close()
      contextClosed = true
    }
    try {
      const page = await context.newPage()
      const video = page.video()
      return {
        context,
        page,
        closeContext,
        // saveAs still needs Playwright's connection, even after context.close
        // finalized the recording. Save while the shared browser remains connected.
        async saveVideo(path) {
          if (!video) throw new Error('The context recorded no video')
          await video.saveAs(path)
        },
        closeOwner: closeContext,
        ownerClosed: isContextClosed,
      }
    } catch (error) {
      await context.close().catch(() => {})
      throw error
    }
  }
}
