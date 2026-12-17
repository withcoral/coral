// @vitest-environment happy-dom

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  answerOffer,
  closeStaleNotifications,
  disableNotifications,
  PushRefusal,
  sendTestNotification,
  signOutNotifications,
  enabledFor,
  enableNotifications,
  needsHomeScreen,
  offersNotifications,
  onBrowserChange,
  onPush,
  publicKey,
  renewNotifications,
  unavailableReason,
} from './web-push'
import {
  getRegistration,
  getSubscription,
  key,
  shown,
  stubPushBrowser,
  subscribe,
  subscription,
  unregister,
  workerSays,
} from './web-push.test-support'

const user = 'users/sam'
const csrf = 'csrf'
const { unsubscribe } = subscription

function freshBrowser() {
  getRegistration.mockResolvedValueOnce(undefined)
  getSubscription.mockResolvedValueOnce(null)
}

const requests: string[] = []
/** Coral's answer to the next read of the current requests. */
let currentRequests: () => Response
const resource = vi.fn(async (_path: string, { body }: RequestInit) => {
  const intent = (body as URLSearchParams).get('intent')!
  requests.push(intent)
  if (intent === 'current') return currentRequests()
  return intent === 'key'
    ? Response.json({ publicKey: 'BAEC' })
    : new Response(null, { status: 204 })
})

/** Shows one notification for each tag and returns the tags still shown. */
function show(...tags: string[]) {
  for (const tag of tags)
    shown.push({
      tag,
      close: () =>
        void shown.splice(
          shown.findIndex((n) => n.tag === tag),
          1,
        ),
    })
  return () => shown.map((notification) => notification.tag)
}

beforeEach(() => {
  stubPushBrowser()
  let queue = Promise.resolve()
  Object.assign(navigator, {
    locks: {
      request(_name: string, ...args: [() => Promise<void>] | [LockOptions, () => Promise<void>]) {
        const work = args.length === 1 ? args[0] : args[1]
        queue = queue.then(work, work)
        return queue
      },
    },
  })
  vi.stubGlobal('fetch', resource)
})
afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  localStorage.clear()
  requests.length = 0
  vi.clearAllMocks()
})

it('without browser locks, users can opt in and out but a page load cannot renew', async () => {
  Object.assign(navigator, { locks: undefined })
  await enableNotifications(user, csrf, key)
  expect(enabledFor(user)).toBe(true)
  await renewNotifications(user, csrf)
  await disableNotifications(csrf)
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('a renewal queued behind opt-out does not restore the subscription', async () => {
  await enableNotifications(user, csrf, key)
  await Promise.all([disableNotifications(csrf), renewNotifications(user, csrf)])
  expect(requests).toEqual(['register', 'key', 'remove'])
  expect(enabledFor(user)).toBe(false)
})

it('shares the key request when Settings opens during renewal and checks again later', async () => {
  await enableNotifications(user, csrf, key)
  const [, current] = await Promise.all([renewNotifications(user, csrf), publicKey(csrf)])
  expect(current).toEqual(key)
  expect(requests).toEqual(['register', 'key', 'renew'])
  await publicKey(csrf)
  expect(requests.at(-1)).toBe('key')
})

it('tests only the current subscription without registering or prompting', async () => {
  await enableNotifications(user, csrf, key)
  await sendTestNotification(user, csrf)
  expect(requests).toEqual(['register', 'test'])
  expect(Object.fromEntries(resource.mock.lastCall![1].body as URLSearchParams)).toEqual({
    csrf,
    intent: 'test',
    endpoint: subscription.endpoint,
  })
  await expect(sendTestNotification('users/other', csrf)).rejects.toThrow(PushRefusal)
  Object.assign(Notification, { permission: 'default' })
  await expect(sendTestNotification(user, csrf)).rejects.toThrow(PushRefusal)
  expect(requests).toEqual(['register', 'test'])
  expect(Notification.requestPermission).not.toHaveBeenCalled()
})

it('discards a gone subscription but keeps the browser opted in for a fresh one', async () => {
  await enableNotifications(user, csrf, key)
  resource.mockResolvedValueOnce(Response.json({ error: 'Expired' }, { status: 410 }))
  await expect(sendTestNotification(user, csrf)).rejects.toThrow('Expired')
  expect(unsubscribe).toHaveBeenCalledOnce()
  expect(enabledFor(user)).toBe(true)
})

it('sign-out stops later renewal even if the browser refuses to unsubscribe', async () => {
  await enableNotifications(user, csrf, key)
  unsubscribe.mockRejectedValueOnce(new Error('Browser busy'))
  await signOutNotifications(csrf)
  await renewNotifications(user, csrf)
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
})

it('sign-out removes this browser even if storage is blocked', async () => {
  await enableNotifications(user, csrf, key)
  vi.stubGlobal('localStorage', {
    removeItem() {
      throw new Error('Storage blocked')
    },
  })
  await signOutNotifications(csrf)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('sign-out removes this browser even when another tab keeps the lock', async () => {
  await enableNotifications(user, csrf, key)
  vi.useFakeTimers()
  // Happy DOM's AbortSignal.timeout uses the window's real timer.
  vi.spyOn(AbortSignal, 'timeout').mockImplementation((delay) => {
    const controller = new AbortController()
    setTimeout(() => controller.abort(), delay)
    return controller.signal
  })
  Object.assign(navigator, {
    locks: {
      request: (_name: string, { signal }: LockOptions) =>
        new Promise((_, reject) => {
          signal?.addEventListener('abort', () => reject(signal.reason))
        }),
    },
  })
  const signedOut = signOutNotifications(csrf)
  await vi.advanceTimersByTimeAsync(3000)
  await signedOut
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('rolls back registration if the browser cannot save the switch', async () => {
  freshBrowser()
  subscribe.mockResolvedValueOnce(subscription)
  vi.spyOn(localStorage, 'setItem').mockImplementationOnce(() => {
    throw new Error('Storage full')
  })
  await expect(enableNotifications(user, csrf, key)).rejects.toThrow('Storage full')
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
  expect(unregister).toHaveBeenCalledOnce()
})

it('explains missing Web Push support before asking for permission', () => {
  vi.stubGlobal('PushManager', undefined)
  expect(unavailableReason()).toBe('This browser does not support Web Push.')
  expect(Notification.requestPermission).not.toHaveBeenCalled()
})

it.each(['AbortError', 'NotSupportedError'])(
  'explains an unavailable push service when subscribe fails with %s after permission was granted',
  async (name) => {
    freshBrowser()
    subscribe.mockRejectedValueOnce(
      new DOMException('Registration failed - push service error', name),
    )
    expect(unavailableReason()).toBeUndefined()
    const attempt = enableNotifications(user, csrf, key)
    await expect(attempt).rejects.toThrow(PushRefusal)
    await expect(attempt).rejects.toThrow(
      'Web Push is unavailable in this browser. Try another browser.',
    )
    expect(enabledFor(user)).toBe(false)
    expect(resource).not.toHaveBeenCalled()
    expect(unregister).toHaveBeenCalledOnce()
  },
)

it('keeps a new worker after successful opt-in', async () => {
  freshBrowser()
  subscribe.mockResolvedValueOnce(subscription)
  await enableNotifications(user, csrf, key)
  expect(enabledFor(user)).toBe(true)
  expect(unregister).not.toHaveBeenCalled()
})

it.each([
  { worker: 'new', subscription: 'new' },
  { worker: 'existing', subscription: 'new' },
  { worker: 'existing', subscription: 'existing' },
])(
  'rolls back only new resources on refusal with a $worker worker and $subscription subscription',
  async (state) => {
    if (state.worker === 'new') getRegistration.mockResolvedValueOnce(undefined)
    if (state.subscription === 'new') {
      getSubscription.mockResolvedValueOnce(null)
      subscribe.mockResolvedValueOnce(subscription)
    }
    resource.mockResolvedValueOnce(
      Response.json({ error: 'Push service refused.' }, { status: 400 }),
    )
    await expect(enableNotifications(user, csrf, key)).rejects.toThrow('Push service refused.')
    expect(enabledFor(user)).toBe(false)
    expect(resource).toHaveBeenCalledTimes(1)
    expect(unsubscribe).toHaveBeenCalledTimes(state.subscription === 'new' ? 1 : 0)
    expect(unregister).toHaveBeenCalledTimes(state.worker === 'new' ? 1 : 0)
  },
)

it('a signed-in load cannot transfer the browser or ask for permission', async () => {
  await enableNotifications(user, csrf, key)
  await renewNotifications('users/other', csrf)
  for (const permission of ['default', 'denied']) {
    Object.assign(Notification, { permission })
    await renewNotifications(user, csrf)
  }
  expect(requests).toEqual(['register'])
  expect(Notification.requestPermission).not.toHaveBeenCalled()
  expect(enabledFor(user)).toBe(true)
  Object.assign(Notification, { permission: 'granted' })
  await renewNotifications(user, csrf)
  expect(requests).toEqual(['register', 'key', 'renew'])
})

it('closes only the notifications whose requests left the queue', async () => {
  localStorage.setItem('coral:notifications:browser', user)
  const tags = show('work/approval/settled', 'work/approval/waiting', 'coral-test')
  currentRequests = () => Response.json({ ids: ['work/approval/waiting', 'work/approval/new'] })
  await closeStaleNotifications(user, csrf)
  expect(tags()).toEqual(['work/approval/waiting', 'coral-test'])
})

it.each([
  [
    'a failed read',
    () => Response.json({ error: 'Coral is unavailable.' }, { status: 503 }),
    new PushRefusal('Coral is unavailable.', 503),
  ],
  ['an answer without a list', () => Response.json({}), new Error('Invalid notification list')],
  [
    'a list that names no request',
    () => Response.json({ ids: [null] }),
    new Error('Invalid notification list'),
  ],
])('keeps every notification after %s', async (_case, answer, refusal) => {
  localStorage.setItem('coral:notifications:browser', user)
  const tags = show('work/approval/settled')
  currentRequests = answer
  await expect(closeStaleNotifications(user, csrf)).rejects.toStrictEqual(refusal)
  expect(tags()).toEqual(['work/approval/settled'])
})

it('keeps the notifications of the person who opted in when another signs in', async () => {
  localStorage.setItem('coral:notifications:browser', 'users/alex')
  const tags = show('work/approval/theirs')
  currentRequests = () => Response.json({ ids: [] })
  await closeStaleNotifications(user, csrf)
  expect(tags()).toEqual(['work/approval/theirs'])
  expect(requests).toEqual([])
})

it('keeps every notification when the browser passes to another person during the read', async () => {
  localStorage.setItem('coral:notifications:browser', user)
  const tags = show('work/approval/settled')
  currentRequests = () => {
    localStorage.setItem('coral:notifications:browser', 'users/alex')
    return Response.json({ ids: [] })
  }
  await closeStaleNotifications(user, csrf)
  expect(requests).toEqual(['current'])
  expect(tags()).toEqual(['work/approval/settled'])
})

// A late push shows after the queue change that would have closed it, so the
// page must hear of the push itself to look again.
it('hears each push the Service Worker shows, and nothing else, until it stops', () => {
  const listener = vi.fn()
  const stop = onPush(listener)
  workerSays({ web_push: 8030 })
  workerSays({ web_push: 1 })
  workerSays(null)
  expect(listener).toHaveBeenCalledOnce()
  stop()
  workerSays({ web_push: 8030 })
  expect(listener).toHaveBeenCalledOnce()
})

it('reads no queue while the browser shows no request', async () => {
  localStorage.setItem('coral:notifications:browser', user)
  show('coral-test')
  await closeStaleNotifications(user, csrf)
  expect(requests).toEqual([])
})

const iPhone = (os: string) =>
  `Mozilla/5.0 (iPhone; CPU iPhone OS ${os} like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1`
const iPadAsMac = (safari: string) =>
  `Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/${safari} Safari/605.1.15`
const install = 'Add Coral to your Home Screen to get notifications.'
const update = 'Notifications require iOS or iPadOS 16.4 or later.'
const unsupported = 'This browser does not support Web Push.'

it.each([
  ['an iPhone tab on 16.4', iPhone('16_4'), 5, false, true, install],
  ['an iPhone tab on 18', iPhone('18_6'), 5, false, true, install],
  ['an iPad tab that asks for desktop sites', iPadAsMac('17.2'), 5, false, true, install],
  ['an iPhone tab on 16.3', iPhone('16_3_1'), 5, false, false, update],
  ['an iPhone tab on 15', iPhone('15_7'), 5, false, false, update],
  ['a Mac without Web Push', iPadAsMac('15.6'), 0, false, false, unsupported],
  ['the Home Screen web app', iPhone('17_4'), 5, true, false, undefined],
  ['an iPad browser that names no version', iPadAsMac('x'), 5, false, true, install],
])('guides %s', (_name, userAgent, maxTouchPoints, push, guide, reason) => {
  vi.stubGlobal('navigator', { ...navigator, userAgent, maxTouchPoints })
  if (!push) vi.stubGlobal('PushManager', undefined)
  expect(needsHomeScreen()).toBe(guide)
  expect(unavailableReason()).toBe(reason)
})

it('shows no guide to a Home Screen web app that still lacks Web Push', () => {
  vi.stubGlobal('navigator', { ...navigator, userAgent: iPhone('17_4'), standalone: true })
  vi.stubGlobal('PushManager', undefined)
  expect(needsHomeScreen()).toBe(false)
  expect(unavailableReason()).toBe(unsupported)
})

it.each<[string, NotificationPermission, () => unknown, boolean]>([
  ['a browser that was never asked', 'default', () => {}, true],
  ['a browser that already allows notifications', 'granted', () => {}, true],
  ['a browser that blocks notifications', 'denied', () => {}, false],
  ['a browser without Web Push', 'default', () => vi.stubGlobal('PushManager', undefined), false],
  ['a browser with the switch on', 'granted', () => enableNotifications(user, csrf, key), false],
  [
    'a browser whose switch went on and off with no answer',
    'granted',
    async () => {
      await enableNotifications(user, csrf, key)
      await disableNotifications(csrf)
    },
    true,
  ],
  ['a browser that answered the offer', 'default', answerOffer, false],
  [
    'a browser that answered before another person signed in',
    'default',
    async () => {
      answerOffer()
      await signOutNotifications(csrf)
    },
    false,
  ],
])('decides the offer for %s', async (_name, permission, arrange, offered) => {
  vi.stubGlobal('Notification', { permission, requestPermission: vi.fn() })
  await arrange()
  expect(offersNotifications(user)).toBe(offered)
})

it('tells this tab each time its switch or its answer changes, until it stops', async () => {
  const heard = vi.fn()
  const stop = onBrowserChange(heard)
  answerOffer()
  expect(heard).toHaveBeenCalledTimes(1)
  await enableNotifications(user, csrf, key)
  expect(heard).toHaveBeenCalledTimes(2)
  await disableNotifications(csrf)
  expect(heard).toHaveBeenCalledTimes(3)
  stop()
  answerOffer()
  expect(heard).toHaveBeenCalledTimes(3)
})
