// PROTOTYPE. Throwaway. Do not merge to main.
//
// Three variants of the notification opt-in in Reef, switchable via `?variant=`
// on the real app shell and Approvals page. Nothing here calls Coral or the
// browser's Push API: the browser, the switch and the sign-out are simulated in
// memory, and the bar at the bottom drives them.
//
//   A  Account menu      The switch lives in the account menu. Reef never offers.
//   B  Approvals page    A row at the top of the Approvals page offers and holds the switch.
//   C  After a request   Reef offers once, after your first decision. A bell in the sidebar holds the switch.
//   D  Settings page     The standard pattern: Settings > Notifications for every user, plus one bar that asks softly.
//
// Question: https://github.com/withcoral/coral/issues/3835
import { createContext, use, useEffect, useState, type ReactNode } from 'react'
import { useSearchParams } from 'react-router'
import { Link } from 'react-router'
import { Banner, Button, Card, Menu } from '@/wax/components'
import { PageLayout } from '@/wax/components/page-layout'
import { CatalogToolbar } from '@/components/catalog'
import { Icon } from '@/wax/components/icon'
import { Switch } from '@/wax/components/inputs'
import { Pill } from '@/wax/components/pill'
import * as SettingRow from '@/wax/components/setting-row'
import { SidebarButton } from '@/wax/components/sidebar-button/sidebar-button'

const VARIANTS = {
  A: 'Account menu',
  B: 'Approvals page',
  C: 'After a request',
  D: 'Settings page + soft ask',
} as const
type Variant = keyof typeof VARIANTS
const KEYS = Object.keys(VARIANTS) as Variant[]

/** What the simulated browser says about notifications. */
type Browser = 'ask' | 'allowed' | 'blocked' | 'unsupported'
/** What the simulated sign-out does to this browser's switch. */
type SignOutRule = 'off' | 'stays'

interface State {
  variant: Variant
  browser: Browser
  /** The switch for this browser. On means Coral holds a Notification Subscription. */
  on: boolean
  /** The browser's own permission prompt is open. */
  prompting: boolean
  /** Variant C: you decided a first request. */
  decidedFirst: boolean
  /** Variant C: you answered the offer, either way. */
  offerAnswered: boolean
  signOutRule: SignOutRule
  /** The last simulated event, in words. */
  log: string
  /** A fake OS notification on screen. */
  shown: { title: string; body: string } | null
}

interface Prototype extends State {
  turnOn: () => void
  turnOff: () => void
  sendTest: () => void
  dismissOffer: () => void
}

const Context = createContext<Prototype | null>(null)

const START: State = {
  variant: 'D',
  browser: 'ask',
  on: false,
  prompting: false,
  decidedFirst: false,
  offerAnswered: false,
  signOutRule: 'off',
  log: 'Fresh browser. Notifications are off.',
  shown: null,
}

const enabled = import.meta.env.DEV

export function NotificationPrototype({ children }: { children: ReactNode }) {
  const [params, setParams] = useSearchParams()
  const fromUrl = params.get('variant')?.toUpperCase()
  const [state, setState] = useState<State>({
    ...START,
    variant: KEYS.includes(fromUrl as Variant) ? (fromUrl as Variant) : 'D',
  })
  const set = (next: Partial<State>) => setState((s) => ({ ...s, ...next }))

  // Reef's own links drop the search param, so the tab remembers the variant.
  useEffect(() => {
    if (fromUrl && KEYS.includes(fromUrl as Variant)) {
      sessionStorage.setItem('prototype:variant', fromUrl)
      setState((s) => (s.variant === fromUrl ? s : { ...s, variant: fromUrl as Variant }))
      return
    }
    const kept = sessionStorage.getItem('prototype:variant') as Variant | null
    if (kept && KEYS.includes(kept)) setState((s) => ({ ...s, variant: kept }))
  }, [fromUrl])

  const pick = (variant: Variant) => {
    sessionStorage.setItem('prototype:variant', variant)
    set({ variant })
    setParams(
      (p) => {
        p.set('variant', variant)
        return p
      },
      { replace: true, preventScrollReset: true },
    )
  }
  const cycle = (by: number) =>
    pick(KEYS[(KEYS.indexOf(state.variant) + by + KEYS.length) % KEYS.length])

  useEffect(() => {
    if (!enabled) return
    const onKey = (event: KeyboardEvent) => {
      const el = document.activeElement
      if (el && el.matches('input, textarea, select, [contenteditable]')) return
      if (event.key === 'ArrowLeft') cycle(-1)
      if (event.key === 'ArrowRight') cycle(1)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  })

  if (!enabled) return <>{children}</>

  const value: Prototype = {
    ...state,
    turnOn: () => {
      if (state.browser === 'ask')
        set({ prompting: true, log: 'Reef asked the browser. The browser shows its prompt.' })
      else if (state.browser === 'allowed')
        set({
          on: true,
          offerAnswered: true,
          log: 'On. Coral recorded a Notification Subscription. No prompt: the browser already allows it.',
        })
    },
    turnOff: () => set({ on: false, log: 'Off. Coral removed the Notification Subscription.' }),
    sendTest: () =>
      set({
        shown: { title: 'Coral', body: 'Notifications work in this browser.' },
        log: 'Coral sent a test push to this browser only.',
      }),
    dismissOffer: () =>
      set({ offerAnswered: true, log: 'You said "Not now". Reef does not offer again.' }),
  }

  const answerPrompt = (allow: boolean) =>
    allow
      ? set({
          prompting: false,
          browser: 'allowed',
          on: true,
          offerAnswered: true,
          log: 'You allowed it. Coral recorded a Notification Subscription.',
        })
      : set({
          prompting: false,
          browser: 'blocked',
          on: false,
          offerAnswered: true,
          log: 'You blocked it. Only the browser settings can undo this.',
        })

  const signOutAndIn = () =>
    state.signOutRule === 'stays' && state.on && state.browser === 'allowed'
      ? set({
          log: 'Signed out: subscription removed. Signed in: the switch was still on, so Reef recorded it again. No prompt.',
        })
      : set({
          on: false,
          log: state.on
            ? 'Signed out: subscription removed and the switch turned off. Signed in: off. One click turns it on, with no prompt.'
            : 'Signed out and in. Nothing changed.',
        })

  return (
    <Context value={value}>
      {children}
      {state.prompting && (
        <div style={css.prompt} role="dialog" aria-label="Simulated browser prompt">
          <div style={{ fontWeight: 600 }}>localhost:5173 wants to</div>
          <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            <Icon name="Bell" size="16" color="inherit" /> Show notifications
          </div>
          <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
            <button style={css.promptButton} onClick={() => answerPrompt(false)}>
              Block
            </button>
            <button style={css.promptButton} onClick={() => answerPrompt(true)}>
              Allow
            </button>
          </div>
          <div style={css.hint}>simulated browser prompt</div>
        </div>
      )}
      {state.shown && (
        <button style={css.osNote} onClick={() => set({ shown: null })}>
          <div style={{ fontWeight: 600 }}>{state.shown.title}</div>
          <div>{state.shown.body}</div>
          <div style={css.hint}>simulated OS notification · click to dismiss</div>
        </button>
      )}
      <div style={css.bar}>
        <div style={css.barRow}>
          <button style={css.barButton} aria-label="Previous variant" onClick={() => cycle(-1)}>
            ←
          </button>
          <strong style={{ minWidth: 190, textAlign: 'center' }}>
            {state.variant} ({VARIANTS[state.variant]})
          </strong>
          <button style={css.barButton} aria-label="Next variant" onClick={() => cycle(1)}>
            →
          </button>
          <span style={css.sep} />
          <label>
            Browser{' '}
            <select
              style={css.select}
              value={state.browser}
              onChange={(e) => {
                const browser = e.target.value as Browser
                set({
                  browser,
                  prompting: false,
                  on: browser === 'allowed' ? state.on : false,
                  log: `Browser set to "${browser}".`,
                })
              }}
            >
              <option value="ask">not asked yet</option>
              <option value="allowed">allowed</option>
              <option value="blocked">blocked</option>
              <option value="unsupported">no Web Push</option>
            </select>
          </label>
          <button
            style={css.barButton}
            onClick={() =>
              set({
                decidedFirst: true,
                log: 'You decided your first request in this browser.',
              })
            }
          >
            A request needs you
          </button>
          <label>
            Sign-out{' '}
            <select
              style={css.select}
              value={state.signOutRule}
              onChange={(e) => set({ signOutRule: e.target.value as SignOutRule })}
            >
              <option value="off">turns the switch off</option>
              <option value="stays">keeps the switch on</option>
            </select>
          </label>
          <button style={css.barButton} onClick={signOutAndIn}>
            Sign out, sign in
          </button>
          <button
            style={css.barButton}
            onClick={() =>
              setState((s) => ({ ...START, variant: s.variant, signOutRule: s.signOutRule }))
            }
          >
            Reset
          </button>
        </div>
        <div style={css.barRow}>
          <code style={css.state}>
            switch={state.on ? 'on' : 'off'} · subscription={state.on ? 'recorded' : 'none'} ·
            browser={state.browser} · offer=
            {state.offerAnswered ? 'answered' : state.decidedFirst ? 'showing' : 'not yet'}
          </code>
          <span style={{ opacity: 0.8 }}>{state.log}</span>
        </div>
      </div>
    </Context>
  )
}

const BLOCKED = 'Allow notifications for this site in your browser settings.'

function Status({ on }: { on: boolean }) {
  // An icon and a word, so the state does not rest on colour.
  return (
    <Pill color={on ? 'green' : 'gray'} size="small">
      <Icon name={on ? 'BellRing' : 'Bell'} size="14" />
      {on ? 'On' : 'Off'}
    </Pill>
  )
}

// ---------------------------------------------------------------- Variant D

export const NOTIFICATION_SETTINGS_PATH = '/settings/notifications'

/** The variant on screen, for the few places in Reef that the prototype rewires. */
export function usePrototypeVariant() {
  return use(Context)?.variant
}

/** One bar at the top of every page. It shows while a request needs you and you have not answered it. */
export function SoftAsk() {
  const p = use(Context)
  if (!p || p.variant !== 'D') return null
  if (p.browser !== 'ask' && p.browser !== 'allowed') return null
  if (!p.decidedFirst || p.offerAnswered || p.on) return null
  return (
    <div style={{ padding: '12px 16px 0' }}>
      <Banner
        variant="info"
        title="Get a notification when a request needs you."
        action={
          <span style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            <Button.Container variant="secondary" onClick={p.turnOn}>
              <Button.Text>Turn on</Button.Text>
            </Button.Container>
            <Button.Container variant="bare" onClick={p.dismissOffer}>
              <Button.Text>Not now</Button.Text>
            </Button.Container>
          </span>
        }
      />
    </div>
  )
}

/** Settings > Notifications. Every user has it, not only an organization owner. */
export function NotificationSettingsPage() {
  const p = use(Context)
  if (!p) return null
  const blocked = p.browser === 'blocked'
  return (
    <PageLayout
      breadcrumbs={[{ id: 'current', type: 'text', text: 'Notifications' }]}
      titled
      compact
    >
      <CatalogToolbar title="Notifications" />
      {p.browser === 'unsupported' ? (
        <Card.Card
          title="Notifications in this browser"
          description="This browser cannot show Coral notifications."
        />
      ) : (
        <>
          {blocked && (
            <Banner variant="warning" title="This browser blocks notifications.">
              {BLOCKED}
            </Banner>
          )}
          <Card.Card
            title="Notifications in this browser"
            description="Get a notification when a request needs you. This applies to this browser only."
            action={
              <Switch
                aria-label="Notifications in this browser"
                checked={p.on}
                disabled={blocked}
                onCheckedChange={(on) => (on ? p.turnOn() : p.turnOff())}
              />
            }
          />
          <Card.Card
            title="Test notification"
            description={
              p.on
                ? 'Send a test notification to this browser.'
                : 'Turn on notifications to send a test.'
            }
            action={
              <Button.Container variant="secondary" disabled={!p.on} onClick={p.sendTest}>
                <Button.Text>Send a test</Button.Text>
              </Button.Container>
            }
          />
        </>
      )}
    </PageLayout>
  )
}

/** The personal group of the settings nav, above the organization's. */
export function SettingsNavPersonal({
  isMinimized,
  current,
}: {
  isMinimized: boolean
  current: boolean
}) {
  const p = use(Context)
  if (!p || p.variant !== 'D') return null
  return (
    <div role="group" aria-label="Your account">
      {!isMinimized && (
        <div style={{ fontSize: 12, opacity: 0.6, padding: '8px 8px 4px' }}>Your account</div>
      )}
      <SidebarButton
        as={Link}
        to={NOTIFICATION_SETTINGS_PATH}
        icon="Bell"
        aria-label="Notifications"
        title="Notifications"
        isMinimized={isMinimized}
        isActive={current}
        aria-current={current ? 'page' : undefined}
      >
        Notifications
      </SidebarButton>
    </div>
  )
}

// ---------------------------------------------------------------- Variant A

/** In the account menu, above Appearance. Reef never offers; you go and find it. */
export function AccountMenuNotifications() {
  const p = use(Context)
  if (!p || p.variant !== 'A' || p.browser === 'unsupported') return null
  return (
    <>
      <Menu.Submenu>
        <Menu.SubmenuTrigger icon={p.on ? 'BellRing' : 'Bell'}>
          Notifications · {p.browser === 'blocked' ? 'Blocked' : p.on ? 'On' : 'Off'}
        </Menu.SubmenuTrigger>
        <Menu.SubmenuContent>
          {p.browser === 'blocked' ? (
            <>
              <Menu.Item disabled icon="Ban">
                This browser blocks notifications
              </Menu.Item>
              <Menu.Item href="https://withcoral.com/docs" newTab icon="ExternalLink">
                Learn how to allow them
              </Menu.Item>
            </>
          ) : (
            <>
              <Menu.RadioGroup
                ariaLabel="Notifications in this browser"
                value={p.on ? 'on' : 'off'}
                onValueChange={(v: string) => (v === 'on' ? p.turnOn() : p.turnOff())}
              >
                <Menu.RadioItem closeOnClick={false} value="on">
                  On in this browser
                </Menu.RadioItem>
                <Menu.RadioItem closeOnClick={false} value="off">
                  Off
                </Menu.RadioItem>
              </Menu.RadioGroup>
              <Menu.Separator />
              <Menu.Item icon="Zap" disabled={!p.on} closeOnClick={false} onClick={p.sendTest}>
                Send a test notification
              </Menu.Item>
            </>
          )}
        </Menu.SubmenuContent>
      </Menu.Submenu>
      <Menu.Separator />
    </>
  )
}

// ---------------------------------------------------------------- Variant B

/** At the top of the Approvals page. Off, it is the offer. On, it shrinks to one quiet line. */
export function ApprovalsNotificationRow() {
  const p = use(Context)
  if (!p || p.variant !== 'B' || p.browser === 'unsupported') return null
  if (p.browser === 'blocked')
    return (
      <Banner variant="warning" title="This browser blocks notifications.">
        {BLOCKED}
      </Banner>
    )
  if (p.on)
    return (
      <div style={css.quiet}>
        <Status on />
        <span style={{ flex: 1 }}>Notifications are on in this browser.</span>
        <Button.Container variant="bare" size="22" onClick={p.sendTest}>
          <Button.Text>Send a test</Button.Text>
        </Button.Container>
        <Button.Container variant="bare" size="22" onClick={p.turnOff}>
          <Button.Text>Turn off</Button.Text>
        </Button.Container>
      </div>
    )
  return (
    <div style={css.card}>
      <SettingRow.Row
        label="Notifications"
        value={<Status on={false} />}
        description="Get a notification in this browser when a request needs you."
        action={
          <Button.Container variant="secondary" onClick={p.turnOn}>
            <Button.Text>Turn on</Button.Text>
          </Button.Container>
        }
      />
    </div>
  )
}

// ---------------------------------------------------------------- Variant C

/** Shows once, after your first decision, at the top of the Approvals page. */
export function FirstRequestOffer() {
  const p = use(Context)
  if (!p || p.variant !== 'C') return null
  if (p.browser !== 'ask' && p.browser !== 'allowed') return null
  if (!p.decidedFirst || p.offerAnswered || p.on) return null
  return (
    <Banner
      variant="info"
      title="Get a notification the next time a request needs you."
      action={
        <span style={{ display: 'flex', gap: 8 }}>
          <Button.Container variant="bare" onClick={p.dismissOffer}>
            <Button.Text>Not now</Button.Text>
          </Button.Container>
          <Button.Container variant="secondary" onClick={p.turnOn}>
            <Button.Text>Turn on</Button.Text>
          </Button.Container>
        </span>
      }
    />
  )
}

/** A bell in the sidebar footer, above Help. Its menu holds the switch for this browser. */
export function SidebarBell({ isMinimized }: { isMinimized: boolean }) {
  const p = use(Context)
  if (!p || p.variant !== 'C' || p.browser === 'unsupported') return null
  const blocked = p.browser === 'blocked'
  const label = `Notifications: ${blocked ? 'blocked' : p.on ? 'on' : 'off'}`
  return (
    <Menu.Container>
      <Menu.Trigger
        render={
          <SidebarButton
            aria-label={label}
            title={label}
            icon={blocked ? 'Ban' : p.on ? 'BellRing' : 'Bell'}
            isMinimized={isMinimized}
          />
        }
      >
        Notifications
      </Menu.Trigger>
      <Menu.Content align={isMinimized ? 'end' : 'start'} side={isMinimized ? 'right' : 'top'}>
        <div style={css.popover}>
          {blocked ? (
            <>
              <strong>This browser blocks notifications.</strong>
              <span>{BLOCKED}</span>
            </>
          ) : (
            <>
              <label style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
                <span style={{ flex: 1 }}>
                  <strong>Notify me in this browser</strong>
                  <br />
                  <span style={{ opacity: 0.7 }}>When a request needs you.</span>
                </span>
                <Switch
                  aria-label="Notify me in this browser"
                  checked={p.on}
                  onCheckedChange={(on) => (on ? p.turnOn() : p.turnOff())}
                />
              </label>
              {p.on && (
                <Button.Container variant="secondary" size="22" onClick={p.sendTest}>
                  <Button.Text>Send a test notification</Button.Text>
                </Button.Container>
              )}
            </>
          )}
        </div>
      </Menu.Content>
    </Menu.Container>
  )
}

// The bar and the fakes look unlike Reef on purpose: they are not the design under review.
const css = {
  bar: {
    position: 'fixed',
    bottom: 12,
    left: '50%',
    transform: 'translateX(-50%)',
    zIndex: 100000,
    background: '#111',
    color: '#fff',
    borderRadius: 14,
    padding: '8px 14px',
    font: '12px/1.4 system-ui',
    boxShadow: '0 6px 24px rgba(0,0,0,.45)',
    border: '2px solid #ff3d8b',
    display: 'flex',
    flexDirection: 'column',
    gap: 6,
    maxWidth: '96vw',
  },
  barRow: { display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' },
  barButton: {
    background: '#333',
    color: '#fff',
    border: 0,
    borderRadius: 8,
    padding: '4px 10px',
    cursor: 'pointer',
    font: 'inherit',
  },
  select: {
    background: '#333',
    color: '#fff',
    border: 0,
    borderRadius: 8,
    padding: '4px 6px',
    font: 'inherit',
  },
  sep: { width: 1, height: 18, background: '#555' },
  state: { background: '#222', padding: '2px 8px', borderRadius: 6, color: '#ffd1e3' },
  prompt: {
    position: 'fixed',
    top: 12,
    left: 90,
    zIndex: 100000,
    background: '#fff',
    color: '#111',
    borderRadius: 10,
    padding: 14,
    width: 300,
    font: '13px/1.4 system-ui',
    boxShadow: '0 6px 24px rgba(0,0,0,.35)',
    border: '2px solid #ff3d8b',
    display: 'flex',
    flexDirection: 'column',
    gap: 10,
  },
  promptButton: {
    border: '1px solid #bbb',
    background: '#f4f4f4',
    color: '#111',
    borderRadius: 16,
    padding: '4px 14px',
    cursor: 'pointer',
    font: 'inherit',
  },
  osNote: {
    position: 'fixed',
    top: 12,
    right: 12,
    zIndex: 100000,
    background: '#f2f2f2',
    color: '#111',
    borderRadius: 12,
    padding: 12,
    width: 300,
    textAlign: 'left',
    font: '13px/1.4 system-ui',
    boxShadow: '0 6px 24px rgba(0,0,0,.35)',
    border: '2px solid #ff3d8b',
    cursor: 'pointer',
  },
  hint: { fontSize: 10, color: '#c2185b', textTransform: 'uppercase', letterSpacing: 0.5 },
  quiet: { display: 'flex', alignItems: 'center', gap: 8, fontSize: 13, opacity: 0.9 },
  card: { border: '1px solid rgba(128,128,128,.3)', borderRadius: 10, padding: '0 14px' },
  popover: {
    display: 'flex',
    flexDirection: 'column',
    gap: 10,
    padding: 10,
    width: 260,
    fontSize: 13,
  },
} satisfies Record<string, React.CSSProperties>
