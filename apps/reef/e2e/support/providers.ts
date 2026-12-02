// Shared moves through the Provider pages. Every helper drives the real UI or
// the real MCP endpoint; none reaches into Reef or Coral internals.
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { expect } from 'vitest'
import type { Locator, Page, Request } from 'playwright'

import {
  CredentialRoute_Kind,
  type ProviderConfiguration,
  type ProviderSetup,
} from '../generated/coral/management/v1/provider_pb.ts'
import { ToolAccessState } from '../generated/coral/management/v1/policy_pb.ts'
import type { Target } from './config.ts'
import { managementClients } from './management.ts'
import { mcpToken } from './actors.ts'
import { openCreateWorkspace } from './sidebar.ts'

export { collectDataResponses } from './data-responses.ts'

/** Creates a Workspace over the management API and returns its id. */
export async function createWorkspace(accessToken: string | undefined, name: string) {
  const workspace = await managementClients(accessToken).workspaces.createWorkspace({
    displayName: name,
    requestId: crypto.randomUUID(),
  })
  return workspace.name.split('/')[1]
}

/**
 * Creates a Workspace through the sidebar dialog and returns its id. Use it
 * only for a target the management clients cannot reach.
 */
export async function createWorkspaceViaUi(page: Page, name: string) {
  await page.goto('/')
  // Hydration first: a click that lands before it opens nothing.
  await page.getByRole('button', { name: /^Open account menu for / }).waitFor()
  const landed = new URL(page.url()).pathname
  await openCreateWorkspace(page)
  await page.getByLabel('Workspace name', { exact: true }).fill(name)
  await page
    .getByRole('dialog')
    .getByRole('button', { name: 'Create workspace', exact: true })
    .click()
  // The new workspace's page names it, at another address: a User with a
  // workspace already lands on one, which may share the name.
  await breadcrumb(page, name).waitFor()
  await page.waitForURL(
    (url) => /^\/workspaces\/[0-9a-f-]{36}$/.test(url.pathname) && url.pathname !== landed,
  )
  return new URL(page.url()).pathname.split('/')[2]
}

/** The breadcrumb trail, or the crumb that reads exactly `text`. */
export function breadcrumb(page: Page, text?: string) {
  const trail = page.getByRole('navigation', {
    name: 'breadcrumb',
    exact: true,
  })
  return text === undefined ? trail : trail.getByText(text, { exact: true })
}

/**
 * Shows the custom source cards: an MCP server, then an OpenAPI document. Add
 * provider opens on the catalog, with the cards one tab away; Update provider
 * has no catalog, so the cards show at once.
 */
export async function openCustomSource(page: Page) {
  const tab = page.getByRole('tab', { name: 'Add custom', exact: true })
  const field = page.getByLabel('MCP server URL', { exact: true })
  await tab.or(field).first().waitFor()
  if (await tab.isVisible()) await tab.click()
  await field.waitFor()
}

/**
 * Chooses the OpenAPI document to read. The browser takes the file by path: a
 * buffer crosses the browser protocol as text, and a document near the 64 MiB
 * limit then outlasts the action timeout on a busy runner.
 */
export async function chooseFile(page: Page, name: string, buffer: Buffer) {
  const replace = page.getByRole('link', {
    name: 'Replace document',
    exact: true,
  })
  const input = page.getByLabel('OpenAPI file', { exact: true })
  await input.or(replace).first().waitFor({ state: 'attached' })
  if (await replace.count()) await replace.click()
  await openCustomSource(page)
  const directory = await mkdtemp(join(tmpdir(), 'reel-upload-'))
  // The browser reads the file when the form submits, so it lasts as long as the page.
  page.once('close', () => void rm(directory, { recursive: true, force: true }))
  await writeFile(join(directory, name), buffer)
  await input.setInputFiles(join(directory, name))
}

/** Configuration moves on with a Next button; every later step uses a Next link. */
export function configurationNext(page: Page) {
  return page.getByRole('button', { name: 'Next', exact: true })
}

/**
 * Walks back to Configuration from wherever the attempt is. Every step's own
 * way back goes exactly one step, so this presses it until the configuration
 * form appears; a frozen attempt revises its choices first.
 */
export async function backToConfiguration(page: Page) {
  const configuring = configurationNext(page)
  const waysBack = page.getByRole('link', { name: /^(Back|Change choices)$/ })
  // A source fetch can still be settling when this helper starts. Wait for
  // either destination state before deciding to navigate away from it.
  let step = configuring.or(waysBack).first()
  for (let hop = 0; hop < 4; hop += 1) {
    await step.waitFor({ state: 'attached' })
    if (await configuring.count()) break
    const back = waysBack.first()
    const leadsTo = (await back.getAttribute('href')) ?? ''
    await back.click()
    // The address changes before React renders the step it names, so the page
    // can still show the step this hop left. Every step's way back leads
    // somewhere else: wait for a different one, or for Configuration.
    const elsewhere = page.locator(`:not([href=${JSON.stringify(leadsTo)}])`)
    step = configuring.or(waysBack.and(elsewhere)).first()
  }
  await configuring.waitFor()
}

/**
 * Names the provider in Configuration and accepts the relisted tools.
 * Use this for drafts without a retained grant. Retention journeys name the
 * provider before authorization because reopening Configuration clears that choice.
 */
export async function setNamespace(page: Page, namespace: string) {
  if (!(await configurationNext(page).count())) await backToConfiguration(page)
  await page.getByLabel('Namespace', { exact: true }).fill(namespace)
  await confirmConfiguration(page)
  await acceptTools(page)
}

/** One destination's URL field, named by the declaration it serves. */
export function destinationField(page: Page, label: string) {
  return page.getByLabel(label, { exact: true })
}

/**
 * Add provider from an uploaded document in a Workspace, through every step,
 * and land on the new Provider. Returns its URL. A document
 * that needs an account answers "Whose account does it use?" before any
 * sign-in; only a shared account enters a secret.
 */
export async function addProviderFromFile(
  page: Page,
  workspace: string,
  document: Buffer,
  namespace: string,
  options: {
    account?: AccountOutcome
    secret?: string
    authentication?: 'No authentication' | 'Bearer token' | 'OAuth authorization code'
  } = {},
) {
  await page.goto(`/workspaces/${workspace}/providers/new`)
  await page.getByRole('heading', { name: 'Add provider', exact: true, level: 1 }).waitFor()
  await chooseFile(page, `${namespace}.json`, document)
  await page.getByRole('button', { name: 'Read', exact: true }).click()
  await page.getByLabel('Display name', { exact: true }).waitFor()
  await page.getByLabel('Namespace', { exact: true }).fill(namespace)
  await confirmConfiguration(page, options.authentication)
  await acceptTools(page)
  expect(new URL(page.url()).searchParams.get('namespace')).toBe(namespace)
  if (options.account) await chooseAccount(page, options.account)
  // A saved secret answers the account question, so its save adds the provider.
  if (options.account && options.secret !== undefined)
    await connectSharedAccount(page, options.secret)
  else await page.getByRole('button', { name: 'Add provider', exact: true }).click()
  await waitForPublication(page)
  return new URL(page.url()).pathname
}

/**
 * Matches the data response of a publication that Coral committed: Add
 * redirects to the provider, an update to its settings. A refusal answers with
 * data instead.
 */
export const committedPublication =
  /"redirect","\/workspaces\/[^"]+\/providers\/[^"/]+(?:\/settings)?"/

/**
 * Saves a settings change that asks for confirmation first, then waits for the
 * provider's settings, where the change opened from.
 */
export async function saveConfirmedSettingsChange(page: Page) {
  await page.getByRole('button', { name: 'Save', exact: true }).click()
  await page
    .getByRole('dialog', { name: 'Save changes?' })
    .getByRole('button', { name: 'Save', exact: true })
    .click()
  await page.waitForURL((url) => url.pathname.endsWith('/settings'))
}

/**
 * Cancels a settings change that has unsaved changes: Cancel asks first, and
 * Discard changes returns to the provider's settings.
 */
export async function discardSettingsChange(page: Page) {
  await page.getByRole('button', { name: 'Cancel', exact: true }).click()
  await page
    .getByRole('dialog', { name: 'Discard your changes?' })
    .getByRole('button', { name: 'Discard changes', exact: true })
    .click()
  await page.waitForURL((url) => url.pathname.endsWith('/settings'))
}

/**
 * Waits for Add to land on the provider's own page. A callback or error page
 * outside the stepper does not count as a publication. Updates land on settings.
 */
export async function waitForPublication(page: Page) {
  await page.waitForURL((url) =>
    /^\/workspaces\/[^/]+\/providers\/(?!new$)[^/]+$/.test(url.pathname),
  )
}

/**
 * Runs `act` and waits for the redirect that finishes it to land on a page
 * with `flag` in the query. That page says so once in a success toast, then
 * drops the flag so a reload or Back does not repeat it.
 */
export async function expectArrivalToast(
  page: Page,
  { flag, title }: { flag: string; title: string },
  act: () => Promise<unknown>,
) {
  const arrived = page.waitForURL((url) => url.searchParams.has(flag))
  await act()
  await arrived
  await page.waitForURL((url) => !url.searchParams.has(flag))
  await page.getByText(title, { exact: true }).first().waitFor()
}

const postedForm = (request: Request) => new URLSearchParams(request.postData() ?? '')

/**
 * The form of the next Add provider submission. A sign-in started from the
 * account question adds the provider by itself once it lands, and publication
 * consumes the setup's grant, so a scenario reads the grant from the request.
 * Start waiting before the action that submits.
 */
export async function nextPublication(page: Page) {
  return postedForm(
    await page.waitForRequest(
      (request) => request.method() === 'POST' && postedForm(request).get('intent') === 'publish',
    ),
  )
}

/**
 * The providers the workspace added, without the Built-in Provider that Coral
 * adds to every workspace itself.
 */
export function addedProviders<P extends { builtin: boolean }>(providers: readonly P[]) {
  return providers.filter((provider) => !provider.builtin)
}

/** The rail of provider tabs beside the tools table. */
const providersRail = (page: Page) =>
  page.getByRole('navigation', { name: 'installed providers', exact: true })

/**
 * Opens the settings page of the provider the URL names, from its entry in
 * the rail. When the URL names no provider or the Built-in Provider, opens the
 * only added provider's settings instead.
 */
export async function openProviderSettings(page: Page) {
  // A saved change returns to settings. Load them again for fresh data.
  if (/\/providers\/[^/?#]+\/settings$/.test(new URL(page.url()).pathname)) {
    await page.reload()
    await breadcrumb(page, 'Settings').waitFor()
    return
  }
  // The gear sits in the rail beside its provider. Publication lands on the
  // provider route; the gear must belong to that document, not to the page a
  // redirect is about to replace.
  await page.waitForURL((url) =>
    /\/(?:tools|providers\/(?!new(?:\/|$))[^/?#]+)$/.test(url.pathname),
  )
  const routed = /\/providers\/([^/?#]+)/.exec(new URL(page.url()).pathname)?.[1]
  // The Tools page's own route is the All tools tab and names no provider. Each
  // added provider's gear links to its settings route, beside the provider in
  // the rail; Coral has no gear. Wait for the
  // rail's gears before looking for the routed one, so a rail that has not
  // rendered yet cannot redirect the click.
  const rail = providersRail(page)
  const gears = rail.getByRole('link', { name: / settings$/ })
  await gears.first().waitFor()
  const routedGear = routed ? rail.locator(`a[href$="/providers/${routed}/settings"]`) : null
  const gear = routedGear && (await routedGear.count()) ? routedGear : gears.first()
  await gear.click()
  await page.waitForURL((url) => url.pathname.endsWith('/settings'))
  await breadcrumb(page, 'Settings').waitFor()
}

/** Leaves settings for the provider's tools through the breadcrumb. */
export async function closeProviderSettings(page: Page) {
  await breadcrumb(page).getByRole('link').nth(1).click()
  await page.waitForURL((url) => !url.pathname.endsWith('/settings'))
}

/**
 * Disables or enables a provider through Coral, as an operator does: Reef
 * offers no control for it. `providerPath` is the provider's Reef path.
 */
export async function setProviderEnabled(
  accessToken: string,
  providerPath: string,
  enabled: boolean,
) {
  const api = managementClients(accessToken)
  const name = providerPath.replace(/^\//, '')
  const { etag } = await api.providers.getProvider({ name })
  if (enabled) await api.providers.restoreProvider({ name, etag })
  else await api.providers.disableProvider({ name, etag })
}

/**
 * Waits for a provider's rail entry to show its status: its first blocker,
 * else "Connect your account" when only your own account is missing, else
 * "Ready". With `tools`, it also waits for the provider's group heading
 * to show its count and one Unavailable row for each tool Coral cannot
 * call. Name the provider by its display name, or by its path when two
 * providers share one.
 */
export async function waitForProviderStatus(
  page: Page,
  provider: string | { path: string },
  status: string,
  tools?: { available: number; total: number },
) {
  const rail = providersRail(page)
  const id = typeof provider === 'string' ? null : provider.path.split('/').at(-1)
  const entry =
    typeof provider === 'string'
      ? rail.getByRole('link').filter({ has: page.getByText(provider, { exact: true }) })
      : rail.locator(`a[href$="/providers/${id}"]`)
  await entry.getByRole('img', { name: status, exact: true }).first().waitFor()
  const group =
    typeof provider === 'string'
      ? page.getByRole('rowgroup', { name: provider, exact: true })
      : page.locator(`#provider-group-${id}`)
  if (!tools) return
  const { available, total } = tools
  await group
    .getByText(`${total} tool${total === 1 ? '' : 's'}`, { exact: true })
    .first()
    .waitFor()
  await expect
    .poll(() => group.getByText('Unavailable', { exact: true }).count())
    .toBe(total - available)
}

/** Opens one Tool's details drawer from the selected Provider's table. */
export async function openTool(page: Page, relativePath: string) {
  await page.getByRole('link', { name: relativePath, exact: true }).click()
  const drawer = page.getByRole('dialog', { name: relativePath, exact: true })
  await drawer.waitFor()
  return drawer
}

/**
 * One outcome of the account question, named by what it does rather than by
 * the copy on it: the last step names the two options that use the sign-in in
 * hand differently when there is none to use.
 *
 * - `shared`: one shared account, keeping a sign-in in hand if there is one.
 * - `shared-connect`: one shared account, signing in again for it.
 * - `own`: individual accounts, starting with the sign-in in hand.
 * - `own-connect`: individual accounts, signing in again for your own.
 * - `own-later`: individual accounts, nobody connected yet.
 */
export type AccountOutcome = 'own' | 'own-connect' | 'own-later' | 'shared' | 'shared-connect'

const ACCOUNT_OUTCOMES: Record<AccountOutcome, readonly string[]> = {
  own: ['Connect now with this account', 'Connect now'],
  'own-connect': ['Connect now with another account', 'Connect now'],
  'own-later': ['Connect later'],
  shared: ['Use this account', 'Connect an account'],
  'shared-connect': ['Connect another account', 'Connect an account'],
}

/**
 * Opens the service from the sign-in code dialog, approves the device in the
 * new tab, and closes that tab. The page that started the sign-in stays where
 * it was.
 */
export async function approveDeviceInNewTab(page: Page) {
  const [service] = await Promise.all([
    page.context().waitForEvent('page'),
    page
      .getByRole('dialog')
      .getByRole('button', { name: 'Open sign-in page', exact: true })
      .click(),
  ])
  await service.getByRole('link', { name: 'Approve device access', exact: true }).click()
  await service.getByRole('heading', { name: 'Device approved', exact: true }).waitFor()
  await service.close()
}

/**
 * Checks a radio on a page that a document load has just rendered. Its state
 * lives in React, so a click that lands before hydration changes nothing:
 * click until the choice holds.
 */
export async function checkRadio(radio: Locator) {
  await expect
    .poll(
      async () => {
        await radio.click()
        return radio.isChecked()
      },
      { timeout: 5000 },
    )
    .toBe(true)
}

/**
 * Points one credential at a secret store in the credential table: its Type
 * becomes Secret store, then its store menu picks the store. The menus open on
 * the page, outside the form.
 */
export async function chooseSecretStore(
  page: Page,
  field: string,
  store: string,
  form: Page | Locator = page,
) {
  await form.getByRole('button', { name: `Type for ${field}` }).click()
  await page.getByRole('menuitemradio', { name: 'Secret store' }).click()
  await form.getByRole('button', { name: `Secret store for ${field}` }).click()
  await page.getByRole('menuitemradio', { name: store }).click()
}

/** The account question itself, whatever outcomes it currently offers. */
export function accountQuestion(page: Page) {
  return page.getByRole('radiogroup', { name: 'Whose account does it use?' })
}

/** Answers the account question with one of its outcomes. */
export async function chooseAccount(page: Page, outcome: AccountOutcome) {
  await accountQuestion(page).waitFor()
  for (const name of ACCOUNT_OUTCOMES[outcome]) {
    const option = page.getByRole('radio', { name, exact: true })
    if (await option.count()) {
      await checkRadio(option)
      return
    }
  }
  throw new Error(`The account question offers no outcome for ${outcome}`)
}

/**
 * Sets one tool's policy from the provider's tools table: its row's
 * policy toggle has one radio per policy. A saved policy shows in the row
 * itself, so the helper waits for the new radio to stay checked and for the
 * request to release the row.
 */
export async function setToolPolicy(page: Page, name: string, to: 'Allow' | 'Ask' | 'Block') {
  const row = page.getByRole('row').filter({
    has: page.getByRole('checkbox', { name: `Select ${name}`, exact: true }),
  })
  const radio = row.getByRole('radio', { name: to, exact: true })
  await radio.click()
  await row.getByRole('radio', { name: to, exact: true, checked: true }).waitFor()
  await expect.poll(() => radio.isEnabled()).toBe(true)
  expect(await row.getByText('Not saved', { exact: true }).count()).toBe(0)
}

/** Enables one tool that still has the default approval policy. */
export async function enableTool(page: Page, name: string) {
  await setToolPolicy(page, name, 'Allow')
}

/** The tools an update lists under `group`, such as New or Removed. An open group's
 * toggle names it. */
export function toolGroup(page: Page, group: string) {
  return page.getByRole('treeitem').filter({
    has: page.getByRole('button', { name: `Collapse ${group}`, exact: true }),
  })
}

/**
 * Accepts the listed tools. Every creation attempt shows them between
 * Configuration and the account question; Next is a link, not a submission.
 */
export async function acceptTools(page: Page) {
  expect(new URL(page.url()).pathname.endsWith('/new')).toBe(true)
  await page.getByRole('heading', { name: 'Tools', exact: true }).waitFor()
  const next = page.getByRole('link', { name: 'Next', exact: true })
  await next.waitFor()
  await next.click()
  await next.waitFor({ state: 'detached' })
  expect(new URL(page.url()).searchParams.get('toolsAccepted')).toBe('1')
}

/** Opens the link a Program got, previews the tools, and adds the provider. */
export async function addAtLink(page: Page, link: string) {
  await page.goto(link)
  await acceptTools(page)
  const add = page.getByRole('button', { name: 'Add provider', exact: true })
  await add.waitFor()
  await add.click()
  await waitForPublication(page)
}

/**
 * Reads a protected server's tools with a token. The tools step asks
 * for it in a dialog, in the panel the rows will fill.
 */
export async function readTools(page: Page, secret: string) {
  const dialog = await openDialog(
    page,
    page.getByRole('button', {
      name: 'Enter a token to read the tools',
      exact: true,
    }),
  )
  await dialog.getByLabel('Token', { exact: true }).fill(secret)
  await dialog.getByRole('button', { name: 'List tools', exact: true }).click()
}

/**
 * Starts the discovery sign-in. The tools step confirms what the sign-in
 * is for before it leaves for the service, so the dialog repeats the action.
 */
export async function signInToReadTools(page: Page) {
  const dialog = await openDialog(page, page.getByRole('button', { name: /^Sign in/ }))
  await dialog.getByRole('button', { name: /^Sign in/ }).click()
}

/**
 * Starts the shared account's sign-in from the account step. The step confirms
 * that the workspace shares the account before it leaves for the service, and
 * the sign-in adds the provider when it lands.
 */
export async function signInAndShareAccount(page: Page) {
  const dialog = await openDialog(page, page.getByRole('button', { name: /^Sign in/ }))
  await dialog.getByRole('button', { name: 'Sign in and add provider', exact: true }).click()
}

/**
 * Opens a setup step's dialog from its trigger. The step can arrive by a
 * document load, and a click that lands before React attaches opens nothing,
 * so this asks again until the dialog shows.
 */
export async function openDialog(page: Page, trigger: Locator) {
  const dialog = page.getByRole('dialog')
  await expect
    .poll(
      async () => {
        if (!(await dialog.isVisible())) await trigger.click()
        return dialog.isVisible()
      },
      { interval: 250, timeout: 5000 },
    )
    .toBe(true)
  return dialog
}

/**
 * Enters the bearer token for the shared account. The account step asks for it
 * in the confirmation, the same place OAuth confirms before it leaves for the
 * service; an API key would be labelled by its own header. Add's save also adds
 * the provider; Edit configuration's save only saves the account.
 */
export async function connectSharedAccount(
  page: Page,
  secret: string,
  save: 'Save and add provider' | 'Save and share the account' = 'Save and add provider',
) {
  const dialog = await openDialog(
    page,
    page.getByRole('button', {
      name: 'Connect the shared account',
      exact: true,
    }),
  )
  await dialog.getByLabel('Token', { exact: true }).fill(secret)
  await dialog.getByRole('button', { name: save, exact: true }).click()
}

/**
 * Configuration needs a namespace before Next. When the source suggests none,
 * the fixture owner supplies one the test can revise in Configuration.
 */
export async function ensureNamespace(page: Page) {
  const namespace = page.getByLabel('Namespace', { exact: true })
  if ((await namespace.count()) && !(await namespace.inputValue())) await namespace.fill('provider')
}

/** The sign-in methods Configuration offers. */
export type SignInMethod =
  | 'No authentication'
  | 'Bearer token'
  | 'API keys in headers'
  | 'Username and password'
  | 'API keys in the query'
  | 'OAuth authorization code'
  | 'OAuth device code'

/** The button that opens the Sign-in menu. It reads the chosen method, or "Choose a method". */
export function signInPicker(page: Page) {
  return page.getByRole('group', { name: 'Sign-in', exact: true }).getByRole('button')
}

/** Chooses a sign-in method from the Sign-in menu. */
export async function chooseSignIn(page: Page, method: SignInMethod) {
  await signInPicker(page).click()
  await page.getByRole('menuitemradio', { name: method, exact: true }).click()
  await expect.poll(() => signInPicker(page).textContent()).toBe(method)
}

/**
 * Chooses OAuth device code for an `oauthApiServer` fixture with `device` set,
 * and fills in its endpoints at `origin`.
 */
export async function chooseDeviceSignIn(page: Page, origin: string) {
  await chooseSignIn(page, 'OAuth device code')
  await page.getByLabel('Device authorization URL', { exact: true }).fill(`${origin}/device`)
  await page.getByLabel('Token URL', { exact: true }).fill(`${origin}/token`)
  await page.getByLabel('Client ID', { exact: true }).fill('manual-client')
}

/** The methods the Sign-in menu lists. It opens the menu to read them, then closes it. */
export async function signInMethods(page: Page) {
  await signInPicker(page).click()
  const items = page.getByRole('menuitemradio')
  await items.first().waitFor()
  const methods = await items.allTextContents()
  await page.keyboard.press('Escape')
  await items.first().waitFor({ state: 'detached' })
  return methods.map((method) => method.trim())
}

/** The Requested scopes input. Typed text becomes one chip per scope. */
export function scopesField(page: Page) {
  return page.getByRole('combobox', { name: 'Requested scopes', exact: true })
}

/** Each scope chip's remove button, named "Remove <scope>", beside the input. */
function scopeRemoveButtons(page: Page) {
  return scopesField(page)
    .locator('xpath=..')
    .getByRole('button', { name: /^Remove / })
}

/** The requested scopes, in chip order. */
export async function requestedScopes(page: Page) {
  await scopesField(page).waitFor()
  const labels = await scopeRemoveButtons(page).evaluateAll((buttons) =>
    buttons.map((button) => button.getAttribute('aria-label') ?? ''),
  )
  return labels.map((label) => label.slice('Remove '.length))
}

/** Removes every scope chip, including those a document or server suggested. */
export async function clearScopes(page: Page) {
  await scopesField(page).waitFor()
  const remove = scopeRemoveButtons(page)
  while (await remove.count()) await remove.first().click()
}

/** Replaces the requested scopes with a typed list, committed by Enter. */
export async function replaceScopes(page: Page, scopes: string[]) {
  await clearScopes(page)
  await scopesField(page).fill(scopes.join(' '))
  await scopesField(page).press('Enter')
  await expect.poll(() => requestedScopes(page)).toEqual(scopes)
}

/**
 * Explicit fixture-owner confirmation; missing document metadata is never consent.
 * Add and a refresh confirm with Next. Edit configuration confirms with Save.
 */
export async function confirmConfiguration(
  page: Page,
  authentication?: SignInMethod,
  submit: 'Next' | 'Save' = 'Next',
) {
  const confirm =
    submit === 'Next'
      ? configurationNext(page)
      : page.getByRole('button', { name: 'Save', exact: true })
  await confirm.waitFor()
  await ensureNamespace(page)
  if (authentication) await chooseSignIn(page, authentication)
  else if ((await signInPicker(page).textContent()) === 'Choose a method')
    await chooseSignIn(page, 'No authentication')
  const clientId = page.getByLabel('Client ID', { exact: true })
  if ((await clientId.count()) && (await clientId.isEditable())) {
    const required = (await clientId.getAttribute('required')) !== null
    if (required && !(await clientId.inputValue())) await clientId.fill('manual-client')
    const callback = page.getByLabel('Callback URL', { exact: true })
    expect(await callback.count()).toBe(1)
    // Reef's own callback, or, without sign-in, Coral's loopback listener.
    expect([
      `${new URL(page.url()).origin}/provider-setup/oauth/callback`,
      expect.stringMatching(/^http:\/\/127\.0\.0\.1:\d+\/provider-oauth\/callback$/),
    ]).toContainEqual(await callback.inputValue())
    await page.getByRole('button', { name: 'Copy callback URL', exact: true }).waitFor()
  } else {
    expect(await page.getByLabel('Callback URL', { exact: true }).count()).toBe(0)
  }
  // Confirm configuration before either discovery or runtime-account authorization.
  // The form posts as a document. Save's next view can show another Save, so
  // the new document, not the button, marks the confirmation.
  const loaded = submit === 'Save' && page.waitForEvent('load')
  await page.getByRole('button', { name: submit, exact: true }).click()
  if (loaded) await loaded
  else await confirm.waitFor({ state: 'detached' })
  expect(await page.getByLabel('Callback URL', { exact: true }).count()).toBe(0)
}

export interface RunUpdate {
  /** Only on the result of the exec that started the Task. */
  task_id?: string
  run_id: string
  state: string
  next_cursor: string
  has_more: boolean
  events: {
    kind: 'program.emitted' | 'program.logged'
    sequence: string
    /** Exact RFC 3339 UTC date-time text; keep all nine fractional digits. */
    occurred_at: string
  }[]
  required_actions: {
    kind: 'account_connection' | 'invocation_approval'
    request_id: string
    required_actor: 'invoking_user' | 'workspace_owner'
    /** The waiting Tool's Call Path; absent when one connection request spans different Tools. */
    tool?: string
    /** The waiting Tool's Provider display name. */
    provider?: string
    /** Exact RFC 3339 UTC date-time text; Date conversion is lossy. */
    deadline_at: string
    /** The page where the person decides this entry, with the request open. */
    url: string
  }[]
  final_value?: unknown
  failure?: { code: string }
}

/** What `coral.search` returns for exact Call Paths. */
interface DescribedPath {
  descriptions: { call_path: string; typescript_declaration: string }[]
  missing: { call_path: string; suggestions: string[] }[]
}

interface ToolResult<T = unknown> {
  structuredContent: T
  /** MCP content blocks; rich Program values arrive here, referenced by index. */
  content?: { type: string; text?: string; data?: string; mimeType?: string }[]
  isError?: boolean
}

/**
 * Creates a workspace where the owner's Programs call each Built-in Tool in `unattended`,
 * such as addProvider, without approval. Every other one keeps its default.
 */
export async function programWorkspace(
  api: ReturnType<typeof managementClients>,
  step: (name: string, act: () => Promise<void>) => Promise<void>,
  unattended: string[],
) {
  const workspace = await api.workspaces.createWorkspace({
    displayName: 'Program provider',
    requestId: crypto.randomUUID(),
  })
  await step(
    `Let the owner's Programs call ${unattended.join(' and ')} without approval`,
    async () => {
      const builtin = (
        await api.providers.listProviders({ parent: workspace.name })
      ).providers.find((provider) => provider.builtin)!
      const catalog = await api.providers.listTools({ parent: builtin.name })
      await api.policies.updateToolPolicies({
        parent: builtin.name,
        policies: catalog.tools
          .filter((tool) => unattended.includes(tool.relativePath))
          .map((tool) => ({
            tool: tool.name,
            accessState: ToolAccessState.ENABLED,
          })),
      })
    },
  )
  return workspace
}

/**
 * The source Coral stores when a Program saves the function `name` that `declarations` declare
 * and nothing else: they reach no other top-level declaration.
 */
export function savedSource(declarations: string, name: string) {
  return `${declarations}\n\nexport default ${name};\n`
}

/**
 * One real MCP client. By default, acquire the browser User's genuine
 * Workspace OAuth grant. Supply an Agent Registration bearer to act as an Agent.
 * Local checks use the implicit User. `wait` observes the original Run without replay.
 * Calling the helper directly retains the serialized result used by older scenarios.
 * Coral keeps no session on either version. On protocol 2026-07-28 each request
 * describes itself and declares form elicitation, which Coral never uses: a
 * required action is reported in the Run Update, whatever the client declares.
 */
export function programRunner(
  page: Page,
  target: Target,
  workspace: string,
  options: {
    waitMs?: number
    accessToken?: string
    taskIntent?: string
    protocolVersion?: '2025-11-25' | '2026-07-28'
  } = {},
) {
  let id = 0
  const calls: Record<string, number> = {}
  let taskId = ''
  let initialized = false
  let accessToken = options.accessToken
  const waitMs = options.waitMs ?? 8000
  const version = options.protocolVersion ?? '2025-11-25'
  const selfDescribing = version !== '2025-11-25'
  const headers = (method: string, params: object) => ({
    Accept: 'application/json, text/event-stream',
    'MCP-Protocol-Version': version,
    ...(accessToken ? { Authorization: `Bearer ${accessToken}` } : {}),
    // 2026-07-28 names each request's method and tool in its headers.
    ...(selfDescribing ? { 'Mcp-Method': method } : {}),
    ...(selfDescribing && 'name' in params ? { 'Mcp-Name': String(params.name) } : {}),
  })
  /** One JSON-RPC exchange; the body carries either a result or an error. */
  const post = async (method: string, params: object) => {
    if (method === 'tools/call' && 'name' in params && typeof params.name === 'string')
      calls[params.name] = (calls[params.name] ?? 0) + 1
    const response = await page.request.post(`${target.mcpURL}/workspaces/${workspace}/mcp`, {
      headers: headers(method, params),
      data: {
        jsonrpc: '2.0',
        id: ++id,
        method,
        // Every 2026-07-28 request says who is asking.
        params: selfDescribing
          ? {
              ...params,
              _meta: {
                'io.modelcontextprotocol/protocolVersion': version,
                'io.modelcontextprotocol/clientInfo': {
                  name: 'Reel',
                  version: '1',
                },
                'io.modelcontextprotocol/clientCapabilities': {
                  elicitation: { form: {} },
                },
              },
            }
          : params,
      },
      // exec and wait hold the request for up to wait_ms, so it must outlast that.
      timeout: waitMs + 10_000,
    })
    expect(response.status(), `MCP ${method} HTTP status`).toBe(200)
    const text = await response.text()
    return text.startsWith('{')
      ? JSON.parse(text)
      : JSON.parse(
          text
            .split('\n')
            .find((line) => line.startsWith('data:') && line.slice(5).trim().startsWith('{'))!
            .slice(5),
        )
  }
  const rpc = async (method: string, params: object) => {
    const body = await post(method, params)
    expect(body.error).toBeUndefined()
    return body.result
  }
  const initialize = async () => {
    if (!accessToken && target.authentication) accessToken = await mcpToken(page, workspace)
    // Coral issues no session id; a legacy client's handshake is still answered.
    if (!initialized && !selfDescribing) {
      initialized = true
      await rpc('initialize', {
        protocolVersion: version,
        capabilities: {},
        clientInfo: { name: 'Reel', version: '1' },
      })
      await page.request.post(`${target.mcpURL}/workspaces/${workspace}/mcp`, {
        headers: headers('notifications/initialized', {}),
        data: { jsonrpc: '2.0', method: 'notifications/initialized' },
      })
    }
  }
  const goal = options.taskIntent ?? 'Recorded Provider scenario'
  /** The first exec states the goal and starts the Task; later ones name it. */
  const execArguments = (program: string) => ({
    ...(taskId ? { task_id: taskId } : { goal }),
    intent: 'Call one Tool',
    program,
    wait_ms: waitMs,
  })
  /** Keeps the Task an exec started, from its first result that names it. */
  const started = (result: ToolResult<RunUpdate>) => {
    // An input_required result has no structuredContent yet.
    const named = result.structuredContent?.task_id
    if (!taskId && named) taskId = named
    return result
  }
  /** Starts the Task for a call that needs one before the scenario's first exec. */
  const ensureTask = async () => {
    await initialize()
    if (taskId) return
    // The helper's own call: scenarios count only the execs they make.
    const counted = calls.exec
    const result = await rpc('tools/call', {
      name: 'exec',
      arguments: { goal, intent: 'Start the Task', program: 'return null;', wait_ms: waitMs },
    })
    if (counted === undefined) delete calls.exec
    else calls.exec = counted
    expect(result.isError).not.toBe(true)
    started(result)
    expect(taskId).not.toBe('')
  }
  /**
   * Runs `program` in the Task until its Run ends and returns its Final Value, or nothing
   * when the call or the Run fails; `failed` receives that last result. Scenarios count only
   * the calls they make, so these are left out of `calls`.
   */
  const runUncounted = async <T>(
    program: string,
    intent = 'Find tools',
    failed?: (result: ToolResult<RunUpdate>) => void,
  ): Promise<ToolResult<T> | undefined> => {
    await initialize()
    const counted = { ...calls }
    try {
      // Without a Task, this Run starts it, as an agent's first exec does.
      let result: ToolResult<RunUpdate> = started(
        await rpc('tools/call', {
          name: 'exec',
          arguments: {
            ...(taskId ? { task_id: taskId } : { goal }),
            intent,
            program,
            wait_ms: waitMs,
          },
        }),
      )
      for (
        let pages = 0;
        pages < 10 &&
        !result.isError &&
        (result.structuredContent.state === 'running' || result.structuredContent.has_more);
        pages++
      ) {
        const update: RunUpdate = result.structuredContent
        result = await rpc('tools/call', {
          name: 'wait',
          arguments: { run_id: update.run_id, cursor: update.next_cursor, wait_ms: waitMs },
        })
      }
      const update = result.structuredContent
      const final = update.final_value as { kind: string; value?: T } | undefined
      if (result.isError || update.state !== 'succeeded' || final?.kind !== 'value') {
        failed?.(result)
        return undefined
      }
      return { structuredContent: final.value as T }
    } finally {
      for (const name of Object.keys(calls)) delete calls[name]
      Object.assign(calls, counted)
    }
  }
  /** Saves the function `name` that `declarations` declare with the authoring Tool `verb`. */
  const authorTool = async (
    verb: 'addCustomTool' | 'updateCustomTool',
    path: string,
    description: string,
    declarations: string,
    name: string,
  ): Promise<ToolResult> => {
    const fields = `path: ${JSON.stringify(path)}, description: ${JSON.stringify(description)}`
    // A failed save keeps its Run's failure, so a scenario can show why.
    let failure: ToolResult<RunUpdate> | undefined
    const saved = await runUncounted(
      `${declarations}\nreturn (await coral.${verb}({ ${fields}, source: ${name} })).data;`,
      'Save a reusable tool',
      (result) => {
        failure = result
      },
    )
    return saved ?? { isError: true, structuredContent: failure?.structuredContent ?? {} }
  }
  const exec = async (program: string): Promise<ToolResult<RunUpdate>> => {
    await initialize()
    return started(await rpc('tools/call', { name: 'exec', arguments: execArguments(program) }))
  }
  return Object.assign(async (program: string) => JSON.stringify(await exec(program)), {
    exec,
    calls,
    taskId: () => taskId,
    async endTask(outcome: 'success' | 'failure', feedback?: string): Promise<ToolResult> {
      await ensureTask()
      return rpc('tools/call', {
        name: 'end_task',
        arguments: { task_id: taskId, outcome, feedback },
      })
    },
    /**
     * Adds a Private Tool the way an agent does: a Program declares `declarations`, which declare
     * the function `name` at its top level, and passes it to `coral.addCustomTool`.
     * Coral stores {@link savedSource} of them. The Program is one more uncounted exec of the
     * Task; a failed save is an error result.
     */
    async addCustomTool(
      path: string,
      description: string,
      declarations: string,
      name: string,
    ): Promise<ToolResult> {
      return authorTool('addCustomTool', path, description, declarations, name)
    },
    /** {@link addCustomTool}, but `coral.updateCustomTool` replaces the Private Tool already at `path`. */
    async updateCustomTool(
      path: string,
      description: string,
      declarations: string,
      name: string,
    ): Promise<ToolResult> {
      return authorTool('updateCustomTool', path, description, declarations, name)
    },
    async wait(update: RunUpdate): Promise<ToolResult<RunUpdate>> {
      await initialize()
      return rpc('tools/call', {
        name: 'wait',
        arguments: {
          run_id: update.run_id,
          cursor: update.next_cursor || undefined,
          wait_ms: waitMs,
        },
      })
    },
    /**
     * Searches the way an agent does, with `coral.search` inside a Program. The
     * Program is one more uncounted exec of the Task; a failed Run is an error result.
     */
    async search(query?: string): Promise<ToolResult<{ hits: { call_path: string }[] }>> {
      const input = JSON.stringify(query === undefined ? {} : { query })
      const found = await runUncounted<{ hits: { call_path: string }[] }>(
        `return (await coral.search(${input})).data;`,
      )
      return found ?? { isError: true, structuredContent: { hits: [] } }
    },
    /**
     * Reads one Call Path's description with `coral.search` in a Program. An error
     * result when the path names nothing this caller can call, as `missing` reports it.
     */
    async describe(path: string): Promise<ToolResult<DescribedPath>> {
      const input = JSON.stringify({ paths: [path] })
      const found = await runUncounted<DescribedPath>(`return (await coral.search(${input})).data;`)
      if (!found) return { isError: true, structuredContent: { descriptions: [], missing: [] } }
      return { ...found, isError: found.structuredContent.missing.length > 0 }
    },
    /** The tools this MCP client is offered, in order. */
    async listTools(): Promise<{ name: string }[]> {
      await initialize()
      return (await rpc('tools/list', {})).tools
    },
    /** Calls any tool by name, returning the JSON-RPC result or error unchecked. */
    async callTool(
      name: string,
      args: object,
    ): Promise<{
      result?: ToolResult
      error?: { code: number; message: string }
    }> {
      await initialize()
      return post('tools/call', { name, arguments: args })
    },
  })
}

/** Starts `program` and returns the Run Update that waits for the invoking User's approval. */
export async function pausedForApproval(runner: ReturnType<typeof programRunner>, program: string) {
  const started = await runner.exec(program)
  // No client is asked in-band, whatever it declares.
  expect(started).not.toMatchObject({ resultType: 'input_required' })
  expect(started.isError).not.toBe(true)
  let paused = started.structuredContent
  for (let pages = 0; pages < 10 && !paused.required_actions.length; pages++)
    paused = (await runner.wait(paused)).structuredContent
  expect(paused.required_actions).toEqual([
    expect.objectContaining({
      kind: 'invocation_approval',
      required_actor: 'invoking_user',
    }),
  ])
  return paused
}

/** Opens the paused call's review of the Built-in `tool` from the link the Program got. */
export async function openReview(page: Page, paused: RunUpdate, tool: string) {
  // The entry's link opens the Approvals Page with its review already open.
  await page.goto(paused.required_actions[0].url)
  const review = page.getByRole('region', { name: `Review coral.${tool}`, exact: true })
  await review.getByRole('button', { name: 'Approve', exact: true }).waitFor()
  return review
}

/** Collects at most ten more Run Updates without starting or replaying a Program. */
export async function observeRun(
  observer: Pick<ReturnType<typeof programRunner>, 'wait'>,
  initial: ToolResult<RunUpdate>,
) {
  expect(initial.isError).not.toBe(true)
  let update = initial.structuredContent
  const runId = update.run_id
  expect(runId).toBeTruthy()
  const events = [...update.events]
  const responses = [JSON.stringify(initial)]
  for (let pages = 0; pages < 10 && (update.state === 'running' || update.has_more); pages++) {
    const response = await observer.wait(update)
    expect(response.isError).not.toBe(true)
    responses.push(JSON.stringify(response))
    update = response.structuredContent
    expect(update.run_id).toBe(runId)
    events.push(...update.events)
  }
  expect(update.state, JSON.stringify(update.failure)).toBe('succeeded')
  expect(update.has_more).toBe(false)
  return { update, events, responses }
}

/** Replays retained authored output from its beginning through a fresh MCP client. */
export async function observeRetainedRun(
  observer: Pick<ReturnType<typeof programRunner>, 'wait'>,
  original: Pick<Awaited<ReturnType<typeof observeRun>>, 'update' | 'events'>,
) {
  const initial = await observer.wait({ ...original.update, next_cursor: '' })
  expect(initial.isError).not.toBe(true)
  expect(initial.structuredContent.run_id).toBe(original.update.run_id)
  const retained = await observeRun(observer, initial)
  expect(retained.events).toEqual(original.events)
  expect(retained.update.final_value).toEqual(original.update.final_value)
  return retained
}

/** The OAuth settings of a configuration, if it uses authorization-code OAuth. */
export function oauthSettings(configuration: ProviderConfiguration | undefined) {
  return configuration?.authentication.case === 'oauthAuthorizationCode'
    ? configuration.authentication.value
    : undefined
}

async function confirmFixtureConfiguration(
  api: ReturnType<typeof managementClients>,
  setup: ProviderSetup,
) {
  const configuration = setup.configuration?.suggested
  if (!configuration) throw new Error('fixture document has no configuration suggestions')
  if (!configuration.authentication.case)
    configuration.authentication = {
      case: 'none',
      value: { $typeName: 'google.protobuf.Empty' },
    }
  await api.setups.confirmProviderSetupConfiguration({
    name: setup.name,
    expectedRevision: setup.configuration!.revision,
    configuration,
  })
}

/** Publishes one Workspace Provider over the private contract to arrange unrelated prerequisites. */
export async function publishWorkspaceProvider(
  accessToken: string | undefined,
  workspace: string,
  document: Buffer,
  namespace: string,
  credentialRoute = CredentialRoute_Kind.NONE,
) {
  const api = managementClients(accessToken)
  const setup = await api.setups.createProviderSetup({
    parent: workspace,
    input: { case: 'openapiDocument', value: document },
    discoveryCredential: '',
  })
  await confirmFixtureConfiguration(api, setup)
  const publication = await api.providers.publishProvider({
    parent: workspace,
    setup: setup.name,
    requestId: crypto.randomUUID(),
    namespace,
    credentialRoute: { kind: credentialRoute },
    provider: '',
    etag: '',
  })
  if (!publication.provider) throw new Error('fixture publication failed')
  return publication
}

/**
 * Clicks a one-click connect and returns the sign-in progress path Desktop keeps open.
 * It imitates Desktop: Reef names that path in `X-Coral-Authorization-Return-To`
 * on the consent redirect, and Desktop's main process reads, then strips, it.
 */
export async function connectKeepingProgress(page: Page, name: string | RegExp = /^Connect$/) {
  const [posted] = await Promise.all([
    page.waitForResponse(
      (response) =>
        response.request().method() === 'POST' &&
        response.headers()['x-coral-authorization-return-to'] !== undefined,
    ),
    page.getByRole('button', { name }).click(),
  ])
  return posted.headers()['x-coral-authorization-return-to']
}

/** Opens your own account for the workspace's separate-account provider from Accounts. */
export async function openYourAccount(page: Page) {
  const workspace = /^\/workspaces\/([^/]+)/.exec(new URL(page.url()).pathname)![1]
  await page.goto(`/workspaces/${workspace}/accounts`)
  await page.getByRole('heading', { name: 'Accounts', exact: true, level: 1 }).waitFor()
  await page
    .getByRole('link', { name: / account details$/ })
    .first()
    .click()
  await page.waitForURL((url) => /\/accounts\/[^/?#]+$/.test(url.pathname))
}

/** Waits until your account page shows a stored account: its Details card and Reconnect. */
export async function waitForYourAccount(page: Page) {
  await page.getByRole('complementary', { name: 'Details', exact: true }).waitFor()
  await page.getByRole('button', { name: 'Reconnect', exact: true }).waitFor()
}

/** Waits until your account page offers Connect and shows no stored account. */
export async function waitForNoAccount(page: Page) {
  await page.getByRole('button', { name: 'Connect', exact: true }).waitFor()
  expect(await page.getByRole('complementary', { name: 'Details', exact: true }).count()).toBe(0)
}
