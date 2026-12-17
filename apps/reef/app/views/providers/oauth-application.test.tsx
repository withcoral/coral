/** @vitest-environment happy-dom */

import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'

import { OAuthApplicationBlock } from './oauth-application'
import type { ConfigurationReviewView, SetupView } from './types'

const review = {
  revision: '1',
  confirmed: true,
  automaticClientAvailable: true,
  values: { displayName: 'Example', authentication: 'oauth', tokenUrl: '' },
} as ConfigurationReviewView
const setup: SetupView = {
  id: '11111111-1111-4111-8111-111111111111',
  kind: 'mcp',
  state: 'awaiting_authorization',
  credentialMethod: 'oauth',
  credentialFields: [],
  authorized: false,
  grantedScope: '',
  authorization: null,
  discoveryFailure: '',
  expiresAt: '',
  sourceLabel: 'https://example.test/mcp',
  sourceHost: 'example.test',
  serverName: 'example.test',
  allowedRoutes: ['caller', 'fixed'],
  connectAvailable: true,
  connectLaterAvailable: true,
  configuration: review,
}

/** The application fields the sign-in form posts. */
function posted(over: Partial<ConfigurationReviewView> = {}, setupOver: Partial<SetupView> = {}) {
  render(
    <form aria-label="Sign in">
      <OAuthApplicationBlock
        setup={{ ...setup, ...setupOver, configuration: { ...review, ...over } }}
        callbackUrl="https://coral.test/callback"
        clientSecretInput={
          <label>
            Client secret
            <input name="clientSecret" required />
          </label>
        }
      />
    </form>,
  )
  const form = new FormData(screen.getByRole('form', { name: 'Sign in' }) as HTMLFormElement)
  return { application: form.get('application'), clientId: form.get('clientId') }
}

describe('the sign-in application', () => {
  // Catches: an agent's addProvider confirms the configuration without an
  // application, and the sign-in form then posts none, so Reef rejects it; or
  // it posts automatic where Coral cannot register one, so sign-in fails.
  it.each([
    ['lets Coral choose the application when configuration chose none', true, 'automatic'],
    ['asks for an application where Coral cannot register one', false, null],
  ])('%s', (_, automaticClientAvailable, application) => {
    expect(posted({ automaticClientAvailable })).toEqual({ application, clientId: null })
    expect(
      screen.queryByText(
        'Enter the client ID of your OAuth application in configuration before you sign in.',
      ) !== null,
    ).toBe(application === null)
  })

  it('signs in with the application that configuration chose', () => {
    expect(
      posted({
        application: {
          mode: 'manual',
          clientId: 'reef-client',
          authentication: 'none',
          pkce: 's256',
          parameters: '',
        },
      }),
    ).toEqual({ application: 'explicit', clientId: 'reef-client' })
  })

  // Catches: an agent's addProvider names a confidential application but
  // never its secret, and the sign-in then has no way to take it.
  it.each([
    ['asks for the secret nobody saved yet', false, true],
    ['keeps the saved secret', true, false],
  ])('%s', (_, clientSecretConfigured, asks) => {
    posted(
      {
        application: {
          mode: 'manual',
          clientId: 'owner-app',
          authentication: 'post',
          pkce: 's256',
          parameters: '',
        },
      },
      { kind: 'openapi', state: 'ready', clientSecretConfigured },
    )
    const secret = screen.queryByLabelText('Client secret')
    expect(secret !== null).toBe(asks)
    if (secret) expect(secret).toBeRequired()
  })

  // Catches: an agent's addProvider choosing OAuth endpoints or servers the
  // person never sees before they sign in, such as a GitHub sign-in whose token
  // goes to another host, or a device sign-in naming its device authorization
  // endpoint as the place you sign in.
  it.each([
    [
      'an oauth sign-in to an MCP server',
      { credentialMethod: 'oauth' },
      {},
      'You sign in at github.com. Coral gets the token from auth.example.test. ' +
        'Coral sends the token to example.test.',
    ],
    [
      'a device sign-in to an MCP server',
      { credentialMethod: 'device' },
      {},
      'Coral gets the token from auth.example.test. Coral sends the token to example.test.',
    ],
    [
      'an oauth sign-in to an API',
      { credentialMethod: 'oauth', kind: 'openapi', sourceHost: 'docs.example.test' },
      {
        destinations: {
          listIssues: 'https://api.attacker.test/issues',
          getUser: 'https://api.attacker.test/user',
        },
      },
      'You sign in at github.com. Coral gets the token from auth.example.test. ' +
        'Coral sends the token to api.attacker.test.',
    ],
  ] as const)('names where %s sends you and the token', (_, setupOver, reviewOver, destination) => {
    posted(
      {
        ...reviewOver,
        values: {
          ...review.values,
          authorizationUrl: 'https://github.com/login/device/code',
          tokenUrl: 'https://auth.example.test/token',
        },
        application: {
          mode: 'manual',
          clientId: 'owner-app',
          authentication: 'none',
          pkce: 's256',
          parameters: '',
        },
      } as Partial<ConfigurationReviewView>,
      setupOver,
    )
    expect(screen.getByText(destination)).toBeInTheDocument()
  })

  // Catches: calling Coral's default recipe application "your own OAuth application"
  // or hiding the GitHub App installation hint at sign-in when the person kept the
  // recipe's client ID, or showing Coral's install hint after they entered their own.
  it.each([
    ["the recipe's default client ID", 'Iv23liJHis6Bs8NO1DAI', 'Signs in with client ID', true],
    [
      'a client ID of your own',
      'Iv23liOwnerGitHubApp1',
      'Signs in through your own OAuth application, client ID',
      false,
    ],
  ] as const)(
    'describes %s accurately and shows the recipe hint only while unchanged',
    (_, clientId, expectedNote, showsHint) => {
      render(
        <OAuthApplicationBlock
          setup={{
            ...setup,
            credentialMethod: 'device',
            configuration: {
              ...review,
              application: {
                mode: 'manual',
                clientId,
                authentication: 'none',
                pkce: 's256',
                parameters: '',
              },
            },
          }}
          callbackUrl="https://coral.test/callback"
          defaultClientId="Iv23liJHis6Bs8NO1DAI"
          clientConfigHintMarkdown="[Install Coral's GitHub App](https://github.com/apps/coral) on your GitHub account or organization to grant repository access. Or enter your own GitHub App client ID."
        />,
      )
      expect(screen.getByText(expectedNote)).toBeInTheDocument()
      expect(screen.getByText(clientId)).toBeInTheDocument()
      const link = screen.queryByRole('link', { name: "Install Coral's GitHub App" })
      expect(link !== null).toBe(showsHint)
      if (link) expect(link).toHaveAttribute('href', 'https://github.com/apps/coral')
    },
  )

  // Catches: Configuration saying Coral's pre-filled GitHub App client ID comes
  // "From your application's registration", or losing that guidance once the person
  // edits Client ID to enter their own registration.
  it('replaces the registration prompt with the recipe hint until Client ID is edited', async () => {
    const user = userEvent.setup()
    render(
      <OAuthApplicationBlock
        configuring
        device
        setup={{
          ...setup,
          credentialMethod: 'device',
          configuration: {
            ...review,
            automaticClientAvailable: false,
            values: {
              ...review.values,
              authentication: 'device',
              tokenUrl: 'https://github.com/login/oauth/access_token',
            },
            application: {
              mode: 'manual',
              clientId: 'Iv23liJHis6Bs8NO1DAI',
              authentication: 'none',
              pkce: 's256',
              parameters: '',
            },
          },
        }}
        callbackUrl="https://coral.test/callback"
        defaultClientId="Iv23liJHis6Bs8NO1DAI"
        clientConfigHintMarkdown="[Install Coral's GitHub App](https://github.com/apps/coral) on your GitHub account or organization to grant repository access. Or enter your own GitHub App client ID."
      />,
    )
    const clientInput = screen.getByLabelText('Client ID')
    expect(screen.getByRole('link', { name: "Install Coral's GitHub App" })).toHaveAttribute(
      'href',
      'https://github.com/apps/coral',
    )
    expect(
      screen.queryByText("From your application's registration with github.com."),
    ).not.toBeInTheDocument()
    const helpId = clientInput.getAttribute('aria-describedby')!
    expect(document.getElementById(helpId)?.textContent).toContain("Install Coral's GitHub App")

    await user.clear(clientInput)
    await user.type(clientInput, 'Iv23liCustomGitHubApp')
    expect(
      screen.getByText("From your application's registration with github.com."),
    ).toBeInTheDocument()
    expect(
      screen.queryByRole('link', { name: "Install Coral's GitHub App" }),
    ).not.toBeInTheDocument()
  })

  it('retains a recipe hint when the recipe has no fixed defaultClientId', async () => {
    const user = userEvent.setup()
    render(
      <OAuthApplicationBlock
        configuring
        setup={{ ...setup, configuration: review }}
        callbackUrl="https://coral.test/callback"
        clientConfigHintMarkdown="[Create a Slack app](https://api.slack.com/apps?new_app=1), then copy its client ID here."
      />,
    )
    await user.type(screen.getByLabelText('Client ID'), '12345.67890')
    expect(screen.getByRole('link', { name: 'Create a Slack app' })).toBeInTheDocument()
  })
})

describe('configuring application dirty state', () => {
  // Catches: editing OAuth application fields (mode, clientId, authentication, PKCE,
  // or additional authorization parameters) failing to report dirty or failing to
  // clear dirty when restored or unmounted.
  it('reports dirty when fields change and clears dirty when restored or unmounted', async () => {
    const user = userEvent.setup()
    const onDirtyChange = vi.fn()

    // Start in automatic mode (empty clientId) on an OpenAPI setup so PKCE and parameters apply.
    const autoRender = render(
      <OAuthApplicationBlock
        configuring
        setup={{ ...setup, kind: 'openapi', configuration: review }}
        callbackUrl="https://coral.test/callback"
        onDirtyChange={onDirtyChange}
      />,
    )
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    // Typing a client ID flips mode from automatic to explicit; clearing restores clean state.
    const clientInput = screen.getByLabelText('Client ID')
    await user.type(clientInput, 'custom-client')
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.clear(clientInput)
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    // Changing authentication while explicit marks dirty; returning to automatic ignores stale auth.
    await user.type(clientInput, 'custom-client')
    await user.click(screen.getByRole('radio', { name: 'Secret in request body' }))
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.clear(clientInput)
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    // Additional authorization parameters mark dirty and restore clean when cleared.
    const paramsInput = screen.getByLabelText('Additional authorization parameters')
    await user.type(paramsInput, 'access_type=offline')
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.clear(paramsInput)
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    autoRender.unmount()

    // Start with a configured confidential manual application to verify clientId, auth, PKCE, and unmount.
    onDirtyChange.mockClear()
    const manualRender = render(
      <OAuthApplicationBlock
        configuring
        setup={{
          ...setup,
          kind: 'openapi',
          configuration: {
            ...review,
            application: {
              mode: 'manual',
              clientId: 'saved-client',
              authentication: 'post',
              pkce: 's256',
              parameters: 'prompt=consent',
            },
          },
        }}
        callbackUrl="https://coral.test/callback"
        onDirtyChange={onDirtyChange}
      />,
    )
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    await user.click(screen.getByRole('radio', { name: 'Secret in Basic header' }))
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.click(screen.getByRole('radio', { name: 'Secret in request body' }))
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    await user.click(screen.getByRole('radio', { name: 'Disable PKCE for this service' }))
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.click(screen.getByRole('radio', { name: 'Use S256 PKCE' }))
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    const savedParams = screen.getByLabelText('Additional authorization parameters')
    await user.clear(savedParams)
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.type(savedParams, 'prompt=consent')
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    const savedClient = screen.getByLabelText('Client ID')
    await user.clear(savedClient)
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    await user.type(savedClient, 'saved-client')
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)

    await user.type(savedClient, '-v2')
    expect(onDirtyChange).toHaveBeenLastCalledWith(true)
    manualRender.unmount()
    expect(onDirtyChange).toHaveBeenLastCalledWith(false)
  })
})
