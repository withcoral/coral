import assert from 'node:assert/strict'
import { test } from 'node:test'

import {
  convertGoogleDiscovery,
  type Discovery,
  type OpenIdEndpoints,
} from './google-discovery-openapi.ts'

const openid: OpenIdEndpoints = {
  authorization_endpoint: 'https://accounts.google.com/o/oauth2/v2/auth',
  token_endpoint: 'https://oauth2.googleapis.com/token',
}

const sampleDiscovery: Discovery = {
  title: 'Gmail API',
  version: 'v1',
  description: 'Gmail REST API',
  revision: '20261201',
  documentationLink: 'https://developers.google.com/gmail/api/',
  rootUrl: 'https://gmail.googleapis.com/',
  servicePath: '',
  parameters: {
    '$.xgafv': { location: 'query', type: 'string' },
    access_token: { location: 'query', type: 'string' },
  },
  schemas: {
    DisableCseKeyPairRequest: {
      id: 'DisableCseKeyPairRequest',
      type: 'object',
    },
  },
  auth: {
    oauth2: {
      scopes: {
        'https://mail.google.com/': { description: 'Full mail access' },
        'https://www.googleapis.com/auth/gmail.readonly': { description: 'Read mail' },
        'https://www.googleapis.com/auth/gmail.settings.basic': { description: 'Read settings' },
      },
    },
  },
  resources: {
    users: {
      resources: {
        messages: {
          methods: {
            get: {
              id: 'gmail.users.messages.get',
              path: 'gmail/v1/users/{userId}/messages/{id}',
              flatPath: 'gmail/v1/users/{userId}/messages/{id}',
              httpMethod: 'GET',
              description: 'Gets a message.',
              parameters: {
                format: { location: 'query', type: 'string' },
                id: { location: 'path', type: 'string', required: true },
                metadataHeaders: { location: 'query', type: 'string', repeated: true },
                userId: { location: 'path', type: 'string', required: true },
              },
              parameterOrder: ['userId', 'id'],
              scopes: [
                'https://mail.google.com/',
                'https://www.googleapis.com/auth/gmail.readonly',
              ],
            },
            delete: {
              id: 'gmail.users.messages.delete',
              path: 'gmail/v1/users/{userId}/messages/{id}',
              flatPath: 'gmail/v1/users/{userId}/messages/{id}',
              httpMethod: 'DELETE',
              description: 'Deletes a message.',
              parameters: {
                userId: { location: 'path', type: 'string', required: true },
                id: { location: 'path', type: 'string', required: true },
              },
              parameterOrder: ['userId', 'id'],
              scopes: ['https://mail.google.com/'],
            },
          },
        },
        settings: {
          methods: {
            disableKeyPair: {
              id: 'gmail.users.settings.cse.keypairs.disable',
              path: 'gmail/v1/users/{userId}/settings/cse/keypairs/{keyPairId}:disable',
              flatPath: 'gmail/v1/users/{userId}/settings/cse/keypairs/{keyPairId}:disable',
              httpMethod: 'POST',
              description: 'Turns off a client-side encryption key pair.',
              parameters: {
                keyPairId: { location: 'path', type: 'string', required: true },
                userId: { location: 'path', type: 'string', required: true },
              },
              parameterOrder: ['userId', 'keyPairId'],
              request: { $ref: 'DisableCseKeyPairRequest' },
              scopes: ['https://www.googleapis.com/auth/gmail.settings.basic'],
            },
          },
        },
      },
    },
  },
}

test('minimal-cover preserves Gmail recipe parity: scope cover, parameterOrder, optional requestBody, and no opt-in x-google-discovery-* metadata', () => {
  const { document, methodCount } = convertGoogleDiscovery(sampleDiscovery, openid, {
    discoveryUrl: 'https://gmail.googleapis.com/$discovery/rest?version=v1',
    recipeId: 'gmail',
    scopeMode: 'minimal-cover',
  })

  assert.equal(methodCount, 3)
  assert.deepEqual(document.security, [
    {
      oauth2: ['https://mail.google.com/', 'https://www.googleapis.com/auth/gmail.settings.basic'],
    },
  ])
  assert.equal(document.info['x-google-discovery-revision'], '20261201')
  assert.equal('x-google-discovery-url' in document.info, false)

  const getOperation = document.paths['/gmail/v1/users/{userId}/messages/{id}']?.get as Record<
    string,
    unknown
  >
  assert.equal('security' in getOperation, false)
  assert.equal('x-google-discovery-path' in getOperation, false)
  assert.equal('x-google-discovery-scopes' in getOperation, false)
  assert.equal('x-google-discovery-parameters' in getOperation, false)

  const parameterEntries = getOperation.parameters as Array<Record<string, unknown>>
  assert.deepEqual(
    parameterEntries.map((entry) => entry.name ?? entry.$ref),
    ['userId', 'id', 'format', 'metadataHeaders', '#/components/parameters/_.xgafv'],
  )

  const disableOperation = document.paths[
    '/gmail/v1/users/{userId}/settings/cse/keypairs/{keyPairId}:disable'
  ]?.post as Record<string, unknown>
  const requestBody = disableOperation.requestBody as Record<string, unknown>
  assert.equal('required' in requestBody, false)
  assert.deepEqual(requestBody, {
    content: {
      'application/json': {
        schema: { $ref: '#/components/schemas/DisableCseKeyPairRequest' },
      },
    },
  })
})

test('per-method keeps per-operation scope alternatives and supports opt-in Discovery metadata and required requestBody', () => {
  const expandedDiscovery: Discovery = {
    ...sampleDiscovery,
    resources: {
      properties: {
        methods: {
          runReport: {
            id: 'analyticsdata.properties.runReport',
            path: 'v1beta/{+property}:runReport',
            flatPath: 'v1beta/properties/{propertiesId}:runReport',
            httpMethod: 'POST',
            description: 'Runs a report.',
            parameters: {
              property: { location: 'path', type: 'string', required: true },
            },
            parameterOrder: ['property'],
            request: { $ref: 'DisableCseKeyPairRequest' },
            scopes: ['https://mail.google.com/', 'https://www.googleapis.com/auth/gmail.readonly'],
          },
        },
      },
    },
  }

  const { document } = convertGoogleDiscovery(expandedDiscovery, openid, {
    discoveryUrl: 'https://analyticsdata.googleapis.com/$discovery/rest?version=v1beta',
    recipeId: 'google_analytics_data',
    includeDiscoveryMetadata: true,
    requireRequestBody: true,
  })

  assert.deepEqual(document.security, [{ oauth2: [] }])
  assert.equal(
    (document.info as Record<string, unknown>)['x-google-discovery-url'],
    'https://analyticsdata.googleapis.com/$discovery/rest?version=v1beta',
  )
  const operation = document.paths['/v1beta/properties/{propertiesId}:runReport']?.post as Record<
    string,
    unknown
  >
  assert.deepEqual(operation.security, [
    { oauth2: ['https://mail.google.com/'] },
    { oauth2: ['https://www.googleapis.com/auth/gmail.readonly'] },
  ])
  assert.equal(operation['x-google-discovery-path'], 'v1beta/{+property}:runReport')
  assert.deepEqual(operation['x-google-discovery-scopes'], [
    'https://mail.google.com/',
    'https://www.googleapis.com/auth/gmail.readonly',
  ])
  assert.ok('x-google-discovery-parameters' in operation)
  assert.equal((operation.requestBody as Record<string, unknown>).required, true)
})

test('minimal-cover rejects a Discovery document without a unique smallest scope cover', () => {
  const ambiguous: Discovery = {
    ...sampleDiscovery,
    resources: {
      users: {
        methods: {
          read: {
            id: 'ambiguous.read',
            path: 'v1/messages',
            httpMethod: 'GET',
            description: 'Accepts either scope.',
            scopes: ['https://mail.google.com/', 'https://www.googleapis.com/auth/gmail.readonly'],
          },
        },
      },
    },
  }

  assert.throws(
    () =>
      convertGoogleDiscovery(ambiguous, openid, {
        discoveryUrl: 'https://gmail.googleapis.com/$discovery/rest?version=v1',
        recipeId: 'gmail',
        scopeMode: 'minimal-cover',
      }),
    /No unique smallest scope set satisfies every method/,
  )
})

test('minimal-cover rejects a method that lacks scopes under a document-wide OAuth requirement', () => {
  for (const scopes of [undefined, [] as string[]]) {
    const unscoped: Discovery = {
      ...sampleDiscovery,
      resources: {
        users: {
          methods: {
            ping: {
              id: 'gmail.users.ping',
              path: 'gmail/v1/users/{userId}/ping',
              httpMethod: 'GET',
              description: 'Has no OAuth scopes.',
              parameters: {
                userId: { location: 'path', type: 'string', required: true },
              },
              ...(scopes !== undefined && { scopes }),
            },
          },
        },
      },
    }

    assert.throws(
      () =>
        convertGoogleDiscovery(unscoped, openid, {
          discoveryUrl: 'https://gmail.googleapis.com/$discovery/rest?version=v1',
          recipeId: 'gmail',
          scopeMode: 'minimal-cover',
        }),
      /No unique smallest scope set satisfies every method/,
    )
  }
})
