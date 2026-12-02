// A test-only SAML 2.0 Identity Provider for Reel. Uses Node's built-in crypto,
// zlib, and HTTPS server; no Coral code, database access, or Coral token signing.
import { execFile } from 'node:child_process'
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  randomUUID,
  sign as cryptoSign,
  type KeyObject,
} from 'node:crypto'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { createServer, type RequestListener } from 'node:http'
import { createServer as createSecureServer } from 'node:https'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { promisify } from 'node:util'
import { inflateRawSync } from 'node:zlib'

import { escape } from './artifacts.ts'
import type { FixtureAddress } from './config.ts'
import { serveFixtureOAuthClient } from './oidc-fixture.ts'
import { validateFixtureTLS } from './provider-fixtures.ts'

const execFileAsync = promisify(execFile)

const SAML_PROTOCOL_NS = 'urn:oasis:names:tc:SAML:2.0:protocol'
const SAML_ASSERTION_NS = 'urn:oasis:names:tc:SAML:2.0:assertion'
const XMLDSIG_NS = 'http://www.w3.org/2000/09/xmldsig#'
const EXC_C14N_URI = 'http://www.w3.org/2001/10/xml-exc-c14n#'
const ENVELOPED_SIG_URI = 'http://www.w3.org/2000/09/xmldsig#enveloped-signature'
const RSA_SHA256_URI = 'http://www.w3.org/2001/04/xmldsig-more#rsa-sha256'
const SHA256_URI = 'http://www.w3.org/2001/04/xmlenc#sha256'
const STATUS_SUCCESS = 'urn:oasis:names:tc:SAML:2.0:status:Success'
const STATUS_RESPONDER = 'urn:oasis:names:tc:SAML:2.0:status:Responder'

export interface SamlUser {
  nameId: string
  name: string
  email: string
}

export interface ObservedAuthnRequest {
  id: string
  acsURL: string
  issuer: string
}

export interface BuildSignedSamlResponseOptions {
  idpEntityId: string
  acsURL: string
  coralEntityId: string
  signingKey: KeyObject
  user: SamlUser
  /** Omit for an unsolicited (IdP-initiated / tile) response. */
  inResponseTo?: string
  statusCode?: string
  now?: Date
}

// Exclusive XML Canonicalization 1.0 escaping rules (W3C Canonical XML 1.0 §2.3):
// text nodes escape &, <, >, \r (leaving " literal); attribute values escape &, <, ", \t, \n, \r (leaving > literal).
function escapeC14nText(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('\r', '&#xD;')
}

function escapeC14nAttr(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('"', '&quot;')
    .replaceAll('\t', '&#x9;')
    .replaceAll('\n', '&#xA;')
    .replaceAll('\r', '&#xD;')
}

function samlInstant(date: Date): string {
  return date.toISOString().replace(/\.\d{3}Z$/, 'Z')
}

/**
 * Inflates and parses a SAML 2.0 HTTP-Redirect `SAMLRequest` query parameter.
 */
export function parseAuthnRequest(samlRequestParam: string): ObservedAuthnRequest {
  const xml = inflateRawSync(Buffer.from(samlRequestParam, 'base64')).toString('utf8')
  if (!/<(?:[A-Za-z0-9_]+:)?AuthnRequest\b/.test(xml)) {
    throw new Error('SAMLRequest is not an AuthnRequest')
  }
  const id = /\bID="([^"]+)"/.exec(xml)?.[1]
  const acsURL = /\bAssertionConsumerServiceURL="([^"]+)"/.exec(xml)?.[1]
  const issuer = /<(?:[A-Za-z0-9_]+:)?Issuer\b[^>]*>([^<]+)<\/(?:[A-Za-z0-9_]+:)?Issuer>/.exec(
    xml,
  )?.[1]
  if (!id || !acsURL || !issuer) {
    throw new Error('AuthnRequest is missing ID, AssertionConsumerServiceURL, or Issuer')
  }
  return { id, acsURL, issuer }
}

function buildSignedInfoBody(targetId: string, digestBase64: string): string {
  return (
    `<ds:CanonicalizationMethod Algorithm="${EXC_C14N_URI}"></ds:CanonicalizationMethod>` +
    `<ds:SignatureMethod Algorithm="${RSA_SHA256_URI}"></ds:SignatureMethod>` +
    `<ds:Reference URI="#${escapeC14nAttr(targetId)}">` +
    '<ds:Transforms>' +
    `<ds:Transform Algorithm="${ENVELOPED_SIG_URI}"></ds:Transform>` +
    `<ds:Transform Algorithm="${EXC_C14N_URI}"></ds:Transform>` +
    '</ds:Transforms>' +
    `<ds:DigestMethod Algorithm="${SHA256_URI}"></ds:DigestMethod>` +
    `<ds:DigestValue>${digestBase64}</ds:DigestValue>` +
    '</ds:Reference>'
  )
}

function buildEnvelopedSignature(
  canonicalUnsignedTarget: string,
  targetId: string,
  signingKey: KeyObject,
): string {
  const digestBase64 = createHash('sha256').update(canonicalUnsignedTarget, 'utf8').digest('base64')
  const body = buildSignedInfoBody(targetId, digestBase64)
  // Exclusive C14N of <ds:SignedInfo> renders xmlns:ds on SignedInfo, while inside
  // <ds:Signature xmlns:ds="..."> the parent already declares xmlns:ds so SignedInfo
  // omits the redundant declaration.
  const canonicalSignedInfo = `<ds:SignedInfo xmlns:ds="${XMLDSIG_NS}">${body}</ds:SignedInfo>`
  const signatureBase64 = cryptoSign(
    'RSA-SHA256',
    Buffer.from(canonicalSignedInfo, 'utf8'),
    signingKey,
  ).toString('base64')
  return (
    `<ds:Signature xmlns:ds="${XMLDSIG_NS}">` +
    `<ds:SignedInfo>${body}</ds:SignedInfo>` +
    `<ds:SignatureValue>${signatureBase64}</ds:SignatureValue>` +
    '</ds:Signature>'
  )
}

/**
 * Builds a SAML 2.0 `<samlp:Response>` whose `<saml:Assertion>` and `<samlp:Response>`
 * are both signed with Exclusive XML Canonicalization 1.0 and RSA-SHA256.
 *
 * Every element uses explicit start/end tags, lexicographically ordered attributes,
 * and visibly-used namespace declarations only, so each unsigned subtree is already
 * in Exclusive C14N 1.0 form byte-for-byte.
 */
export function buildSignedSamlResponse(options: BuildSignedSamlResponseOptions): string {
  const now = options.now ?? new Date()
  const issueInstant = samlInstant(now)
  const notBefore = samlInstant(new Date(now.getTime() - 60_000))
  const notOnOrAfter = samlInstant(new Date(now.getTime() + 300_000))
  const responseId = `_resp_${randomUUID().replaceAll('-', '')}`
  const assertionId = `_assert_${randomUUID().replaceAll('-', '')}`
  const statusCode = options.statusCode ?? STATUS_SUCCESS

  const confirmationAttrs = [
    ...(options.inResponseTo !== undefined
      ? [`InResponseTo="${escapeC14nAttr(options.inResponseTo)}"`]
      : []),
    `NotOnOrAfter="${notOnOrAfter}"`,
    `Recipient="${escapeC14nAttr(options.acsURL)}"`,
  ].join(' ')

  const assertionOpen =
    `<saml:Assertion xmlns:saml="${SAML_ASSERTION_NS}" ID="${assertionId}" ` +
    `IssueInstant="${issueInstant}" Version="2.0">`
  const assertionIssuer =
    `<saml:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity">` +
    `${escapeC14nText(options.idpEntityId)}</saml:Issuer>`
  const assertionRest =
    '<saml:Subject>' +
    `<saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified">${escapeC14nText(options.user.nameId)}</saml:NameID>` +
    '<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer">' +
    `<saml:SubjectConfirmationData ${confirmationAttrs}></saml:SubjectConfirmationData>` +
    '</saml:SubjectConfirmation>' +
    '</saml:Subject>' +
    `<saml:Conditions NotBefore="${notBefore}" NotOnOrAfter="${notOnOrAfter}">` +
    '<saml:AudienceRestriction>' +
    `<saml:Audience>${escapeC14nText(options.coralEntityId)}</saml:Audience>` +
    '</saml:AudienceRestriction>' +
    '</saml:Conditions>' +
    `<saml:AuthnStatement AuthnInstant="${issueInstant}">` +
    '<saml:AuthnContext>' +
    '<saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef>' +
    '</saml:AuthnContext>' +
    '</saml:AuthnStatement>' +
    '<saml:AttributeStatement>' +
    '<saml:Attribute Name="email" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified">' +
    `<saml:AttributeValue>${escapeC14nText(options.user.email)}</saml:AttributeValue>` +
    '</saml:Attribute>' +
    '<saml:Attribute Name="name" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified">' +
    `<saml:AttributeValue>${escapeC14nText(options.user.name)}</saml:AttributeValue>` +
    '</saml:Attribute>' +
    '</saml:AttributeStatement>' +
    '</saml:Assertion>'

  const unsignedAssertion = `${assertionOpen}${assertionIssuer}${assertionRest}`
  const assertionSignature = buildEnvelopedSignature(
    unsignedAssertion,
    assertionId,
    options.signingKey,
  )
  const signedAssertion = `${assertionOpen}${assertionIssuer}${assertionSignature}${assertionRest}`

  const responseAttrs = [
    `Destination="${escapeC14nAttr(options.acsURL)}"`,
    `ID="${responseId}"`,
    ...(options.inResponseTo !== undefined
      ? [`InResponseTo="${escapeC14nAttr(options.inResponseTo)}"`]
      : []),
    `IssueInstant="${issueInstant}"`,
    'Version="2.0"',
  ].join(' ')

  const responseOpen = `<samlp:Response xmlns:samlp="${SAML_PROTOCOL_NS}" ${responseAttrs}>`
  const responseIssuer =
    `<saml:Issuer xmlns:saml="${SAML_ASSERTION_NS}" Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity">` +
    `${escapeC14nText(options.idpEntityId)}</saml:Issuer>`
  const responseRest =
    `<samlp:Status><samlp:StatusCode Value="${escapeC14nAttr(statusCode)}"></samlp:StatusCode></samlp:Status>` +
    signedAssertion +
    '</samlp:Response>'

  const unsignedResponse = `${responseOpen}${responseIssuer}${responseRest}`
  const responseSignature = buildEnvelopedSignature(
    unsignedResponse,
    responseId,
    options.signingKey,
  )
  return `${responseOpen}${responseIssuer}${responseSignature}${responseRest}`
}

async function generateSelfSignedCert(options: {
  subject: string
  san?: string
}): Promise<{ keyPem: string; certPem: string }> {
  const dir = await mkdtemp(join(tmpdir(), 'reel-saml-cert-'))
  try {
    const keyFile = join(dir, 'key.pem')
    const certFile = join(dir, 'cert.pem')
    const args = [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-days',
      '2',
      '-subj',
      options.subject,
      '-keyout',
      keyFile,
      '-out',
      certFile,
    ]
    if (options.san) {
      args.push(
        '-addext',
        `subjectAltName=${options.san}`,
        '-addext',
        'extendedKeyUsage=serverAuth',
      )
    }
    await execFileAsync('openssl', args, { timeout: 15_000 })
    const [keyPem, certPem] = await Promise.all([
      readFile(keyFile, 'utf8'),
      readFile(certFile, 'utf8'),
    ])
    return { keyPem: keyPem.trim(), certPem: certPem.trim() }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
}

function autoPostHtml(acsURL: string, samlXml: string): string {
  const encoded = Buffer.from(samlXml, 'utf8').toString('base64')
  return (
    '<!doctype html><html lang="en"><title>Synthetic SAML identity provider</title>' +
    `<body><form id="saml-post" method="post" action="${escape(acsURL)}">` +
    `<input type="hidden" name="SAMLResponse" value="${escape(encoded)}">` +
    '<noscript><button type="submit">Continue</button></noscript>' +
    '</form><script>document.getElementById("saml-post").submit()</script></body></html>'
  )
}

export async function startSamlIdentityProvider(options: {
  coralOrigin: string
  tlsFixtures?: FixtureAddress
}) {
  const idpEntityId = 'https://saml-fixture.example.test/idp'
  const coralAcsURL = `${options.coralOrigin}/auth/saml/acs`
  const coralEntityId = `${options.coralOrigin}/auth/saml/metadata`

  const signing = await generateSelfSignedCert({ subject: '/CN=saml-signing.example.test' })
  const signingKey = createPrivateKey(signing.keyPem)

  let tlsKey: string | Buffer
  let tlsCert: string
  let bindHost: string
  let advertisedHost: string
  let spkiPinBase64: string | undefined

  if (options.tlsFixtures?.tls) {
    // Validate the container's trusted certificate/key/CA and bind its configured fixture host.
    await validateFixtureTLS(options.tlsFixtures)
    ;[tlsCert, tlsKey] = await Promise.all([
      readFile(options.tlsFixtures.tls.certFile, 'utf8'),
      readFile(options.tlsFixtures.tls.keyFile),
    ])
    bindHost = options.tlsFixtures.bindHost
    advertisedHost = options.tlsFixtures.advertisedHost
  } else {
    const ephemeralTls = await generateSelfSignedCert({
      subject: '/CN=127.0.0.1',
      san: 'IP:127.0.0.1,DNS:localhost',
    })
    tlsKey = ephemeralTls.keyPem
    tlsCert = ephemeralTls.certPem
    bindHost = '127.0.0.1'
    advertisedHost = '127.0.0.1'
    const spkiDer = createPublicKey(ephemeralTls.certPem).export({ type: 'spki', format: 'der' })
    spkiPinBase64 = createHash('sha256').update(spkiDer).digest('base64')
  }

  const owner: SamlUser = {
    nameId: '00u1ada',
    name: 'Ada Lovelace',
    email: 'ada@example.test',
  }
  let currentUser: SamlUser = owner
  let nextStatusFailure: string | undefined
  const requests: ObservedAuthnRequest[] = []

  const idpListener: RequestListener = (request, response) => {
    try {
      response.setHeader('Cache-Control', 'no-store')
      const url = new URL(request.url ?? '/', `https://${advertisedHost}`)
      if (url.pathname === '/sso/saml' && request.method === 'GET') {
        const param = url.searchParams.get('SAMLRequest')
        if (!param) {
          response.writeHead(400).end('Missing SAMLRequest')
          return
        }
        const authn = parseAuthnRequest(param)
        requests.push(authn)
        const statusCode = nextStatusFailure
        nextStatusFailure = undefined
        const xml = buildSignedSamlResponse({
          idpEntityId,
          acsURL: authn.acsURL,
          coralEntityId: authn.issuer,
          signingKey,
          user: currentUser,
          inResponseTo: authn.id,
          statusCode,
        })
        response.setHeader('Content-Type', 'text/html; charset=utf-8')
        response.end(autoPostHtml(authn.acsURL, xml))
        return
      }
      if (url.pathname === '/tile' && request.method === 'GET') {
        const xml = buildSignedSamlResponse({
          idpEntityId,
          acsURL: coralAcsURL,
          coralEntityId,
          signingKey,
          user: currentUser,
        })
        response.setHeader('Content-Type', 'text/html; charset=utf-8')
        response.end(autoPostHtml(coralAcsURL, xml))
        return
      }
      response.writeHead(404).end()
    } catch {
      if (!response.headersSent) response.writeHead(500).end('SAML fixture request failed')
      else response.destroy()
    }
  }

  const idpServer = createSecureServer({ key: tlsKey, cert: tlsCert }, idpListener)
  await new Promise<void>((resolve, reject) => {
    idpServer.once('error', reject)
    idpServer.listen(0, bindHost, resolve)
  })
  const idpPort = (idpServer.address() as { port: number }).port
  const origin = `https://${advertisedHost}:${idpPort}`

  // Loopback HTTP OAuth client metadata + callback so tests can mint a genuine
  // Reef-audience bearer token for management gRPC inspection, matching oidc-fixture.ts.
  let clientOrigin = ''
  const clientServer = createServer((request, response) => {
    response.setHeader('Cache-Control', 'no-store')
    const url = new URL(request.url ?? '/', clientOrigin)
    if (serveFixtureOAuthClient(request, response, url, clientOrigin)) return
    response.writeHead(404).end()
  })
  try {
    await new Promise<void>((resolve, reject) => {
      clientServer.once('error', reject)
      clientServer.listen(0, '127.0.0.1', resolve)
    })
  } catch (error) {
    idpServer.closeAllConnections()
    idpServer.close()
    throw error
  }
  clientOrigin = `http://127.0.0.1:${(clientServer.address() as { port: number }).port}`

  let closing: Promise<void> | undefined
  const close = () => {
    closing ??= Promise.all([
      new Promise<void>((resolve, reject) => {
        idpServer.closeAllConnections()
        idpServer.close((error) => (error ? reject(error) : resolve()))
      }),
      new Promise<void>((resolve, reject) => {
        clientServer.closeAllConnections()
        clientServer.close((error) => (error ? reject(error) : resolve()))
      }),
    ]).then(() => {})
    return closing
  }

  return {
    idpEntityId,
    origin,
    signInURL: `${origin}/sso/saml`,
    tileURL: `${origin}/tile`,
    clientOrigin,
    certificatePem: signing.certPem,
    tlsCertificatePem: tlsCert,
    owner,
    spkiPinBase64,
    requests: requests as readonly ObservedAuthnRequest[],
    stageUser(user: SamlUser) {
      currentUser = user
    },
    stageStatusFailureOnce() {
      nextStatusFailure = STATUS_RESPONDER
    },
    close,
  }
}

export type SamlIdentityProvider = Awaited<ReturnType<typeof startSamlIdentityProvider>>
