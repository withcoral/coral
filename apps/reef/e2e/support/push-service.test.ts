import assert from 'node:assert/strict'
import { test } from 'node:test'

import { decryptWebPushPayload, encryptWebPushPayload, startPushService } from './push-service.ts'
import { httpsRequestWithCa } from './tls-fixture.ts'

// RFC 8291 Appendix A official test vector.
const RFC8291_PLAINTEXT = 'When I grow up, I want to be a watermelon'
const RFC8291_UA_PUBLIC =
  'BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4'
const RFC8291_UA_PRIVATE = 'q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94'
const RFC8291_AS_PRIVATE = 'yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw'
const RFC8291_AUTH_SECRET = 'BTBZMqHH6r4Tts7J_aSIgg'
const RFC8291_SALT = 'DGv6ra1nlYgDCS1FRnbzlw'
const RFC8291_CIPHERTEXT =
  'DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27ml' +
  'mlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPT' +
  'pK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN'

test('aes128gcm encrypt and decrypt match the RFC 8291 Appendix A vector byte-for-byte', () => {
  const expectedWire = Buffer.from(RFC8291_CIPHERTEXT, 'base64url')

  const decrypted = decryptWebPushPayload(expectedWire, {
    uaPrivateKey: Buffer.from(RFC8291_UA_PRIVATE, 'base64url'),
    uaPublicKey: Buffer.from(RFC8291_UA_PUBLIC, 'base64url'),
    authSecret: Buffer.from(RFC8291_AUTH_SECRET, 'base64url'),
  })
  assert.equal(decrypted.toString('utf8'), RFC8291_PLAINTEXT)

  const encrypted = encryptWebPushPayload(
    Buffer.from(RFC8291_PLAINTEXT, 'utf8'),
    {
      p256dh: RFC8291_UA_PUBLIC,
      auth: RFC8291_AUTH_SECRET,
    },
    {
      salt: Buffer.from(RFC8291_SALT, 'base64url'),
      senderPrivateKey: Buffer.from(RFC8291_AS_PRIVATE, 'base64url'),
      recordSize: 4096,
    },
  )
  assert.deepEqual(encrypted, expectedWire)
})

test('the fake push service records headers, decrypts aes128gcm payloads, and answers scripted statuses per push', async (scenario) => {
  const service = await startPushService()
  scenario.after(() => service.close())

  assert.match(service.origin, /^https:\/\/127\.0\.0\.1:\d+$/)
  assert.equal(service.host, '127.0.0.1')
  assert.ok(service.spkiPinBase64)

  const alice = service.createSubscription()
  const bob = service.createSubscription()
  assert.notEqual(alice.id, bob.id)
  assert.ok(alice.endpoint.startsWith(`${service.origin}/push/`))

  const firstPayload = JSON.stringify({
    web_push: 8030,
    notification: {
      title: 'Approve a tool call',
      body: 'GitHub: issues.create · Engineering',
      navigate: '/approvals/req-1',
      tag: 'notif-1',
    },
  })
  const firstBody = encryptWebPushPayload(firstPayload, alice)
  const firstAnswer = await httpsRequestWithCa(alice.endpoint, service.caPem, {
    method: 'POST',
    headers: {
      'content-encoding': 'aes128gcm',
      'content-type': 'application/octet-stream',
      ttl: '300',
      urgency: 'high',
      authorization: 'vapid t=header.payload.sig, k=pub-key',
    },
    body: firstBody,
  })
  assert.equal(firstAnswer.status, 201)

  // Script per-push statuses: global queue and per-subscription queue.
  service.queueResponse({ status: 429, headers: { 'retry-after': '12' } })
  service.queueResponse(503)
  service.queueResponse(410, bob.id)

  // Encrypt with a small record size to also prove multi-record aes128gcm decryption.
  const secondPayload = 'second push payload spanning multiple aes128gcm records'
  const secondBody = encryptWebPushPayload(secondPayload, alice, { recordSize: 32 })
  const secondAnswer = await httpsRequestWithCa(alice.endpoint, service.caPem, {
    method: 'POST',
    headers: {
      'content-encoding': 'aes128gcm',
      ttl: '60',
      urgency: 'normal',
      authorization: 'vapid t=second.jwt, k=pub-key',
    },
    body: secondBody,
  })
  assert.equal(secondAnswer.status, 429)
  assert.equal(secondAnswer.headers['retry-after'], '12')

  // Bob's subscription-specific queued 410 takes precedence over the global 503.
  const bobPayload = 'gone subscription payload'
  const bobAnswer = await httpsRequestWithCa(bob.endpoint, service.caPem, {
    method: 'POST',
    headers: {
      'content-encoding': 'aes128gcm',
      ttl: '120',
      urgency: 'high',
      authorization: 'vapid t=bob.jwt, k=pub-key',
    },
    body: encryptWebPushPayload(bobPayload, bob),
  })
  assert.equal(bobAnswer.status, 410)

  // The remaining global 503 answers the next push, then falls back to default 201.
  const thirdAnswer = await httpsRequestWithCa(alice.endpoint, service.caPem, {
    method: 'POST',
    headers: { 'content-encoding': 'aes128gcm', ttl: '30', urgency: 'high' },
    body: encryptWebPushPayload('third', alice),
  })
  assert.equal(thirdAnswer.status, 503)

  const fourthAnswer = await httpsRequestWithCa(alice.endpoint, service.caPem, {
    method: 'POST',
    headers: { 'content-encoding': 'aes128gcm', ttl: '30', urgency: 'high' },
    body: encryptWebPushPayload('fourth', alice),
  })
  assert.equal(fourthAnswer.status, 201)

  // Persistent per-subscription default status.
  service.setDefaultResponse(410, bob.id)
  const bobAgain = await httpsRequestWithCa(bob.endpoint, service.caPem, {
    method: 'POST',
    headers: { 'content-encoding': 'aes128gcm', ttl: '30' },
    body: encryptWebPushPayload('still gone', bob),
  })
  assert.equal(bobAgain.status, 410)

  // Unknown subscription returns 404.
  const unknown = await httpsRequestWithCa(`${service.origin}/push/does-not-exist`, service.caPem, {
    method: 'POST',
    body: Buffer.alloc(0),
  })
  assert.equal(unknown.status, 404)

  const recorded = service.pushes()
  assert.equal(recorded.length, 6)
  assert.equal(recorded[0].subscriptionId, alice.id)
  assert.equal(recorded[0].endpoint, alice.endpoint)
  assert.equal(recorded[0].ttl, '300')
  assert.equal(recorded[0].urgency, 'high')
  assert.equal(recorded[0].authorization, 'vapid t=header.payload.sig, k=pub-key')
  assert.equal(recorded[0].contentEncoding, 'aes128gcm')
  assert.equal(recorded[0].text, firstPayload)
  assert.equal(recorded[0].status, 201)
  assert.equal(recorded[0].decryptionError, undefined)

  assert.equal(recorded[1].text, secondPayload)
  assert.equal(recorded[1].status, 429)
  assert.equal(recorded[2].subscriptionId, bob.id)
  assert.equal(recorded[2].text, bobPayload)
  assert.equal(recorded[2].status, 410)
  assert.equal(recorded[3].text, 'third')
  assert.equal(recorded[3].status, 503)
  assert.equal(recorded[4].text, 'fourth')
  assert.equal(recorded[4].status, 201)
  assert.equal(recorded[5].subscriptionId, bob.id)
  assert.equal(recorded[5].text, 'still gone')
  assert.equal(recorded[5].status, 410)

  assert.equal(service.pushesFor(bob.id).length, 2)
  assert.equal(service.pushesFor(alice.id).length, 4)
})
