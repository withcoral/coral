import assert from 'node:assert/strict'
import { test } from 'node:test'

import type { SuppliedPushSubscription } from './push-service.ts'
import { createPushBoundaryHandler } from './push-subscription.ts'

function fakeSubscription(id: string): SuppliedPushSubscription {
  return {
    id,
    endpoint: `https://127.0.0.1:4443/push/${id}`,
    p256dh: `p256dh-${id}`,
    auth: `auth-${id}`,
  }
}

test('permission transitions from default via requestPermission or subscribe', () => {
  const { handler, boundary } = createPushBoundaryHandler(fakeSubscription('sub-1'), {
    permission: 'default',
    requestPermissionResult: 'granted',
  })

  assert.equal(boundary.permission(), 'default')
  assert.equal(handler({ action: 'permissionState' }), 'prompt')
  assert.equal(handler({ action: 'requestPermission' }), 'granted')
  assert.equal(boundary.permission(), 'granted')
  assert.equal(handler({ action: 'permissionState' }), 'granted')

  const denied = createPushBoundaryHandler(fakeSubscription('sub-2'), {
    permission: 'default',
    requestPermissionResult: 'denied',
  })
  const result = denied.handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.deepEqual(result, {
    ok: false,
    error: 'NotAllowedError',
    message: 'Registration failed - permission denied',
    permission: 'denied',
  })
  assert.equal(denied.boundary.permission(), 'denied')
  assert.equal(denied.handler({ action: 'permissionState' }), 'denied')
  assert.equal(denied.boundary.current(), null)
})

test('subscribe rejects userVisibleOnly=false and mismatched applicationServerKey', () => {
  const { handler, boundary } = createPushBoundaryHandler(fakeSubscription('sub-1'))

  const notVisible = handler({
    action: 'subscribe',
    userVisibleOnly: false,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.equal(notVisible.ok, false)
  assert.equal(notVisible.error, 'NotAllowedError')
  assert.equal(boundary.current(), null)

  const first = handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.equal(first.ok, true)

  const sameKey = handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.equal(sameKey.ok, true)
  assert.equal(sameKey.state.id, first.state.id)
  assert.equal(boundary.subscriptions().length, 1)

  const differentKey = handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-2',
  })
  assert.equal(differentKey.ok, false)
  assert.equal(differentKey.error, 'InvalidStateError')
})

test('unsubscribe is scoped to the active subscription handle and ignores stale handles', () => {
  let count = 0
  const { handler, boundary } = createPushBoundaryHandler(() => fakeSubscription(`sub-${++count}`))

  const first = handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.equal(first.ok, true)

  assert.equal(handler({ action: 'unsubscribe', id: first.state.id }), true)
  assert.equal(boundary.current(), null)
  assert.equal(handler({ action: 'unsubscribe', id: first.state.id }), false)

  const second = handler({
    action: 'subscribe',
    userVisibleOnly: true,
    applicationServerKeyBase64Url: 'key-1',
  })
  assert.equal(second.ok, true)
  assert.notEqual(second.state.id, first.state.id)

  // Calling unsubscribe on the stale first handle must not clear the newer subscription.
  assert.equal(handler({ action: 'unsubscribe', id: first.state.id }), false)
  assert.equal(boundary.current()?.subscription.id, 'sub-2')
  assert.equal(boundary.subscriptions().length, 2)

  assert.equal(handler({ action: 'unsubscribe', id: second.state.id }), true)
  assert.equal(boundary.current(), null)
})
