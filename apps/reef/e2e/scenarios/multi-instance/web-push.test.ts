import { expect, test } from 'vitest'

import { WorkspaceRole } from '../../generated/coral/management/v1/workspace_pb.ts'
import { approvalPush } from '../../support/approval-push.ts'
import { coralInstances } from '../../support/instances.ts'

test('Two senders deliver once and a stopped sender loses its unaccepted claim', async (context) => {
  const { member, service, ask, changeRole, target } = await approvalPush(context)
  const incoming = await member('Sam', WorkspaceRole.MEMBER)
  const instances = coralInstances(target)
  const run = await ask()
  await expect.poll(() => service.accepted, { timeout: 10_000 }).toEqual(['/send/owner'])

  // Keep the Run alive. Pause its holder only while the other process
  // claims a newly promoted Owner's delivery, then crash that sender.
  const holder = await instances.holder(run)
  const sender = instances.other(holder)
  const pids = target.coralPids!
  let release!: (status: number) => void
  service.status = new Promise<number>((resolve) => {
    release = resolve
  })
  await instances.on(sender, async () => {
    process.kill(pids[holder], 'SIGSTOP')
    try {
      await changeRole(incoming, WorkspaceRole.OWNER)
      await expect.poll(() => service.deliveries.length, { timeout: 8_000 }).toBe(2)
      expect(service.requests).toEqual(['/send/owner', '/send/Sam'])
      process.kill(pids[sender], 'SIGKILL')
    } finally {
      service.status = 201
      release(503)
      process.kill(pids[holder], 'SIGCONT')
    }
  })
  await expect
    .poll(() => service.accepted, { timeout: 30_000 })
    .toEqual(['/send/owner', '/send/Sam'])
  expect(service.requests).toEqual(['/send/owner', '/send/Sam', '/send/Sam'])
  expect(service.deliveries[2].message).toEqual(service.deliveries[1].message)
}, 120_000)
