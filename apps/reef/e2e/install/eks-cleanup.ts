// Removes what an EKS run of the helm-install suite made: its database, its DNS
// records and its namespace, then scales the nodes to 0. Reel's own cleanup
// does this when a run ends; the release workflow runs this too, whatever
// happened, since a cancelled job can stop Reel before its cleanup finishes.
// It changes nothing that is already gone.
//
// Usage: node e2e/install/eks-cleanup.ts <run>
// Needs the release role's credentials.
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { cleanUpEksRun, eksRunNames, K8S_INSTALL_TEST } from './eks.ts'

const [runName, ...rest] = process.argv.slice(2)
if (!runName || rest.length) {
  console.error('Usage: node e2e/install/eks-cleanup.ts <run>')
  process.exit(2)
}
const work = await mkdtemp(join(tmpdir(), 'reel-eks-cleanup-'))
try {
  await cleanUpEksRun({
    run: runName,
    account: K8S_INSTALL_TEST,
    kubeconfig: join(work, 'kubeconfig'),
  })
  console.log(
    `Reel install: nothing is left of ${eksRunNames(runName, K8S_INSTALL_TEST.domain).namespace}`,
  )
} catch (error) {
  console.error(error)
  process.exitCode = 1
} finally {
  await rm(work, { recursive: true, force: true })
}
