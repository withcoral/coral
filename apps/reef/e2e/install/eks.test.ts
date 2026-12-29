import assert from 'node:assert/strict'
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import {
  pinnedImages,
  albReady,
  cleanUpEksRun,
  albAnswers,
  startEksInstall,
  type EksAccount,
} from './eks.ts'

const ACCOUNT: EksAccount = {
  region: 'eu-west-1',
  cluster: 'test-cluster',
  nodeGroup: 'test-nodes',
  databaseServer: 'test-charts',
  domain: 'k8s-install.example.com',
  albLogs: 'test-alb-logs',
}

// What the stand-in AWS CLI finds by the account's domain.
const FOUND = {
  zoneId: 'ZFOUNDZONE',
  certificateArn: 'arn:aws:acm:eu-west-1:111122223333:certificate/found',
}

/** A Route 53 alias record, as the AWS CLI lists it. */
const record = (name: string, type = 'A') =>
  `{"Name":"${name}.${ACCOUNT.domain}.","Type":"${type}","AliasTarget":{"HostedZoneId":"Z32O12XQLNTSW2","DNSName":"k8s-alb.eu-west-1.elb.amazonaws.com.","EvaluateTargetHealth":false}}`

// Stand-ins for the tools the setup runs. Each logs its arguments to
// calls.log. kubectl keeps each manifest it applies in manifests.log, helm each
// values file in values.log, and aws each Route 53 change in changes.log.
// `helm install` exits with `helmExit`. The zone already holds the run's
// A and AAAA records, the same of another run whose name starts the same way,
// and a TXT record with one of the run's names.
async function standIns(
  directory: string,
  {
    helmExit = 0,
    namespace = 'exit 0',
    zones = `{"HostedZones":[{"Id":"/hostedzone/${FOUND.zoneId}","Name":"${ACCOUNT.domain}.","Config":{"PrivateZone":false}}]}`,
    certificates = `{"CertificateSummaryList":[{"CertificateArn":"${FOUND.certificateArn}","DomainName":"*.${ACCOUNT.domain}","Status":"ISSUED"}]}`,
  }: { helmExit?: number; namespace?: string; zones?: string; certificates?: string } = {},
) {
  const bin = join(directory, 'bin')
  await mkdir(bin)
  const log = join(directory, 'calls.log')
  const script = (body: string) =>
    `#!/bin/sh\nprintf '%s\\n' "$(basename "$0") $*" >> '${log}'\n${body}\n`
  const tools: Record<string, string> = {
    aws: [
      'case "$*" in',
      "  *describe-nodegroup*) echo '3' ;;",
      `  *describe-db-instances*) echo '{"host":"db.example.rds.amazonaws.com","port":5432,"secret":"arn:secret"}' ;;`,
      `  *get-secret-value*) echo '{"username":"coral_admin","password":"admin-secret"}' ;;`,
      `  *list-resource-record-sets*) echo '{"ResourceRecordSets":[${[
        ...['chart-test-1', 'chart-test-1-auth', 'chart-test-1-mcp', 'chart-test-12'].flatMap(
          (name) => [record(name), record(name, 'AAAA')],
        ),
        `{"Name":"chart-test-1.${ACCOUNT.domain}.","Type":"TXT","TTL":300,"ResourceRecords":[{"Value":"\\"x\\""}]}`,
      ].join(',')}]}' ;;`,
      `  *list-hosted-zones-by-name*) echo '${zones}' ;;`,
      `  *list-certificates*) echo '${certificates}' ;;`,
      `  *change-resource-record-sets*) for argument in "$@"; do case "$argument" in file://*) { cat "\${argument#file://}"; echo; } >> '${join(directory, 'changes.log')}' ;; esac; done; echo 'change-1' ;;`,
      'esac',
    ].join('\n'),
    kubectl: [
      'case "$*" in',
      `  *'-f -'*) { cat; echo ---; } >> '${join(directory, 'manifests.log')}' ;;`,
      `  get\\ namespace*) ${namespace} ;;`,
      "  get\\ nodes*) printf 'True\\nTrue\\nTrue\\n' ;;",
      "  get\\ pod\\ *) printf 'Succeeded' ;;",
      "  logs\\ *) printf '203.0.113.7\\n' ;;",
      "  *loadBalancer*) printf 'k8s-alb.eu-west-1.elb.amazonaws.com' ;;",
      "  port-forward*) echo 'Forwarding from 172.30.0.1:41234 -> 8080'; exec sleep 600 ;;",
      'esac',
    ].join('\n'),
    helm: `previous=""\nfor argument in "$@"; do\n  if [ "$previous" = --values ]; then { cat "$argument"; echo; } >> '${join(directory, 'values.log')}'; fi\n  previous="$argument"\ndone\ncase "$1" in install) exit ${helmExit} ;; esac`,
    getent: "echo '192.0.2.10      STREAM k8s-alb.eu-west-1.elb.amazonaws.com'",
    docker: ['case "$*" in', "  network\\ inspect*) echo '172.30.0.1' ;;", 'esac'].join('\n'),
    curl: [
      'case "$*" in',
      "  *checkip*) echo '198.51.100.4' ;;",
      '  *) previous=""; for argument in "$@"; do if [ "$previous" = -o ]; then echo pem > "$argument"; fi; previous="$argument"; done ;;',
      'esac',
    ].join('\n'),
    openssl:
      'previous=""\nfor argument in "$@"; do\n  case "$previous" in -keyout|-out) : > "$argument" ;; esac\n  previous="$argument"\ndone',
  }
  for (const [tool, body] of Object.entries(tools)) {
    await writeFile(join(bin, tool), script(body))
    await chmod(join(bin, tool), 0o755)
  }
  return bin
}

/** Runs a setup, then its cleanup, on stand-ins; returns what they saw. */
async function eksRun(
  options: Parameters<typeof standIns>[1] = {},
  upgradeFrom?: (directory: string) => Parameters<typeof startEksInstall>[0]['upgradeFrom'],
) {
  const directory = await mkdtemp(join(tmpdir(), 'reel-eks-test-'))
  const path = process.env.PATH
  process.env.PATH = `${await standIns(directory, options)}:${path}`
  try {
    let error: unknown
    let containerArgs: string[] = []
    let containerEnv = ''
    try {
      const install = await startEksInstall({
        run: '1',
        account: ACCOUNT,
        chart: join(directory, 'coral-1.2.3.tgz'),
        images: {
          coral: `ghcr.io/withcoral/coral:1.2.3@sha256:${'a'.repeat(64)}`,
          executor: `ghcr.io/withcoral/coral-run-executor:1.2.3@sha256:${'e'.repeat(64)}`,
          web: `ghcr.io/withcoral/coral-web:1.2.3@sha256:${'b'.repeat(64)}`,
        },
        ...(upgradeFrom ? { upgradeFrom: upgradeFrom(directory) } : {}),
        keep: false,
        evidence: join(directory, 'evidence'),
        signal: new AbortController().signal,
      })
      containerArgs = install.containerArgs
      containerEnv = await readFile(containerArgs[containerArgs.indexOf('--env-file') + 1], 'utf8')
      await install.stop()
    } catch (caught) {
      error = caught
    }
    const read = (file: string) => readFile(join(directory, file), 'utf8').catch(() => '')
    return {
      error,
      containerArgs,
      containerEnv,
      calls: (await read('calls.log')).split('\n').filter(Boolean),
      manifests: await read('manifests.log'),
      values: await read('values.log'),
      changes: await read('changes.log'),
    }
  } finally {
    process.env.PATH = path
    await rm(directory, { recursive: true, force: true })
  }
}

test('an upgrade rehearsal first installs the chart on disk, with its images pinned by digest', async () => {
  const { error, calls, values } = await eksRun({}, (directory) => ({
    chart: join(directory, 'coral-1.2.2.tgz'),
    images: {
      coral: `ghcr.io/withcoral/coral:1.2.2@sha256:${'c'.repeat(64)}`,
      web: `ghcr.io/withcoral/coral-web:1.2.2@sha256:${'d'.repeat(64)}`,
    },
  }))
  assert.equal(error, undefined)
  const installs = calls.filter((call) => call.startsWith('helm install '))
  assert.equal(installs.length, 1, 'only the chart to upgrade from installs before the scenario')
  assert.match(installs[0], /^helm install coral \S+coral-1\.2\.2\.tgz --namespace chart-test-1 /)
  assert.doesNotMatch(installs[0], /--version|oci:\/\//)
  const chart = JSON.parse(values.trim())
  assert.equal(chart.coral.image.digest, `sha256:${'c'.repeat(64)}`)
  assert.equal(chart.web.image.digest, `sha256:${'d'.repeat(64)}`)
})

test('a setup that fails after making its namespace still drops its database, deletes its records and namespace, and scales the nodes to 0', async () => {
  const { error, calls, manifests, changes } = await eksRun({ helmExit: 1 })
  assert.match(String(error), /helm/)
  const at = (pattern: RegExp) => {
    const index = calls.findLastIndex((call) => pattern.test(call))
    assert.notEqual(index, -1, `no call matches ${pattern}`)
    return index
  }
  const drop = at(/^kubectl apply -f -$/)
  // The SQL sits in a quoted YAML string.
  assert.match(manifests, /DROP DATABASE IF EXISTS \\"chart_test_1\\" WITH \(FORCE\)/)
  assert.match(manifests, /DROP ROLE IF EXISTS \\"chart_test_1\\"/)
  // Only the run's own aliases: chart-test-12 belongs to another run, and
  // the TXT record is not the run's to delete.
  const deletion = JSON.parse(changes.trim().split('\n').at(-1)!)
  assert.deepEqual(
    deletion.Changes.map(
      ({ Action, ResourceRecordSet: { Name, Type } }: Record<string, any>) =>
        `${Action} ${Type} ${Name}`,
    ),
    ['', '-auth', '-mcp'].flatMap((suffix) =>
      ['A', 'AAAA'].map((type) => `DELETE ${type} chart-test-1${suffix}.${ACCOUNT.domain}.`),
    ),
  )
  const namespace = at(/^kubectl delete namespace chart-test-1 /)
  const nodes = at(
    /^aws eks update-nodegroup-config .*--nodegroup-name test-nodes .*--scaling-config desiredSize=0/,
  )
  assert.ok(drop < namespace && namespace < nodes, 'the database goes before its namespace')
})

test("a setup routes the docs' ALB to the run's hosts, for the runner and the cluster alone, and tunnels the Install's calls to Reel", async () => {
  const { error, calls, values, changes, containerArgs, containerEnv, manifests } = await eksRun()
  assert.equal(error, undefined)
  // The pod that finds the cluster's address needs, and gets, no database credentials.
  const probe = manifests.split(/^---$/m).filter((part) => /name: reel-egress-address/.test(part))
  assert.ok(probe.length > 0)
  assert.doesNotMatch(probe.join(''), /PGPASSWORD|admin-secret/)
  // It asks with curl, not from a shell: GuardDuty reports a shell that opens
  // a connection as a reverse shell.
  assert.match(probe.join(''), /image: curlimages\/curl:[^@\s]+@sha256:[0-9a-f]{64}\n/)
  assert.match(probe.join(''), /command: \["curl",.*"https:\/\/checkip\.amazonaws\.com"\]/)
  const at = (pattern: RegExp) => {
    const index = calls.findIndex((call) => pattern.test(call))
    assert.notEqual(index, -1, `no call matches ${pattern}`)
    return index
  }
  // The records go in once the chart is installed and its ALB exists.
  // Only the node group's nodes count: each Fargate pod is a Ready node too.
  const nodes = at(/^kubectl get nodes --selector eks\.amazonaws\.com\/nodegroup=test-nodes /)
  const install = at(/^helm install coral \S+coral-1\.2\.3\.tgz --namespace chart-test-1 /)
  const balancer = at(/^kubectl get ingress --namespace chart-test-1 /)
  const records = at(/^aws route53 change-resource-record-sets --hosted-zone-id ZFOUNDZONE /)
  // An alias of an ALB that is not active yet answers no address, and a
  // resolver keeps that for 15 minutes: the ALB's own name has an address
  // before anything on the runner looks up a host.
  const active = at(/^getent ahostsv4 k8s-alb\.eu-west-1\.elb\.amazonaws\.com$/)
  // The ALB has a name long before it answers: the setup waits for Coral through it.
  const readyz = at(/^curl .*https:\/\/chart-test-1\.k8s-install\.example\.com\/readyz$/)
  assert.ok(nodes < install && install < balancer && balancer < records)
  assert.ok(balancer < active && active < readyz)
  // The namespace turns on the controller's readiness gate, so an upgrade
  // waits for the ALB to send to each new pod before it stops an old one.
  // A JSON manifest has no last newline, so its --- ends its line.
  const namespace = manifests
    .split(/---$/m)
    .map((part) => part.trim())
    .filter((part) => part.startsWith('{'))
    .map((part) => JSON.parse(part))
    .find((manifest) => manifest.kind === 'Namespace')
  assert.deepEqual(namespace?.metadata, {
    name: 'chart-test-1',
    labels: { 'elbv2.k8s.aws/pod-readiness-gate-inject': 'enabled' },
  })
  assert.ok(at(/^kubectl create -f -$/) < install)
  const upsert = JSON.parse(changes.trim().split('\n')[0])
  assert.deepEqual(
    upsert.Changes.map(
      ({ Action, ResourceRecordSet: { Name, Type, AliasTarget } }: Record<string, any>) =>
        `${Action} ${Type} ${Name} ${AliasTarget.DNSName}`,
    ),
    ['', '-auth', '-mcp'].flatMap((suffix) =>
      ['A', 'AAAA'].map(
        (type) =>
          `UPSERT ${type} chart-test-1${suffix}.${ACCOUNT.domain}. k8s-alb.eu-west-1.elb.amazonaws.com.`,
      ),
    ),
  )

  const chart = JSON.parse(values.trim())
  assert.equal(chart.host, `chart-test-1.${ACCOUNT.domain}`)
  assert.deepEqual(chart.hosts, {
    auth: `chart-test-1-auth.${ACCOUNT.domain}`,
    mcp: `chart-test-1-mcp.${ACCOUNT.domain}`,
  })
  assert.equal(chart.coral.image.digest, `sha256:${'a'.repeat(64)}`)
  assert.equal(chart.web.image.digest, `sha256:${'b'.repeat(64)}`)
  assert.equal(chart.runExecutors.image.digest, `sha256:${'e'.repeat(64)}`)
  assert.equal(chart.ingress.className, 'alb')
  assert.deepEqual(chart.ingress.annotations, {
    'alb.ingress.kubernetes.io/scheme': 'internet-facing',
    'alb.ingress.kubernetes.io/target-type': 'ip',
    'alb.ingress.kubernetes.io/listen-ports': '[{"HTTPS": 443}]',
    'alb.ingress.kubernetes.io/certificate-arn': FOUND.certificateArn,
    'alb.ingress.kubernetes.io/load-balancer-attributes':
      'idle_timeout.timeout_seconds=3600,access_logs.s3.enabled=true,access_logs.s3.bucket=test-alb-logs,access_logs.s3.prefix=chart-test-1',
    'alb.ingress.kubernetes.io/healthcheck-path': '/readyz',
    // The runner's address, then the one the cluster's pods leave by.
    'alb.ingress.kubernetes.io/inbound-cidrs': '198.51.100.4/32,203.0.113.7/32',
  })
  assert.deepEqual(chart.database.tls.caBundle, {
    configMapName: 'rds-ca',
    key: 'global-bundle.pem',
  })

  // Each port the Install calls comes back to the Reel container.
  const client = calls.find(
    (call) => call.startsWith('docker run --detach ') && call.includes(' client '),
  )!
  assert.match(client, / http:\/\/172\.30\.0\.1:41234 /)
  for (const remote of [
    'R:0.0.0.0:8443:reel:443',
    'R:0.0.0.0:4318:reel:4318',
    'R:0.0.0.0:40001:reel:40001',
    'R:0.0.0.0:40008:reel:40008',
  ])
    assert.ok(client.includes(` ${remote}`), `the client carries ${remote}`)
  assert.ok(containerArgs.includes('reel-idp.chart-test-1.svc.cluster.local:127.0.0.1'))
  assert.match(containerEnv, /^E2E_INSTALL_WEB_HOST=chart-test-1\.k8s-install\.example\.com$/m)
  assert.match(containerEnv, /^E2E_INSTALL_IDP_HOST=reel-idp\.chart-test-1\.svc\.cluster\.local$/m)
  assert.match(
    containerEnv,
    /^E2E_FIXTURE_PUBLIC_HOST=reel-fixtures\.chart-test-1\.svc\.cluster\.local$/m,
  )
  assert.match(containerEnv, /^E2E_FIXTURE_PORTS=40001-40008$/m)
})

test('a cleanup that cannot tell whether the namespace exists says so, and deletes nothing in it', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'reel-eks-test-'))
  const path = process.env.PATH
  process.env.PATH = `${await standIns(directory, {
    namespace: `echo 'Error from server (Forbidden): namespaces is forbidden' >&2; exit 1`,
  })}:${path}`
  try {
    await assert.rejects(
      cleanUpEksRun({ run: '1', account: ACCOUNT, kubeconfig: join(directory, 'kubeconfig') }),
      (error: AggregateError) => error.errors.some((cause) => /Forbidden/.test(String(cause))),
    )
    const calls = await readFile(join(directory, 'calls.log'), 'utf8')
    assert.doesNotMatch(calls, /^kubectl delete namespace/m)
    // The nodes still go to 0.
    assert.match(calls, /^aws eks update-nodegroup-config .*desiredSize=0/m)
  } finally {
    process.env.PATH = path
    await rm(directory, { recursive: true, force: true })
  }
})

for (const { lacking, options, error } of [
  {
    // The list starts at the domain, so without the zone it begins with the next one.
    lacking: 'no public zone',
    options: {
      zones: `{"HostedZones":[{"Id":"/hostedzone/ZOTHER","Name":"later.example.com.","Config":{"PrivateZone":false}}]}`,
    },
    error: /No public Route 53 zone k8s-install\.example\.com/,
  },
  {
    lacking: 'no issued certificate',
    options: {
      certificates: `{"CertificateSummaryList":[{"CertificateArn":"arn:other","DomainName":"${ACCOUNT.domain}","Status":"ISSUED"}]}`,
    },
    error: /Found 0 issued ACM certificates for \*\.k8s-install\.example\.com/,
  },
])
  test(`a setup whose account has ${lacking} fails before it makes anything`, async () => {
    const run = await eksRun(options)
    assert.match(String(run.error), error)
    assert.doesNotMatch(
      run.calls.join('\n'),
      /^kubectl create -f -|^aws eks update-nodegroup-config/m,
    )
  })

/** A stand-in for Reel's exec whose curl fails like execFile's, but for checkip. */
function failingCurl(checkip: (args: string[]) => Promise<string>) {
  return async (_program: string, args: string[]) => {
    if (args.includes('https://checkip.amazonaws.com')) return checkip(args)
    throw Object.assign(new Error(`Command failed: curl ${args.join(' ')}`), {
      stderr: 'curl: (6) Could not resolve host: chart-test-1.example.com\n',
    })
  }
}

test("the ALB wait asks the runner's resolver for the ALB's name until it has an address", async () => {
  const asked: string[] = []
  await albAnswers(
    async (program, args) => {
      asked.push(`${program} ${args.join(' ')}`)
      if (asked.length < 3) throw Object.assign(new Error('Command failed: getent'), { stderr: '' })
      return '192.0.2.10      STREAM k8s-alb.eu-west-1.elb.amazonaws.com\n'
    },
    'k8s-alb.eu-west-1.elb.amazonaws.com',
    new AbortController().signal,
    { pause: 1 },
  )
  assert.deepEqual(asked, Array(3).fill('getent ahostsv4 k8s-alb.eu-west-1.elb.amazonaws.com'))
})

test('an ALB wait whose ALB never becomes active says so', async () => {
  const error = await albAnswers(
    async () => {
      throw Object.assign(new Error('Command failed: getent ahostsv4'), { stderr: '' })
    },
    'k8s-alb.eu-west-1.elb.amazonaws.com',
    new AbortController().signal,
    { within: 20, pause: 5 },
  ).catch((caught: unknown) => caught)
  assert.ok(error instanceof Error)
  assert.match(
    error.message,
    /^The runner found no address for k8s-alb\.eu-west-1\.elb\.amazonaws\.com in .*: the ALB is not active\. The last answer: failed: /,
  )
})

test("an ALB that never answers fails with curl's last error and the runner's addresses then and now", async () => {
  const error = await albReady(
    failingCurl(async () => '203.0.113.9\n'),
    'https://chart-test-1.example.com',
    '198.51.100.4/32',
    new AbortController().signal,
    { within: 50, pause: 10 },
  ).catch((caught: unknown) => caught)
  assert.ok(error instanceof Error)
  assert.match(error.message, /curl: \(6\) Could not resolve host: chart-test-1\.example\.com/)
  assert.match(
    error.message,
    /admits the runner at 198\.51\.100\.4\/32; the runner is now at 203\.0\.113\.9\/32/,
  )
})

test("a run cancelled while the ALB wait checks the runner's address ends cancelled, not timed out", async () => {
  const controller = new AbortController()
  const error = await albReady(
    failingCurl(async () => {
      controller.abort()
      throw controller.signal.reason
    }),
    'https://chart-test-1.example.com',
    '198.51.100.4/32',
    controller.signal,
    { within: 50, pause: 10 },
  ).catch((caught: unknown) => caught)
  assert.equal(error, controller.signal.reason)
})

test('only a pre-split chart may omit the executor image', () => {
  const legacy = ['coral', 'coral-web']
    .map((name) => `ghcr.io/withcoral/${name}:1.2.3@sha256:${'a'.repeat(64)}`)
    .join('\n')
  assert.throws(() => pinnedImages(legacy), /coral-run-executor/)
  assert.equal(pinnedImages(legacy, { allowLegacy: true }).executor, undefined)
  const executor = `ghcr.io/withcoral/coral-run-executor:1.2.3@sha256:${'e'.repeat(64)}`
  assert.equal(pinnedImages(legacy + '\n' + executor).executor, executor)
  assert.throws(
    () => pinnedImages(legacy + '\n' + executor + '\n' + executor),
    /coral-run-executor/,
  )
})
