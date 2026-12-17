import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import test from 'node:test'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const read = (path) => readFile(new URL(path, import.meta.url), 'utf8')

test('every Node image matches the Reef toolchain version', async () => {
  const [dockerfile, nodeVersionFile] = await Promise.all([
    read('./Dockerfile.reef'),
    read('../apps/reef/.node-version'),
  ])
  const nodeVersion = nodeVersionFile.trim()
  const nodeFromLines = dockerfile.match(/^FROM .*\bnode(?::\S+)?(?:\s|$).*$/gm) ?? []

  assert.ok(nodeVersion, 'apps/reef/.node-version must not be empty')
  assert.ok(nodeFromLines.length > 0, 'Dockerfile.reef must declare at least one Node image')
  const expectedTag = new RegExp(`\\bnode:${nodeVersion.replaceAll('.', '\\.')}(-|\\s|$)`)
  for (const fromLine of nodeFromLines) {
    assert.match(fromLine, expectedTag)
  }
})

test('runtime stage is COPY-only, non-root, and health checked; build stages stay on the build platform', async () => {
  const source = await read('./Dockerfile.reef')
  const runtime = source.slice(source.lastIndexOf('\nFROM '))

  assert.doesNotMatch(runtime, /^RUN\s/m)
  // Numeric, so Kubernetes `runAsNonRoot` can verify the user; a name such as `node` is refused.
  assert.match(runtime, /^USER 1000:1000$/m)
  assert.match(runtime, /^EXPOSE 3000$/m)
  assert.match(runtime, /^HEALTHCHECK .* CMD .*\/healthz/m)
  assert.match(source, /^FROM --platform=\$BUILDPLATFORM .* AS build$/gm)
})

test('image copies the bundled server and client build instead of published binaries', async () => {
  const source = await read('./Dockerfile.reef')

  assert.match(source, /COPY --from=build \/src\/apps\/reef\/server\.mjs \.\/server\.mjs/)
  assert.match(source, /COPY --from=build \/src\/apps\/reef\/build\/client \.\/build\/client/)
  assert.doesNotMatch(source, /node_modules|npm ci --omit=dev/)
  assert.doesNotMatch(source, /curl|wget|ghcr\.io\/withcoral\/coral/)
  assert.match(source, /^ENTRYPOINT .*"--import", "\.\/entrypoint-reef\.mjs", "server\.mjs"/m)
  assert.match(source, /^HEALTHCHECK .* CMD \["\/usr\/local\/bin\/node"/m)
})

test('container startup fails closed before importing the server', () => {
  const valid = {
    CORAL_ENDPOINT: 'http://127.0.0.1:14555',
    CORAL_WEB_AUTH_MODE: ' REQUIRED ',
    CORAL_WEB_SESSION_SECRET: 's'.repeat(32),
    CORAL_WEB_AUTH_ISSUER: 'https://auth.example.com',
    CORAL_WEB_PUBLIC_URL: 'https://web.example.com',
  }
  const startup = (env) =>
    spawnSync(
      process.execPath,
      [
        '--import',
        fileURLToPath(new URL('./entrypoint-reef.mjs', import.meta.url)),
        '-p',
        'process.env.CORAL_WEB_AUTH_MODE',
      ],
      { env, encoding: 'utf8' },
    )
  for (const key of Object.keys(valid)) {
    const result = startup({ ...valid, [key]: '' })
    assert.equal(result.status, 1)
    assert.match(result.stderr, new RegExp(key))
  }
  assert.equal(startup({ ...valid, CORAL_WEB_AUTH_MODE: 'unknown' }).status, 1)
  assert.equal(startup(valid).stdout.trim(), 'required')
})
