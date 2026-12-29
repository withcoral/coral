import { mkdir } from 'node:fs/promises'
import { join, relative } from 'node:path'
import type { Reporter, TestCase, TestModule, TestSpecification } from 'vitest/node'

import {
  exec,
  json,
  renderRun,
  renderScenario,
  snapshotSource,
  type ScenarioResult,
} from './artifacts.ts'
import { bootstrapConfig, reefRoot, repoRoot } from './config.ts'
import { detectFfmpeg } from './ffmpeg.ts'

// Vitest owns the whole-test outcome, including assertions outside recordings,
// retries, and cleanup hooks. Browser sessions only own their own evidence.
export default class ScenarioReporter implements Reporter {
  private writing: Promise<void> = Promise.resolve()
  private outcomes = new Map<string, string>()
  private runDir: string | undefined

  async onTestRunStart(specifications: ReadonlyArray<TestSpecification>) {
    // This event precedes all project global setups. The command, not a target,
    // owns the artifact root and the optional-tool decision.
    this.outcomes.clear()
    this.runDir = undefined
    if (!specifications.length) return
    const config = bootstrapConfig(process.env)
    this.runDir = config.runDir
    const projects = [...new Set(specifications.map((specification) => specification.project))]
    const targets = projects.map((project) => (config.attached ? 'attached-local' : project.name))
    await mkdir(config.runDir, { recursive: true })
    const commit =
      config.source?.commit ??
      (await exec('git', ['rev-parse', 'HEAD'], { cwd: repoRoot })).stdout.trim()
    const dirty =
      config.source?.dirty ??
      Boolean((await exec('git', ['status', '--porcelain'], { cwd: repoRoot })).stdout.trim())
    await json(join(config.runDir, 'run.json'), {
      startedAt: new Date().toISOString(),
      commit,
      dirty,
      film: config.film,
      probes: config.probes,
      mode: config.attached ? 'attached' : 'managed',
      targets,
    })
    for (const name of targets) {
      await mkdir(join(config.runDir, name), { recursive: true })
      await json(join(config.runDir, name, 'target.json'), { name, state: 'waiting', pids: [] })
    }
    // Only a film records video, so only a film needs the converter.
    const converter = config.film
      ? await detectFfmpeg(config.ffmpegBinary)
      : { binary: null, notice: undefined }
    if (converter.notice) console.warn(`Reel: ${converter.notice}`)
    for (const project of projects) {
      project.provide('reelBootstrap', {
        ...config,
        postgresURL: ['main-postgres', 'multi-instance'].includes(project.name)
          ? config.postgresURL
          : undefined,
        ffmpegBinary: converter.binary,
      })
    }
    await renderRun(config.runDir)
    console.log(`Reel artifacts: ${config.runDir}/index.html`)
  }

  onTestCaseReady(test: TestCase) {
    return this.enqueue(test, 'ready')
  }

  onTestCaseResult(test: TestCase) {
    return this.enqueue(test, 'result')
  }

  onTestRunEnd(modules: ReadonlyArray<TestModule>) {
    // Reconcile the authoritative final collection, including tests failed or
    // skipped before their callbacks could create any browser evidence.
    this.writing = this.writing.then(async () => {
      for (const module of modules) {
        for (const test of module.children.allTests()) {
          if (test.result().state !== 'pending') await this.writeScenario(test, 'result')
        }
      }
      if (this.runDir) await renderRun(this.runDir)
    })
    return this.writing
  }

  private enqueue(test: TestCase, phase: 'ready' | 'result') {
    // Reporter callbacks can overlap. A slow initial render must never overwrite
    // a final result, nor race another test's run-index update.
    this.writing = this.writing.then(async () => {
      const runDir = await this.writeScenario(test, phase)
      if (runDir) await renderRun(runDir)
    })
    return this.writing
  }

  private async writeScenario(
    test: TestCase,
    phase: 'ready' | 'result',
  ): Promise<string | undefined> {
    const config = test.project.getProvidedContext().reel
    if (!config) throw new Error('Reel reporter requires the project fixture')
    this.runDir ??= config.runDir
    const dir = join(config.runDir, config.target.name, test.id)
    const pending = phase === 'ready'
    // Batched Vitest events can deliver ready after result for a fast test.
    if (pending && this.outcomes.has(dir)) return undefined
    const outcome = test.result()
    const timing = test.diagnostic()
    const retries = timing?.retryCount ?? 0
    const repeats = timing?.repeatCount ?? 0
    const failure =
      outcome.state === 'failed'
        ? outcome.errors.map((error) => error.stack || error.message).join('\n\n')
        : undefined
    const note = outcome.state === 'skipped' ? outcome.note : undefined
    const outcomeKey =
      pending || outcome.state === 'pending'
        ? undefined
        : JSON.stringify([outcome.state, retries, failure, note])
    if (outcomeKey !== undefined && this.outcomes.get(dir) === outcomeKey) return undefined
    await mkdir(dir, { recursive: true })
    await snapshotSource(test.module.moduleId, join(dir, 'scenario.ts'))
    const result: ScenarioResult = {
      id: test.id,
      scenario: test.fullName,
      source: relative(reefRoot, test.module.moduleId),
      target: config.target.name,
      status: pending ? 'pending' : outcome.state,
      startedAt: timing?.startTime ? new Date(timing.startTime).toISOString() : undefined,
      durationMs: pending ? undefined : timing?.duration,
      retries,
      repeats,
      failure,
      note,
    }
    await renderScenario(dir, result)
    if (outcomeKey !== undefined) this.outcomes.set(dir, outcomeKey)
    return config.runDir
  }
}
