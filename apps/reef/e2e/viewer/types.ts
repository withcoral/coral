interface ScenarioRunBase {
  id: string
  scenario: string
  source: string
  target: string
  failure?: string
}

export interface ScenarioResult extends ScenarioRunBase {
  status: 'pending' | 'passed' | 'failed' | 'skipped'
  startedAt?: string
  durationMs?: number
  retries: number
  repeats: number
  note?: string
}

export interface Result extends ScenarioRunBase {
  scenarioId: string
  actor?: string
  label: string
  purpose: 'setup' | 'interaction'
  sequence: number
  attempt: number
  /**
   * Whether the session filmed a video. Sessions recorded before video became
   * opt-in have no value, and they always filmed.
   */
  film?: boolean
  status: Exclude<ScenarioResult['status'], 'pending'>
  startedAt: string
  durationMs: number
  steps: { label: string; screenshot: string; elapsedMs: number }[]
  recording?: string
  trace?: string
  warnings: string[]
  browserClosed: boolean
}

type ResultEntry<T> = { path: string; result: T }

export type SessionResult = ResultEntry<Result>
export type ScenarioEntry = ResultEntry<ScenarioResult>
export interface TargetSummary {
  name: string
  state: 'waiting' | 'starting' | 'ready' | 'closed' | 'failed' | 'unavailable'
}
export interface RunSummary {
  id: string
  startedAt?: string
  commit?: string
  dirty: boolean
  film: boolean
  probes: boolean
  targets: TargetSummary[]
  results: ScenarioEntry[]
  setupError?: string
  warning?: string
}
export interface SessionPageProps {
  result: Result
  source?: string
  hasFailureScreenshot: boolean
}
export interface ScenarioPageProps {
  result: ScenarioResult
  source?: string
  sessions: SessionResult[]
}
