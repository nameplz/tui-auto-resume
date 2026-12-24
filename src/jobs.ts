import type { PluginEvents } from 'orca/worker'
import { provider, type Provider } from './evidence'
import { record } from './quota'

export type Job = {
  terminalId: string
  paneKey: string
  stateStartedAt: number
  workspaceId: string
  sessionId: string
  agent: Provider
  fingerprint: string
  createdAt: number
  due: number
}
export function focused(job: Job, context: PluginEvents['workspace.changed']['context']) {
  return context?.workspaceId === job.workspaceId || context?.terminals.some((t) => t.id === job.terminalId)
}

export type Budget = { key: string; sessionId: string; workspaceId: string; count: number; expires: number }
export const scope = (job: Pick<Job, 'workspaceId' | 'agent' | 'sessionId'>) =>
  JSON.stringify([job.workspaceId, job.agent, job.sessionId])

export function settings(input: Record<string, unknown>) {
  function integer(key: string, fallback: number, min: number) {
    const n = input[key]
    return typeof n === 'number' && Number.isSafeInteger(n) && n >= min ? n : fallback
  }
  const prompt = input.resumePrompt ?? 'Continue from where you left off.'
  return {
    enabled: input.enabled === undefined || input.enabled === true,
    prompt: typeof prompt === 'string' && !/[\x00-\x1f\x7f]/.test(prompt) ? prompt.trim() : '',
    buffer: integer('bufferSeconds', 20, 0) * 1000,
    fallback: integer('fallbackRetryMinutes', 10, 1) * 60000,
    wait: integer('maxWaitMinutes', 360, 1) * 60000,
    retries: integer('maxRetriesPerTerminal', 2, 0),
    requireFocus: input.requireFocus === true,
  }
}

export function id(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0
}
export function timestamp(n: unknown): n is number {
  return typeof n === 'number' && Number.isSafeInteger(n) && n >= 0 && n < 8.64e15
}
function job(value: unknown): value is Job {
  return (
    record(value) &&
    provider(value.agent) &&
    id(value.terminalId) &&
    id(value.paneKey) &&
    timestamp(value.stateStartedAt) &&
    id(value.workspaceId) &&
    id(value.sessionId) &&
    id(value.fingerprint) &&
    timestamp(value.createdAt) &&
    value.createdAt <= value.stateStartedAt &&
    timestamp(value.due) &&
    value.due >= value.createdAt
  )
}
function budget(value: unknown): value is Budget {
  return (
    record(value) &&
    id(value.key) &&
    id(value.sessionId) &&
    id(value.workspaceId) &&
    timestamp(value.expires) &&
    timestamp(value.count) &&
    value.count > 0
  )
}
export function restore(value: unknown) {
  const consumed = new Map<string, number>()
  if (!record(value) || !Array.isArray(value.jobs) || !Array.isArray(value.budgets))
    return { jobs: [], budgets: [], consumed, consumedWatermarkAt: -1 }
  if (record(value.consumed)) {
    for (const [name, since] of Object.entries(value.consumed))
      if (timestamp(since)) consumed.set(name, since)
  }
  const consumedWatermarkAt = timestamp(value.consumedWatermarkAt) ? value.consumedWatermarkAt : -1
  return {
    jobs: value.jobs.filter(job),
    budgets: value.budgets.filter(budget),
    consumed,
    consumedWatermarkAt,
  }
}

export const day = 24 * 60 * 60 * 1000

export function pruneStops(stops: Map<string, number>, now: number, wait: number, watermark: number) {
  const horizon = Math.max(day, wait)
  if (watermark > now || watermark + horizon <= now) watermark = -1
  let next = watermark < 0 ? Infinity : watermark + horizon
  for (const [name, since] of stops) {
    if (since > now || since + horizon <= now) stops.delete(name)
    else next = Math.min(next, since + horizon)
  }
  if (stops.size > 1024) {
    const oldest = [...stops].sort((a, b) => a[1] - b[1]).slice(0, stops.size - 1024)
    for (const [name, since] of oldest) {
      stops.delete(name)
      watermark = Math.max(watermark, since)
    }
  }
  return { next, watermark }
}
