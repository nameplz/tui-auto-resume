import { execFile } from 'node:child_process'
import { accessSync, constants, statSync } from 'node:fs'
import { delimiter, isAbsolute, join } from 'node:path'
import { promisify } from 'node:util'
import type { Limit, Provider } from './evidence'

export type Quota =
  | { kind: 'verified-exhausted'; reset: number | null }
  | { kind: 'verified-available' | 'stale-available' }
  | { kind: 'unavailable' }

export const unavailable: Quota = { kind: 'unavailable' }

function executable(path: string) {
  try {
    accessSync(path, constants.X_OK)
    return statSync(path).isFile()
  } catch {
    return false
  }
}

export function resolveCli(env: NodeJS.ProcessEnv, exists = executable) {
  const binary = process.platform === 'win32' ? 'orca.exe' : 'orca'
  const candidates = [
    env.ORCA_CLI_COMMAND ?? '',
    ...(env.PATH ?? '')
      .split(delimiter)
      .filter(isAbsolute)
      .map((dir) => join(dir, binary)),
    '/Applications/Orca.app/Contents/Resources/bin/orca',
  ]
  return candidates.find((path) => isAbsolute(path) && exists(path))
}

export function record(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === 'object' && !Array.isArray(value)
}

export function parseQuota(data: unknown, agent: Provider, family?: Limit['family']): Quota {
  if (!record(data) || data.ok !== true || !record(data.result) || !record(data.result.rateLimits))
    return unavailable
  const usage = data.result.rateLimits[agent]
  if (!record(usage) || usage.status !== 'ok' || (usage.provider && usage.provider !== agent))
    return unavailable
  const windows: unknown[] =
    agent === 'antigravity'
      ? Array.isArray(usage.buckets)
        ? usage.buckets.filter(
            (b) =>
              record(b) &&
              typeof b.id === 'string' &&
              /^(gemini|3p)-(5h|weekly)$/.test(b.id) &&
              (!family || b.id.startsWith(family + '-')),
          )
        : []
      : [usage.session, usage.weekly].filter((w) => w != null)
  if (!windows.length) return unavailable
  let exhausted = false
  let reset = 0
  for (const w of windows) {
    if (
      !record(w) ||
      typeof w.usedPercent !== 'number' ||
      !Number.isFinite(w.usedPercent) ||
      w.usedPercent < 0
    )
      return unavailable
    if (w.usedPercent < 100) continue
    exhausted = true
    if (typeof w.resetsAt === 'number' && Number.isSafeInteger(w.resetsAt))
      reset = Math.max(reset, w.resetsAt)
  }
  const updated = usage.updatedAt
  if (
    updated !== undefined &&
    (typeof updated !== 'number' ||
      !Number.isFinite(updated) ||
      updated > Date.now() ||
      Date.now() - updated > 120_000)
  )
    return exhausted ? unavailable : { kind: 'stale-available' }
  return exhausted ? { kind: 'verified-exhausted', reset: reset || null } : { kind: 'verified-available' }
}

export async function lookup(
  agent: Provider,
  limit: Limit,
  signal: AbortSignal,
  log: (message: string) => void,
): Promise<Quota> {
  const cli = resolveCli(process.env)
  if (!cli) {
    log('Quota unavailable: Orca CLI not found')
    return unavailable
  }
  try {
    const { stdout } = await promisify(execFile)(cli, ['account', 'list', '--json'], {
      signal,
      timeout: 15000,
      killSignal: 'SIGKILL',
      maxBuffer: 4194304,
    })
    const result = parseQuota(JSON.parse(stdout), agent, limit.family)
    if (result.kind === 'unavailable') log('Quota unavailable: no usable provider data')
    return result
  } catch (error) {
    if (!signal.aborted)
      log(
        error instanceof SyntaxError
          ? 'Quota unavailable: invalid JSON'
          : 'Quota unavailable: CLI failed or timed out',
      )
    return unavailable
  }
}
