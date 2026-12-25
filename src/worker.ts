import type { OrcaWorkerApi, PluginEvents } from 'orca/worker'
import { detect, provider, type DetectionSkip } from './evidence'
import { randomUUID } from 'node:crypto'
import { lookup, record, unavailable } from './quota'
import {
  day,
  focused,
  id,
  pruneStops,
  restore,
  scope,
  settings,
  timestamp,
  type Budget,
  type Job,
} from './jobs'

type Change = PluginEvents['agent.status.changed']
type EventTime = { stateStartedAt?: number; receivedAt: number }

function older(event: EventTime, previous: EventTime | undefined) {
  if (!previous) return false
  if (
    event.stateStartedAt !== undefined &&
    previous.stateStartedAt !== undefined &&
    event.stateStartedAt !== previous.stateStartedAt
  )
    return event.stateStartedAt < previous.stateStartedAt
  return event.receivedAt < previous.receivedAt
}

type Run = {
  controller: AbortController
  pane?: string
  session?: string
  destination?: string
  launching?: Set<string>
  focusTimer?: ReturnType<typeof setTimeout>
  pending?: Job
  announced?: boolean
  activated?: boolean
}

const drift = 2000
const sameStop = (a: number, b: number) => Math.abs(a - b) <= drift
// Orca's plugin API reports a failed turn as `done`; its sidebar calls the same stop `failed`.
const idle = (state: string) => state === 'done' || state === 'failed'
const failedState = (state: string | undefined) => state === 'failed'

function refusal(error: unknown) {
  if (!record(error)) return
  if (error.code === 'rate_limited') return 'busy'
  if (
    error.code === 'action_failed' &&
    typeof error.message === 'string' &&
    /no active worktree is available for terminal input|terminal is outside the active worktree/i.test(
      error.message,
    )
  )
    return 'focus'
  if (
    typeof error.code === 'string' &&
    [
      'capability_denied',
      'consent_required',
      'not_permitted',
      'invalid_params',
      'invalid_request',
      'unknown_method',
    ].includes(error.code)
  )
    return 'refused'
}

const key = 'resume.v2'
const attemptPrefix = 'resume.attempt.'
const sessionScope = (workspaceId: string, sessionId: string) => JSON.stringify([workspaceId, sessionId])
const maxDelay = 2147483647

function eventKeys({ terminalId, sessionId, paneKey }: Pick<Change, 'terminalId' | 'sessionId' | 'paneKey'>) {
  const keys = ['pane:' + paneKey]
  if (terminalId) keys.push('terminal:' + terminalId)
  if (sessionId) keys.push('session:' + sessionId)
  return keys
}

function pause(ms: number, signal: AbortSignal) {
  return new Promise<void>((resolve) => {
    function finish() {
      clearTimeout(timer)
      signal.removeEventListener('abort', finish)
      resolve()
    }
    const timer = setTimeout(finish, ms)
    if (signal.aborted) finish()
    else signal.addEventListener('abort', finish, { once: true })
  })
}

type Delivery = { dispatched: boolean; attemptKey: string; rollback: () => boolean }
type Refund = (budgets: Map<string, Budget>, consumed: Map<string, number>) => boolean
let refundActive: ((attemptKey: string, refund: Refund) => Promise<void>) | undefined
let lifecycle = Promise.resolve()
function serialize(operation: () => Promise<void>) {
  const result = lifecycle.then(operation)
  lifecycle = result.catch(() => {})
  return result
}

let shutdown: (() => Promise<void>) | undefined
export function deactivate() {
  const stop = shutdown
  shutdown = undefined
  refundActive = undefined
  if (stop) {
    const stopped = stop()
    return serialize(() => stopped)
  }
}

export default function activate(orca: OrcaWorkerApi, quota = lookup) {
  return serialize(() => start(orca, quota))
}

async function start(orca: OrcaWorkerApi, quota: typeof lookup) {
  const { host, storage, commands } = orca
  const runs = new Map<string, Run>()
  const delivering = new Map<string, Delivery>()
  const latest = new Map<string, EventTime>()
  const budgets = new Map<string, Budget>()
  const lastSkip = new Map<string, number>()
  let config = settings(await orca.settings.get())
  const saved = restore(await storage.get(key))
  const { consumed } = saved
  const attempts = (await storage.keys()).filter((name) => name.startsWith(attemptPrefix))
  for (const name of attempts) {
    const attempt = restore(await storage.get(name))
    for (const debit of attempt.budgets) {
      const since = attempt.consumed.get(debit.key)
      if (since === undefined || since <= (consumed.get(debit.key) ?? -1)) continue
      consumed.set(debit.key, since)
      saved.budgets.push(debit)
    }
  }
  let { consumedWatermarkAt } = saved
  const consumedThrough = (name: string) => Math.max(consumedWatermarkAt, consumed.get(name) ?? -1)
  const settledThrough = (job: Pick<Job, 'workspaceId' | 'sessionId' | 'agent'>) =>
    Math.max(consumedThrough(scope(job)), consumedThrough(sessionScope(job.workspaceId, job.sessionId)))
  let focusChange: PluginEvents['workspace.changed'] | undefined
  let closed = false
  let writes = Promise.resolve()
  let changes = Promise.resolve()
  let activations: Promise<unknown> = Promise.resolve()
  let pruning: ReturnType<typeof setTimeout> | undefined
  const pending = () => Array.from(runs.values()).flatMap((run) => run.pending ?? [])

  function prune() {
    clearTimeout(pruning)
    const result = pruneStops(consumed, Date.now(), config.wait, consumedWatermarkAt)
    consumedWatermarkAt = result.watermark
    let next = result.next
    for (const b of budgets.values()) {
      if (b.expires <= Date.now()) budgets.delete(b.key)
      else next = Math.min(next, b.expires)
    }
    if (!closed && Number.isFinite(next))
      pruning = setTimeout(
        () => {
          void save()
        },
        Math.min(maxDelay, Math.max(1, next - Date.now())),
      )
  }

  function save() {
    prune()
    const value = {
      jobs: pending().map((job) => ({ ...job })),
      budgets: [...budgets.values()],
      consumed: Object.fromEntries(consumed),
      ...(consumedWatermarkAt >= 0 ? { consumedWatermarkAt } : {}),
    }
    const write = writes.then(() => storage.set(key, value))
    writes = write.catch(() => orca.log('Could not persist resume state'))
    if (!closed) {
      const waiting = [...runs.values()].filter((r) => r.focusTimer !== undefined).length
      const status = waiting ? ' · ' + waiting + ' waiting for focus' : ''
      void host
        .call('statusBar.update', {
          id: 'queue',
          text: config.enabled ? 'Auto Resume ' + value.jobs.length + status : 'Auto Resume off',
        })
        .catch(() => orca.log('Status update failed'))
    }
    return write.then(
      () => true,
      () => false,
    )
  }

  function cancel(terminal: string) {
    const run = runs.get(terminal)
    clearTimeout(run?.focusTimer)
    run?.controller.abort()
    runs.delete(terminal)
  }
  function clear() {
    for (const terminal of runs.keys()) cancel(terminal)
    return save()
  }
  function eligible(job: Job, reservation?: Budget) {
    const deadline = job.createdAt + config.wait
    const budget = budgets.get(scope(job))
    const count = budget && budget.expires > Date.now() ? budget.count : 0
    return (
      config.enabled &&
      !!config.prompt &&
      job.createdAt <= Date.now() &&
      Number.isSafeInteger(job.due) &&
      job.due < 8.64e15 &&
      job.due < deadline &&
      Date.now() < deadline &&
      (reservation
        ? budget === reservation && count <= config.retries
        : job.stateStartedAt > settledThrough(job) && count < config.retries)
    )
  }

  async function agents(workspaceId: string) {
    return (await host.call('agents.list', { workspaceId })).agents
  }
  async function read(terminalId: string) {
    return (await host.call('terminal.read', { terminalId, maxLines: 120 })).lines
  }

  async function inView(job: Job) {
    return focused(job, await host.call('workspace.readContext'))
  }
  async function unfocused(job: Job) {
    return config.requireFocus && !(await inView(job))
  }

  async function bringIntoView(job: Job, run: Run) {
    const { signal } = run.controller
    const shown = () => inView(job).catch(() => false)
    if (await shown()) return true
    if (config.requireFocus || signal.aborted || !eligible(job)) return false
    run.activated = true
    orca.log('Activating workspace for resume: ' + job.agent)
    let refused = false
    void host.call('workspace.open', { workspaceId: job.workspaceId }).catch(() => {
      refused = true
    })
    for (let attempt = 0; !refused && !signal.aborted && attempt < 20; attempt++) {
      if (await shown()) return true
      await pause(500, signal)
    }
    return false
  }

  async function activateAndDeliver(job: Job, run: Run) {
    run.pending = job
    run.destination = job.terminalId
    await save()
    const result = activations.then(async () => {
      const shown = await bringIntoView(job, run)
      run.destination = undefined
      return shown ? deliver(job, run) : 'focus'
    })
    activations = result.catch(() => {})
    return result
  }

  async function deliver(job: Job, run: Run) {
    const { workspaceId, sessionId, agent } = job
    const { signal } = run.controller
    const valid = () => !signal.aborted && eligible(job)
    const blocked = () => (config.requireFocus || run.activated ? 'focus' : 'activate')
    let terminalId = job.terminalId
    function move(destination: string) {
      runs.delete(job.terminalId)
      job.terminalId = terminalId = destination
      runs.set(destination, run)
    }

    async function identity(remap = false) {
      const all = await agents(workspaceId)
      const matches = all.filter((r) => r.agent === agent && r.sessionId === sessionId && id(r.terminalId))
      if (matches.length > 1) {
        orca.log('Resume skipped: multiple terminals match the agent session')
        return { kind: 'unsafe' } as const
      }
      if (!all.some((r) => r.terminalId === terminalId)) {
        const replacement = matches[0]?.terminalId
        if (!replacement) return { kind: 'missing' } as const
        if (!remap || !valid() || runs.has(replacement)) return { kind: 'unsafe' } as const
        move(replacement)
      }
      const rows = all.filter((r) => r.terminalId === terminalId)
      const row = rows[0]
      if (
        rows.length !== 1 ||
        !row ||
        !idle(row.state) ||
        !timestamp(row.stateStartedAt) ||
        row.stateStartedAt > Date.now() ||
        row.agent !== agent ||
        row.sessionId !== sessionId
      )
        return { kind: 'unsafe' } as const
      return { kind: 'idle', since: row.stateStartedAt } as const
    }
    const original = await identity(true)
    if (!valid() || original.kind === 'unsafe') return
    if (original.kind === 'idle' && !sameStop(original.since, job.stateStartedAt)) return
    if (await unfocused(job)) return 'focus'
    if (!valid()) return
    run.pending = undefined
    if (!(await save()) || !valid()) return
    if (original.kind === 'missing') {
      const list = await host.call('terminal.list', { workspaceId })
      if (list.truncated || list.terminals.some((t) => t.id === terminalId)) return
      const revision = changes
      await revision
      if (!valid() || revision !== changes) return
      run.launching = new Set()
      const launched = await host.call('agent.resume', { workspaceId, agent, sessionId })
      if (
        !launched.started ||
        !id(launched.terminalId) ||
        !valid() ||
        runs.get(launched.terminalId)?.pending ||
        run.launching.has(launched.terminalId)
      )
        return
      run.launching = undefined
      cancel(launched.terminalId)
      run.destination = terminalId = launched.terminalId
    }

    for (let attempt = 0; valid() && attempt < 12; attempt++) {
      if (attempt) await pause(500, signal)
      if (!valid()) return
      const revision = changes
      await revision
      if (!valid()) return
      const current = await identity()
      if (current.kind === 'missing' && run.destination) continue
      if (current.kind !== 'idle' || !valid()) return
      if (original.kind === 'idle' && !sameStop(current.since, job.stateStartedAt)) return
      const matches = (lines: string[]) => {
        const limit = detect(agent, lines, job.createdAt)
        return typeof limit !== 'string' && limit.fingerprint === job.fingerprint
      }
      if (!matches(await read(terminalId))) {
        if (run.destination) continue
        return
      }
      if (!valid()) return
      if (run.destination) {
        if (runs.has(terminalId) || current.since < job.createdAt) return
        move(terminalId)
        job.stateStartedAt = current.since
        run.destination = undefined
      }
      if (!(await inView(job))) return blocked()
      if (revision !== changes) continue
      const name = scope(job)
      if (delivering.has(name) || !valid()) return
      const previous = budgets.get(name)
      const last = consumed.get(name)
      const debit = {
        key: name,
        sessionId,
        workspaceId,
        count: (previous && previous.expires > Date.now() ? previous.count : 0) + 1,
        expires: Date.now() + day,
      }
      budgets.set(name, debit)
      const since = Math.max(job.stateStartedAt, current.since)
      consumed.set(name, since)
      const refund: Refund = (counts, stops) => {
        const charge = counts.get(name)
        if (charge?.expires !== debit.expires || charge.count !== debit.count || stops.get(name) !== since)
          return false
        if (previous) counts.set(name, previous)
        else counts.delete(name)
        if (last === undefined) stops.delete(name)
        else stops.set(name, last)
        return true
      }
      const rollback = () => refund(budgets, consumed)
      const delivery = { dispatched: false, attemptKey: attemptPrefix + randomUUID(), rollback }
      delivering.set(name, delivery)
      try {
        if (!(await save()) || signal.aborted || revision !== changes || !eligible(job, debit)) return
        if (!matches(await read(terminalId)) || signal.aborted) return
        const confirmed = await identity()
        if (
          confirmed.kind !== 'idle' ||
          !sameStop(confirmed.since, job.stateStartedAt) ||
          signal.aborted ||
          revision !== changes ||
          !eligible(job, debit)
        )
          return
        if (confirmed.since !== current.since) continue
        if (await unfocused(job)) {
          if (!signal.aborted) run.pending = job
          return 'focus'
        }
        if (signal.aborted || revision !== changes || !eligible(job, debit)) return
        delivery.dispatched = true
        const result = await host.call('terminal.sendText', { terminalId, text: config.prompt, enter: true })
        if (result.accepted === false) delivery.dispatched = false
        else if (result.accepted !== true) orca.log('Unknown delivery result')
      } catch (error) {
        const reason = delivery.dispatched && refusal(error)
        if (reason) {
          delivery.dispatched = false
          if (reason === 'focus') {
            if (!signal.aborted) run.pending = job
            return (await inView(job).catch(() => false)) ? 'focus' : blocked()
          }
          if (reason === 'busy') {
            run.activated = false
            const delay = record(error) ? Number(error.retryAfterMs) : 0
            job.due = Date.now() + (delay > 0 ? Math.ceil(delay) : config.fallback)
            if (!signal.aborted) run.pending = job
            orca.log('Terminal input rate limited; rescheduled')
            return 'retry'
          }
          orca.log('Terminal input refused')
          return
        }
        orca.log(delivery.dispatched ? 'Delivery uncertain; counting attempt' : 'Could not verify delivery')
      } finally {
        if (delivering.delete(name) && !delivery.dispatched) {
          if (!closed) {
            rollback()
            await save()
          } else {
            await serialize(async () => {
              await storage.delete(delivery.attemptKey)
              await refundActive?.(delivery.attemptKey, refund)
            }).catch(() => orca.log('Could not refund refused delivery'))
          }
        }
      }
      return
    }
  }

  function announce(job: Job, run: Run) {
    if (run.announced) return
    run.announced = true
    const message = 'Resume waiting for focus: ' + job.agent
    orca.log(message)
    void host
      .call('notifications.show', { title: 'TUI Auto Resume', body: message })
      .catch(() => orca.log('Notification failed'))
  }

  function park(job: Job, run: Run) {
    run.pending = job
    const remaining = job.createdAt + config.wait - Date.now()
    run.focusTimer = setTimeout(
      () => {
        if (eligible(job)) park(job, run)
        else {
          cancel(job.terminalId)
          void save()
        }
      },
      Math.min(maxDelay, remaining),
    )
  }

  function wake(job: Job, run: Run) {
    clearTimeout(run.focusTimer)
    run.focusTimer = undefined
    void schedule(job, run)
  }

  async function schedule(job: Job, run: Run) {
    const { signal } = run.controller
    run.pending = job
    try {
      while (!signal.aborted && eligible(job)) {
        if (job.due > Date.now()) {
          await pause(Math.min(maxDelay, job.due - Date.now()), signal)
          continue
        }
        const before = focusChange
        const { requireFocus } = config
        let result = await deliver(job, run)
        if (result === 'activate' && !signal.aborted) result = await activateAndDeliver(job, run)
        if (!result || signal.aborted || !eligible(job)) break
        if (result !== 'focus' || (requireFocus && !config.requireFocus)) continue
        if (before !== focusChange && focused(job, focusChange?.context ?? null)) continue
        park(job, run)
        announce(job, run)
        void save()
        return
      }
    } catch {
      if (!signal.aborted) orca.log('Resume stopped after a host error')
    }
    if (!signal.aborted) {
      cancel(job.terminalId)
      if (run.pending) await save()
    }
  }

  async function resolveWorkspace(event: Change) {
    const { workspaces, truncated } = await host.call('workspace.list')
    if (!id(event.workspaceListId) && (!id(event.workspaceId) || truncated)) return
    const matches = workspaces.filter((w) =>
      id(event.workspaceListId)
        ? w.id === event.workspaceListId
        : id(event.workspaceId) && (w.id === event.workspaceId || w.path === event.workspaceId),
    )
    const workspace = matches[0]
    if (matches.length === 1 && workspace && id(workspace.id)) return workspace
  }

  async function stopped(event: Change, terminalId: string, run: Run, time: EventTime) {
    const { signal } = run.controller
    let scheduled = false
    try {
      const workspace = await resolveWorkspace(event)
      if (signal.aborted || !workspace) return
      const workspaceId = workspace.id
      const rows = (await agents(workspaceId)).filter((r) => r.terminalId === terminalId)
      const row = rows[0]
      if (
        signal.aborted ||
        rows.length !== 1 ||
        !row ||
        !idle(row.state) ||
        !timestamp(row.stateStartedAt) ||
        row.stateStartedAt > Date.now() ||
        (event.mainAgent
          ? // Subagents can keep the row working after the main agent stops.
            row.stateStartedAt < event.mainAgent.stateStartedAt - drift ||
            row.stateStartedAt > event.receivedAt + drift
          : row.stateStartedAt > event.receivedAt) ||
        !provider(row.agent) ||
        !id(row.sessionId) ||
        (event.sessionId && event.sessionId !== row.sessionId)
      )
        return
      const { sessionId, agent } = row
      const createdAt = Math.min(row.stateStartedAt, event.mainAgent?.stateStartedAt ?? row.stateStartedAt)
      time.stateStartedAt = createdAt
      if (
        Date.now() >= createdAt + config.wait ||
        createdAt <= settledThrough({ workspaceId, agent, sessionId })
      )
        return
      run.session = sessionId
      let lines = await read(terminalId)
      let limit = detect(agent, lines, createdAt)
      let failed = failedState(row.state)
      for (const delay of [300, 700, 1000, 1500, 1500]) {
        const blank = !lines.some((line) => line.trim())
        if (!blank && limit !== 'banner_unrecognized' && limit !== 'footer_unrecognized') break
        await pause(delay, signal)
        if (signal.aborted) return
        const same = (await agents(workspaceId)).filter((r) => r.terminalId === terminalId)
        if (
          same.length !== 1 ||
          same[0]?.sessionId !== sessionId ||
          same[0].agent !== agent ||
          !sameStop(same[0].stateStartedAt, row.stateStartedAt) ||
          !idle(same[0].state)
        )
          return
        if (failedState(same[0].state)) failed = true
        lines = await read(terminalId)
        limit = detect(agent, lines, createdAt)
      }
      if (signal.aborted) return
      function skip(
        reason:
          | DetectionSkip
          | 'quota_unconfirmed'
          | 'quota_available'
          | 'retry_limit_reached'
          | 'wait_exceeded',
      ) {
        const message = 'Resume skipped: ' + agent + ' ' + reason
        const now = Date.now()
        const last = lastSkip.get(message)
        if (last !== undefined && now - last < 60_000) return
        lastSkip.set(message, now)
        orca.log(message)
      }
      if (typeof limit === 'string') {
        if (
          (limit === 'banner_unrecognized' || limit === 'quoted_banner') &&
          !failedState(event.state) &&
          !failedState(event.mainAgent?.state) &&
          !failed &&
          event.mainAgent?.outcome !== 'failure'
        ) {
          const name = scope({ workspaceId, agent, sessionId })
          const budget = budgets.get(name)
          if (budget && !delivering.has(name) && event.receivedAt >= budget.expires - day) {
            budgets.delete(name)
            await save()
          }
        }
        return skip(limit)
      }
      const local =
        (workspace.hostId === 'local' || workspace.hostId === null) &&
        !/^[\\/]{2}wsl[.$]/i.test(workspace.path)
      const query = () => quota(agent, limit, signal, (message) => orca.log(message))
      let result = local ? await query() : unavailable
      const available = () => result.kind === 'verified-available' || result.kind === 'stale-available'
      if (!signal.aborted && limit.strong && available()) result = await query()
      await changes
      if (signal.aborted) return
      if (available() && limit.reset === null) return skip('quota_available')
      if (result.kind !== 'verified-exhausted' && !limit.strong) return skip('quota_unconfirmed')
      const reset =
        result.kind === 'verified-exhausted' && result.reset && result.reset > createdAt
          ? result.reset
          : limit.reset
      const due = (reset ?? createdAt + config.fallback) + config.buffer
      const job = {
        workspaceId,
        terminalId,
        paneKey: event.paneKey,
        stateStartedAt: row.stateStartedAt,
        agent,
        sessionId,
        fingerprint: limit.fingerprint,
        createdAt,
        due,
      }
      if (!eligible(job)) {
        const now = Date.now()
        const deadline = job.createdAt + config.wait
        const budget = budgets.get(scope(job))
        const count = budget && budget.expires > now ? budget.count : 0
        if (
          config.enabled &&
          config.prompt &&
          job.createdAt <= now &&
          job.stateStartedAt > settledThrough(job)
        ) {
          if (count >= config.retries) return skip('retry_limit_reached')
          if (!Number.isSafeInteger(job.due) || job.due >= 8.64e15 || job.due >= deadline || now >= deadline)
            return skip('wait_exceeded')
        }
        return
      }
      run.pending = job
      if ((await save()) && !signal.aborted) {
        scheduled = true
        void schedule(job, run)
      } else run.pending = undefined
    } catch {
      if (!signal.aborted) orca.log('Could not verify stopped session')
    } finally {
      if (!scheduled && !signal.aborted) cancel(terminalId)
    }
  }

  async function changed(event: Change) {
    const { terminalId, mainAgent } = event
    const outcome = mainAgent?.outcome
    const stop =
      idle(event.state) &&
      (!mainAgent || idle(mainAgent.state)) &&
      (!outcome || outcome === 'failure' || outcome === 'unconfirmed')
    const at = mainAgent?.stateStartedAt ?? event.receivedAt
    const now = Date.now()
    if (
      closed ||
      !timestamp(event.receivedAt) ||
      event.receivedAt > now ||
      !timestamp(at) ||
      at > now ||
      (stop && (at > event.receivedAt || now >= at + config.wait))
    )
      return
    const keys = eventKeys(event)
    const time = { stateStartedAt: mainAgent?.stateStartedAt, receivedAt: event.receivedAt }
    const stale = () => keys.some((key) => older(time, latest.get(key)))
    if (stale()) return
    for (const key of keys) latest.set(key, time)
    if (latest.size > 3072) {
      const oldest = [...latest].sort((a, b) => a[1].receivedAt - b[1].receivedAt)
      for (const [name] of oldest.slice(0, latest.size - 3072)) latest.delete(name)
    }
    let dirty = false
    const previous = terminalId ? runs.get(terminalId) : undefined
    for (const [terminal, run] of runs) {
      if (terminalId && !stop) run.launching?.add(terminalId)
      if (stop && terminalId && run.destination === terminalId && run.session === event.sessionId) return
      if (
        terminal === terminalId ||
        run.pane === event.paneKey ||
        (terminalId && run.destination === terminalId) ||
        (event.sessionId && run.session === event.sessionId)
      ) {
        dirty ||= !!run.pending
        cancel(terminal)
      }
    }
    if (outcome === 'success' && event.sessionId) {
      const workspaceId = id(event.workspaceListId)
        ? event.workspaceListId
        : (await resolveWorkspace(event).catch(() => undefined))?.id
      if (closed) return
      if (stale()) {
        if (dirty) await save()
        return
      }
      if (workspaceId) {
        const name = sessionScope(workspaceId, event.sessionId)
        if (at > consumedThrough(name)) {
          consumed.set(name, at)
          dirty = true
        }
      }
      for (const [name, b] of budgets) {
        if (
          b.sessionId === event.sessionId &&
          b.workspaceId === workspaceId &&
          event.receivedAt >= b.expires - day &&
          at >= consumedThrough(name)
        ) {
          budgets.delete(name)
          dirty = true
        }
      }
    }
    const persisted = dirty ? save() : undefined
    if (closed || !stop || !config.enabled || !id(terminalId)) {
      await persisted
      return
    }
    const run = {
      controller: new AbortController(),
      pane: event.paneKey,
      session: event.sessionId,
      announced: previous?.announced,
      activated: previous?.activated,
    }
    runs.set(terminalId, run)
    return stopped(event, terminalId, run, time)
  }

  function refresh() {
    changes = changes
      .then(async () => {
        const next = settings(await orca.settings.get())
        if (closed) return
        const released = config.requireFocus && !next.requireFocus
        config = next
        for (const [terminal, run] of runs) {
          if (!config.enabled || (run.pending && !eligible(run.pending))) cancel(terminal)
          else if (run.pending && run.focusTimer !== undefined) {
            if (released) wake(run.pending, run)
            else {
              clearTimeout(run.focusTimer)
              park(run.pending, run)
            }
          }
        }
        await save()
      })
      .catch(() => {
        if (closed) return
        config.enabled = false
        void clear()
        orca.log('Settings unavailable; disabled')
      })
    return changes
  }

  for (const b of saved.budgets)
    if (b.expires > Date.now() && b.expires <= Date.now() + day) budgets.set(b.key, b)
  const subscriptions = [
    orca.events.on('agent.status.changed', changed),
    orca.events.on('workspace.changed', (event) => {
      focusChange = event
      for (const run of runs.values()) {
        if (run.pending && run.focusTimer !== undefined && focused(run.pending, event.context))
          wake(run.pending, run)
      }
    }),
    orca.settings.onDidChange(refresh),
    commands.register('clear', async () => {
      await clear()
    }),
    commands.register('toggle', async () => {
      await orca.settings.set('enabled', !config.enabled)
      await refresh()
    }),
    commands.register('list', async () => {
      const body = pending()
        .map((j) => j.agent + ' · ' + new Date(j.due).toLocaleString())
        .join('\n')
      await host.call('notifications.show', {
        title: 'TUI Auto Resume',
        body: body || 'No scheduled resumes',
      })
    }),
  ]
  refundActive = async (attemptKey, refund) => {
    if (attempts.includes(attemptKey) && refund(budgets, consumed)) await save()
  }
  shutdown = async () => {
    closed = true
    subscriptions.forEach((s) => s.dispose())
    for (const run of runs.values()) {
      clearTimeout(run.focusTimer)
      run.controller.abort()
    }
    clearTimeout(pruning)
    let rolledBack = false
    for (const [name, attempt] of delivering) {
      if (attempt.dispatched) {
        const debit = budgets.get(name)
        const since = consumed.get(name)
        if (!debit || since === undefined) continue
        await storage.set(attempt.attemptKey, { jobs: [], budgets: [debit], consumed: { [name]: since } })
      } else delivering.delete(name)
      if (attempt.rollback()) rolledBack = true
    }
    if (rolledBack) await save()
    await writes
  }
  prune()
  for (const job of saved.jobs) {
    if (!eligible(job) || runs.has(job.terminalId)) continue
    const time = { stateStartedAt: job.stateStartedAt, receivedAt: job.stateStartedAt }
    for (const key of eventKeys(job)) latest.set(key, time)
    const run = { controller: new AbortController(), session: job.sessionId, pane: job.paneKey }
    runs.set(job.terminalId, run)
    void schedule(job, run)
  }
  if (await save()) {
    for (const name of attempts) await storage.delete(name)
  }
}
