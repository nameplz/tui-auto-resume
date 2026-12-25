import { test, hostError, mockHost, mountWorker, afterEach, type TestWorker } from 'orca/testing'
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import assert from 'node:assert/strict'
import type { OrcaWorkerApi, PluginEvents, JsonValue } from 'orca/worker'
import activate, { deactivate } from './worker'
import { detect } from './evidence'
import { lookup, parseQuota, record, resolveCli, unavailable, type Quota } from './quota'

const minute = 60000,
  hour = 60 * minute
const start = new Date(2026, 1, 3, 15).getTime()
const original = { setTimeout, clearTimeout, now: Date.now }
const timers = new Map<number, { at: number; fire: () => void }>()
let now = start,
  serial = 0
const flush = () => new Promise<void>((resolve) => setImmediate(resolve))
function clock() {
  Date.now = () => now
  Object.assign(globalThis, {
    setTimeout(fire: () => void, ms: number) {
      assert.ok(ms >= 0 && ms <= 2147483647)
      timers.set(++serial, { at: now + ms, fire })
      return serial
    },
    clearTimeout(n: number) {
      timers.delete(n)
    },
  })
}
async function tick(ms: number) {
  const end = now + ms
  await flush()
  for (;;) {
    const first = [...timers].sort((a, b) => a[1].at - b[1].at)[0]
    if (!first || first[1].at > end) break
    now = Math.max(now, first[1].at)
    timers.delete(first[0])
    first[1].fire()
    await flush()
  }
  now = end
  await flush()
}
async function passRereads(handled: Promise<unknown>) {
  let done = false
  const result = handled.finally(() => {
    done = true
  })
  while (!done) {
    for (let n = 0; n < 5 && !done; n++) await flush()
    const next = Math.min(...[...timers.values()].map((timer) => timer.at)) - now
    if (done || next > 1500) break
    await tick(next)
  }
  await result
}
function gate() {
  let release!: () => void
  const wait = new Promise<void>((resolve) => {
    release = resolve
  })
  return { wait, release }
}
const workers: TestWorker[] = []
afterEach(async () => {
  try {
    while (workers.length) {
      const worker = workers.pop()!
      await worker.deactivate()
      assert.deepEqual(worker.refusals, [])
    }
    assert.equal(timers.size, 0)
  } finally {
    Object.assign(globalThis, { setTimeout: original.setTimeout, clearTimeout: original.clearTimeout })
    Date.now = original.now
    timers.clear()
    now = start
  }
})

type Event = PluginEvents['agent.status.changed']
const event: Event = {
  terminalId: 't1',
  workspaceId: 'raw',
  workspaceListId: 'listed',
  paneKey: 'pane',
  sessionId: 'session',
  state: 'done',
  receivedAt: start,
}
const row = {
  terminalId: 't1',
  sessionId: 'session',
  agent: 'codex',
  state: 'done',
  stateStartedAt: start,
  title: null,
}
const focused = { workspaceId: 'listed', branch: 'main', displayName: 'repo', terminals: [] }
const banner = "You've hit your usage limit"
const screen = [banner, '›', '? for shortcuts']
async function setup(
  options: {
    storage?: Record<string, JsonValue>
    shared?: OrcaWorkerApi['storage']
    module?: typeof import('./worker')
    settings?: Record<string, JsonValue>
    context?: PluginEvents['workspace.changed']['context']
    lookup?: () => Promise<Quota>
  } = {},
) {
  clock()
  const host = mockHost({
    settings: { enabled: true, bufferSeconds: 0, fallbackRetryMinutes: 1, ...options.settings },
    storage: options.storage,
    results: {
      'workspace.readContext': options.context ?? focused,
      'workspace.list': {
        workspaces: [
          { id: 'listed', path: '/repo', hostId: 'local', kind: 'folder', name: 'repo', branch: null },
        ],
        truncated: false,
      },
      'terminal.list': { terminals: [], truncated: false },
      'agents.list': { agents: [row] },
      'terminal.read': { lines: screen, truncated: false },
      'terminal.sendText': { accepted: true },
      'agent.resume': { terminalId: 'new', started: true },
      'workspace.open': { opened: true },
      'statusBar.update': { ok: true },
      'notifications.show': { delivered: true },
    },
  })
  let api!: OrcaWorkerApi
  let handler!: (event: Event) => unknown
  let failedRow = false
  let afterRead = async () => {}
  let beforeWrite = async (_value: JsonValue) => {}
  let afterCall = async (_method: string) => {}
  const worker = await mountWorker(
    {
      default(orca) {
        api = orca
        const bridge = new Proxy(
          { ...orca.host },
          {
            get(target, property) {
              if (property !== 'call') return Reflect.get(target, property)
              return async (...args: Parameters<typeof target.call>) => {
                const response = await target.call(...args)
                const failed = failedRow && args[0] === 'agents.list' && response && 'agents' in response
                const rows = failed && response.agents.map((agent) => ({ ...agent, state: 'failed' }))
                await afterCall(args[0])
                return rows ? { agents: rows } : response
              }
            },
          },
        )
        return (options.module?.default ?? activate)(
          {
            ...orca,
            host: bridge,
            events: {
              ...orca.events,
              on(name, listener) {
                if (name === 'agent.status.changed') handler = listener as typeof handler
                return orca.events.on(name, listener)
              },
            },
            storage: options.shared ?? {
              ...orca.storage,
              get: async (k) => {
                const value = await orca.storage.get(k)
                await afterRead()
                return value
              },
              set: async (k, v) => {
                await beforeWrite(v)
                await orca.storage.set(k, v)
              },
            },
          },
          options.lookup ?? (async () => unavailable),
        )
      },
      deactivate: options.module?.deactivate ?? deactivate,
    },
    { host },
  )
  workers.push(worker)
  return {
    host,
    worker,
    api,
    after(fn: (method: string) => Promise<void>) {
      afterCall = fn
    },
    read(fn: () => Promise<void>) {
      afterRead = fn
    },
    write(fn: (value: JsonValue) => Promise<void>) {
      beforeWrite = fn
    },
    begin: (patch: Partial<Event> = {}) => worker.emit('agent.status.changed', { ...event, ...patch }),
    emit: (patch: Partial<Event> = {}) =>
      passRereads(worker.emit('agent.status.changed', { ...event, ...patch })),
    // Orca's schemas have no `failed` state, so these two inject it past the mock host's checks.
    failRow(patch: Partial<typeof row> = {}) {
      host.respond('agents.list', { agents: [{ ...row, ...patch }] })
      failedRow = true
    },
    async emitFailed(patch: Partial<Event> = {}) {
      await passRereads(Promise.resolve(handler({ ...event, ...patch, state: 'failed' as Event['state'] })))
    },
    lines: (...lines: string[]) => host.respond('terminal.read', { lines, truncated: false }),
    agents(...agents: unknown[]) {
      host.respond('agents.list', { agents })
      failedRow = false
    },
    sends: () => host.callsOf('terminal.sendText'),
    launches: () => host.callsOf('agent.resume'),
  }
}

test('positive idle evidence sends once to the list workspace', async () => {
  const f = await setup()
  await f.emit()
  assert.equal(timers.size, 1)
  await tick(minute)
  assert.deepEqual(f.sends(), [{ terminalId: 't1', text: 'Continue from where you left off.', enter: true }])
  for (const call of f.host.callsOf('agents.list')) assert.deepEqual(call, { workspaceId: 'listed' })
})

for (const last of ['➜  repo git:(main)', '%', '$', 'Allow command?', '❯', '› typed draft', 'unknown']) {
  test('stale banner and TUI above ' + last + ' never allow input', async () => {
    const f = await setup()
    await f.emit()
    f.lines(...screen, last)
    await tick(minute)
    assert.deepEqual(f.sends(), [])
  })
}
for (const state of ['blocked', 'waiting', 'working']) {
  test('person or active state ' + state, async () => {
    const f = await setup()
    await f.emit()
    f.agents({ ...row, state })
    f.lines('Allow command?', ...screen)
    await tick(minute)
    assert.deepEqual(f.sends(), [])
  })
}
for (const reason of ['working', 'interruption', 'cancellation', 'superseded'] as const) {
  test(reason + ' during dequeue invalidates before storage resolves', async () => {
    const f = await setup()
    await f.emit()
    const lock = gate(),
      entered = gate()
    f.write(() => {
      entered.release()
      return lock.wait
    })
    await tick(minute)
    await entered.wait
    const change = f.emit(
      reason === 'working'
        ? { state: 'working' }
        : { mainAgent: { state: 'done', outcome: reason, stateStartedAt: now } },
    )
    await flush()
    lock.release()
    await change
    await tick(minute)
    assert.deepEqual(f.sends(), [])
    assert.deepEqual(f.launches(), [])
  })
}
test('cancellation clears a pending timer and persisted job', async () => {
  const f = await setup()
  await f.emit()
  await f.emit({ mainAgent: { state: 'done', outcome: 'cancellation', stateStartedAt: now } })
  await flush()
  assert.equal(timers.size, 0)
  assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
})
test('no offline schedule for incidental text or unverified generic errors', async () => {
  const f = await setup()
  for (const line of [
    'Rate limit exceeded test passed',
    'Rate limit exceeded',
    'see ' + banner,
    'Model quota limit exceeded',
  ]) {
    f.lines(line, '›', '? for shortcuts')
    await f.emit()
    assert.equal(timers.size, 0)
  }
})
test('session reset clock from a delayed snapshot', async () => {
  const f = await setup()
  f.lines(' ')
  const stop = f.begin()
  await tick(100)
  f.lines("You've hit your session limit · resets 4pm", '›', '? for shortcuts')
  await tick(200)
  await stop
  await tick(hour - 301)
  assert.deepEqual(f.sends(), [])
  await tick(1)
  assert.equal(f.sends().length, 1)
})
for (const [agent, line, input] of [
  ['antigravity', 'Model quota limit exceeded', '>'],
  ['antigravity', 'RESOURCE_EXHAUSTED', '>'],
  ['claude', 'Claude usage limit reached', '❯'],
  ['claude', 'You’ve hit your session limit · resets 4pm', '❯'],
  ['claude', 'API Error: 429 {"type":"rate_limit_error"}', '❯'],
] as const) {
  test(agent + ' ' + line, async () => {
    const f = await setup()
    f.agents({ ...row, agent })
    f.lines(line, input, '? for shortcuts')
    await f.emit()
    await tick(hour)
    assert.equal(f.sends().length, 1)
  })
}
test('verified availability vetoes a strong banner', async () => {
  const f = await setup({ lookup: async () => ({ kind: 'verified-available' }) })
  await f.emit()
  assert.equal(timers.size, 0)
})
test('verified exhaustion allows a generic error and controls timing', async () => {
  const f = await setup({ lookup: async () => ({ kind: 'verified-exhausted', reset: start + hour }) })
  f.lines('Rate limit exceeded', '›', '? for shortcuts')
  await f.emit()
  await tick(hour - 1)
  assert.equal(f.sends().length, 0)
  await tick(1)
  assert.equal(f.sends().length, 1)
})
test('raw workspace must map uniquely, missing IDs are never guessed', async () => {
  const f = await setup()
  for (const workspaceId of ['raw', null]) {
    await f.emit({ workspaceId, workspaceListId: undefined })
    assert.equal(timers.size, 0)
  }
  await f.emit({ workspaceId: '/repo', workspaceListId: undefined })
  await tick(minute)
  assert.equal(f.sends().length, 1)
  for (const call of f.host.callsOf('agents.list')) assert.deepEqual(call, { workspaceId: 'listed' })
})
test('restore rejects five hours scheduled plus five overdue', async () => {
  const f = await setup({ settings: { fallbackRetryMinutes: 300, maxWaitMinutes: 360 } })
  await f.emit()
  assert.equal(timers.size, 1)
  const storage = JSON.parse(JSON.stringify(f.host.data().storage))
  await f.worker.deactivate()
  now += 10 * hour
  const next = await setup({ storage })
  await tick(0)
  assert.deepEqual(next.launches(), [])
  assert.deepEqual(next.sends(), [])
  assert.deepEqual(next.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
})
test('sleep past deadline while awaiting dequeue prevents launch', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  const lock = gate()
  f.write(() => lock.wait)
  await tick(minute)
  now += 7 * hour
  lock.release()
  await flush()
  assert.deepEqual(f.launches(), [])
})
test('long resets re-arm exactly once', async () => {
  const f = await setup({ settings: { fallbackRetryMinutes: 43200, maxWaitMinutes: 45000 } })
  await f.emit()
  await tick(30 * 24 * hour - 1)
  assert.equal(timers.size, 1)
  assert.deepEqual(f.sends(), [])
  await tick(1)
  assert.equal(f.sends().length, 1)
})
test('rejection keeps the retry, accepted delivery spends it until expiry', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  f.host.respond('terminal.sendText', { accepted: false })
  await f.emit()
  await tick(minute)
  f.host.respond('terminal.sendText', { accepted: true })
  await f.emit()
  await tick(minute)
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 2)
  await tick(24 * hour)
  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 3)
})
test('settings apply to lookup, preserve scheduled due time, disable clears', async () => {
  const lock = gate()
  const f = await setup({
    lookup: async () => {
      await lock.wait
      return unavailable
    },
  })
  const stop = f.begin()
  await flush()
  await f.api.settings.set('fallbackRetryMinutes', 2)
  await flush()
  lock.release()
  await stop
  await f.api.settings.set('bufferSeconds', 30)
  await f.api.settings.set('resumePrompt', 'Go ahead')
  await tick(2 * minute)
  assert.deepEqual(f.sends(), [{ terminalId: 't1', text: 'Go ahead', enter: true }])
  await f.emit()
  await f.api.settings.set('enabled', false)
  await tick(3 * minute)
  assert.equal(f.sends().length, 1)
})
test('delayed reopened session needs a matching agent and empty composer', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  await tick(minute + 500)
  assert.deepEqual(f.launches(), [{ workspaceId: 'listed', sessionId: 'session', agent: 'codex' }])
  f.agents({ ...row, terminalId: 'new' })
  f.lines('Booting')
  await tick(1000)
  assert.deepEqual(f.sends(), [])
  f.lines('›', '? for shortcuts')
  await tick(500)
  assert.deepEqual(f.sends(), [])
  f.lines(...screen)
  await tick(500)
  assert.deepEqual(f.sends(), [{ terminalId: 'new', text: 'Continue from where you left off.', enter: true }])
})
for (const scenario of ['single', 'missing', 'changed', 'already running', 'working event']) {
  test('reopened guard ' + scenario, async () => {
    const f = await setup()
    await f.emit()
    f.agents()
    if (scenario === 'already running') f.host.respond('agent.resume', { started: false, terminalId: 'new' })
    await tick(minute)
    assert.equal(f.launches().length, 1)
    f.agents({
      ...row,
      terminalId: 'new',
      sessionId: scenario === 'missing' ? null : 'session',
      agent: scenario === 'changed' ? 'claude' : 'codex',
    })
    if (scenario === 'single') f.lines('›')
    if (scenario === 'working event')
      await f.emit({ terminalId: 'new', paneKey: 'new-pane', state: 'working' })
    await tick(10000)
    assert.deepEqual(f.sends(), [])
  })
}

test('executable resolution prioritizes override, PATH and then bundle', () => {
  const env = { ORCA_CLI_COMMAND: '/custom/orca', PATH: '/bin:/tools' }
  const bundle = '/Applications/Orca.app/Contents/Resources/bin/orca'
  assert.equal(
    resolveCli(env, () => true),
    '/custom/orca',
  )
  assert.equal(
    resolveCli(env, (path) => path === '/tools/orca' || path === bundle),
    '/tools/orca',
  )
  assert.equal(
    resolveCli({}, (path) => path === bundle),
    bundle,
  )
  assert.equal(
    resolveCli({}, () => false),
    undefined,
  )
})
test('multi-window parsing distinguishes missing data from headroom', () => {
  const sample = (usage: unknown) => ({
    ok: true,
    result: { rateLimits: { antigravity: usage, codex: usage } },
  })
  const window = (usedPercent: number, resetsAt: number | null) => ({ usedPercent, resetsAt })
  const data = sample({
    status: 'ok',
    session: window(100, 10),
    weekly: window(100, 50),
    buckets: [
      { id: '3p-weekly', ...window(80, null) },
      { id: '3p-5h', ...window(20, null) },
      { id: 'gemini-5h', ...window(100, 15) },
      { id: 'gemini-weekly', ...window(100, 80) },
    ],
  })
  assert.deepEqual(parseQuota(data, 'codex'), { kind: 'verified-exhausted', reset: 50 })
  assert.deepEqual(parseQuota(data, 'antigravity', '3p'), { kind: 'verified-available' })
  assert.deepEqual(parseQuota(data, 'antigravity', 'gemini'), { kind: 'verified-exhausted', reset: 80 })
  assert.deepEqual(parseQuota(sample({ status: 'ok', session: window(100, null) }), 'codex'), {
    kind: 'verified-exhausted',
    reset: null,
  })
  for (const usage of [null, { status: 'error', session: window(100, 10) }, { status: 'ok', buckets: [] }]) {
    assert.deepEqual(parseQuota(sample(usage), 'codex'), { kind: 'unavailable' })
    assert.deepEqual(parseQuota(sample(usage), 'antigravity'), { kind: 'unavailable' })
  }
})

test('working on the new terminal while resume is unresolved invalidates the launch', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  const lock = gate()
  f.after(async (method) => {
    if (method === 'agent.resume') await lock.wait
  })
  await tick(minute)
  assert.equal(f.launches().length, 1)
  await f.emit({ state: 'working', paneKey: 'other', terminalId: 'new', sessionId: undefined })
  f.agents({ ...row, terminalId: 'new' })
  lock.release()
  await tick(10000)
  assert.deepEqual(f.sends(), [])
})

test('deadline passing during final read prevents delivery', async () => {
  const f = await setup()
  await f.emit()
  const lock = gate()
  f.after(async (method) => {
    if (method === 'terminal.read') await lock.wait
  })
  await tick(minute)
  assert.equal(f.host.callsOf('terminal.read').length, 2)
  now += 7 * hour
  lock.release()
  await flush()
  assert.deepEqual(f.sends(), [])
})

test('uncertain transport error is logged without leaking data and uses the budget', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  f.after(async (method) => {
    if (method === 'terminal.sendText') throw Error('private-data')
  })
  await f.emit()
  await tick(minute)
  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 1)
  assert.match(f.worker.logs.join(' '), /uncertain/)
  assert.doesNotMatch(f.worker.logs.join(' '), /private-data/)
})

test('a tightened maximum cancels pending jobs, oversized new jobs never arm', async () => {
  const f = await setup({ settings: { fallbackRetryMinutes: 30 } })
  await f.emit()
  assert.equal(timers.size, 1)
  await f.api.settings.set('maxWaitMinutes', 20)
  await flush()
  assert.equal(timers.size, 0)
  await f.emit()
  assert.equal(timers.size, 0)
})
test('simultaneous terminal timers cancel independently and deactivate clears every timer', async () => {
  const f = await setup()
  await f.emit()
  f.agents({ ...row, terminalId: 't2', sessionId: 'other' })
  await f.emit({ terminalId: 't2', sessionId: 'other', paneKey: 'pane2' })
  assert.equal(timers.size, 2)
  await f.emit({ state: 'working' })
  assert.equal(timers.size, 1)
  await f.worker.deactivate()
  assert.equal(timers.size, 0)
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('replaced original terminal never receives text or causes relaunch', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  f.host.respond('terminal.list', { truncated: false, terminals: [{ id: 't1' }] })
  await tick(minute)
  assert.deepEqual(f.launches(), [])
  assert.deepEqual(f.sends(), [])
})
test('an overdue job restored inside the deadline still needs a ready terminal', async () => {
  const f = await setup()
  await f.emit()
  const storage = JSON.parse(JSON.stringify(f.host.data().storage))
  await f.worker.deactivate()
  now += hour
  const next = await setup({ storage })
  await tick(0)
  assert.equal(next.sends().length, 1)
})

test('a waiting row that appears during the last screen read vetoes delivery', async () => {
  const f = await setup()
  await f.emit()
  f.after(async (method) => {
    if (method === 'terminal.read') f.agents({ ...row, state: 'waiting' })
  })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('disabled settings during the last screen read veto delivery', async () => {
  const f = await setup()
  await f.emit()
  f.after(async (method) => {
    if (method === 'terminal.read') await f.api.settings.set('enabled', false)
  })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('approval text alone vetoes a stale done row', async () => {
  const f = await setup()
  await f.emit()
  f.lines(banner, 'Allow command?', '›', '? for shortcuts')
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('a new session on the same terminal does not inherit the previous budget', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  await f.emit()
  await tick(minute)
  f.agents({ ...row, sessionId: 'next' })
  await f.emit({ sessionId: 'next' })
  await tick(minute)
  assert.equal(f.sends().length, 2)
})

test('a later idle state in the same session invalidates the previous stop', async () => {
  const f = await setup()
  await f.emit()
  f.agents({ ...row, stateStartedAt: start + 2001 })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('a restored timer can be cancelled by pane key alone', async () => {
  const f = await setup()
  await f.emit()
  const storage = JSON.parse(JSON.stringify(f.host.data().storage))
  await f.worker.deactivate()
  const next = await setup({ storage })
  assert.equal(timers.size, 1)
  await next.emit({ terminalId: undefined, sessionId: undefined, state: 'working' })
  assert.equal(timers.size, 0)
  await tick(minute)
  assert.deepEqual(next.sends(), [])
})
test('queue commands list, clear and disable pending work', async () => {
  const f = await setup()
  await f.emit()
  await f.worker.command('list')
  assert.equal(f.host.callsOf('notifications.show').length, 1)
  await f.worker.command('clear')
  assert.equal(timers.size, 0)
  await f.emit()
  await f.worker.command('toggle')
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})

const fixtures = [
  {
    agent: 'codex',
    lines: ['■ You’ve hit your usage limit for GPT-5.', '', '›', '  ? for shortcuts    89% context left'],
  },
  {
    agent: 'antigravity',
    lines: [
      "You've reached your quota limit. Resets in 1m.",
      '──────',
      '> ',
      '──────',
      'Gemini 3 Pro · ? for shortcuts',
    ],
  },
  {
    agent: 'antigravity',
    lines: [
      "You've reached your Gemini 3 Pro quota limit. Resets in 1m.",
      '>',
      'Gemini 3 Pro · ? for shortcuts',
    ],
  },
  {
    agent: 'claude',
    lines: [
      '⎿ You’ve hit your session limit · resets 4pm',
      '────────',
      '❯ ',
      '────────',
      '  ⏵⏵ accept edits on',
    ],
  },
]
for (const { agent, lines } of fixtures) {
  test(agent + ' resumes from ' + lines[0], async () => {
    const f = await setup()
    f.agents({ ...row, agent })
    f.lines(...lines)
    await f.emit()
    await tick(hour)
    assert.equal(f.sends().length, 1)
  })
  for (const warning of ['Do you want to proceed?', 'Working… (esc to interrupt)']) {
    test(lines[0] + ' vetoed by ' + warning, async () => {
      const f = await setup()
      f.agents({ ...row, agent })
      f.lines(...lines)
      await f.emit()
      f.lines(warning, ...lines)
      await tick(hour)
      assert.deepEqual(f.sends(), [])
    })
  }
}

for (const lines of [
  [banner, '› Explain this codebase', '? for shortcuts'],
  [banner, '›', '  ────', '? for shortcuts'],
  [banner, '›', '', '', '? for shortcuts'],
  [banner, '  ›', '? for shortcuts'],
  [banner, '› fix the syntax error', '• Tests failed with a syntax error.', '›', '? for shortcuts'],
  [banner, '• Tests failed with a syntax error.', '›', '? for shortcuts'],
]) {
  test('rejects ambiguous initial and delivery evidence ' + lines.join(' / '), async () => {
    const f = await setup()
    f.lines(...lines)
    await f.emit()
    f.lines(...screen)
    await tick(minute)
    assert.deepEqual(f.sends(), [])
    f.agents({ ...row, stateStartedAt: now })
    await f.emit({ receivedAt: now })
    f.lines(...lines)
    await tick(minute)
    assert.deepEqual(f.sends(), [])
  })
}
test('a different limit cannot authorize a restored job', async () => {
  const f = await setup()
  await f.emit()
  await f.worker.deactivate()
  const next = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
  next.lines(banner + ' for GPT-5.', '›', '? for shortcuts')
  await tick(minute)
  assert.deepEqual(next.sends(), [])
})

test('a draft typed during the provisional write prevents dispatch and releases the retry', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  await f.emit()
  f.write(async (value) => {
    if (record(value) && Array.isArray(value.budgets) && value.budgets.length)
      f.lines(banner, '› Explain this codebase', '? for shortcuts')
  })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
  f.write(async () => {})
  f.lines(...screen)
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
})

for (const uncertain of [false, true]) {
  test(
    'shutdown preserves an unresolved ' + (uncertain ? 'uncertain' : 'accepted') + ' attempt',
    async () => {
      const settings = { maxRetriesPerTerminal: 1 }
      const f = await setup({ settings })
      const lock = gate()
      f.after(async (method) => {
        if (method !== 'terminal.sendText') return
        await lock.wait
        if (uncertain) throw Error('transport failure')
      })
      await f.emit()
      await tick(minute)
      assert.equal(f.sends().length, 1)
      await f.worker.deactivate()
      const storage = JSON.parse(JSON.stringify(f.host.data().storage))
      lock.release()
      await flush()
      const next = await setup({ settings, storage })
      next.agents({ ...row, stateStartedAt: now })
      await next.emit({ receivedAt: now })
      await tick(minute)
      assert.deepEqual(next.sends(), [])
    },
  )
}
const failure = { state: 'done', outcome: 'failure', stateStartedAt: start } as const
test('a replay cannot submit twice even across restart and budget reset', async () => {
  const f = await setup()
  await f.emit({ mainAgent: failure })
  await tick(minute)
  await f.emit({ mainAgent: failure, receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 1)
  await f.emit({ mainAgent: { ...failure, outcome: 'success' }, receivedAt: now })
  await f.worker.deactivate()
  const next = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
  await next.emit({ mainAgent: failure, receivedAt: now })
  await tick(minute)
  assert.deepEqual(next.sends(), [])
})
test('stale, future and mismatched stops cannot schedule', async () => {
  const f = await setup()
  await tick(3000)
  await f.emit({ receivedAt: now, mainAgent: { ...failure, stateStartedAt: start + 2001 } })
  await tick(minute)
  await f.emit({ receivedAt: now + 1 })
  await tick(minute)
  await f.emit({ receivedAt: start - 1 })
  await tick(24 * hour)
  await f.emit({ mainAgent: failure })
  await tick(minute)
  await f.emit({ receivedAt: now, mainAgent: failure })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('delayed events retain their original deadline', async () => {
  const f = await setup({ settings: { maxWaitMinutes: 2 } })
  await tick(90_000)
  const lock = gate()
  f.after(async (method) => {
    if (method === 'terminal.read') await lock.wait
  })
  const stop = f.begin({ mainAgent: failure })
  await tick(31_000)
  lock.release()
  await stop
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})
test('success resolves the same workspace path and releases the session budget', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  const path = { workspaceId: '/repo', workspaceListId: undefined }
  await f.emit(path)
  await tick(minute)
  await f.emit({ ...path, receivedAt: now, mainAgent: { ...failure, outcome: 'success' } })
  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ ...path, receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 2)
})
test('staggered jobs read and send to their own terminals', async () => {
  const f = await setup()
  const second = {
    ...row,
    agent: 'claude',
    terminalId: 't2',
    sessionId: 'other',
    stateStartedAt: start + 10000,
  }
  f.host.respond('agents.list', ({ workspaceId }: { workspaceId: string }) => ({
    agents: workspaceId === 'listed' ? [row, second] : [],
  }))
  f.host.respond('terminal.read', ({ terminalId }: { terminalId: string }) => ({
    lines:
      terminalId === 't1'
        ? screen
        : terminalId === 't2'
          ? ['Claude usage limit reached', '❯', '⏵⏵ accept edits on']
          : [],
    truncated: false,
  }))
  await f.emit()
  await tick(10000)
  await f.emit({ receivedAt: now, terminalId: 't2', sessionId: 'other', paneKey: 'pane2' })
  const send = { text: 'Continue from where you left off.', enter: true }
  await tick(50000)
  assert.deepEqual(f.sends(), [{ ...send, terminalId: 't1' }])
  await tick(10000)
  assert.deepEqual(f.sends(), [
    { ...send, terminalId: 't1' },
    { ...send, terminalId: 't2' },
  ])
})

test('real CLI subprocess parses account data and redacts failures', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'resume-cli-'))
  const cli = join(directory, 'orca test')
  const previous = process.env.ORCA_CLI_COMMAND
  const logs: string[] = []
  const run = () =>
    lookup(
      'codex',
      { strong: true, reset: null, fingerprint: 'fixture' },
      new AbortController().signal,
      (message) => logs.push(message),
    )
  try {
    process.env.ORCA_CLI_COMMAND = cli
    writeFileSync(
      cli,
      `#!/bin/sh
[ "$#" = 3 ] && [ "$*" = "account list --json" ] || exit 2
echo '{"ok":true,"result":{"rateLimits":{"codex":{"status":"ok","session":{"usedPercent":100,"resetsAt":123}}}}}'
`,
      { mode: 0o700 },
    )
    assert.deepEqual(await run(), { kind: 'verified-exhausted', reset: 123 })
    writeFileSync(cli, '#!/bin/sh\necho private-stdout\necho private-stderr >&2\nexit 1\n')
    assert.deepEqual(await run(), unavailable)
    writeFileSync(cli, '#!/bin/sh\necho private-invalid-json\n')
    assert.deepEqual(await run(), unavailable)
    assert.deepEqual(logs, ['Quota unavailable: CLI failed or timed out', 'Quota unavailable: invalid JSON'])
  } finally {
    if (previous === undefined) delete process.env.ORCA_CLI_COMMAND
    else process.env.ORCA_CLI_COMMAND = previous
    rmSync(directory, { recursive: true })
  }
})

for (const lines of [
  [banner, '› my draft', '  ›', '? for shortcuts'],
  [banner, '›', '  ────', '? for shortcuts'],
  [banner, '› fix this', '• Tests failed with syntax error', '›', '? for shortcuts'],
  [banner + ' for GPT-5.', '›', '? for shortcuts'],
]) {
  test('reopened session rejects ' + lines.join(' / '), async () => {
    const f = await setup()
    await f.emit()
    f.agents()
    await tick(minute)
    assert.equal(f.launches().length, 1)
    f.agents({ ...row, terminalId: 'new', stateStartedAt: now })
    f.lines(...lines)
    await tick(10000)
    assert.deepEqual(f.sends(), [])
  })
}

test('delayed done on a reopened terminal cannot replay its confirmed stop', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  await tick(minute)
  const destination = { terminalId: 'new', stateStartedAt: now }
  f.agents({ ...row, ...destination })
  await tick(500)
  assert.equal(f.sends().length, 1)
  await f.emit({ terminalId: 'new', receivedAt: now, mainAgent: { ...failure, ...destination } })
  await tick(2 * minute)
  assert.equal(f.sends().length, 1)
})

for (const line of [
  '• ' + banner,
  '• ' + banner + '. This is an example.',
  banner + '. This is an example.',
]) {
  test('assistant explanation cannot schedule offline ' + line, async () => {
    const f = await setup()
    f.lines('› explain this message', line, '›', '? for shortcuts')
    await f.emit()
    assert.equal(timers.size, 0)
    await tick(minute)
    assert.deepEqual(f.sends(), [])
  })
}

for (const outcome of ['success', 'failure'] as const) {
  test('a delayed ' + outcome + ' cannot invalidate a newer stop', async () => {
    const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
    await f.emit({ mainAgent: failure })
    if (outcome === 'success') await tick(minute)
    await f.emit({
      receivedAt: start - hour,
      mainAgent: { ...failure, outcome, stateStartedAt: start - hour },
    })
    if (outcome === 'success') {
      f.agents({ ...row, stateStartedAt: now })
      await f.emit({ receivedAt: now })
    }
    await tick(minute)
    assert.equal(f.sends().length, 1)
  })
}

for (const phase of ['final read', 'late refusal']) {
  test('shutdown releases the attempt on ' + phase, async () => {
    const f = await setup()
    const lock = gate()
    f.host.respond('terminal.sendText', { accepted: false })
    await f.emit()
    let reads = 0
    f.after(async (method) => {
      if (
        phase === 'final read' ? method === 'terminal.read' && ++reads === 2 : method === 'terminal.sendText'
      )
        await lock.wait
    })
    await tick(minute)
    assert.equal(reads, phase === 'final read' ? 2 : 0)
    await f.worker.deactivate()
    const empty = { jobs: [], budgets: [], consumed: {} }
    if (phase === 'final read') assert.deepEqual(f.host.data().storage['resume.v2'], empty)
    lock.release()
    await flush()
    assert.equal(f.sends().length, phase === 'final read' ? 0 : 1)
    assert.deepEqual(f.host.data().storage['resume.v2'], empty)
    const next = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
    await next.emit()
    await tick(minute)
    assert.equal(next.sends().length, 1)
  })
}

test('expired consumed stops leave storage after 48 hours', async () => {
  const f = await setup()
  await f.emit()
  await tick(48 * hour)
  assert.equal(f.sends().length, 1)
  assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
})

test('storage retains the newest 1024 consumed stops across distinct sessions', async () => {
  const consumed = Object.fromEntries(Array.from({ length: 1100 }, (_, i) => ['session' + i, start - i]))
  const f = await setup({ storage: { 'resume.v2': { jobs: [], budgets: [], consumed } } })
  const state = f.host.data().storage['resume.v2']
  assert.ok(record(state) && record(state.consumed))
  assert.equal(Object.keys(state.consumed).length, 1024)
  assert.equal(state.consumed.session0, start)
  assert.equal(state.consumed.session1099, undefined)
})

test('the quota deadline kills a real CLI that ignores SIGTERM', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'resume-timeout-'))
  const cli = join(directory, 'orca')
  const previous = process.env.ORCA_CLI_COMMAND
  const logs: string[] = []
  try {
    process.env.ORCA_CLI_COMMAND = cli
    writeFileSync(cli, "#!/bin/sh\ntrap '' TERM\nexec sleep 19\n", { mode: 0o700 })
    const started = performance.now()
    const result = await lookup(
      'codex',
      { strong: true, reset: null, fingerprint: 'fixture' },
      new AbortController().signal,
      (message) => logs.push(message),
    )
    const elapsed = performance.now() - started
    assert.ok(elapsed >= 14900 && elapsed < 18000, 'deadline missed at ' + elapsed + 'ms')
    assert.deepEqual(result, unavailable)
    assert.deepEqual(logs, ['Quota unavailable: CLI failed or timed out'])
  } finally {
    if (previous === undefined) delete process.env.ORCA_CLI_COMMAND
    else process.env.ORCA_CLI_COMMAND = previous
    rmSync(directory, { recursive: true })
  }
})

test('shutdown rollback preserves other pending sessions for restart', async () => {
  const f = await setup()
  await f.emit()
  await tick(1000)
  const other = { terminalId: 't2', sessionId: 'other', paneKey: 'p2' }
  f.agents(row, { ...row, ...other, stateStartedAt: now })
  await f.emit({ ...other, receivedAt: now })
  const lock = gate()
  let reads = 0
  f.after(async (method) => {
    if (method === 'terminal.read' && ++reads === 2) await lock.wait
  })
  await tick(minute - 1000)
  await f.worker.deactivate()
  lock.release()
  await flush()
  const next = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
  next.agents({ ...row, ...other, stateStartedAt: start + 1000 })
  await tick(1000)
  assert.deepEqual(f.sends(), [])
  assert.deepEqual(next.sends(), [
    { terminalId: 't2', text: 'Continue from where you left off.', enter: true },
  ])
})

test('a stop stays consumed beyond budget expiry when the event horizon is longer', async () => {
  const f = await setup({ settings: { maxWaitMinutes: 48 * 60 } })
  await f.emit()
  await tick(25 * hour)
  await f.emit({ receivedAt: now, mainAgent: failure })
  await tick(minute)
  assert.equal(f.sends().length, 1)
  await tick(24 * hour)
  assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
})

test('an indented quota quote continues the assistant answer', async () => {
  const f = await setup()
  f.lines(
    '› explain this message',
    '• The exact message is:',
    "  You've hit your usage limit.",
    '›',
    '? for shortcuts',
  )
  await f.emit()
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})

test('a success supersedes an earlier failure for the same state time', async () => {
  const f = await setup()
  await f.emit({ mainAgent: failure })
  await tick(5000)
  await f.emit({ receivedAt: now, mainAgent: { ...failure, outcome: 'success' } })
  await f.emit({ mainAgent: failure })
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})

for (const receipt of [9000, 11000]) {
  test('working received at +' + receipt + 'ms cancels a stop verified at the earlier row time', async () => {
    const f = await setup()
    await tick(10000)
    await f.emit({ receivedAt: now })
    assert.equal(timers.size, 1)
    await tick(1000)
    const working = { state: 'working', stateStartedAt: start + 5000 } as const
    f.agents({ ...row, ...working })
    await f.emit({ receivedAt: start + receipt, state: 'working', mainAgent: working })
    f.agents()
    await tick(49000)
    f.agents({ ...row, terminalId: 'new', stateStartedAt: now })
    await tick(1000)
    assert.deepEqual(f.launches(), [])
    assert.deepEqual(f.sends(), [])
  })
}

test('late refusal refunds only its attempt and keeps the replacement queue', async () => {
  const f = await setup()
  const lock = gate()
  f.host.respond('terminal.sendText', { accepted: false })
  f.after(async (method) => {
    if (method === 'terminal.sendText') await lock.wait
  })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
  await f.worker.deactivate()
  const shared = f.api.storage
  const next = await setup({ shared })
  const other = { terminalId: 't2', paneKey: 'p2', sessionId: 'other' }
  next.agents({ ...row, ...other, stateStartedAt: now })
  await next.emit({ ...other, receivedAt: now })
  const queued = await shared.get('resume.v2')
  assert.ok(record(queued) && Array.isArray(queued.jobs) && queued.jobs.length === 1)
  lock.release()
  await flush()
  assert.deepEqual(await shared.get('resume.v2'), { jobs: queued.jobs, budgets: [], consumed: {} })
  await tick(minute)
  assert.equal(next.sends().length, 1)
  const state = await shared.get('resume.v2')
  assert.ok(record(state) && Array.isArray(state.budgets))
  assert.equal(state.budgets.length, 1)
})

test('evicting a recent consumed stop cannot allow replay after restart', async () => {
  const f = await setup()
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
  await f.worker.deactivate()
  const storage = JSON.parse(JSON.stringify(f.host.data().storage))
  const consumed = storage['resume.v2'].consumed
  for (let i = 1; i <= 1024; i++) consumed[JSON.stringify(['listed', 'codex', 's' + i])] = start + i
  const full = await setup({ storage })
  await full.worker.deactivate()
  const next = await setup({ storage: JSON.parse(JSON.stringify(full.host.data().storage)) })
  await next.emit({ mainAgent: failure, receivedAt: now })
  await tick(minute)
  assert.deepEqual(next.sends(), [])
})

test('a late refusal cannot undo a newer delivery to the same session', async () => {
  const f = await setup()
  const lock = gate()
  f.host.respond('terminal.sendText', { accepted: false })
  f.after(async (method) => {
    if (method === 'terminal.sendText') await lock.wait
  })
  await f.emit()
  await tick(minute)
  await f.worker.deactivate()
  const shared = f.api.storage
  const next = await setup({ shared })
  next.agents({ ...row, stateStartedAt: now })
  await next.emit({ receivedAt: now })
  await tick(minute)
  assert.equal(next.sends().length, 1)
  await next.worker.deactivate()
  const delivered = await shared.get('resume.v2')
  lock.release()
  await flush()
  assert.deepEqual(await shared.get('resume.v2'), delivered)
})

for (const [agent, input, prose, quote] of [
  ['codex', '›', ['> Note'], banner],
  ['claude', '❯', ['> Note'], 'Claude usage limit reached'],
  ['antigravity', '>', ['✦ The message is:', '> Note'], 'Model quota limit exceeded'],
  ['codex', '›', ['› explain', '• The exact message is:', ''], '  ' + banner + '.'],
  ['claude', '❯', ['❯ explain', '⏺ The exact message is:'], '  You’ve hit your session limit · resets 4pm'],
  ['antigravity', '>', ['✦ The message is:'], '  Model quota limit exceeded'],
  ['antigravity', '>', ['> explain', 'The exact message is:'], '  Model quota limit exceeded'],
  ['codex', '›', ['› explain', '• The CLI prints:'], banner + '.'],
  ['codex', '›', ['› explain', 'This appears as', ...Array(15).fill('')], banner],
] as const) {
  test(agent + ' rejects offline quote after ' + prose.join(' '), async () => {
    const f = await setup()
    f.agents({ ...row, agent })
    f.lines(...prose, quote, input, '? for shortcuts')
    await f.emit()
    await tick(hour)
    assert.deepEqual(f.sends(), [])
  })
}

for (const [agent, input, line] of [
  ['codex', '›', '■ ' + banner + '.'],
  ['claude', '❯', '⎿ You’ve hit your session limit · resets 4pm'],
  ['antigravity', '>', 'Model quota limit exceeded'],
] as const) {
  test(agent + ' accepts a standalone banner after the latest prompt', async () => {
    const f = await setup()
    f.agents({ ...row, agent })
    f.lines('Earlier answer', input + ' continue', '', line, input, '? for shortcuts')
    await f.emit()
    await tick(hour)
    assert.equal(f.sends().length, 1)
  })
}

for (const scenario of ['restart', 'event eviction', 'equal timestamps']) {
  test('success prevents failure replay after ' + scenario, async () => {
    let f = await setup()
    await f.emit({ mainAgent: failure })
    if (scenario !== 'equal timestamps') await tick(5000)
    await f.emit({ receivedAt: now, mainAgent: { ...failure, outcome: 'success' } })
    if (scenario === 'restart') {
      await f.worker.deactivate()
      f = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
    } else if (scenario === 'event eviction') {
      await tick(1)
      for (let i = 0; i < 1024; i++)
        await f.emit({
          state: 'working',
          terminalId: 'other' + i,
          paneKey: 'p' + i,
          sessionId: 's' + i,
          receivedAt: now,
        })
    }
    await f.emit({ mainAgent: failure })
    await tick(minute)
    assert.deepEqual(f.sends(), [])
  })
}

test('a delayed success before an evicted stop cannot restore a spent retry', async () => {
  const settings = { maxRetriesPerTerminal: 1 }
  const f = await setup({ settings })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
  await f.worker.deactivate()
  const storage = JSON.parse(JSON.stringify(f.host.data().storage))
  for (let i = 1; i <= 1024; i++) storage['resume.v2'].consumed['other' + i] = start + i
  const next = await setup({ settings, storage })
  await next.emit({
    receivedAt: now,
    mainAgent: { ...failure, outcome: 'success', stateStartedAt: start - 5 * minute },
  })
  next.agents({ ...row, stateStartedAt: now })
  await next.emit({ receivedAt: now })
  await tick(minute)
  assert.deepEqual(next.sends(), [])
})

for (const timing of ['before', 'after']) {
  test('an independent replacement keeps a job queued ' + timing + ' a late refusal', async () => {
    const url = new URL('./worker.ts?' + timing, import.meta.url)
    const replacement: typeof import('./worker') = await import(url.href)
    assert.notEqual(replacement.default, activate)
    const refusal = gate(),
      snapshot = gate()
    const f = await setup()
    const shared = f.api.storage
    f.host.respond('terminal.sendText', { accepted: false })
    f.after(async (method) => {
      if (method === 'terminal.sendText') await refusal.wait
    })
    await f.emit()
    await tick(minute)
    assert.equal(f.sends().length, 1)
    await f.worker.deactivate()
    const next = await setup({ shared, module: replacement })
    if (timing === 'after') {
      f.read(() => snapshot.wait)
      refusal.release()
      await flush()
    }
    const other = { terminalId: 't2', paneKey: 'p2', sessionId: 'other' }
    next.agents({ ...row, ...other, stateStartedAt: now })
    await next.emit({ ...other, receivedAt: now })
    if (timing === 'before') refusal.release()
    snapshot.release()
    await flush()
    await next.worker.deactivate()
    const restored = await setup({ shared })
    restored.agents({ ...row, ...other, stateStartedAt: now })
    await tick(minute)
    assert.deepEqual(restored.sends(), [
      { terminalId: 't2', text: 'Continue from where you left off.', enter: true },
    ])
  })
}

test('a standalone banner that becomes a quote cannot authorize delivery', async () => {
  const f = await setup()
  await f.emit()
  f.lines('› explain', 'The CLI prints:', '', ...screen)
  await tick(minute)
  assert.deepEqual(f.sends(), [])
})

const waitingLogs = (f: Awaited<ReturnType<typeof setup>>) =>
  f.worker.logs.filter((line) => line.includes('Resume waiting for focus: codex'))
const activationLogs = (f: Awaited<ReturnType<typeof setup>>) =>
  f.worker.logs.filter((line) => line.includes('Activating workspace for resume: codex'))
function switchOnOpen(f: Awaited<ReturnType<typeof setup>>) {
  f.after(async (method) => {
    if (method === 'workspace.open') f.host.respond('workspace.readContext', focused)
  })
}
const away = { ...focused, workspaceId: 'other' }
const byTerminal = { ...away, terminals: [{ id: 't1' }] }
test('unfocused delivery waits without a debit until the terminal gains focus', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  f.host.respond('workspace.readContext', null)
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 0)
  assert.match(JSON.stringify(f.host.callsOf('statusBar.update').at(-1)), /waiting for focus/i)
  const state = f.host.data().storage['resume.v2']
  assert.ok(record(state) && Array.isArray(state.jobs) && state.jobs.length === 1)
  assert.deepEqual(state.budgets, [])
  assert.deepEqual(state.consumed, {})
  f.host.respond('workspace.readContext', byTerminal)
  await f.worker.emit('workspace.changed', { context: away })
  await tick(minute)
  assert.equal(f.sends().length, 0)
  await f.worker.emit('workspace.changed', { context: byTerminal })
  await tick(0)
  assert.equal(f.sends().length, 1)
})

const pro =
  'You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again at 6:48 PM.'
const claudeLimit = "You've hit your 5-hour limit · resets 3pm (Asia/Seoul) · out of usage credits"
for (const [agent, lines, wait] of [
  ['codex', [pro, '›', '32% used'], 228 * minute],
  ['claude', [claudeLimit, '✻ Crunched for 1m 12s', '❯', '⏵⏵ auto mode on (shift+tab to cycle)'], hour],
  ['antigravity', ['Quota exhausted', '>', 'Best-of-N mode: on'], minute],
] as const) {
  test(agent + ' real limit and footer', async () => {
    if (agent === 'claude') now = Date.parse('2026-02-03T14:00:00+09:00')
    const f = await setup()
    f.agents({ ...row, agent, stateStartedAt: now })
    f.lines(...lines)
    await f.emit({ receivedAt: now })
    await tick(wait - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

test('a uniquely reissued terminal receives the queued prompt', async () => {
  const f = await setup()
  await f.emit()
  f.agents({ ...row, terminalId: 'reissued' })
  await tick(minute)
  assert.deepEqual(f.launches(), [])
  assert.deepEqual(
    f.sends().map((s) => record(s) && s.terminalId),
    ['reissued'],
  )
})

for (const message of [
  'terminal is outside the active worktree',
  'no active worktree is available for terminal input',
]) {
  test('focus race refunds and waits after ' + message, async () => {
    const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
    f.after(async (method) => {
      if (method === 'terminal.sendText') throw Object.assign(Error(message), { code: 'action_failed' })
    })
    await f.emit()
    await tick(2 * minute)
    assert.equal(f.sends().length, 1)
    const state = f.host.data().storage['resume.v2']
    assert.ok(record(state) && Array.isArray(state.jobs) && state.jobs.length === 1)
    assert.deepEqual(state.budgets, [])
    assert.deepEqual(state.consumed, {})
    assert.equal(waitingLogs(f).length, 1)
    assert.equal(f.host.callsOf('notifications.show').length, 1)
    f.after(async () => {})
    await f.worker.emit('workspace.changed', { context: focused })
    await f.worker.emit('workspace.changed', { context: focused })
    await tick(0)
    assert.equal(f.sends().length, 2)
    await f.emit()
    await tick(minute)
    assert.equal(f.sends().length, 2)
  })
}

for (const code of [
  'capability_denied',
  'consent_required',
  'not_permitted',
  'invalid_params',
  'invalid_request',
  'unknown_method',
]) {
  test(code + ' releases the stop and budget', async () => {
    const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
    f.after(async (method) => {
      if (method === 'terminal.sendText') throw Object.assign(Error('private'), { code })
    })
    await f.emit()
    await tick(minute)
    assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
    assert.doesNotMatch(f.worker.logs.join(' '), /private|uncertain/)
    f.after(async () => {})
    await f.emit()
    await tick(0)
    assert.equal(f.sends().length, 2)
  })
}

for (const reason of ['deadline', 'shorter deadline', 'working', 'clear', 'draft', 'changed turn']) {
  test('parked job stops on ' + reason, async () => {
    const f = await setup({ settings: { maxWaitMinutes: 3, requireFocus: true } })
    f.host.respond('workspace.readContext', away)
    await f.emit()
    await tick(minute)
    if (reason === 'deadline') await tick(2 * minute)
    if (reason === 'shorter deadline') {
      await f.api.settings.set('maxWaitMinutes', 2)
      await tick(minute)
    }
    if (reason === 'working') await f.emit({ state: 'working', receivedAt: now })
    if (reason === 'clear') await f.worker.command('clear')
    if (reason === 'draft') f.lines(banner, '› my draft', '? for shortcuts')
    if (reason === 'changed turn') f.agents({ ...row, stateStartedAt: now })
    if (!['draft', 'changed turn'].includes(reason)) assert.equal(timers.size, 0)
    f.host.respond('workspace.readContext', focused)
    await f.worker.emit('workspace.changed', { context: focused })
    await tick(0)
    assert.deepEqual(f.sends(), [])
    assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
  })
}

test('restored job remaps before parking and persists the new identity', async () => {
  const first = await setup()
  await first.emit()
  await first.worker.deactivate()
  const f = await setup({
    settings: { requireFocus: true },
    storage: JSON.parse(JSON.stringify(first.host.data().storage)),
  })
  f.agents({ ...row, terminalId: null }, { ...row, terminalId: 'next' })
  f.host.respond('workspace.readContext', away)
  await tick(minute)
  const state = f.host.data().storage['resume.v2']
  assert.ok(record(state) && Array.isArray(state.jobs))
  assert.equal(state.jobs[0].terminalId, 'next')
  const context = { ...away, terminals: [{ id: 'next' }] }
  f.host.respond('workspace.readContext', context)
  await f.worker.emit('workspace.changed', { context })
  await tick(0)
  assert.deepEqual(f.sends(), [
    { terminalId: 'next', text: 'Continue from where you left off.', enter: true },
  ])
  assert.deepEqual(f.launches(), [])
})

for (const reason of ['ambiguous', 'reused', 'working', 'different banner', 'new turn']) {
  test('remap rejects ' + reason, async () => {
    const f = await setup()
    await f.emit()
    const other = { ...row, terminalId: 'other' }
    f.agents(other)
    if (reason === 'ambiguous') f.agents(other, { ...row, terminalId: 'third' })
    if (reason === 'reused') f.agents(other, { ...row, sessionId: 'stranger' })
    if (reason === 'working') f.agents({ ...other, state: 'working' })
    if (reason === 'different banner') f.lines(pro, '›', '? for shortcuts')
    if (reason === 'new turn') f.agents({ ...other, stateStartedAt: start + 2001 })
    await tick(2 * minute)
    assert.deepEqual(f.sends(), [])
    assert.deepEqual(f.launches(), [])
    if (reason === 'ambiguous') assert.match(f.worker.logs.join(' '), /multiple terminals/)
  })
}

for (const delta of [-2001, -2000, -1500, -1, 1, 1500, 2000, 2001]) {
  test('event and row timestamp delta ' + delta, async () => {
    const f = await setup()
    await tick(3000)
    await f.emit({ receivedAt: now, mainAgent: { ...failure, stateStartedAt: start + delta } })
    await tick(minute)
    assert.equal(f.sends().length, delta <= 2000 ? 1 : 0)
  })
}
for (const [late, sent] of [
  [2000, 1],
  [2001, 0],
] as const) {
  test('a row that went idle ' + late + 'ms after the event receipt', async () => {
    const f = await setup()
    await tick(50_000)
    f.agents({ ...row, stateStartedAt: start + 40_000 + late })
    await f.emit({ receivedAt: start + 40_000, mainAgent: failure })
    await tick(hour)
    assert.equal(f.sends().length, sent)
  })
}

function snapshot(age: number, usedPercent: number) {
  const codex = { status: 'ok', updatedAt: now - age, session: { usedPercent, resetsAt: start + 2 * hour } }
  return parseQuota({ ok: true, result: { rateLimits: { codex } } }, 'codex')
}

for (const [age, used, expected, queries] of [
  [120000, 100, 2, 1],
  [120001, 100, 1, 1],
  [120001, 70, 1, 2],
  [100, 70, 1, 2],
] as const) {
  test('quota age ' + age + ', usage ' + used + ' respects explicit reset', async () => {
    let calls = 0
    const f = await setup({
      lookup: async () => {
        calls++
        return snapshot(age, used)
      },
    })
    f.lines(banner + '. Try again at 4:00 PM.', '›', '? for shortcuts')
    await f.emit()
    assert.equal(calls, queries)
    await tick(expected * hour - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

test('fresh exhausted re-query controls timing', async () => {
  let calls = 0
  const f = await setup({ lookup: async () => snapshot(0, ++calls === 1 ? 80 : 100) })
  f.lines(banner + '. Try again at 4:00 PM.', '›', '? for shortcuts')
  await f.emit()
  assert.equal(calls, 2)
  await tick(2 * hour - 1)
  assert.equal(f.sends().length, 0)
  await tick(1)
  assert.equal(f.sends().length, 1)
})

const claudeVariants = [
  ...[
    'limit',
    'usage limit',
    'session limit',
    'fast limit',
    '5-hour limit',
    'Opus limit',
    'Sonnet limit',
    'monthly spend limit',
    'monthly limit',
    "channel's monthly spend limit",
    "org's monthly usage limit",
    "org's monthly spend limit",
    'monthly limit — raise it below, or it resets next month.',
  ].map((name) => "You've hit your " + name),
  'You’re out of usage credits.',
  "You're out of extra usage",
  'Your organization is out of usage credits.',
  'Credit balance too low',
]
for (const line of claudeVariants) {
  test('Claude credit and limit banners ' + line, async () => {
    const f = await setup()
    f.agents({ ...row, agent: 'claude' })
    f.lines(line, '❯', '⏵⏵ bypass permissions on')
    await f.emit()
    await tick(minute)
    assert.equal(f.sends().length, 1)
  })
}

for (const [suffix, footer] of [
  ['; resets 4pm', 'plan mode'],
  ['. It resets at 4:00 PM.', 'auto mode'],
  ['. Available again Feb 3, 2026 4:00 PM.', 'shift+tab'],
  [' · resets 4pm', '⏵⏵ accept edits on (shift+tab to cycle)'],
] as const) {
  test('Claude summaries and ' + suffix, async () => {
    const f = await setup()
    f.agents({ ...row, agent: 'claude' })
    f.lines(
      '❯ continue',
      'You’ve hit your Opus limit' + suffix,
      '✻ Crunched for 1m 12s',
      '✽ Worked for 5s',
      '✶ Thought for 2s',
      '────',
      '❯',
      '────',
      footer,
    )
    await f.emit()
    await tick(hour - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

for (const [index, lines] of [
  [pro],
  [pro.slice(0, 72), pro.slice(72)],
  [pro.slice(0, 60), pro.slice(60, 100), pro.slice(100)],
  [
    'You’ve hit your usage limit. Upgrade to Pro',
    '(https://chatgpt.com/explore/pro), visit',
    'https://chatgpt.com/settings/usage to purchase more credits or',
    'try again at 6:48 PM.',
  ],
  [banner + ' for gpt-5.5. Switch to another model now, or try again at 6:48 PM.'],
  [
    banner +
      '. Upgrade to Plus to continue using Codex (https://chatgpt.com/explore/plus), or try again at 6:48 PM.',
  ],
  [banner + '. Visit https://chatgpt.com/settings/usage to purchase more credits or try again at 6:48 PM.'],
  [banner + '. To get more access now, send a request to your admin or try again at 6:48 PM.'],
  [banner + '. Try again at Feb 3, 2026 6:48 PM.'],
].entries()) {
  test('Codex offer ' + index + ' survives a reflow', async () => {
    const f = await setup()
    f.lines('› continue', ...lines, '›', '32% used')
    await f.emit()
    if (index < 4) f.lines('› continue', pro, '›', '68% context left')
    await tick(228 * minute - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

test('Codex goal limit uses fallback timing', async () => {
  const f = await setup()
  f.lines('Goal hit usage limits (/goal resume)', '›', '? for shortcuts')
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
})

for (const [line, footer] of [
  ["You've reached your quota limit.", 'Plan mode: enabled'],
  ['You’ve reached your quota limit. Resets in 1m.', 'Accept-edits mode: on'],
  ["You've reached your Claude Opus 5.5 quota limit.", 'Auto mode: on'],
  ['You’ve reached your Gemini 3 Pro quota limit. Resets in 1m.', 'Best-of-N mode: on'],
  ['Quota limit reached', '(shift+tab to cycle)'],
  ['Quota exhausted', '? for shortcuts'],
] as const) {
  test('Antigravity ' + footer, async () => {
    const f = await setup()
    f.agents({ ...row, agent: 'antigravity' })
    f.lines(line, '>', footer)
    await f.emit()
    await tick(minute)
    assert.equal(f.sends().length, 1)
  })
}

for (const [agent, lines] of [
  ['claude', ['Server is temporarily limiting requests (not your usage limit)', '❯', 'auto mode']],
  ['claude', ['⏺ Example:', claudeLimit, '✻ Crunched for 1m 12s', '❯', 'auto mode']],
  ['claude', [banner, '✻ This is an example.', '❯', 'auto mode']],
  ['claude', [banner, ...Array(4).fill('✻ Crunched for 1m 12s'), '❯', 'auto mode']],
  ['claude', [banner, '❯ draft', '  ❯', 'bypass permissions']],
  ['codex', ['Input disabled', pro, '›', '32% used']],
  ['codex', [pro, '›', 'gpt-5 · Input disabled']],
  ['codex', ['• Example:', pro.slice(0, 72), pro.slice(72), '›', '32% used']],
  ['codex', ['> ' + pro, '›', '32% used']],
  ['codex', [pro, '› typed', '  second line', '›', '32% used']],
  ['codex', [pro, '›', '❯', '32% used']],
  ['antigravity', ['✦ Example:', '> Note', 'Quota exhausted', '>', 'Auto mode']],
  ['antigravity', ['Quota exhausted', '>', 'Auto mode: Allow command?']],
] as const) {
  test('unsafe screen even with exhausted quota ' + lines.join(' / '), async () => {
    const f = await setup({ lookup: async () => ({ kind: 'verified-exhausted', reset: null }) })
    f.agents({ ...row, agent })
    f.lines(...lines)
    await f.emit()
    await tick(6 * hour)
    assert.deepEqual(f.sends(), [])
  })
}

test('focus arriving during readContext is rechecked without a second event', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  f.host.respond('workspace.readContext', away)
  const lock = gate()
  f.after(async (method) => {
    if (method === 'workspace.readContext') await lock.wait
  })
  await f.emit()
  await tick(minute)
  f.host.respond('workspace.readContext', focused)
  await f.worker.emit('workspace.changed', { context: focused })
  lock.release()
  await tick(0)
  assert.equal(f.sends().length, 1)
})

test('a due resume activates its workspace once and then sends', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  switchOnOpen(f)
  await f.emit()
  await tick(minute - 1)
  assert.deepEqual(f.host.callsOf('workspace.open'), [])
  await tick(501)
  assert.deepEqual(f.host.callsOf('workspace.open'), [{ workspaceId: 'listed' }])
  assert.equal(f.sends().length, 1)
  assert.equal(activationLogs(f).length, 1)
  assert.deepEqual(waitingLogs(f), [])
  assert.deepEqual(f.host.callsOf('notifications.show'), [])
})

test('a focused workspace is not activated again', async () => {
  const f = await setup()
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
  assert.deepEqual(f.host.callsOf('workspace.open'), [])
  assert.deepEqual(activationLogs(f), [])
})

test('the prompt waits until the activated workspace is in view', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  await f.emit()
  await tick(minute + 1000)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  assert.equal(f.sends().length, 0)
  f.host.respond('workspace.readContext', focused)
  await tick(500)
  assert.equal(f.sends().length, 1)
})

test('a restart during activation keeps the job', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  await f.emit()
  await tick(minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  await f.worker.deactivate()
  const next = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
  await tick(0)
  assert.equal(next.sends().length, 1)
  assert.deepEqual(f.sends(), [])
})

for (const reason of ['refused', 'ignored'] as const) {
  test('an activation that is ' + reason + ' parks the job until focus', async () => {
    const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
    f.host.respond('workspace.readContext', away)
    if (reason === 'refused')
      f.after(async (method) => {
        if (method === 'workspace.open') throw Object.assign(Error('no window'), { code: 'unavailable' })
      })
    await f.emit()
    await tick(2 * minute)
    assert.equal(f.host.callsOf('workspace.open').length, 1)
    assert.equal(f.sends().length, 0)
    assert.equal(waitingLogs(f).length, 1)
    assert.equal(f.host.callsOf('notifications.show').length, 1)
    const state = f.host.data().storage['resume.v2']
    assert.ok(record(state) && Array.isArray(state.jobs) && state.jobs.length === 1)
    assert.deepEqual(state.budgets, [])
    f.host.respond('workspace.readContext', focused)
    await f.worker.emit('workspace.changed', { context: focused })
    await tick(0)
    assert.equal(f.sends().length, 1)
  })
}

for (const change of ['draft', 'session'] as const) {
  test('a changed ' + change + ' never activates a workspace', async () => {
    const f = await setup()
    f.host.respond('workspace.readContext', away)
    await f.emit()
    if (change === 'draft') f.lines(banner, '› my draft', '? for shortcuts')
    else f.agents({ ...row, sessionId: 'other' })
    await tick(minute)
    assert.deepEqual(f.host.callsOf('workspace.open'), [])
    assert.deepEqual(f.sends(), [])
  })
  test('a ' + change + ' changed during activation prevents the send', async () => {
    const f = await setup()
    f.host.respond('workspace.readContext', away)
    f.after(async (method) => {
      if (method !== 'workspace.open') return
      f.host.respond('workspace.readContext', focused)
      if (change === 'draft') f.lines(banner, '› my draft', '? for shortcuts')
      else f.agents({ ...row, sessionId: 'other' })
    })
    await f.emit()
    await tick(2 * minute)
    assert.equal(f.host.callsOf('workspace.open').length, 1)
    assert.deepEqual(f.sends(), [])
  })
}

test('resumes due together in two workspaces take turns', async () => {
  const f = await setup()
  const rows = [
    { ...row, terminalId: 'a', sessionId: 'sa' },
    { ...row, terminalId: 'b', sessionId: 'sb' },
  ]
  f.host.respond('workspace.readContext', away)
  f.host.respond('workspace.list', {
    workspaces: ['a', 'b'].map((id) => ({
      id,
      path: '/' + id,
      hostId: 'local',
      kind: 'folder',
      name: id,
      branch: null,
    })),
    truncated: false,
  })
  f.agents(...rows)
  let view = ''
  const sent: string[] = []
  f.after(async (method) => {
    if (method === 'workspace.open') {
      const call = f.host.callsOf('workspace.open').at(-1)
      assert.ok(record(call))
      setTimeout(() => {
        view = String(call.workspaceId)
        f.host.respond('workspace.readContext', { ...focused, workspaceId: view })
      }, 700)
    }
    if (method === 'terminal.sendText') {
      const call = f.sends().at(-1)
      assert.ok(record(call))
      sent.push(call.terminalId + ' in ' + view)
    }
  })
  for (const { terminalId, sessionId } of rows)
    await f.emit({ terminalId, sessionId, paneKey: terminalId, workspaceListId: terminalId })
  await tick(2 * minute)
  assert.deepEqual(sent, ['a in a', 'b in b'])
  assert.equal(f.host.callsOf('workspace.open').length, 2)
  assert.deepEqual(waitingLogs(f), [])
})

test('a terminal reissued during activation receives the prompt', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  f.after(async (method) => {
    if (method !== 'workspace.open') return
    f.agents({ ...row, terminalId: 'reissued' })
    f.host.respond('workspace.readContext', focused)
  })
  await f.emit()
  await tick(2 * minute)
  assert.deepEqual(
    f.sends().map((s) => record(s) && s.terminalId),
    ['reissued'],
  )
})

test('the idle event of a reopened session does not cancel its activation', async () => {
  const f = await setup()
  await f.emit()
  f.agents()
  f.host.respond('workspace.readContext', away)
  f.after(async (method) => {
    if (method === 'agent.resume') f.agents({ ...row, terminalId: 'new', stateStartedAt: now })
  })
  await tick(minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  await f.emit({ terminalId: 'new', paneKey: 'new', receivedAt: now })
  f.host.respond('workspace.readContext', focused)
  await tick(500)
  assert.equal(f.launches().length, 1)
  assert.deepEqual(
    f.sends().map((s) => record(s) && s.terminalId),
    ['new'],
  )
})

test('a failed focus reading during activation does not drop the job', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  let opened = false
  f.after(async (method) => {
    if (method === 'workspace.open') opened = true
    if (method === 'workspace.readContext' && opened) throw Error('unavailable')
  })
  await f.emit()
  await tick(minute + 1000)
  assert.equal(f.sends().length, 0)
  f.after(async () => {})
  f.host.respond('workspace.readContext', focused)
  await tick(500)
  assert.equal(f.sends().length, 1)
})

test('leaving the activated workspace parks the job without activating it again', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  f.after(async (method) => {
    if (method === 'workspace.open') f.host.respond('workspace.readContext', focused)
    if (method !== 'terminal.sendText') return
    f.host.respond('workspace.readContext', away)
    throw Object.assign(Error('terminal is outside the active worktree'), { code: 'action_failed' })
  })
  await f.emit()
  await tick(2 * minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  assert.equal(f.sends().length, 1)
  assert.equal(waitingLogs(f).length, 1)
})

test('turning requireFocus off during a focus check still delivers', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  f.host.respond('workspace.readContext', away)
  const lock = gate()
  f.after(async (method) => {
    if (method === 'workspace.readContext') await lock.wait
  })
  await f.emit()
  await tick(minute)
  await f.api.settings.set('requireFocus', false)
  await tick(0)
  switchOnOpen(f)
  lock.release()
  await tick(500)
  assert.equal(f.sends().length, 1)
})

test('repeated idle events do not activate or announce a parked job again', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  await f.emit()
  await tick(2 * minute)
  for (let n = 0; n < 3; n++) {
    await f.emit({ receivedAt: now })
    await tick(minute)
  }
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  assert.equal(waitingLogs(f).length, 1)
  assert.equal(f.host.callsOf('notifications.show').length, 1)
  f.host.respond('workspace.readContext', focused)
  await f.worker.emit('workspace.changed', { context: focused })
  await tick(0)
  assert.equal(f.sends().length, 1)
})

test('a setting changed during activation does not drop the job', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  await f.emit()
  await tick(minute)
  await f.api.settings.set('bufferSeconds', 1)
  await tick(0)
  f.host.respond('workspace.readContext', focused)
  await tick(500)
  assert.equal(f.sends().length, 1)
})

test('turning requireFocus on stops an activation that is still queued', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', away)
  f.agents(row, { ...row, terminalId: 't2', sessionId: 's2' })
  await f.emit()
  await f.emit({ terminalId: 't2', sessionId: 's2', paneKey: 'p2' })
  await tick(minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  await f.api.settings.set('requireFocus', true)
  await tick(minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  assert.equal(waitingLogs(f).length, 2)
})

test('a stuck activation does not delay a resume that is already in view', async () => {
  const f = await setup()
  f.host.respond('workspace.readContext', byTerminal)
  f.agents({ ...row, terminalId: 't2', sessionId: 's2' }, row)
  f.after((method) => (method === 'workspace.open' ? new Promise(() => {}) : Promise.resolve()))
  await f.emit({ terminalId: 't2', sessionId: 's2', paneKey: 'p2' })
  await f.emit()
  await tick(minute)
  assert.equal(f.host.callsOf('workspace.open').length, 1)
  assert.deepEqual(
    f.sends().map((s) => record(s) && s.terminalId),
    ['t1'],
  )
})

test('requireFocus announces a parked job once and delivers on focus', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  f.host.respond('workspace.readContext', away)
  await f.emit()
  await tick(minute)
  await f.api.settings.set('bufferSeconds', 1)
  await tick(0)
  await f.worker.emit('workspace.changed', { context: focused })
  await tick(0)
  assert.equal(f.sends().length, 0)
  assert.equal(waitingLogs(f).length, 1)
  assert.equal(f.host.callsOf('notifications.show').length, 1)
  f.host.respond('workspace.readContext', focused)
  await f.worker.emit('workspace.changed', { context: focused })
  await tick(0)
  assert.equal(f.sends().length, 1)
  assert.equal(waitingLogs(f).length, 1)
  assert.equal(f.host.callsOf('notifications.show').length, 1)
  assert.deepEqual(f.host.callsOf('workspace.open'), [])
  assert.deepEqual(activationLogs(f), [])
})

test('turning requireFocus off delivers a parked job', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  f.host.respond('workspace.readContext', away)
  switchOnOpen(f)
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 0)
  await f.api.settings.set('requireFocus', false)
  await tick(500)
  assert.equal(f.sends().length, 1)
})

for (const requireFocus of [false, true]) {
  test('a restart recovers a parked job with requireFocus ' + requireFocus, async () => {
    const f = await setup({ settings: { requireFocus: true } })
    f.host.respond('workspace.readContext', away)
    await f.emit()
    await tick(minute)
    await f.worker.deactivate()
    const next = await setup({
      settings: { requireFocus },
      storage: JSON.parse(JSON.stringify(f.host.data().storage)),
      context: away,
    })
    await tick(0)
    assert.equal(next.sends().length, 0)
    assert.equal(next.host.callsOf('workspace.open').length, requireFocus ? 0 : 1)
    assert.equal(waitingLogs(next).length, requireFocus ? 1 : 0)
    assert.equal(next.host.callsOf('notifications.show').length, requireFocus ? 1 : 0)
    next.host.respond('workspace.readContext', focused)
    await next.worker.emit('workspace.changed', { context: focused })
    await tick(500)
    assert.equal(next.sends().length, 1)
    assert.deepEqual(f.sends(), [])
  })
}

test('a slightly later row stamp can follow the event receipt without extending the deadline', async () => {
  const f = await setup({ settings: { maxWaitMinutes: 2, requireFocus: true } })
  await tick(1500)
  f.agents({ ...row, stateStartedAt: now })
  f.host.respond('workspace.readContext', away)
  await f.emit({ mainAgent: failure })
  await tick(minute)
  assert.match(JSON.stringify(f.host.callsOf('statusBar.update').at(-1)), /waiting for focus/i)
  await tick(minute - 1500)
  assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
})

test('losing focus during the provisional write restores the stop without attempting input', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  await f.emit()
  f.write(async (state) => {
    if (record(state) && Array.isArray(state.budgets) && state.budgets.length)
      f.host.respond('workspace.readContext', away)
  })
  await tick(minute)
  assert.equal(f.sends().length, 0)
  const state = f.host.data().storage['resume.v2']
  assert.ok(record(state) && Array.isArray(state.jobs) && state.jobs.length === 1)
  assert.deepEqual(state.budgets, [])
  assert.deepEqual(state.consumed, {})
  f.write(async () => {})
  f.host.respond('workspace.readContext', focused)
  await f.worker.emit('workspace.changed', { context: focused })
  await tick(0)
  assert.equal(f.sends().length, 1)
})

test('a stale reading below the limit does not authorize a banner without a reset', async () => {
  const f = await setup({ lookup: async () => snapshot(120001, 60) })
  await f.emit()
  await tick(hour)
  assert.deepEqual(f.sends(), [])
})

test('a same-stop cancellation with a slightly earlier event stamp clears a parked job', async () => {
  const f = await setup({ settings: { requireFocus: true } })
  const mainAgent = { ...failure, stateStartedAt: start - 100 }
  f.host.respond('workspace.readContext', away)
  await f.emit({ mainAgent })
  await tick(minute)
  await f.emit({ receivedAt: now, mainAgent: { ...mainAgent, outcome: 'cancellation' } })
  f.host.respond('workspace.readContext', focused)
  await f.worker.emit('workspace.changed', { context: focused })
  await tick(0)
  assert.deepEqual(f.sends(), [])
  assert.equal(timers.size, 0)
})

const frame = '─'.repeat(40)
const auto = '  ⏵⏵ auto mode on (shift+tab to cycle)'
const status = '  Opus 5.5 (medium) | v8 | ctx ███░░░░░░░ 26% | 5h ████████░░ 78% | 7d ████████░░ 78%'
const claudeIdle = ['', frame, '❯\u00a0', frame, status, auto + ' · ← for agents']
const codexIdle = ['', '› Ask Codex to do anything', '', '  gpt-5.6-luna max fast · weekly 100% left']
const claudeStop = "  ⎿  You've hit your 5-hour limit · resets 4pm · out of usage credits"
const codexStop = '■ ' + banner + '. Try again at 4:00 PM.'
const codexTool = ['› continue', '', '• Ran npm test', '  └ ok', '']
const claudeTool = ['❯ continue', '', '⏺ Bash(npm test)', '  ⎿  ok', '']
const agyIdle = ['>', '? for shortcuts']
const exhausted: Quota = { kind: 'verified-exhausted', reset: null }
const available: Quota = { kind: 'verified-available' }

type Screen = readonly [name: string, agent: string, lines: readonly string[]]
const agentsFooter = '  ← for agents · ? for shortcuts'
const warningsFooter = agentsFooter + '                 ⚠ 4 warnings · f2 to view'
const modelStatus =
  '  GPT-6.3 Astra medium · project · main · Context 23% used · 5h 73% left · weekly 75% left · Main [default]'
const configuredIdle = ['', '› Ask Codex to do anything', modelStatus]
const started = '• Started `/root/correctness`'

for (const [reason, lines] of [
  ['footer_unrecognized', [codexStop, '›', 'private-data']],
  ['quoted_banner', ['• Started `/root/private-data` as an example:', codexStop, ...codexIdle]],
  ['quota_unconfirmed', ['• private-data', '', codexStop, ...codexIdle]],
] as const) {
  test('logs only the provider and skip reason once for ' + reason, async () => {
    const f = await setup()
    f.lines(...lines)
    await f.emit()
    await f.emit()
    const message = 'Resume skipped: codex ' + reason
    assert.deepEqual(f.worker.logs, [message])
    await tick(minute)
    await f.emit()
    assert.deepEqual(f.worker.logs, [message, message])
    await tick(hour)
    assert.deepEqual(f.sends(), [])
  })
}

const completed = '• Completed `/root/maid_art`'
const collapsedRan =
  "    ▸ Ran p=~/.codex/plugins/cache/pstack-claude/pstack/1.0.2/skills; v=.claude/skills/verify; d=/tmp/maid.3QnGpD; python3 - <<'PY' …"
const collapsedTools = [
  collapsedRan,
  '    ▸ 5 tool calls · Viewed image /tmp/christmas.png',
  '    ▸ Ran 2 commands',
  "    ⌕ 3 tool calls · Searched for 'MIT' in https://github.com/colyseus/schema",
]
const warning = '⚠ Heads up, you have less than 5% of your 5h limit left. Run /status for a breakdown.'
const wrappedWarning = [
  '⚠ Heads up, you have less than 5% of your',
  '  5h limit left. Run /status for a',
  '  breakdown.',
]
const incident = [
  '• Interacted with `/root/maid_window`',
  completed,
  collapsedRan,
  '■ You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again at Dec 25th, 2026 2:14 AM.',
  '› Ask Codex to do anything',
  '  GPT-6.3 Astra medium · arcade-new-games · feat/arcade-new-games · Context 70% used · 5h 0% left · weekly 57% left · Main [default]',
  '  ← for agents · ? for shortcuts' + ' '.repeat(213) + '⚠ 5 warnings · f2 to view',
]
const incidentReset = new Date(2026, 11, 25, 2, 14).getTime()

test('detects the Codex limit below a collapsed tool call on 2026-12-24', () => {
  const limit = detect('codex', incident, new Date(2026, 11, 24, 22, 7).getTime())
  assert.ok(typeof limit !== 'string', String(limit))
  assert.equal(limit.strong, true)
  assert.equal(limit.reset, incidentReset)
})
test('resumes the 2026-12-24 stop whose subagents finished 43 seconds after the main agent', async () => {
  const stoppedAt = new Date(2026, 11, 24, 22, 6, 7, 100).getTime()
  now = stoppedAt + 43_072
  const f = await setup()
  f.agents({ ...row, stateStartedAt: now })
  f.lines(...incident)
  await f.emit({ receivedAt: now, mainAgent: { ...failure, stateStartedAt: stoppedAt } })
  await tick(incidentReset - now - 1)
  assert.deepEqual(f.sends(), [])
  await tick(1)
  assert.equal(f.sends().length, 1)
  await f.emit({ receivedAt: now, mainAgent: { ...failure, stateStartedAt: stoppedAt } })
  await tick(hour)
  assert.equal(f.sends().length, 1)
})

for (const [name, emit, mainAgent] of [
  ['without a main agent', 'emitFailed', undefined],
  ['with a done main agent', 'emitFailed', failure],
  ['with a failed main agent', 'emitFailed', { ...failure, state: 'failed' as Event['state'] }],
  ['from a done event', 'emit', failure],
] as const) {
  test('a failed row resumes once ' + name, async () => {
    const f = await setup()
    f.failRow()
    await f[emit]({ mainAgent })
    await tick(minute)
    assert.equal(f.sends().length, 1)
    await f[emit]({ mainAgent, receivedAt: now })
    await tick(minute)
    assert.equal(f.sends().length, 1)
  })
}
for (const outcome of ['success', 'cancellation', 'superseded', 'interruption'] as const) {
  test('a failed state with outcome ' + outcome + ' never schedules', async () => {
    const f = await setup()
    f.failRow()
    await f.emitFailed({ mainAgent: { ...failure, outcome } })
    await tick(hour)
    assert.deepEqual(f.sends(), [])
  })
}
for (const [state, sent] of [
  ['failed', 1],
  ['done', 1],
  ['working', 0],
] as const) {
  test('a failed stop with a blank first screen rereads a ' + state + ' row', async () => {
    const f = await setup()
    f.failRow()
    f.lines(' ')
    const stop = f.emitFailed()
    await tick(100)
    if (state !== 'failed') f.agents({ ...row, state })
    f.lines(...screen)
    await tick(200)
    await stop
    f.failRow()
    await tick(minute)
    assert.equal(f.sends().length, sent)
  })
  test('a failed stop that is ' + state + ' at the final check', async () => {
    const f = await setup()
    f.failRow()
    await f.emitFailed()
    let reads = 0
    f.after(async (method) => {
      if (method === 'terminal.read' && ++reads === 2 && state !== 'failed') f.agents({ ...row, state })
    })
    await tick(minute)
    assert.equal(f.sends().length, sent)
  })
}
test('a failed stop resumes in a reopened terminal that reports failed', async () => {
  const f = await setup()
  f.failRow()
  await f.emitFailed()
  f.agents()
  await tick(minute)
  assert.equal(f.launches().length, 1)
  f.failRow({ terminalId: 'new', stateStartedAt: now })
  await tick(1000)
  assert.deepEqual(f.sends(), [{ terminalId: 'new', text: 'Continue from where you left off.', enter: true }])
})

test('a warning does not hide which tool call came before the stop', () => {
  const fingerprint = (tool: string) => {
    const limit = detect('codex', ['• Ran ' + tool, '  └ ok', warning, codexStop, ...codexIdle], start)
    assert.ok(typeof limit !== 'string', String(limit))
    return limit.fingerprint
  }
  assert.equal(fingerprint('npm test'), fingerprint('npm test'))
  assert.notEqual(fingerprint('npm test'), fingerprint('npm run build'))
})

const genuine: Screen[] = [
  ...[
    [warning],
    wrappedWarning,
    [warning.replace('5%', '25%'), warning],
    [warning.replace('5h', 'weekly')],
    ['', warning, ''],
  ].flatMap((rows): Screen[] => [
    ['Codex warning at the top ' + rows.join('|'), 'codex', [...rows, codexStop, ...codexIdle]],
    ['Codex warning after a prompt ' + rows.join('|'), 'codex', ['› go', ...rows, codexStop, ...codexIdle]],
    [
      'Codex warning after an expanded tool ' + rows.join('|'),
      'codex',
      ['› go', '', '• Ran npm test', '  └ ok', ...rows, codexStop, ...codexIdle],
    ],
    ...collapsedTools.map((tool): Screen => [
      'Codex warning after' + tool + rows.join('|'),
      'codex',
      ['• I will run the tests.', tool, ...rows, codexStop, ...codexIdle],
    ]),
  ]),
  ['Codex warning after a subagent', 'codex', ['› go', completed, warning, codexStop, ...codexIdle]],
  ...collapsedTools.flatMap((tool): Screen[] => [
    ['Codex collapsed tool at the top' + tool, 'codex', [tool, codexStop, ...codexIdle]],
    ['Codex collapsed tool after a prompt' + tool, 'codex', ['› go', tool, codexStop, ...codexIdle]],
    ['Codex collapsed tool after a subagent' + tool, 'codex', [completed, tool, codexStop, ...codexIdle]],
    ['Codex subagent after a collapsed tool' + tool, 'codex', [tool, completed, codexStop, ...codexIdle]],
    [
      'Codex collapsed tool after assistant text' + tool,
      'codex',
      ['› go', '• I will run the tests.', tool, codexStop, ...codexIdle],
    ],
    [
      'Codex collapsed tool and a blank row' + tool,
      'codex',
      ['› go', '', '• I will run the tests.', '', tool, '', codexStop, ...codexIdle],
    ],
  ]),
  ['Codex bare prompt and status', 'codex', [codexStop, '›', modelStatus, agentsFooter]],
  ['Codex status and agents', 'codex', [codexStop, ...configuredIdle, agentsFooter]],
  ['Codex padded status and agents', 'codex', [codexStop, ...codexIdle, agentsFooter]],
  [
    'Codex status and one warning',
    'codex',
    [codexStop, ...configuredIdle, agentsFooter + '                                   ⚠ 1 warning · f2 to view'],
  ],
  [
    'Codex subagent with status and warnings',
    'codex',
    ['› go', '', started, codexStop, ...configuredIdle, warningsFooter],
  ],
  ['Codex agents footer', 'codex', [codexStop, '›', agentsFooter]],
  ['Codex agents footer with warnings', 'codex', [codexStop, '›', '', warningsFooter]],
  ['Codex subagent and warnings', 'codex', ['› go', '', started, codexStop, '', '›', '', warningsFooter]],
  ...['Started', 'Interacted with', 'Completed', 'Interrupted'].map((action): Screen => [
    'Codex subagent ' + action,
    'codex',
    ['• ' + action + ' `/root/correctness`', codexStop, ...codexIdle],
  ]),
  ['Claude stop after a tool call', 'claude', [...claudeTool, claudeStop, ...claudeIdle]],
  [
    'Claude stop after a collapsed tool call',
    'claude',
    ['❯ continue', '', '⏺ Read 3 files (ctrl+o to expand)', '', claudeStop, ...claudeIdle],
  ],
  [
    'Claude stop after tool output that looks like a shell or approval',
    'claude',
    [
      '⏺ Bash(cat notes.md)',
      '  ⎿  Do you want to approve?',
      '     # Title',
      '     $ ls',
      '',
      claudeStop,
      ...claudeIdle,
    ],
  ],
  [
    'Claude stop after a wrapped prompt',
    'claude',
    ['❯ update the parser so that it', '  handles wrapped rows', claudeStop, ...claudeIdle],
  ],
  [
    'Claude stop after a prompt with paragraphs',
    'claude',
    ['❯ update the parser', '', '  keep the tests', '', claudeStop, ...claudeIdle],
  ],
  ['Codex stop after a tool call', 'codex', [...codexTool, codexStop, ...codexIdle]],
  [
    'Codex stop after an edit',
    'codex',
    ['› continue', '', '• Edited src/a.ts (+1 -1)', '    1 -a', '    1 +b', '', codexStop, ...codexIdle],
  ],
  [
    'Codex stop after a wrapped prompt',
    'codex',
    ['› update the parser so that it', '  handles wrapped rows', '', codexStop, ...codexIdle],
  ],
  [
    'Antigravity stop after a wrapped prompt',
    'antigravity',
    [
      '> update the parser so that it',
      '  handles wrapped rows',
      '',
      'Quota exhausted. Resets at 4pm',
      ...agyIdle,
    ],
  ],
  ...['› Ask a follow-up question', '› Ask Codex to do anything', '›'].flatMap((input) =>
    ['  ? for shortcuts    89% context left', '  gpt-5.6-luna max fast · weekly 100% left', '  11% used'].map(
      (footer): Screen => [
        'Codex idle ' + input + footer,
        'codex',
        ['› go', '', codexStop, '', input, '', footer],
      ],
    ),
  ),
  ...[
    auto,
    '  ⏵⏵ accept edits on (shift+tab to cycle)',
    '  ⏵⏵ bypass permissions on (shift+tab to cycle)',
    '  ⏸ plan mode on (shift+tab to cycle)',
    '  ? for shortcuts',
  ].flatMap((footer) =>
    [footer, footer + ' · ← for agents'].flatMap((hinted) =>
      [[], [status]].map((middle): Screen => [
        'Claude idle ' + middle.length + hinted,
        'claude',
        ['❯ go', claudeStop, '', frame, '❯', frame, ...middle, hinted],
      ]),
    ),
  ),
  ...[
    '  Opus 5.5 | $0.12 | 1.5% used',
    '  Opus 5.5 | tui-auto-resume | fix/confirm-dialog | 5h 78%',
    '  me@host:~/repo · PR #12',
  ].map((middle): Screen => [
    'Claude status ' + middle,
    'claude',
    ['❯ go', claudeStop, '', frame, '❯', frame, middle, auto],
  ]),
  ...['✻ Crunched for 10s · done Saturday, Nov 7 at 1:38 PM', '✻ Sautéed for 10s'].map((summary): Screen => [
    'Claude summary ' + summary,
    'claude',
    [...claudeTool, claudeStop, '', summary, ...claudeIdle],
  ]),
  [
    'Claude wrapped banner',
    'claude',
    [...claudeTool, claudeStop.replace(' credits', ''), '     credits', '', '✻ Baked for 3s', ...claudeIdle],
  ],
  [
    'Claude banner wrapped before its reset',
    'claude',
    ['❯ go', "  ⎿  You've hit your 5-hour limit ·", '     resets 4pm · out of usage credits', ...claudeIdle],
  ],
]
for (const [name, agent, lines] of genuine) {
  test('resumes offline at the reset: ' + name, async () => {
    const f = await setup()
    f.agents({ ...row, agent })
    f.lines(...lines)
    await f.emit()
    await tick(hour - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

const codexQuote = '  ' + banner + '. Try again at 4:00 PM.'
const codexQuotes: Screen[] = [
  ...[[warning], wrappedWarning].flatMap((rows): Screen[] => [
    [
      'Codex prose above a warning ' + rows.length,
      'codex',
      ['• The exact message is:', ...rows, codexStop, ...codexIdle],
    ],
    [
      'Codex indented warning and banner ' + rows.length,
      'codex',
      ['• Example:', ...rows.map((line) => '  ' + line), '  ' + codexStop, ...codexIdle],
    ],
    [
      'Codex indented warning above a marked banner ' + rows.length,
      'codex',
      ['• Example:', ...rows.map((line) => '  ' + line), codexStop, ...codexIdle],
    ],
    [
      'Codex tool output with a warning ' + rows.length,
      'codex',
      ['• Ran cat log', '  └ first', ...rows.map((line) => '    ' + line), '    ' + codexStop, ...codexIdle],
    ],
    ['Codex warning above an unmarked quote ' + rows.length, 'codex', [...rows, codexQuote, ...codexIdle]],
    [
      'Codex warning above a flush unmarked quote ' + rows.length,
      'codex',
      [...rows, codexQuote.trim(), ...codexIdle],
    ],
    [
      'Codex prose between a warning and the banner ' + rows.length,
      'codex',
      [...rows, '• The exact message is:', codexStop, ...codexIdle],
    ],
    [
      'Codex pasted warning ' + rows.length,
      'codex',
      ['› explain', ...rows.map((line) => '  ' + line), '  ' + codexStop, ...codexIdle],
    ],
  ]),
  ...[
    '• ' + warning,
    '> ' + warning,
    warning + ' This is an example:',
    warning.replace(' Run /status for a breakdown.', ''),
    '⚠ The exact message is:',
  ].map((line): Screen => ['Codex near warning ' + line, 'codex', [line, codexStop, ...codexIdle]]),
  ...collapsedTools.flatMap((tool): Screen[] => [
    ['Codex unmarked quote below' + tool, 'codex', [tool, codexQuote, ...codexIdle]],
    ['Codex flush unmarked quote below' + tool, 'codex', [tool, '', codexQuote.trim(), ...codexIdle]],
    ['Codex tool output below' + tool, 'codex', [tool, '    ' + codexStop, ...codexIdle]],
    ['Codex prose after' + tool, 'codex', [tool, '• The exact message is:', codexStop, ...codexIdle]],
    [
      'Codex prose that quotes the marker after' + tool,
      'codex',
      [tool, '• The exact message is:', '', '  ' + codexStop, ...codexIdle],
    ],
    ['Codex prompt that pastes' + tool, 'codex', ['› explain', tool, '  ' + codexStop, ...codexIdle]],
  ]),
  ['Codex flush text with a tool glyph', 'codex', ['▸ Ran 2 commands', codexStop, ...codexIdle]],
]
for (const [name, , lines] of codexQuotes) {
  test('classifies as quoted: ' + name, () => {
    assert.equal(detect('codex', [...lines], start), 'quoted_banner')
  })
}
const quoted: Screen[] = [
  ...codexQuotes,
  [
    'Codex quoted block with status',
    'codex',
    ['• Example:', started, codexStop, ...configuredIdle, warningsFooter],
  ],
  ...['› typed', '› Ask Codex to do anything ', '$ echo', 'Allow command?'].map((input): Screen => [
    'Codex non-idle prompt above status ' + input,
    'codex',
    [codexStop, input, modelStatus, agentsFooter],
  ]),
  ...[
    '$ echo',
    '› typed',
    'Confirm?',
    'gpt-6 · continue writing',
    'gpt-6 · › typed',
    'gpt-6 · Confirm?',
    'gpt-6 · # shell',
    'gpt-6 · > shell',
    'gpt-6 · repo# echo',
    'gpt-6 · C:\\work> dir',
    '? for shortcuts',
    '23% used',
  ].map((line): Screen => ['Codex invalid status ' + line, 'codex', [codexStop, '›', line, warningsFooter]]),
  ['Codex quoted status block', 'codex', ['• Example:', started, codexStop, ...codexIdle]],
  ['Codex subagent prose', 'codex', [started + ' as an example:', codexStop, ...codexIdle]],
  ['Codex pasted status', 'codex', ['› explain', '  ' + started, '  ' + codexStop, ...codexIdle]],
  ['Codex subagent unmarked quote', 'codex', [started, codexQuote, ...codexIdle]],
  ['Codex agents footer with input', 'codex', [codexStop, '›', agentsFooter + '  $ echo']],
  ['Codex prose', 'codex', ['› explain', '', '• The exact message is:', '', codexQuote, ...codexIdle]],
  [
    'Codex prose with a marker',
    'codex',
    ['› explain', '', '• The exact message is:', codexStop, ...codexIdle],
  ],
  [
    'Codex prose after a tool',
    'codex',
    [...codexTool, '• The exact message is:', '', codexQuote, ...codexIdle],
  ],
  ['Codex tool output', 'codex', ['• Ran cat log', '  └ first', '', '    ' + codexStop, ...codexIdle]],
  ['Codex first tool output row', 'codex', ['• Ran cat log', '  └ ' + banner, ...codexIdle]],
  ['Codex prompt', 'codex', ['› what does this mean?', codexQuote, ...codexIdle]],
  [
    'Claude prose',
    'claude',
    ['❯ explain', '', '⏺ The exact message is:', '', claudeStop.replace('⎿', ' '), ...claudeIdle],
  ],
  [
    'Claude prose with a marker',
    'claude',
    ['❯ explain', '', '⏺ The exact message is:', claudeStop, ...claudeIdle],
  ],
  [
    'Claude prose after a tool',
    'claude',
    [...claudeTool, '⏺ The exact message is:', claudeStop, ...claudeIdle],
  ],
  [
    'Claude wrapped prose',
    'claude',
    ['⏺ Example:', "  You've hit your 5-hour limit ·", '  resets 4pm', ...claudeIdle],
  ],
  ['Claude tool output', 'claude', ['⏺ Bash(cat log)', claudeStop, ...claudeIdle]],
  [
    'Claude later tool output',
    'claude',
    ['⏺ Bash(cat log)', '  ⎿  ok', '', '   ' + claudeStop, ...claudeIdle],
  ],
  [
    'Claude pasted prompt row',
    'claude',
    ['❯ explain', "  ! You've hit your session limit · resets 4pm", ...claudeIdle],
  ],
  ['Claude prompt', 'claude', ['❯ explain', "  You've hit your session limit · resets 4pm", ...claudeIdle]],
  [
    'Antigravity blockquote',
    'antigravity',
    ['✦ Example:', '> Line one', '> Line two', 'Quota exhausted', ...agyIdle],
  ],
  [
    'Antigravity blockquote after wrapped prose',
    'antigravity',
    [
      '> explain',
      '✦ The CLI prints',
      'this message:',
      '> Line one',
      '> Line two',
      '',
      'Quota exhausted',
      ...agyIdle,
    ],
  ],
  [
    'Antigravity split blockquote',
    'antigravity',
    ['✦ Example:', '> Line one', 'and', '> Line two', 'Quota exhausted', ...agyIdle],
  ],
  ...[
    '› Explain this codebase',
    '› my draft',
    '› Ask Codex to do anything else',
    '› ask codex to do anything',
    '› Ask a follow-up question ',
    '› Ask a follow-up question  ',
    '› Ask Codex to do anything  ',
    '› Ask Codex to do anything\u00a0',
  ].map((input): Screen => [
    'Codex draft ' + input,
    'codex',
    [codexStop, '', input, '', '  ? for shortcuts'],
  ]),
  [
    'Codex draft below the placeholder',
    'codex',
    [codexStop, '', '› Ask Codex to do anything', '  now', '', '11% used'],
  ],
  ['Codex shell footer', 'codex', [codexStop, '', '›', '', 'gpt-5 · repo %']],
  ...[
    '❯ draft',
    '$ ls',
    '➜  repo',
    'me@host repo %',
    'Do you want to proceed?',
    '          Allow command?',
    'user@host:~$ echo hello',
    'user@host ~/v2 % ls',
    'host2% ls',
    '[root@db1 ~]# ls',
    '➜ repo git:(main) ls',
    '~/repo ❯ ls',
    'C:\\repo> dir',
    'Allow this action? (y/n)',
    'Allow this action (y/n)',
    'Allow this action',
    'Overwrite the file? [Y/n]',
    'Continue (yes/no)',
    'Are you sure?',
    'Opus 5.5 | 26% | Confirm the edit',
    'Press Enter to continue',
    frame,
  ].map((middle): Screen => [
    'Claude status ' + middle,
    'claude',
    [claudeStop, frame, '❯', frame, middle, auto],
  ]),
  ['Claude status without a frame', 'claude', [claudeStop, '❯', status, auto]],
  ['Claude framed draft with a status', 'claude', [claudeStop, frame, '❯ draft', frame, status, auto]],
  ['Claude unknown hint', 'claude', [claudeStop, frame, '❯', frame, auto + ' · approve']],
  ['Claude running summary', 'claude', [claudeStop, '✻ Baked for 3s · 1 shell still running', ...claudeIdle]],
]
for (const [name, agent, lines] of quoted) {
  for (const quota of [unavailable, available, exhausted]) {
    test('never resumes with ' + quota.kind + ' quota: ' + name, async () => {
      const f = await setup({ lookup: async () => quota })
      f.agents({ ...row, agent })
      f.lines(...lines)
      await f.emit()
      await tick(5 * hour)
      assert.deepEqual(f.sends(), [])
    })
  }
}

const ambiguous: Screen[] = [
  ['Codex separated status', 'codex', ['› explain', '', started, '', codexStop, '›', warningsFooter]],
  ['Codex', 'codex', ['› go', '', '• I will update the parser.', '', codexStop, ...codexIdle]],
  ['Claude', 'claude', ['❯ go', '', '⏺ I will update the parser.', '', claudeStop, ...claudeIdle]],
  ['Antigravity', 'antigravity', ['✦ Done.', '', '> go', '', 'Quota exhausted. Resets at 4pm', ...agyIdle]],
]
for (const [name, agent, lines] of ambiguous) {
  for (const quota of [unavailable, available, exhausted]) {
    test(name + ' stop after assistant text with ' + quota.kind + ' quota', async () => {
      const f = await setup({ lookup: async () => quota })
      f.agents({ ...row, agent })
      f.lines(...lines)
      await f.emit()
      await tick(5 * hour)
      assert.equal(f.sends().length, quota === exhausted ? 1 : 0)
    })
  }
}
test('a stop after a tool call that becomes ambiguous cannot authorize delivery', async () => {
  const f = await setup()
  f.lines(...codexTool, codexStop, ...codexIdle)
  await f.emit()
  assert.equal(timers.size, 1)
  f.lines('› explain', '', '• The exact message is:', '', codexStop, ...codexIdle)
  await tick(5 * hour)
  assert.deepEqual(f.sends(), [])
})

for (const [name, agent, turn, stop, idle] of [
  ['Codex', 'codex', ['› first'], codexStop, codexIdle],
  ['Codex tool', 'codex', ['› first', '', '• Ran npm test', '  └ ok', ''], codexStop, codexIdle],
  ['Claude', 'claude', ['❯ first'], claudeStop, claudeIdle],
  ['Antigravity', 'antigravity', ['> first', ''], 'Quota exhausted. Resets at 4pm', agyIdle],
] as const) {
  for (const next of ['first', 'unrelated new prompt']) {
    test(name + ' restart before a stop of ' + next, async () => {
      let f = await setup()
      f.agents({ ...row, agent })
      f.lines(...turn, stop, ...idle)
      await f.emit()
      await tick(500)
      await f.worker.deactivate()
      f = await setup({ storage: JSON.parse(JSON.stringify(f.host.data().storage)) })
      assert.equal(timers.size, 1)
      await tick(1000)
      f.agents({ ...row, agent, stateStartedAt: now })
      f.lines(...turn.map((line) => line.replace('first', next)), stop, ...idle)
      await tick(hour)
      assert.equal(f.sends().length, next === 'first' ? 1 : 0)
    })
  }
}

for (const [name, after, sent] of [
  ['the same wrapped turn', ['› update the parser so', '  that it handles wrapped rows', codexStop], 1],
  ['another turn', ['› fix the tests', '', codexStop], 0],
  ['another wrapped turn', ['› update the parser so', '  that it drops wrapped rows', codexStop], 0],
  ['no turn', [codexStop], 0],
] as const) {
  test('a reopened session that replays ' + name, async () => {
    const f = await setup()
    f.lines('› update the parser so that it', '  handles wrapped rows', '', codexStop, ...codexIdle)
    await f.emit()
    f.agents()
    await tick(hour)
    assert.equal(f.launches().length, 1)
    f.agents({ ...row, terminalId: 'new', stateStartedAt: now })
    f.lines(...after, ...codexIdle)
    await tick(10000)
    assert.equal(f.sends().length, sent)
  })
}
for (const [command, sent] of [
  ['npm test', 1],
  ['npm run build', 0],
] as const) {
  test('a stop whose prompt scrolled away is compared by its tool call: ' + command, async () => {
    const f = await setup()
    f.lines('    earlier output', '• Ran npm test', '  └ ok', '', codexStop, ...codexIdle)
    await f.emit()
    f.lines('• Ran ' + command, '  └ ok', '', codexStop, ...codexIdle)
    await tick(hour)
    assert.equal(f.sends().length, sent)
  })
}

for (const [date, at] of [
  ['Dec 13th, 2026 1:30 AM', new Date(2026, 11, 13, 1, 30)],
  ['Dec 13, 2026 1:30 AM', new Date(2026, 11, 13, 1, 30)],
  ['Dec 1st, 2026 1:30 AM', new Date(2026, 11, 1, 1, 30)],
  ['Dec 2nd, 2026 1:30 AM', new Date(2026, 11, 2, 1, 30)],
  ['Dec 3rd, 2026 1:30 AM', new Date(2026, 11, 3, 1, 30)],
] as const) {
  test('Codex next-day reset ' + date, async () => {
    const wait = 3 * hour
    now = at.getTime() - wait
    const f = await setup()
    f.agents({ ...row, stateStartedAt: now })
    f.lines(...codexTool, '■ ' + banner + '. Try again at ' + date + '.', ...codexIdle)
    await f.emit({ receivedAt: now })
    await tick(wait - 1)
    assert.equal(f.sends().length, 0)
    await tick(1)
    assert.equal(f.sends().length, 1)
  })
}

test('rate limited input refunds the attempt and retries after the requested delay', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  f.after(async (method) => {
    if (method === 'terminal.sendText') throw hostError('rate_limited', 'private', 30_000)
  })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)
  const state = f.host.data().storage['resume.v2']
  assert.ok(record(state) && Array.isArray(state.jobs) && state.jobs.length === 1)
  assert.equal(state.jobs[0].due, now + 30_000)
  assert.deepEqual(state.budgets, [])
  assert.deepEqual(state.consumed, {})
  assert.doesNotMatch(f.worker.logs.join(' '), /private|uncertain/)
  f.after(async () => {})
  await tick(30_000 - 1)
  assert.equal(f.sends().length, 1)
  await tick(1)
  assert.equal(f.sends().length, 2)
  await f.emit()
  await tick(hour)
  assert.equal(f.sends().length, 2)
})
for (const delay of [undefined, 0, 1500.5]) {
  test('rate limited input with delay ' + delay + ' retries once per wait', async () => {
    const f = await setup()
    f.after(async (method) => {
      if (method === 'terminal.sendText') throw hostError('rate_limited', 'busy', delay)
    })
    await f.emit()
    await tick(minute)
    f.after(async () => {})
    await tick(delay ? 1500 : minute - 1)
    assert.equal(f.sends().length, 1)
    await tick(1)
    assert.equal(f.sends().length, 2)
  })
}
for (const reason of ['deadline', 'working', 'clear']) {
  test('a rate limited retry stops on ' + reason, async () => {
    const f = await setup({ settings: { maxWaitMinutes: 3 } })
    f.after(async (method) => {
      if (method === 'terminal.sendText')
        throw hostError('rate_limited', 'busy', reason === 'deadline' ? 2 * minute : minute)
    })
    await f.emit()
    await tick(minute)
    if (reason === 'working') await f.emit({ state: 'working', receivedAt: now })
    if (reason === 'clear') await f.worker.command('clear')
    assert.equal(timers.size, 0)
    await tick(hour)
    assert.equal(f.sends().length, 1)
    assert.deepEqual(f.host.data().storage['resume.v2'], { jobs: [], budgets: [], consumed: {} })
  })
}

for (const drift of [-2001, -2000, -1, 1, 2000, 2001]) {
  for (const phase of ['queued', 'delivering']) {
    test('row stamp drift ' + drift + ' while ' + phase, async () => {
      const f = await setup()
      await tick(3000)
      await f.emit({ receivedAt: now })
      const restamped = { ...row, stateStartedAt: start + drift }
      if (phase === 'queued') f.agents(restamped)
      else {
        let reads = 0
        f.after(async (method) => {
          if (method === 'terminal.read' && ++reads === 2) f.agents(restamped)
        })
      }
      await tick(2 * minute)
      const sent = Math.abs(drift) <= 2000 ? 1 : 0
      assert.equal(f.sends().length, sent)
      await f.emit({ receivedAt: now, mainAgent: { ...failure, stateStartedAt: start + drift } })
      await tick(2 * minute)
      if (sent) assert.equal(f.sends().length, 1)
    })
  }
}

const astraTail = [
  '› Xxxxx 0: Xxxxxxxxx 가가가 (Xxx Xxxx) xxx-xx-xxx xx xxxx/xxxxxx-xxx-xxxxx (XXXX 0xxx0xx, Xxxxx 0 가가가 가가가가 가가가 xxxxxxxx). Xxxxxx xxxxx xxxxxxxxxxxx xxxxxxxx: 0. Xxxx xxx xxxxxx ~/.xxxxx/xxxxxxx/xxxxx/xxxxxx-xxxxxx/xxxxxx/0.0.0/xxxxxx/xxxxxx-xxxx/XX…',
  '  ──────────────────  ───────────────────────────────────────────────────────────────────────────────────────────────────────────',
  '   Xxxxxxxxx 가가가    Xxxxxxxxx xxxxxxxxxxxxx xxxx xxx xxxx xxxxxxxxx. Xx xxxxxx xxxxxxxxxxx xxxxxxxx.',
  '  ### Xxxxxxxxxxxx',
  '   Xxxxx                      Xxxxxx',
  '  ━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━',
  '   xxx xxx xxxxxx             ✅ Xxxxxx',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxxx xxxx xxxxx          ✅ 000',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxxxx xxxxxx             ✅ 00',
  '  ─────────────────────────  ────────────────────',
  '   XxxXxxxxx xxxxxxxxx        ✅ 0/0',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxx xxxxxxxxx            ✅ 0/0',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxxxx xxxxxxxx           ✅ 0/0',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxxx xxxx xxxxxxxxxxx    ✅ 0,000 xxxxxxxxx',
  '  ─────────────────────────  ────────────────────',
  '   XxxXxx Xxxxxxx             ✅ Xxxxxx',
  '  ─────────────────────────  ────────────────────',
  '   Xxxxxxxxxx Xxxxx           ✅ Xxxxxx',
  '  Xxx xxx-xxxxxx xxxxxxx xxxxx xxxxxxx xxxxxxx xxxxxx xxxxxxxx. Xxxx xxxxxx xxx xxxxxx xxxxxxx xxxx xxxxxxxxx.',
  '  Xxx Xxxxxx xxxxxxx xxxx xxxxxxxxx xxx xxxx xxxxx xxx xxxxxxxx xxxx xxx xx xxxxxxxxx xxxxx xx xxxxx. Xxxxxx Xxxxxxxxxx xxxxxxx xxxxxxx xxxxxxxxxx.',
  '  ### Xxxxxxxx',
  '  Xxxxx XX #00 xxxxxxx Xxxxx xxxx xxxx-xxxxx xxxxxxxx. Xxx xxxxxxx xxxx xx xxxxx. Xxxx xx xxxxxxxxx.',
  '  Xxx xxxxxxxxxxx xxxxx xxxxxxx xxxxx xxxxxxxx-xxx xxxxxxxxx, xxx xxxxxxxxx. XX xxxxxx xx xxxxx xxxxx xx xxxxxxxxx Xxxxxxxxx xxxx-xxxxxx xxxxxx xxxxxxx.',
  '  Xxxxxxxx xxxxxxx xxxx xxx xxxx xxx Xxxxx 0 — 가가가.',
  '• Context compacted · 59s',
  '› Xxxxx 0: Xxxxxxxxx 가가가 (Xxxxxxxxx) xxx-xx-xxx xx xxxx/xxxxxx-xxx-xxxxx (XXXX xx00x0x, Xxxxx 0 가가가 xxxxxxxx).',
  '  Xxxxxx xxxxx xxxxxxxxxxxx xxxxxxxx:',
  '  0. Xxxx xxx xxxxxx ~/.xxxxx/xxxxxxx/xxxxx/xxxxxx-xxxxxx/xxxxxx/0.0.0/xxxxxx/xxxxxx-xxxx/XXXXX.xx xxx xxxxxxxxxx/xxxxx-xxxxx.xx.',
  '  0. Xxxx /xxx/xxxxx-xxxxxx-xxxx/xxxx.xx (xxxxxxxxxx xxxxxxx 0.0 가가가: xxxxxxxx xxxxxx, xxxxxxxxxxxx xxxxx, xxxxx xxxxxxx, xxxxxx xxxxxx xxxx xxxx xxx xxxx, xxxxxxx xxxxx, xxxxxxxx xxxxxxxx; xxxx xxxxxx xxxxx, xxxxx xxxxx, xxxxxxx 0 xxxx xxxxxxxxx, xxx',
  '     Xxxxxxxxxx Xxxx Xxxx XX xxxxx xxxxxx) xxx xxxxxxx xxxx xxxxxx xxxxxxx (/xxx/xxxxx-xxxxxx-xxxx/xxxxx-xxxxxx-xxxxxxx-xxxxx.xxx xxx /xxx/xxxxx-xxxxxx-xxxx/xxxxx-xxxxxx-xxxxxxxxx-xxxxx.xxx, xxxxxx-xxxx xxxxx 가가가). Xxxxxxxxxx xxxxx xxx xxxxxxx xx xxxx',
  "     xxxxxx: xxx xxxxxx xxxx (가가 · 가가가, xxxxxx xxxxx xxxx xxx xxxx xxxx, 가가가 00 가가가 가가 00 가가가가 가가가가), xxx xxxxx xxxxxxxxxxxx' xxxxx xxx xxxxxxxx xx xxx xxxxxx (가가, 가가 / 가가가 / 가가 가), xxxx xxxx xxx 가 가가 xx xxx xxxxxx xxxx xxx",
  '     가 가 가 xxx 가가가 xxxxxxx, xxx xxxxx xxxxx (0가가가 / 0 xxxxx, 가가 가가, 가가 가가), xxxx xxxxx xxx xxxxxx, xxx xxxxxx. Xxxxx xxxxxx xxxxxxxx xxxx /xxx/xxxxx-xxxxxx-xxxx/.',
  '  0. Xxxxxxxxx 가가가 xxxxxxxxxx xxxxxx xxxxx, xxxxxxxxxxx Xxxxxx/XX, xxx xxxx XX:',
  '      • Xxxx xxxxx xxxxxx xxxxxxxxxx xxxxx/xxxxx-xxxx.xxx xxxxxx xxxxxxxxxx xxxxxxx xxxxxxxxxxx/, xxxx/, xxx xxxx/xxxxx/.',
  '      • Xxxxxxxx xx xxxxxxxxxxx/xxx/xxxxx.xx xxxxx Xxxxx 0 xxxxx: 0-0 xxxxxxx, xxx xxxxxx xx xxx xxxxxxxx xxx xxxxx xxxxx xxx xxxxx xx 00 xx xxxxx xxx xxxxxx xx 00 xx xxxxxx (xx XX xxxxx), xxxxxx xxxxxxxx xxx xxxxx.',
  '      • 0 xxxxxx; xx xxxx xxxxx xxxxxxxxxxxx xxxxxx 가 가 가 xx 가가가 xxxxxxxxxxxxxx. Xxxxxxx xxxxx xx xxxxxxxxxxxx, xxxxxxxx xxxxx xxxxxxxx xxx xxxxxxxxxxx xxxxxx xxxx xxx xxxxx. Xxxxx 00 xxxxxxx xx x xxxxx, xxxxxxxxxxxx xxx xxxx xxx xxxxx xxx xxxxxxxxxxxxx',
  '        xxxxx.',
  '      • Xxxxxxx xxx xxxxx: xxx xxxx 00 = 0 xxxxxx, xxx = 0 xxxxxx, xxxx = 0 xxxxx, xxxx = 0 xxxxxx; xxx xxx 0 xxxxxx xxx xxxxxx xxxxxxx (xxxx xxxxxxx xxxxxxxxxxxxxxxxx).',
  '      • Xx xxxxx xx xxxxxxx, xxx xx xxxxx, xxxxxx xxxx, xx xxxxxxxxx. Xxxxxx xxx xxxxx xxxx xx xxxxxxxx xx xxxxxx.',
  "      • Xxx xxxxxx'x xxxx-xxxx xxxx xxx xxx xxxxxxxxx xxxx xxx xxxxxx; xxxxxxxxxxxx' xxxxx xxx xxxxxx. Xxx-xxxxxx xxxxxxxxxx xxxx xxxxx xxxx xxx xxxx xxxx xx xxxx xxxxx xxxxxx xxxxxx, xxxxxxxxx xx xxxxxxxxxx.",
  '      • Xxx xxxx xxxxxx xxxx xxxxxxx xxxx (x.x. xxxxxxx x xxx-xxxx 00 xx xxxxxxxxxxxxx xxxx x xxxxx-xxxx 00, xxxx, xxxx xxxx/xxxxxxxxx, xxxxxx xxxxxxxx xx xxxxxxx). Xxxxxx xxxxxxxxxxxxx xxxxx xxxxxxxxxx xxxx xxx xxxxxx xxxxx xxx xxx xxxxxxxx xxxxx, xxx xxxxx',
  '        xxxx xxxxxx xx xxxx xxxxx xxxxxx.',
  '      • Xxxxxx xxxxxx/xxxxxxx/xxxxxxxxxx-xxxxx-xxxxxx xxxxxxx xxx xxxxxxxx xxxxx xxxxxx xxxxxx xxxxxxx xxxxxx; xxxxxx xxxxxxx xxxxxxx xxxxxxxxxx xxxxxxxxxxxxxxxxx.',
  '      • Xxxx XX xxxxxx xxxxxxx (Xxxxxxxxxx Xxxx Xxxx xxxxxx; xxx xxxx xxxxxxxxx xxxxx 000 xxx xxxxxx xxx 0-xxxxxx xxxxx).',
  '      • Xxxxxxx / Xxxxxx xxxxx xxxxxxxxxxx + xxxxxxxx xxxx xxxxxx + xxxxxxxxx xxxx + xxxxxx xxxxxx xxxxxxx + xxxx Xxxxxxx (xxxxxx) xxx Xxxxxxxxx xxxxxx xxxxxxxx xxx xxxxxxx.',
  '      • Xxx xxxxxxxx Xxxxxx xxxx/xxxxxxxxxxx xxxxx, xxxxxxx/XX xxxxxx, xxx xxxxxx .xxxxxx/xxxxxx/xxxxxx xxxxxxx xxx / xxxxxx xxx 가가가 xx xxxxxxxxxxx.',
  '  0. Xxxxxxx XXXXXX.xx xxx xxxxx/xxxxx-xxxx.xxx: XX xxx xxxxxxxx xx xxxxxxx xxxxxx xxxxx xx xxxxxx/xxxx, xxxxxx xxxxxx xxxxxxxxxx.',
  '  0. Xxxx xx xxxx/xxxxxx-xxx-xxxxx. Xx XXX xxxxxx x xxx xxxxxx, xx XXX xxxx x xxxxxx XX, xx XXX xxxxx xx xxxx, xxxxx xxxx xx xxxx, xxx xxxx Xxxxx XX #00 xx Xxxxx xxxx xxxx-xxxxx xxx.',
  '  0. Xxx xxxx xxxxx xxx xxx xxxxxx (xxxxx xxxxxxxxx xXXX/XXxx xxx xxxx xx xxxxxx), xxxxxx xx xxxx/xxxxxx-xxx-xxxxx, xxxx xxxxxx xxxx/xxxxxx-xxx-xxxxx, xxx xxxx xxx XxxXxx Xxxxxxx xxxxxx + Xxxxxxxxxx Xxxxx XX xx xxxx xx Xxxxx XX #00.',
  '  0. Xxxx xxx xxxxxxxx xxxx xxx xxxx xxxxxxxxxx; Xxxxx 0 xx xxx xxxx xxxx.',
  '• Hook failed',
  '  └ plugin contents changed; hook approval required',
  '• X’x xxxxx xxxxxx xxxxxx-xxxx xxx xxx xxxxxxxxxx’x xxxxxx xxxxx xxx Xxxxx 0. X’xx xxxxx xxx xxxxxx, xxxx, xxx xxxx xxxxxxx xxxxx, xxxx xxxxx xxx xxx Xxxxxx xxxxxxx xxxxxxxxxxxx xxxxxxx xxx xxxxxx xxxxx.',
  '    ▸ Ran 3 commands',
  '■ You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again at 12:18 PM.',
  '› Ask Codex to do anything',
  '  GPT-6.3 Astra medium · example-project · feat/example-branch · Context 12% used · 5h 0% left · weekly 26% left · Main [default]',
  '  ← for agents · ? for shortcuts                                                                                                                                                                                                                     ⚠ 5 warnings · f2 to view',
]
const astraStop = new Date(2026, 11, 25, 8, 25, 34).getTime()
const astraReset = new Date(2026, 11, 25, 12, 18).getTime()
const astraBanner = astraTail.findIndex((line) => line.startsWith('■'))
const astraAbove = astraTail.slice(0, astraBanner)
const astraLimit = astraTail[astraBanner]!
const astraBelow = astraTail.slice(astraBanner + 1)
const usageStatus = '⚠ 5h limit: 3% left · resets at 12:18 PM · /status'
const settled = detect('codex', astraTail, astraStop)

test('the captured Codex limit screen is recognized and scheduled', async () => {
  assert.ok(typeof settled !== 'string')
  assert.equal(settled.strong, true)
  assert.equal(settled.reset, astraReset)
  now = astraStop
  const f = await setup()
  f.agents({ ...row, stateStartedAt: now })
  f.lines(...astraTail)
  await f.emit({ receivedAt: now })
  await tick(astraReset - astraStop - 1)
  assert.equal(f.sends().length, 0)
  await tick(1)
  assert.equal(f.sends().length, 1)
})

for (const status of [
  usageStatus,
  '⚠ weekly limit: 12% left · resets at 9:05 AM · /status',
  '⚠ monthly limit: 0% left · resets at Dec 31st, 2026 9:05 AM · /status',
  '⚠ weekly limit: 5% left · resets at Dec 28 9:05 AM · /status',
]) {
  const right = ' '.repeat(180) + status
  for (const [place, lines] of [
    ['below the banner', [astraLimit, status]],
    ['right-aligned below the banner', [astraLimit, right]],
    ['between blank rows below the banner', [astraLimit, '', right, '']],
    ['on the banner row', [astraLimit + '     ' + status]],
    ['above the banner', [status, astraLimit]],
    ['right-aligned above the banner', [right, astraLimit]],
    ['between blank rows above the banner', ['', right, '', astraLimit]],
  ] as const) {
    test('Codex usage status ' + place + ': ' + status, () => {
      assert.deepEqual(detect('codex', [...astraAbove, ...lines, ...astraBelow], astraStop), settled)
    })
  }
}

for (const [name, above] of [
  ['prompt', ['› ' + usageStatus, '']],
  ['tool output', ['• Ran codex-status', '  └ ' + usageStatus]],
  ['separated tool output', ['• Ran codex-status', '  └ ' + usageStatus, '']],
] as const) {
  test('a Codex usage status as the whole ' + name + ' keeps the banner recognized', () => {
    const limit = detect('codex', [...above, codexStop, ...codexIdle], start)
    assert.ok(typeof limit !== 'string')
    assert.equal(limit.strong, true)
  })
}

test('a Codex usage status that appears after the stop does not block delivery', async () => {
  const f = await setup()
  f.lines(...codexTool, codexStop, ...codexIdle)
  await f.emit()
  f.lines(...codexTool, codexStop + '   ' + usageStatus, ...codexIdle)
  await tick(hour)
  assert.equal(f.sends().length, 1)
})

for (const [name, lines, reason] of [
  ['prose above the status', ['› explain', '• The CLI prints:', usageStatus, codexStop], 'quoted_banner'],
  ['prose above the banner', ['› explain', '• The CLI prints:', codexStop, usageStatus], 'quoted_banner'],
  ['an indented banner', ['› explain', usageStatus, '  ' + codexStop, usageStatus], 'quoted_banner'],
  ['tool output', ['• Ran cat log', '  └ first', '    ' + codexStop, usageStatus], 'quoted_banner'],
  ['no banner', ['› go', '', usageStatus], 'banner_unrecognized'],
  ...[
    '⚠ 5h limit: 3% left',
    '⚠ 5h limit: 3% left · resets at 12:18 PM',
    '⚠ 5h limit: 3% left · resets at noon · /status',
    '⚠ 5h limit: 3% used · resets at 12:18 PM · /status',
    '⚠ disk limit: 3% left · resets at 12:18 PM · /status',
    '5h limit: 3% left · resets at 12:18 PM · /status',
    '• ' + usageStatus,
    usageStatus + ' for details',
    '⚠ Something else happened',
  ].map((other) => ['another row ' + other, ['› go', '', codexStop, other], 'banner_unrecognized'] as const),
] as const) {
  test('Codex usage status never authorizes ' + name, () => {
    assert.equal(detect('codex', [...lines, ...codexIdle], start), reason)
  })
}
for (const [name, idle] of [
  ['on the prompt row', ['› ' + usageStatus, '? for shortcuts']],
  ['padded on the prompt row', ['›     ' + usageStatus, '? for shortcuts']],
  ['below the prompt', ['›', usageStatus, '? for shortcuts']],
] as const) {
  test('Codex usage status ' + name + ' counts as typed text', () => {
    assert.equal(detect('codex', [codexStop, ...idle], start), 'layout_unrecognized')
  })
}

const undrawn = [...codexTool, ...codexIdle]
const unfinished = [...codexTool, codexStop]
for (const [name, first] of [
  ['banner', undrawn],
  ['footer', unfinished],
  ['screen', ['']],
] as const) {
  test('a ' + name + ' that is drawn late still schedules the resume', async () => {
    const f = await setup()
    f.lines(...first)
    const stop = f.begin()
    await tick(3000)
    assert.equal(f.worker.logs.length, 0)
    f.lines(...codexTool, codexStop, ...codexIdle)
    await tick(2000)
    await stop
    assert.equal(f.worker.logs.length, 0)
    await tick(hour)
    assert.equal(f.sends().length, 1)
  })
}
test('a screen without a limit is reread for five seconds and logged once', async () => {
  const f = await setup()
  f.lines(...undrawn)
  const stop = f.begin()
  await tick(4999)
  assert.equal(f.worker.logs.length, 0)
  await tick(1)
  await stop
  assert.equal(f.worker.logs.filter((line) => line.includes('Resume skipped')).length, 1)
  assert.ok(f.worker.logs.some((line) => line.includes('codex banner_unrecognized')))
  const reads = f.host.callsOf('terminal.read').length
  assert.ok(reads > 2 && reads < 10)
  assert.equal(timers.size, 0)
  await tick(minute)
  assert.equal(f.host.callsOf('terminal.read').length, reads)
})
test('a reopened session that is still being reread keeps its scheduled resume', async () => {
  const f = await setup()
  f.lines(...codexTool, codexStop, ...codexIdle)
  await f.emit()
  f.agents()
  const lock = gate()
  f.after(async (method) => {
    if (method === 'agent.resume') await lock.wait
  })
  await tick(hour)
  assert.equal(f.launches().length, 1)
  f.agents({ ...row, terminalId: 'new', stateStartedAt: now })
  f.lines(...undrawn)
  const stop = f.begin({ terminalId: 'new', paneKey: 'new', sessionId: undefined, receivedAt: now })
  await tick(100)
  f.lines(...codexTool, codexStop, ...codexIdle)
  lock.release()
  await tick(5000)
  await stop
  assert.equal(f.sends().length, 1)
})
test('rereading stops at a quoted banner', async () => {
  const f = await setup()
  f.lines(...undrawn)
  const stop = f.begin()
  await tick(0)
  f.lines('› explain', '• The message is:', codexStop, ...codexIdle)
  await tick(1000)
  await stop
  assert.ok(f.worker.logs.some((line) => line.includes('codex quoted_banner')))
  assert.equal(timers.size, 0)
})
for (const [name, patch] of [
  ['session', { sessionId: 'other' }],
  ['agent', { agent: 'claude' }],
  ['state', { state: 'working' }],
  ['stop', { stateStartedAt: start - 2001 }],
] as const) {
  test('a changed ' + name + ' ends the rereads', async () => {
    const f = await setup()
    f.lines(...undrawn)
    const stop = f.begin()
    await tick(0)
    const reads = f.host.callsOf('terminal.read').length
    f.agents({ ...row, ...patch })
    f.lines(...codexTool, codexStop, ...codexIdle)
    await tick(5000)
    await stop
    assert.equal(f.host.callsOf('terminal.read').length, reads)
    assert.equal(timers.size, 0)
    assert.deepEqual(f.worker.logs, [])
  })
}
test('a session that starts working ends the rereads', async () => {
  const f = await setup()
  f.lines(...undrawn)
  const stop = f.begin()
  await tick(500)
  const reads = f.host.callsOf('terminal.read').length
  await f.emit({ state: 'working', receivedAt: now })
  await stop
  assert.equal(timers.size, 0)
  await tick(5000)
  assert.equal(f.host.callsOf('terminal.read').length, reads)
})

const wrappedStop = new Date(2026, 11, 25, 16, 50, 8).getTime()
const wrappedReset = new Date(2026, 11, 25, 17, 21).getTime()
const wrappedLimit = [
  '■ You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), visit https://chatgpt.com/settings/usage to purchase more credits or try again',
  'at 5:21 PM.',
]
const wrappedAbove = ['    ▸ 2 tool calls · Ran checks', '• Started `/root/manual_comments`']
const wrappedBelow = [
  '› Ask Codex to do anything',
  '  GPT-6.3 Astra medium · example-project · feat/example-branch · Context 8% used · 5h 0% left · weekly 10% left · Main [default]',
  '  ← for agents · ? for shortcuts                                                                                                                ⚠ 7 warnings · f2 to view',
]
const wrappedSettled = detect('codex', [...wrappedAbove, ...wrappedLimit, ...wrappedBelow], wrappedStop)

test('wrapped Codex usage limit banner after a subagent start is recognized', () => {
  assert.ok(typeof wrappedSettled !== 'string')
  assert.equal(wrappedSettled.strong, true)
  assert.equal(wrappedSettled.reset, wrappedReset)
})

for (const status of [
  '⚠ weekly limit: 13% left · resets at 4:12 PM on 29 Dec · /status',
  '⚠ weekly limit: 13% left · resets at 4:12 PM on 29 Dec 2026 · /status',
  '⚠ weekly limit: 13% left · resets at 4:12 PM on Dec 29 · /status',
  '⚠ weekly limit: 13% left · resets at 4:12 PM on Dec 29, 2026 · /status',
  '⚠ weekly limit: 13% left · resets at 4:12 PM on Dec 29th, 2026 · /status',
]) {
  const right = ' '.repeat(120) + status
  for (const [place, lines] of [
    ['below the wrapped banner', [...wrappedLimit, right]],
    ['above the wrapped banner', [right, ...wrappedLimit]],
    ['inline on the wrapped banner', [wrappedLimit[0]!, wrappedLimit[1]! + '   ' + status]],
  ] as const) {
    test('Codex date-after-time usage status ' + place + ': ' + status, () => {
      assert.deepEqual(detect('codex', [...wrappedAbove, ...lines, ...wrappedBelow], wrappedStop), wrappedSettled)
    })
  }
}

test('assistant prose containing approved does not veto a Codex limit or normal turn', () => {
  const prose = '  Manual pair discard and the approved timeout-loop fix are implemented locally.'
  assert.equal(
    detect('codex', ['› Continue from where you left off.', '• Done.', prose, ...wrappedBelow], wrappedStop),
    'banner_unrecognized',
  )
  const limit = detect('codex', ['• Done.', prose, '    ▸ Ran 3 commands', ...wrappedLimit, ...wrappedBelow], wrappedStop)
  assert.ok(typeof limit !== 'string')
  assert.equal(limit.strong, true)
  assert.equal(limit.reset, wrappedReset)
})

for (const prompt of ['Approve command?', 'Do you want to approve?', 'Press y to approve']) {
  test('real approval prompt still vetoes delivery: ' + prompt, () => {
    assert.equal(detect('codex', [...wrappedAbove, ...wrappedLimit, prompt, ...wrappedBelow], wrappedStop), 'layout_unrecognized')
  })
}

test('exhausted retry budget logs retry_limit_reached with 60s dedupe', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)

  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ receivedAt: now })
  assert.equal(f.sends().length, 1)
  assert.deepEqual(f.worker.logs, ['Resume skipped: codex retry_limit_reached'])

  await tick(30_000)
  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ receivedAt: now })
  assert.equal(f.worker.logs.length, 1)

  await tick(30_000)
  f.agents({ ...row, stateStartedAt: now })
  await f.emit({ receivedAt: now })
  assert.equal(f.worker.logs.length, 2)
})

test('reset beyond maxWaitMinutes logs wait_exceeded', async () => {
  const f = await setup({ settings: { maxWaitMinutes: 30 } })
  f.lines('› go', "■ You’ve hit your usage limit. Try again at 5:21 PM.", ...codexIdle)
  await f.emit()
  assert.equal(f.sends().length, 0)
  assert.deepEqual(f.worker.logs, ['Resume skipped: codex wait_exceeded'])
})

test('a normal non-failure Codex turn without outcome success resets the retry budget', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)

  await tick(minute)
  f.agents({ ...row, stateStartedAt: now })
  f.lines('› Continue from where you left off.', '• Done implementing the approved fix.', ...codexIdle)
  const normalTurn = f.begin({ receivedAt: now })
  await passRereads(normalTurn)

  await tick(minute)
  f.agents({ ...row, stateStartedAt: now })
  f.lines(...screen)
  await f.emit({ receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 2)
})

for (const [label, kind] of [
  ['outcome failure', 'outcome'],
  ['failed row', 'row'],
] as const) {
  test('a ' + label + ' stop with an unrecognized screen does not reset the retry budget', async () => {
    const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
    await f.emit()
    await tick(minute)
    assert.equal(f.sends().length, 1)

    await tick(minute)
    if (kind === 'row') f.failRow({ stateStartedAt: now })
    else f.agents({ ...row, stateStartedAt: now })
    f.lines('› Continue from where you left off.', '• Stopped unexpectedly.', ...codexIdle)
    const patch =
      kind === 'outcome'
        ? { mainAgent: { state: 'done' as const, outcome: 'failure' as const, stateStartedAt: now } }
        : {}
    const failedTurn = f.begin({ ...patch, receivedAt: now })
    await passRereads(failedTurn)

    await tick(minute)
    f.agents({ ...row, stateStartedAt: now })
    f.lines(...screen)
    await f.emit({ receivedAt: now })
    await tick(minute)
    assert.equal(f.sends().length, 1)
    assert.ok(f.worker.logs.includes('Resume skipped: codex retry_limit_reached'))
  })
}

test('an immediate repeat usage limit after auto-resume keeps loop protection', async () => {
  const f = await setup({ settings: { maxRetriesPerTerminal: 1 } })
  await f.emit()
  await tick(minute)
  assert.equal(f.sends().length, 1)

  await tick(5000)
  f.agents({ ...row, stateStartedAt: now })
  f.lines(...screen)
  await f.emit({ receivedAt: now })
  await tick(minute)
  assert.equal(f.sends().length, 1)
  assert.ok(f.worker.logs.includes('Resume skipped: codex retry_limit_reached'))
})
