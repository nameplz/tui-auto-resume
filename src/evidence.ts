import { createHash } from 'node:crypto'

export type Provider = 'codex' | 'claude' | 'antigravity'
export function provider(value: unknown): value is Provider {
  return value === 'codex' || value === 'claude' || value === 'antigravity'
}

export type Limit = {
  fingerprint: string
  strong: boolean
  reset: number | null
  family?: 'gemini' | '3p'
}

const resetSuffix =
  /(?:\s*[.,;·]\s*|\s+)(?:(?:it )?resets?|try again|available again) (?:in (?:(\d+)h\s*)?(\d+)m|(?:at |after )?(?:([a-z]{3}) (\d{1,2})(?:st|nd|rd|th)?, (\d{4}) )?(\d{1,2})(?::([0-5]\d))?\s*([ap]m)?(?: \(([\w+/-]+)\))?)(?: · out of usage credits)?[.!]?$/i

function zonedClock(instant: number, timeZone: string) {
  const formatter = new Intl.DateTimeFormat('en-US', {
    timeZone,
    hourCycle: 'h23',
    year: 'numeric',
    month: 'numeric',
    day: 'numeric',
    hour: 'numeric',
    minute: 'numeric',
    second: 'numeric',
  })
  const fields = Object.fromEntries(formatter.formatToParts(instant).map((p) => [p.type, Number(p.value)]))
  return Date.UTC(fields.year!, fields.month! - 1, fields.day!, fields.hour!, fields.minute!, fields.second!)
}

function resetTime(match: RegExpExecArray, now: number): number | null {
  const [, hours, minutes, month, day, year, h, m, period, zone] = match
  if (minutes) return now + (Number(hours ?? 0) * 60 + Number(minutes)) * 60000
  let hour = Number(h)
  if ((!m && !period) || (period ? hour < 1 || hour > 12 : hour > 23)) return null
  if (period) hour = (hour % 12) + (/pm/i.test(period) ? 12 : 0)
  const minute = Number(m ?? 0)
  if (zone) {
    const wall = zonedClock(now, zone)
    const date = new Date(wall)
    if (month) date.setTime(Date.parse(month + ' ' + day + ', ' + year + ' UTC'))
    date.setUTCHours(hour, minute, 0, 0)
    if (!month && date.getTime() <= wall) date.setUTCDate(date.getUTCDate() + 1)
    const target = date.getTime()
    const guess = target + Math.floor(now / 1000) * 1000 - wall
    return guess + target - zonedClock(guess, zone)
  }
  const date = month ? new Date(month + ' ' + day + ', ' + year) : new Date(now)
  date.setHours(hour, minute, 0, 0)
  if (!month && date.getTime() <= now) date.setDate(date.getDate() + 1)
  return date.getTime()
}

const banners = {
  codex:
    /^(?:you['’]ve hit your (?:usage|session|weekly) limit(?: for [\w-]+(?:\.\w+)*)?|goal hit usage limits \(\/goal resume\))[.!]?$/i,
  claude:
    /^(?:you['’]ve hit your (?:(?:claude|session|weekly|usage|fast|5-hour|opus|sonnet|monthly spend|channel['’]s monthly spend|org['’]s monthly (?:usage|spend)) )?limit|you['’]ve hit your monthly limit(?: — raise it below, or it resets next month)?|you['’]re out of (?:usage credits|extra usage)|your organization is out of usage credits|credit balance too low|claude (?:ai )?(?:usage )?limit reached|api error: 429[: ]+rate limit (?:exceeded|reached)|rate_limit_error)[.!]?$/i,
  antigravity:
    /^(?:you['’]ve reached your (?:[\p{L}\d_ .()+:/-]{1,80} )?quota limit|quota limit reached|quota exhausted|model quota limit exceeded|(?:429 |\[429\] )?RESOURCE_EXHAUSTED)[.!]?$/iu,
}
const codexOffer =
  /^you['’]ve hit your usage limit(?: for [\w.-]+\. switch to another model now,|\. (?:upgrade to (?:plus|pro)(?: to continue using codex)? \(https:\/\/chatgpt\.com\/explore\/(?:plus|pro)\),(?: visit https:\/\/chatgpt\.com\/settings\/usage to purchase more credits)?|visit https:\/\/chatgpt\.com\/settings\/usage to purchase more credits|to get more access now, send a request to your admin)) or$/i
const codexSubagentStatus = /^• (?:Started|Interacted with|Completed|Interrupted) `\/root(?:\/[\w-]+)+`$/
const codexCollapsedTool = /^ {4}[▸⌕] \S/
const codexUsageWarning =
  /^⚠ Heads up, you have less than \d+% of your [\w-]+ limit left\. Run \/status for a breakdown\.$/
const codexUsageStatus =
  /(?:^\s*|(?<=[^\s›└])\s+)⚠ (?:\d+[hm]|daily|weekly|monthly|annual|(?:secondary )?usage) limit: \d{1,3}% left · resets at (?:(?:[A-Z][a-z]{2} \d{1,2}(?:(?:st|nd|rd|th)?, \d{4})? (?:at )?)?\d{1,2}:[0-5]\d [AP]M|\d{1,2}:[0-5]\d [AP]M on (?:\d{1,2}(?:st|nd|rd|th)? [A-Z][a-z]{2}|[A-Z][a-z]{2} \d{1,2}(?:st|nd|rd|th)?)(?:,? \d{4})?) · \/status\s*$/
const summary = /^[✻✽✶✳✢·] \p{L}+ for (?:\d+[hms] ){0,2}\d+[hms](?: · done [\p{L}\d\s,:.]+)?$/iu
const unsafe =
  /^(?:➜|[$%#](?:\s|$))|allow command|\bapprove\b|do you (?:want|trust)|proceed\?|esc to (?:cancel|interrupt)|\[y\/n\]/i
const separator = /^[─━]{4,}$/
// A percentage such as `26%` is the only prompt character a status line may put before a space.
const statusShell = /^[>─━]|[➜❯›]|[$#>](?:\s|$)|(?<!(?<![\w~/.-])[\d.]+)%(?:\s|$)/
const statusQuestion =
  /\?(?:\s|$)|\by(?:es)?\/no?\b|(?<![\w/-])(?:allow|approve|confirm|deny|permit|press|proceed|trust)(?![\w/-])/i
const codexAgentsFooter = /^← for agents · \? for shortcuts(?:\s+⚠ [1-9]\d* warnings? · f2 to view)?$/i
const codexModelStatus =
  /^(?:gpt-|codex-)[\w.-]+(?: [\w-]+)*\s+·\s+(?:[^$%➜]|\d% (?:context )?(?:left|used)(?!\w))+$/i

type Layout = {
  prompt: string
  idle: RegExp
  footer: RegExp
  error: RegExp
  output?: RegExp
  tool?: RegExp
}
const layouts: Record<Provider, Layout> = {
  codex: {
    prompt: '›',
    idle: /^›(?:\s*| (?:Ask Codex to do anything|Ask a follow-up question))$/,
    footer:
      /^(?:\? for shortcuts(?:\s+\d+% (?:context left|left|used))?|\d+% (?:context left|left|used))$/i,
    error: /^■/,
    output: /^(?: {4}| {0,2}└ )/,
    tool: /^• (?:(?:Ran|Explored|Called|Searched|Viewed|Updated Plan|Waited|Interacted)\b[^]*\n *└ |(?:Edited|Added|Deleted) [^\n]*\(\+\d+ -\d+\)(?:\n|$))/,
  },
  claude: {
    prompt: '❯',
    idle: /^❯\s*$/,
    footer:
      /^(?:\? for shortcuts|(?:[⏵⏸]+ )?(?:accept edits on|(?:plan mode|auto mode|bypass permissions)(?: on)?)(?:\s+\(shift\+tab to cycle\))?|\(?shift\+tab(?: to cycle)?\)?)(?: · (?:[←↑→↓]|(?:ctrl|shift|alt|opt|cmd)\+\S+) (?:for|to) [a-z ]+)*$/i,
    error: /^ {0,4}⎿/,
    output: /^(?: {5}| {0,4}⎿ )/,
    tool: /^[⏺●] (?:[\w:.-]+|Web Search|[^\n]+ \(MCP\))\((?:[^\n]*\)$|[^]*\n *⎿ )|\(ctrl\+o to expand\)$/,
  },
  antigravity: {
    prompt: '>',
    idle: /^>\s*$/,
    footer:
      /^(?:\? for shortcuts|(?:gemini|claude|gpt)[\w .-]+ · \? for shortcuts|(?:plan|accept-edits|auto|best-of-n) mode(?:: .+)?(?: \(shift\+tab to cycle\))?|\(shift\+tab to cycle\))$/i,
    error: /^ {0,2}[■✕✗⚠]/,
  },
}

type LayoutSkip = 'layout_unrecognized' | 'footer_unrecognized' | 'banner_unrecognized'
export type DetectionSkip = LayoutSkip | 'quoted_banner'

function transcriptEnd(agent: Provider, lines: string[]): number | LayoutSkip {
  const { idle, footer, output } = layouts[agent]
  if (agent === 'codex' && lines.some((line) => /input disabled/i.test(line))) return 'layout_unrecognized'
  const tail = lines.slice(-12).map((line) => line.trimEnd())
  const offset = lines.length - tail.length
  function trim() {
    while (tail.length && !tail.at(-1)) tail.pop()
  }
  trim()
  if (!tail.length || tail.some((line) => !output?.test(line) && unsafe.test(line.trimStart())))
    return 'layout_unrecognized'
  const last = tail.pop()!.trimStart()
  const agentsFooter = agent === 'codex' && codexAgentsFooter.test(last)
  const modelFooter = agent === 'codex' && codexModelStatus.test(last)
  if (!agentsFooter && !modelFooter && !footer.test(last)) return 'footer_unrecognized'
  if (agentsFooter) {
    const status = tail.at(-1)?.trimStart() ?? ''
    if (codexModelStatus.test(status)) {
      const prompt = tail.at(-2) || tail.at(-3)
      const barePrompt = prompt?.trimEnd() === layouts.codex.prompt
      if (barePrompt && !/\d% | · .+ · /.test(status)) return 'layout_unrecognized'
      const fields = status.replace(/<[\w.-]+>/g, '')
      if (unsafe.test(status) || statusShell.test(fields) || statusQuestion.test(status))
        return 'layout_unrecognized'
      tail.pop()
    }
  }
  if (agent === 'codex' && !tail.at(-1)) tail.pop()
  if (agent === 'claude' && !separator.test(tail.at(-1) ?? '') && separator.test(tail.at(-2) ?? '')) {
    const status = tail.pop()!.trimStart()
    if (!status || unsafe.test(status) || statusShell.test(status) || statusQuestion.test(status))
      return 'layout_unrecognized'
  }
  const frame = agent !== 'codex' && separator.test(tail.at(-1) ?? '') ? tail.pop() : undefined
  tail.pop()
  // Orca strips the padding from every row, so a space after a placeholder was typed.
  if (!idle.test(lines[offset + tail.length] ?? '')) return 'layout_unrecognized'
  if (frame && tail.pop() !== frame) return 'layout_unrecognized'
  trim()
  if (agent === 'claude') {
    for (let n = 0; n < 3 && summary.test(tail.at(-1)?.trim() ?? ''); n++) {
      tail.pop()
      trim()
    }
  }
  return tail.length ? offset + tail.length - 1 : 'banner_unrecognized'
}

function withoutUsageStatus(lines: string[]) {
  const composer = lastIndex(lines, /^›/)
  return lines.flatMap((line, at) => {
    if (at >= composer || !codexUsageStatus.test(line)) return [line]
    return line.replace(codexUsageStatus, '') || []
  })
}

function lastIndex(rows: string[], pattern: RegExp) {
  for (let i = rows.length - 1; i >= 0; i--) if (pattern.test(rows[i]!)) return i
  return -1
}

// Codex prints usage warnings between a turn's rows and its limit banner.
function rowsBefore(agent: Provider, lines: string[], at: number) {
  const rows = lines.slice(0, at).map((line) => line.trimEnd())
  if (agent !== 'codex' || !layouts.codex.error.test(lines[at]!)) return rows
  for (;;) {
    const head = lastIndex(rows, /^\S/)
    const block = rows.slice(Math.max(0, head)).join('\n').trimEnd()
    if (!codexUsageWarning.test(block.replace(/\n {2}(?=\S)/g, ' '))) return rows
    rows.length = head
  }
}

type Origin = 'turn' | 'ambiguous' | 'quote'
function origin(agent: Provider, lines: string[], at: number): Origin {
  const { prompt, error, output, tool } = layouts[agent]
  const rows = rowsBefore(agent, lines, at)
  const gap = !rows.at(-1) || !lines[at - 1]!.trimEnd()
  while (rows.length && !rows.at(-1)) rows.pop()
  if (!rows.length) return 'turn'
  const marked = error.test(lines[at]!)
  if (agent === 'codex' && marked && codexCollapsedTool.test(rows.at(-1)!)) return 'turn'
  if (agent === 'codex' && marked && !gap && codexSubagentStatus.test(rows.at(-1)!)) {
    const previous = rows.at(-2)
    if (
      !previous ||
      previous.startsWith('› ') ||
      codexSubagentStatus.test(previous) ||
      codexCollapsedTool.test(previous)
    )
      return 'turn'
    return 'quote'
  }
  const flush = /^\S/.test(lines[at]!)
  const head = lastIndex(rows, /^[^\s└⎿]/)
  const block = rows.slice(Math.max(0, head))
  const header = block[0]!
  if (header[0] === prompt && /^\s+\S/.test(header.slice(1))) {
    const separate = !block.includes('') && (flush || (gap && agent === 'antigravity'))
    if (!marked && !separate) return 'quote'
    const answer = agent === 'antigravity' ? lastIndex(rows, /^\s*✦/) : -1
    if (answer < 0) return 'turn'
    return gap && rows.slice(answer, head).includes('') ? 'ambiguous' : 'quote'
  }
  if (tool?.test(block.join('\n'))) {
    const ended = gap || (marked && block.slice(1).some((row) => output?.test(row)))
    return ended && (marked || flush) ? 'turn' : 'quote'
  }
  return marked && gap ? 'ambiguous' : 'quote'
}

// Spaces and blank rows can change when a terminal resizes or a session reopens.
function turn(agent: Provider, lines: string[], at: number) {
  const rows = rowsBefore(agent, lines, at)
  const asked = lastIndex(rows, new RegExp('^' + layouts[agent].prompt + '\\s+\\S'))
  const start = asked < 0 ? lastIndex(rows, /^[^\s└⎿]/) : asked
  if (start < 0) return ''
  const rest = rows.slice(start + 1)
  const end = rest.findIndex((row) => /^(?:\S|\s*[└⎿])/.test(row))
  return [rows[start], ...(end < 0 ? rest : rest.slice(0, end))].join('').replace(/\s/g, '')
}

export function detect(agent: Provider, screen: string[], now: number): Limit | DetectionSkip {
  const lines = agent === 'codex' ? withoutUsageStatus(screen) : screen
  const end = transcriptEnd(agent, lines)
  if (typeof end === 'string') return end
  let candidates = [lines[end]!.trim()]
  for (let at = end; ; at--) {
    for (const raw of candidates) {
      const limit = parseBanner(agent, raw, now)
      if (!limit) continue
      const source = origin(agent, lines, at)
      if (source === 'quote') return 'quoted_banner'
      const fingerprint = createHash('sha256')
        .update(turn(agent, lines, at) + '\n' + raw)
        .digest('hex')
      if (source === 'turn') return { ...limit, fingerprint }
      return { ...limit, strong: false, fingerprint: 'ambiguous:' + fingerprint }
    }
    const part = at > 0 && end - at < 3 && agent !== 'antigravity' ? lines[at - 1]!.trim() : ''
    if (!part || part.startsWith(layouts[agent].prompt)) return 'banner_unrecognized'
    candidates = candidates.flatMap((rest) => [part + ' ' + rest, part + rest])
  }
}

function parseBanner(agent: Provider, raw: string, now: number): Omit<Limit, 'fingerprint'> | undefined {
  const line = raw.replace(/^(?:[■✕✗⚠⎿!]+\s*)?(?:error:\s*)?/i, '')
  const suffix = resetSuffix.exec(line)
  const base = suffix ? line.slice(0, suffix.index) : line
  const specific =
    banners[agent].test(base) ||
    (agent === 'codex' && suffix && /try again at/i.test(suffix[0]) && codexOffer.test(base)) ||
    (agent === 'claude' && /^api error: 429 \{.*"type":\s*"rate_limit_error".*\}$/i.test(line))
  if (!specific && !/^(?:api error: )?(?:429[: ]+)?rate limit (?:exceeded|reached)[.!]?$/i.test(line)) return
  const family = /\bgemini\b/i.test(line) ? 'gemini' : /\b(?:claude|gpt)\b/i.test(line) ? '3p' : undefined
  let reset = null
  if (suffix) {
    try {
      reset = resetTime(suffix, now)
    } catch {
      return
    }
    if (!reset || !Number.isFinite(reset) || reset <= now) return
  }
  return { strong: specific, reset, family }
}
