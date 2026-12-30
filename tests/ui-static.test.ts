import { describe, expect, test } from 'bun:test'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'

/**
 * The operator UI is a single HTML file with an inline script. There is no browser in the test run, so these
 * tests pull the relevant functions out of the file and run them against small fakes, plus a few static rules.
 */

const html = readFileSync(join(__dirname, '..', 'src', 'ui.html'), 'utf-8')
const script = /<script>([\s\S]*)<\/script>/.exec(html)![1]!

function sliceFunction(source: string, startMarker: string, endMarker: string): string {
  const start = source.indexOf(startMarker)
  const end = source.indexOf(endMarker, start)
  expect(start).toBeGreaterThanOrEqual(0)
  expect(end).toBeGreaterThan(start)
  return source.slice(start, end)
}

class FakeStorage {
  readonly data = new Map<string, string>()
  readonly writes: string[] = []
  getItem(k: string) {
    return this.data.has(k) ? this.data.get(k)! : null
  }
  setItem(k: string, v: string) {
    this.writes.push(k)
    this.data.set(k, v)
  }
  removeItem(k: string) {
    this.data.delete(k)
  }
}

const TOKEN = 'a'.repeat(40)
const LEGACY = 'b'.repeat(40)

function runResolveUiToken(opts: { hash?: string; local?: Record<string, string>; session?: Record<string, string>; prompt?: string | null }) {
  const localStorage = new FakeStorage()
  const sessionStorage = new FakeStorage()
  for (const [k, v] of Object.entries(opts.local ?? {})) localStorage.data.set(k, v)
  for (const [k, v] of Object.entries(opts.session ?? {})) sessionStorage.data.set(k, v)
  let prompted = 0
  const win = {
    location: { hash: opts.hash ?? '', pathname: '/', search: '' },
    prompt: () => {
      prompted++
      return opts.prompt ?? null
    },
  }
  const history = { replaceState: () => {} }
  const fn = new Function(
    'window',
    'localStorage',
    'sessionStorage',
    'history',
    `${sliceFunction(script, 'function resolveUiToken()', 'const UI_TOKEN')}\nreturn resolveUiToken()`
  )
  const token = fn(win, localStorage, sessionStorage, history) as string
  return { token, localStorage, sessionStorage, prompted }
}

describe('UI token storage', () => {
  test('a token from the URL hash is kept in sessionStorage only', () => {
    const r = runResolveUiToken({ hash: `#token=${TOKEN}` })
    expect(r.token).toBe(TOKEN)
    expect(r.sessionStorage.getItem('turnbus_ui_token')).toBe(TOKEN)
    expect(r.localStorage.writes).toEqual([])
    expect(r.localStorage.getItem('turnbus_ui_token')).toBeNull()
  })

  test('a token an older build left in localStorage is migrated to sessionStorage and removed', () => {
    const r = runResolveUiToken({ local: { turnbus_ui_token: LEGACY } })
    expect(r.token).toBe(LEGACY)
    expect(r.sessionStorage.getItem('turnbus_ui_token')).toBe(LEGACY)
    expect(r.localStorage.getItem('turnbus_ui_token')).toBeNull()
    expect(r.localStorage.writes).toEqual([])
    expect(r.prompted).toBe(0)
  })

  test('a fresh URL token replaces and clears the legacy one', () => {
    const r = runResolveUiToken({ hash: `#token=${TOKEN}`, local: { turnbus_ui_token: LEGACY } })
    expect(r.token).toBe(TOKEN)
    expect(r.sessionStorage.getItem('turnbus_ui_token')).toBe(TOKEN)
    expect(r.localStorage.getItem('turnbus_ui_token')).toBeNull()
  })

  test('an existing session token wins; a legacy value is still cleared', () => {
    const r = runResolveUiToken({ session: { turnbus_ui_token: TOKEN }, local: { turnbus_ui_token: LEGACY } })
    expect(r.token).toBe(TOKEN)
    expect(r.localStorage.getItem('turnbus_ui_token')).toBeNull()
  })

  test('a token typed at the prompt never touches localStorage', () => {
    const r = runResolveUiToken({ prompt: `  ${TOKEN}  ` })
    expect(r.prompted).toBe(1)
    expect(r.token).toBe(TOKEN)
    expect(r.sessionStorage.getItem('turnbus_ui_token')).toBe(TOKEN)
    expect(r.localStorage.writes).toEqual([])
  })

  test('the page never writes localStorage', () => {
    expect(script).not.toMatch(/localStorage\.setItem/)
  })
})

describe('state refresh coalescing', () => {
  function harness(fetchDelayMs: number) {
    const stats = { calls: 0, active: 0, maxActive: 0, renders: 0 }
    const stubs = {
      apiFetch: async () => {
        stats.calls++
        stats.active++
        stats.maxActive = Math.max(stats.maxActive, stats.active)
        await new Promise(r => setTimeout(r, fetchDelayMs))
        stats.active--
        return { paused: false, agents: [], channels: [], channelRoles: [], messages: [{ seq: stats.calls }], stuckDeliveries: [] }
      },
      state: { historyLoaded: false, messages: [], agents: [], channels: [], channelRoles: [], stuckDeliveries: [] } as Record<string, unknown>,
      mergeMessages: (a: unknown[], b: unknown[]) => [...a, ...b],
      updatePauseButton: () => {},
      renderViewHeading: () => {},
      renderSidebar: () => {},
      renderTimelineTools: () => {},
      renderStream: () => {
        stats.renders++
      },
    }
    const names = Object.keys(stubs)
    const body = `${sliceFunction(script, 'function refreshState()', 'function connectWs()')}
      return { refreshState }`
    const make = new Function(...names, 'let refreshInFlight = null; let refreshQueued = false;\n' + body)
    const { refreshState } = make(...names.map(n => (stubs as Record<string, unknown>)[n])) as { refreshState: () => Promise<void> }
    return { stats, refreshState }
  }

  test('a burst of triggers never runs two requests at once and collapses into one follow-up', async () => {
    const { stats, refreshState } = harness(30)
    await Promise.all(Array.from({ length: 25 }, () => refreshState()))
    expect(stats.maxActive).toBe(1)
    expect(stats.calls).toBe(2)
    expect(stats.renders).toBe(2)
  })

  test('triggers after the burst settles start a fresh request', async () => {
    const { stats, refreshState } = harness(5)
    await refreshState()
    await refreshState()
    expect(stats.calls).toBe(2)
    expect(stats.maxActive).toBe(1)
  })
})

describe('state refresh load', () => {
  type Data = { agents: Record<string, unknown>[]; messages: unknown[] }

  function harness() {
    const stats = { calls: 0, sidebar: 0, stream: 0 }
    const data: Data = { agents: [{ id: 'bob', nativeStatus: 'idle', lastSeenAt: 1 }], messages: [{ seq: 1 }] }
    const clock = { now: 100_000, timers: [] as { at: number; run: () => void }[] }
    const document = { hidden: false }
    const stubs = {
      apiFetch: async () => {
        stats.calls++
        return structuredClone({ ...data, channels: [], channelRoles: [], stuckDeliveries: [] })
      },
      state: { historyLoaded: false, messages: [], agents: [], channels: [], channelRoles: [], stuckDeliveries: [] },
      mergeMessages: (a: unknown[], b: unknown[]) => [...a, ...b],
      updatePauseButton: () => {},
      renderViewHeading: () => {},
      renderSidebar: () => void stats.sidebar++,
      renderTimelineTools: () => {},
      renderStream: () => void stats.stream++,
      formatDeliveryAge: () => 'just now',
      document,
      Date: { now: () => clock.now },
      setTimeout: (run: () => void, ms: number) => clock.timers.push({ at: clock.now + ms, run }),
    }
    const make = new Function(
      ...Object.keys(stubs),
      `let refreshInFlight = null; let refreshQueued = false;
      ${sliceFunction(script, 'function refreshState()', 'function connectWs()')}
      return { refreshState, scheduleRefresh, onVisibilityChange }`
    )
    const ui = make(...Object.values(stubs)) as {
      refreshState: () => Promise<void>
      scheduleRefresh: () => void
      onVisibilityChange: () => void
    }
    /** Moves the clock forward, running due timers and letting their requests finish. */
    const advance = async (ms: number) => {
      const end = clock.now + ms
      for (let due; (due = clock.timers.find(t => t.at <= end)); ) {
        clock.timers.splice(clock.timers.indexOf(due), 1)
        clock.now = Math.max(clock.now, due.at)
        due.run()
        await Bun.sleep(0)
      }
      clock.now = end
    }
    return { ui, stats, data, document, advance }
  }

  test('a steady stream of server pushes reloads at most once every three seconds', async () => {
    const { ui, stats, advance } = harness()
    for (let i = 0; i < 30; i++) {
      ui.scheduleRefresh()
      await advance(500)
    }
    expect(stats.calls).toBe(6) // t = 0, 3, 6, 9, 12 and 15 s
  })

  test('nothing is loaded while the page is hidden, and it catches up when shown', async () => {
    const { ui, stats, document, advance } = harness()
    document.hidden = true
    for (let i = 0; i < 10; i++) ui.scheduleRefresh()
    await advance(10_000)
    expect(stats.calls).toBe(0)
    document.hidden = false
    ui.onVisibilityChange()
    await advance(0)
    expect(stats.calls).toBe(1)
  })

  test('panels are redrawn only when what they show changes', async () => {
    const { ui, stats, data } = harness()
    await ui.refreshState()
    data.agents[0]!.lastSeenAt = 2
    await ui.refreshState()
    expect([stats.sidebar, stats.stream]).toEqual([1, 1])
    data.agents[0]!.nativeStatus = 'active'
    await ui.refreshState()
    expect([stats.sidebar, stats.stream]).toEqual([2, 1])
    data.messages.push({ seq: 2 })
    await ui.refreshState()
    expect([stats.sidebar, stats.stream]).toEqual([2, 2])
  })

  test('server pushes go through the throttle', () => {
    expect(script).toMatch(/msg\.type === "state_changed"\) \{\s*scheduleRefresh\(\);/)
    expect(script).toContain('addEventListener("visibilitychange", onVisibilityChange)')
  })
})

class FakeNode {
  children: FakeNode[] = []
  href?: string
  start?: number
  constructor(readonly tag: string, public text = '') {}
  appendChild(child: FakeNode) {
    this.children.push(child)
    return child
  }
  set textContent(value: string) {
    this.children = [new FakeNode('#text', value)]
  }
  get html(): string {
    if (this.tag === '#text') return this.text.replaceAll('<', '&lt;')
    const inner = this.children.map(c => c.html).join('')
    if (this.tag === 'root') return inner
    const attrs = (this.href ? ` href="${this.href}"` : '') + (this.start && this.start !== 1 ? ` start="${this.start}"` : '')
    return `<${this.tag}${attrs}>${inner}</${this.tag}>`
  }
}

describe('markdown in message bodies', () => {
  const document = { createElement: (tag: string) => new FakeNode(tag), createTextNode: (text: string) => new FakeNode('#text', text) }
  const renderMarkdown = new Function(
    'document',
    `${sliceFunction(script, 'const MD_MAX_DEPTH', 'function renderStream(')}\nreturn renderMarkdown`
  )(document) as (parent: FakeNode, source: string) => void
  const md = (source: string) => {
    const root = new FakeNode('root')
    renderMarkdown(root, source)
    return root.html
  }

  test('formats the markdown agents commonly write', () => {
    expect(md('## Done\n**2 fixes** in `db.ts`, *not* ~~three~~.')).toBe(
      '<h4>Done</h4><p><strong>2 fixes</strong> in <code>db.ts</code>, <em>not</em> <del>three</del>.</p>')
    expect(md('line one\nline two\n\nnext')).toBe('<p>line one\nline two</p><p>next</p>')
    expect(md('```ts\nconst a = **1**\n\n  b()\n```')).toBe('<pre><code>const a = **1**\n\n  b()</code></pre>')
    expect(md('```inline``` here')).toBe('<p><code>inline</code> here</p>')
    expect(md('> quoted\n---')).toBe('<blockquote><p>quoted</p></blockquote><hr></hr>')
  })

  test('lists, nesting and tables', () => {
    expect(md('- a\n  - b\n\n- c')).toBe('<ul><li><p>a</p><ul><li><p>b</p></li></ul></li><li><p>c</p></li></ul>')
    expect(md('3) x\n4) y')).toBe('<ol start="3"><li><p>x</p></li><li><p>y</p></li></ol>')
    expect(md('It shipped in\n2026. Then more.')).toBe('<p>It shipped in\n2026. Then more.</p>')
    expect(md('| a | b |\n|---|---|\n| `x` | y \\| z |')).toBe(
      '<table><tr><th>a</th><th>b</th></tr><tr><td><code>x</code></td><td>y | z</td></tr></table>')
  })

  test('globs, identifiers and arithmetic are left as written', () => {
    for (const text of ['src/**/*.ts and tests/*.ts', 'see *.ts and *.js', '__init__ and file_name_here', '2 * 3 * 4', '#turnbus @bob']) {
      expect(md(text)).toBe(`<p>${text}</p>`)
    }
  })

  test('untrusted text cannot add HTML, load images or run script', () => {
    expect(md('<img src=x onerror=alert(1)>')).toBe('<p>&lt;img src=x onerror=alert(1)></p>')
    for (const text of ['[x](javascript:alert(1))', '[x](data:text/html,hi)', '[x](/api/ui/pause)', '[x](JavaScript:alert(1))']) {
      expect(md(text)).not.toContain('<a')
    }
    expect(md('![pic](https://example.com/a.png)')).toBe('<p><a href="https://example.com/a.png">pic</a></p>')
    expect(md('see https://example.com/a_(b).')).toBe(
      '<p>see <a href="https://example.com/a_(b)">https://example.com/a_(b)</a>.</p>')
  })

  test('hostile input the size of a whole message still renders quickly', () => {
    const started = performance.now()
    for (const unit of ['*a ', '**a ', '[', '[a](', '`', '` ', '> ', '- ', '  - a\n', '|', 'http://', '(*']) {
      md(unit.repeat(Math.ceil(50_000 / unit.length)))
    }
    md('>'.repeat(200_000))
    md('- a' + '\n'.repeat(100_000) + '  b')
    md('a|b\n-|' + ' '.repeat(100_000) + 'x')
    for (const marker of ['#', '-', '```']) md(marker + ' '.repeat(100_000) + '\u2028')
    expect(performance.now() - started).toBeLessThan(5_000)
  })
})

describe('static rules', () => {
  test('no innerHTML-style sinks and no dynamic code', () => {
    expect(script).not.toMatch(/innerHTML|outerHTML|insertAdjacentHTML|document\.write|\beval\(|new Function\(/)
  })

  test('only same-origin requests: no absolute http(s) URLs in the page', () => {
    expect(html).not.toMatch(/(?:src|href|action)\s*=\s*["']https?:/i)
    expect(script).not.toMatch(/fetch\(\s*["'`]https?:/)
  })

  test('every element id the script looks up exists in the markup', () => {
    const ids = [...script.matchAll(/getElementById\("([^"]+)"\)/g)].map(m => m[1]!)
    expect(ids.length).toBeGreaterThan(30)
    expect(ids.filter(id => !html.includes(`id="${id}"`))).toEqual([])
  })

  test('statuses, roles and the edited flag are rendered', () => {
    for (const needle of ['/api/agents/status', '/api/channels/role', 'role-chip', 'nav-status', 'edited-flag', 'sender_role', 'channelRoles']) {
      expect(script + html).toContain(needle)
    }
  })
})
