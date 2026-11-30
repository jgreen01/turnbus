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
        return { paused: false, agents: [], channels: [], channelRoles: [], messages: [], stuckDeliveries: [] }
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
