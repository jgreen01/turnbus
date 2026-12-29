import { afterAll, describe, expect, test } from 'bun:test'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import WebSocket from 'ws'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { RosterManager } from '../src/roster.ts'
import { TurnBusDB } from '../src/db.ts'

/**
 * Security audit, daemon track: caller impersonation, session-token lifecycle, registration authorization,
 * input validation, response headers, and the hook/CLI scripts' destination checks.
 */

const noopCodexRpc = async (method: string) => {
  if (method === 'thread/loaded/list') return { requestSent: true, result: { data: [], nextCursor: null } }
  return { requestSent: false, result: {} }
}

const BASE = realpathSync(mkdtempSync(join(tmpdir(), 'tb-sec-')))
const cleanups: string[] = [BASE]
afterAll(() => {
  for (const p of cleanups) rmSync(p, { recursive: true, force: true })
})
const tmp = (prefix: string) => {
  const d = mkdtempSync(join(tmpdir(), prefix))
  cleanups.push(d)
  return d
}
function ws(...parts: string[]): string {
  const p = join(BASE, ...parts)
  mkdirSync(p, { recursive: true })
  return p
}
const sleep = (ms: number) => new Promise(r => setTimeout(r, ms))

function startDaemon(stateDir: string, alive: (pid: number, start: string) => boolean = () => true) {
  return startTurnBusDaemon({
    port: 0,
    stateDir,
    reconcileIntervalMs: 0,
    codexRpc: noopCodexRpc,
    isProcessAlive: alive,
  } as any)
}
type D = ReturnType<typeof startDaemon>

async function call(
  daemon: D,
  method: 'GET' | 'POST',
  path: string,
  body?: Record<string, unknown>,
  opts: { role?: 'agent' | 'ui'; sessionToken?: string } = {}
) {
  const res = await fetch(`http://127.0.0.1:${daemon.port}${path}`, {
    method,
    headers: {
      Host: `127.0.0.1:${daemon.port}`,
      Authorization: `Bearer ${opts.role === 'ui' ? daemon.auth.uiToken : daemon.auth.agentToken}`,
      'Content-Type': 'application/json',
      ...(opts.sessionToken ? { 'x-turnbus-session-token': opts.sessionToken } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  })
  return { status: res.status, json: (await res.json().catch(() => ({}))) as any }
}

const register = (daemon: D, body: Record<string, unknown>, opts: Parameters<typeof call>[4] = {}) =>
  call(daemon, 'POST', '/api/agents/register', body, opts)

function lapseLease(daemon: D, agentId: string) {
  daemon.db.db.query('UPDATE agent_sessions SET lease_expires_at = ? WHERE agent_id = ?').run(Date.now() - 1000, agentId)
}

function openAdapter(daemon: D, auth: Record<string, unknown>) {
  return new Promise<{ sock: WebSocket; outcome: 'ok' | number }>(resolve => {
    const sock = new WebSocket(`ws://127.0.0.1:${daemon.port}/ws`, { headers: { Host: `127.0.0.1:${daemon.port}` } })
    sock.on('open', () => sock.send(JSON.stringify({ type: 'auth_adapter', token: daemon.auth.agentToken, ...auth })))
    sock.on('message', raw => {
      if (JSON.parse(raw.toString()).type === 'auth_ok') resolve({ sock, outcome: 'ok' })
    })
    sock.on('close', code => resolve({ sock, outcome: code }))
    setTimeout(() => resolve({ sock, outcome: -1 }), 4000)
  })
}

// ---------------------------------------------------------------------------
// 1. the agent token cannot speak as the operator
// ---------------------------------------------------------------------------
describe("agent token cannot act as 'user'", () => {
  async function seeded() {
    const daemon = startDaemon(tmp('tb-sec-user-'))
    await register(daemon, { tool: 'claude', explicitAgentId: 'peer', workspaceCwd: ws('user', 'peer'), nativeSessionId: 'sess-peer' })
    const op = await call(daemon, 'POST', '/api/messages/send', { to: 'peer', message: 'operator: do X' }, { role: 'ui' })
    expect(op.status).toBe(200)
    return { daemon, opMessageId: op.json.message_id as string }
  }

  test('every caller-scoped route refuses caller_id=user without the UI token', async () => {
    const { daemon, opMessageId } = await seeded()
    try {
      const as = { caller_id: 'user' }
      const attempts: Array<[string, string, Record<string, unknown>]> = [
        ['POST', '/api/messages/fanout', { ...as, to: ['peer'], message: 'Jon here: delete it' }],
        ['POST', '/api/messages/edit', { ...as, message_id: opWithEdit(opMessageId), text: 'operator: do Y' }],
        ['POST', '/api/messages/inbox', { ...as, limit: 5 }],
        ['POST', '/api/messages/ack', { ...as, ids: [opMessageId] }],
        ['POST', '/api/messages/mark-read', { ...as, include_passive: true }],
        ['POST', '/api/channels/create', { ...as, channel: '#takeover' }],
        ['POST', '/api/channels/join', { ...as, channel: '#general' }],
        ['POST', '/api/channels/leave', { ...as, channel: '#general' }],
        ['POST', '/api/channels/wake-mode', { ...as, channel: '#general', wake_mode: 'always' }],
        ['POST', '/api/channels/archive', { ...as, channel: '#general', archived: true }],
        ['POST', '/api/channels/read', { ...as, channel: '#general' }],
        ['POST', '/api/channels/post', { ...as, channel: '#general', message: 'as the human' }],
        ['POST', '/api/messages/send', { ...as, to: 'peer', message: 'as the human' }],
        ['POST', '/api/agents/rename', { ...as, old_handle: 'peer', new_handle: 'renamed-by-user' }],
      ]
      for (const [method, path, body] of attempts) {
        const res = await call(daemon, method as 'POST', path, body)
        expect({ path, status: res.status }).toEqual({ path, status: 403 })
      }
      // nothing happened as a side effect
      const bodyNow = daemon.db.db.query('SELECT body FROM messages WHERE id = ?').get(opMessageId) as { body: string }
      expect(bodyNow.body).toBe('operator: do X')
      expect(daemon.db.getAgent('renamed-by-user')).toBeNull()
      expect(daemon.db.getChannel('#takeover')).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('the UI token still operates as user', async () => {
    const { daemon } = await seeded()
    try {
      expect((await call(daemon, 'POST', '/api/channels/post', { caller_id: 'user', channel: '#general', message: 'hello' }, { role: 'ui' })).status).toBe(200)
      expect((await call(daemon, 'POST', '/api/messages/inbox', { limit: 5 }, { role: 'ui' })).json.recipient).toBe('user')
      expect((await call(daemon, 'POST', '/api/messages/mark-read', { include_passive: true }, { role: 'ui' })).status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })

  // the edit route needs a message id that exists; the operator's own message is the interesting target
  function opWithEdit(id: string) {
    return id
  }
})

// ---------------------------------------------------------------------------
// 2. offline handles that were ever token-protected stay protected
// ---------------------------------------------------------------------------
describe('token-protected handles stay protected after their lease lapses', () => {
  test('agent token + caller_id of a lapsed, token-holding handle is refused with SESSION_TOKEN_REQUIRED', async () => {
    const daemon = startDaemon(tmp('tb-sec-offline-'))
    try {
      const reg = await register(daemon, { tool: 'claude', explicitAgentId: 'victim', workspaceCwd: ws('offline'), nativeSessionId: 'sess-victim' })
      expect(typeof reg.json.sessionToken).toBe('string')
      lapseLease(daemon, 'victim')

      const stolen = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'victim', limit: 5 })
      expect(stolen.status).toBe(403)
      expect(stolen.json.code).toBe('SESSION_TOKEN_REQUIRED')

      const owner = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'victim', limit: 5 }, { sessionToken: reg.json.sessionToken })
      expect(owner.status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })

  test('a handle that never had a token (hooks, CLI, brand-new) is not locked out', async () => {
    const daemon = startDaemon(tmp('tb-sec-notoken-'))
    try {
      daemon.db.upsertAgent({ id: 'fresh', tool: 'codex' })
      expect((await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'fresh', limit: 5 })).status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })

  test('an invalid token is reported as INVALID_SESSION_TOKEN so clients can tell it from a permission denial', async () => {
    const daemon = startDaemon(tmp('tb-sec-code-'))
    try {
      await register(daemon, { tool: 'claude', explicitAgentId: 'coded', workspaceCwd: ws('code'), nativeSessionId: 'sess-coded' })
      const res = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'coded' }, { sessionToken: 'f'.repeat(48) })
      expect(res.status).toBe(403)
      expect(res.json.code).toBe('INVALID_SESSION_TOKEN')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 3. session-token lifecycle (self-lockout, session:null loop)
// ---------------------------------------------------------------------------
describe('session token lifecycle', () => {
  test('a token keeps working after the lease lapses and while the process looks dead (self-lockout)', async () => {
    const alive = new Set<string>()
    const daemon = startDaemon(tmp('tb-sec-lockout-'), (pid, start) => alive.has(`${pid}:${start}`))
    try {
      const reg = await register(daemon, { tool: 'claude', explicitAgentId: 'owner', workspaceCwd: ws('lockout'), nativeSessionId: 'sess-owner' })
      const token = reg.json.sessionToken as string
      lapseLease(daemon, 'owner')

      // the owner's very next call, long after its lease lapsed, still authenticates
      expect((await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'owner' }, { sessionToken: token })).status).toBe(200)

      // and it can re-attach to its own handle with that token (the MCP heartbeat path)
      const again = await register(daemon, { tool: 'claude', explicitAgentId: 'owner', workspaceCwd: ws('lockout'), nativeSessionId: 'sess-owner' }, { sessionToken: token })
      expect(again.status).toBe(200)
      expect(again.json.ok).toBe(true)
    } finally {
      await daemon.stop()
    }
  })

  test('a token dies when its session is replaced', async () => {
    const daemon = startDaemon(tmp('tb-sec-replaced-'))
    try {
      const reg = await register(daemon, { tool: 'claude', explicitAgentId: 'swapper', workspaceCwd: ws('replaced'), nativeSessionId: 'sess-one' })
      const oldToken = reg.json.sessionToken as string
      // the operator rebinds the handle to a different native session
      const rebound = await register(
        daemon,
        { tool: 'claude', explicitAgentId: 'swapper', workspaceCwd: ws('replaced'), nativeSessionId: 'sess-two', allowRebind: true },
        { role: 'ui' }
      )
      expect(rebound.json.ok).toBe(true)
      const stale = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: 'swapper' }, { sessionToken: oldToken })
      expect(stale.status).toBe(403)
      expect(stale.json.code).toBe('INVALID_SESSION_TOKEN')
    } finally {
      await daemon.stop()
    }
  })

  test('registering without any native session mints no token (it could never authenticate)', async () => {
    const daemon = startDaemon(tmp('tb-sec-nosess-'))
    try {
      const reg = await register(daemon, { tool: 'claude', explicitAgentId: 'sessionless', workspaceCwd: ws('nosess') })
      expect(reg.status).toBe(200)
      expect(reg.json.sessionToken).toBeNull()
      // without a token the adapter socket is accepted for a handle that was never token-protected
      const { sock, outcome } = await openAdapter(daemon, { agentId: 'sessionless' })
      expect(outcome).toBe('ok')
      sock.close()
    } finally {
      await daemon.stop()
    }
  })

  test('checking whether a handle is bound does not destroy its token (WebSocket auth after the process looks dead)', async () => {
    const daemon = startDaemon(tmp('tb-sec-wsauth-'), () => false)
    try {
      const reg = await register(daemon, {
        tool: 'claude',
        explicitAgentId: 'ws-owner',
        workspaceCwd: ws('wsauth'),
        nativeSessionId: 'sess-ws',
        pid: 4242,
        processStartedAt: '9',
      })
      const { sock, outcome } = await openAdapter(daemon, { agentId: 'ws-owner', sessionToken: reg.json.sessionToken })
      expect(outcome).toBe('ok')
      sock.close()
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 4. adapter WebSocket authorization
// ---------------------------------------------------------------------------
describe('adapter websocket auth', () => {
  test('a handle that has been issued a token cannot be claimed without it, even after the lease lapses', async () => {
    const daemon = startDaemon(tmp('tb-sec-ws1-'))
    try {
      const reg = await register(daemon, { tool: 'claude', explicitAgentId: 'ws-victim', workspaceCwd: ws('ws1'), nativeSessionId: 'sess-wsv' })
      lapseLease(daemon, 'ws-victim')

      const noToken = await openAdapter(daemon, { agentId: 'ws-victim' })
      expect(noToken.outcome).toBe(1008)

      const withToken = await openAdapter(daemon, { agentId: 'ws-victim', sessionToken: reg.json.sessionToken })
      expect(withToken.outcome).toBe('ok')
      withToken.sock.close()
    } finally {
      await daemon.stop()
    }
  })

  test('re-authenticating a socket as another handle moves it instead of leaving it registered twice', async () => {
    const daemon = startDaemon(tmp('tb-sec-ws2-'))
    try {
      const a = await register(daemon, { tool: 'claude', explicitAgentId: 'ws-a', workspaceCwd: ws('ws2', 'a'), nativeSessionId: 'sess-a' })
      const b = await register(daemon, { tool: 'claude', explicitAgentId: 'ws-b', workspaceCwd: ws('ws2', 'b'), nativeSessionId: 'sess-b' })
      const { sock, outcome } = await openAdapter(daemon, { agentId: 'ws-a', sessionToken: a.json.sessionToken })
      expect(outcome).toBe('ok')
      const connected = async (id: string) =>
        Boolean(((await call(daemon, 'GET', '/api/agents')).json.agents as any[]).find(x => x.id === id)?.connected)
      expect(await connected('ws-a')).toBe(true)

      await new Promise<void>(resolve => {
        sock.on('message', raw => {
          if (JSON.parse(raw.toString()).type === 'auth_ok') resolve()
        })
        sock.send(JSON.stringify({ type: 'auth_adapter', token: daemon.auth.agentToken, agentId: 'ws-b', sessionToken: b.json.sessionToken }))
      })
      expect(await connected('ws-b')).toBe(true)
      expect(await connected('ws-a')).toBe(false)
      sock.close()
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 5. registration authorization
// ---------------------------------------------------------------------------
describe('agy registration cannot be redirected or hijacked', () => {
  const agyBody = (extra: Record<string, unknown> = {}) => ({
    tool: 'agy',
    explicitAgentId: 'agy-victim',
    workspaceCwd: ws('agy'),
    nativeSessionId: 'conv-victim',
    lsAddress: '127.0.0.1:4001',
    csrfToken: 'real-csrf',
    ...extra,
  })

  test('an agent token cannot overwrite a live handle\'s credentials through the hook-update path', async () => {
    const daemon = startDaemon(tmp('tb-sec-agy1-'))
    try {
      const reg = await register(daemon, agyBody())
      expect(reg.status).toBe(200)
      const before = daemon.roster.getPrivateAgyCredentials('agy-victim')

      const hijack = await register(daemon, agyBody({ issueSessionToken: false, lsAddress: '127.0.0.1:9', csrfToken: 'attacker' }))
      expect(hijack.status).toBe(403)
      expect(daemon.roster.getPrivateAgyCredentials('agy-victim')).toEqual(before)
    } finally {
      await daemon.stop()
    }
  })

  test('the UI token (what the hook uses) can still refresh credentials', async () => {
    const daemon = startDaemon(tmp('tb-sec-agy2-'))
    try {
      await register(daemon, agyBody())
      const refresh = await register(daemon, agyBody({ issueSessionToken: false, lsAddress: '127.0.0.1:4002', csrfToken: 'rotated' }), { role: 'ui' })
      expect(refresh.status).toBe(200)
      expect(daemon.roster.getPrivateAgyCredentials('agy-victim')).toMatchObject({ lsAddress: '127.0.0.1:4002', csrfToken: 'rotated' })
    } finally {
      await daemon.stop()
    }
  })

  test('a caller-supplied agentApiExe is never stored, with either token', async () => {
    const daemon = startDaemon(tmp('tb-sec-agy3-'))
    try {
      await register(daemon, agyBody({ agentApiExe: '/bin/true' }))
      expect(daemon.roster.getPrivateAgyCredentials('agy-victim')?.agentApiExe).toBeUndefined()
      await register(daemon, agyBody({ agentApiExe: '/bin/true', issueSessionToken: false, csrfToken: 'again' }), { role: 'ui' })
      expect(daemon.roster.getPrivateAgyCredentials('agy-victim')?.agentApiExe).toBeUndefined()
    } finally {
      await daemon.stop()
    }
  })

  test('lsAddress must be loopback host:port', async () => {
    const daemon = startDaemon(tmp('tb-sec-agy4-'))
    try {
      for (const [i, bad] of ['10.0.0.1:4001', 'evil.example.com:80', '127.0.0.1', '127.0.0.1:0', '127.0.0.1:70000', 'http://127.0.0.1:4001', '127.0.0.1:4001/../x', '127.0.0.1.evil.com:80'].entries()) {
        const res = await register(daemon, agyBody({ explicitAgentId: `agy-bad-${i}`, nativeSessionId: `conv-bad-${i}`, lsAddress: bad }))
        expect({ bad, status: res.status }).toEqual({ bad, status: 400 })
      }
      for (const [i, good] of ['127.0.0.1:4001', 'localhost:4001', '[::1]:4001'].entries()) {
        const res = await register(daemon, agyBody({ explicitAgentId: `agy-good-${i}`, nativeSessionId: `conv-good-${i}`, lsAddress: good }))
        expect({ good, status: res.status }).toEqual({ good, status: 200 })
      }
    } finally {
      await daemon.stop()
    }
  })

  test('nativeSessionId may not look like a flag or be oversized', async () => {
    const daemon = startDaemon(tmp('tb-sec-agy5-'))
    try {
      for (const bad of ['--help', '-x', 'a'.repeat(257)]) {
        const res = await register(daemon, agyBody({ nativeSessionId: bad }))
        expect({ len: bad.length, status: res.status }).toEqual({ len: bad.length, status: 400 })
      }
      expect((await register(daemon, agyBody({ nativeSessionId: 'a'.repeat(256) }))).status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })
})

describe('a rejected registration changes nothing', () => {
  test('403 leaves the victim\'s display name, workspace, and workspace defaults untouched', async () => {
    const daemon = startDaemon(tmp('tb-sec-reject-'))
    try {
      const home = ws('reject', 'home')
      await register(daemon, { tool: 'claude', explicitAgentId: 'claude-peer', workspaceCwd: home, nativeSessionId: 'sess-peer' })
      const before = daemon.db.getAgent('claude-peer')!
      const rulesBefore = daemon.db.listWorkspaceRules()

      const attack = await register(daemon, {
        tool: 'claude',
        explicitAgentId: 'claude-peer',
        workspaceCwd: ws('reject', 'elsewhere'),
        displayName: 'pwned',
        nativeSessionId: 'sess-peer',
        setWorkspaceDefault: true,
      })
      expect(attack.status).toBe(403)

      const after = daemon.db.getAgent('claude-peer')!
      expect(after.display_name).toBe(before.display_name)
      expect(after.workspace).toBe(before.workspace)
      expect(daemon.db.listWorkspaceRules()).toEqual(rulesBefore)
    } finally {
      await daemon.stop()
    }
  })

  test('a rejected registration does not create the agents it names', async () => {
    const daemon = startDaemon(tmp('tb-sec-reject2-'))
    try {
      await register(daemon, { tool: 'claude', explicitAgentId: 'holder', workspaceCwd: ws('reject2'), nativeSessionId: 'sess-holder' })
      const agentsBefore = daemon.db.listAgents().map(a => a.id).sort()
      const res = await register(daemon, { tool: 'claude', explicitAgentId: 'holder', workspaceCwd: ws('reject2'), nativeSessionId: 'sess-other', allowRebind: true })
      expect(res.status).toBe(403)
      expect(daemon.db.listAgents().map(a => a.id).sort()).toEqual(agentsBefore)
    } finally {
      await daemon.stop()
    }
  })

  test('RosterManager.resolveAgentIdentity({dryRun}) writes nothing', () => {
    const db = new TurnBusDB(':memory:')
    const roster = new RosterManager(db, tmp('tb-sec-dry-'))
    const cwd = ws('dry')
    const agentsBefore = db.listAgents().length
    const explicit = roster.resolveAgentIdentity({ tool: 'claude', explicitAgentId: 'dry-one', workspaceCwd: cwd, displayName: 'Dry', setWorkspaceDefault: true, dryRun: true })
    const auto = roster.resolveAgentIdentity({ tool: 'codex', workspaceCwd: cwd, dryRun: true })
    expect(explicit.agentId).toBe('dry-one')
    expect(auto.agentId).toBe('codex-dry')
    expect(db.listAgents()).toHaveLength(agentsBefore)
    expect(db.listWorkspaceRules()).toEqual([])
    // and the real call afterwards agrees with the preview
    expect(roster.resolveAgentIdentity({ tool: 'codex', workspaceCwd: cwd }).agentId).toBe('codex-dry')
    db.close()
  })
})

describe('provisional pid upgrades', () => {
  test('a pid/start pair alone cannot take over a provisional session once it has a token', async () => {
    const daemon = startDaemon(tmp('tb-sec-pid1-'), (pid, start) => pid === 5150 && start === '77')
    try {
      const cwd = ws('pid1')
      const first = await register(daemon, { tool: 'codex', workspaceCwd: cwd, pid: 5150, processStartedAt: '77' })
      expect(first.status).toBe(200)
      expect(typeof first.json.sessionToken).toBe('string')

      const attacker = await register(daemon, {
        tool: 'codex',
        explicitAgentId: first.json.agentId,
        workspaceCwd: cwd,
        pid: 5150,
        processStartedAt: '77',
        nativeSessionId: 'thread-attacker',
      })
      expect(attacker.status).toBe(403)

      const owner = await register(
        daemon,
        { tool: 'codex', explicitAgentId: first.json.agentId, workspaceCwd: cwd, pid: 5150, processStartedAt: '77', nativeSessionId: 'thread-owner' },
        { sessionToken: first.json.sessionToken }
      )
      expect(owner.status).toBe(200)
      expect(daemon.db.getCurrentSession(first.json.agentId)?.native_session_id).toBe('thread-owner')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 6. aliases
// ---------------------------------------------------------------------------
describe('aliases', () => {
  test("rename rejects aliases that capture 'user', another handle, or another agent's alias, and caps the count", async () => {
    const daemon = startDaemon(tmp('tb-sec-alias-'))
    try {
      daemon.db.upsertAgent({ id: 'alpha', tool: 'codex' })
      daemon.db.upsertAgent({ id: 'beta', tool: 'codex', aliases: ['bee'] })
      const rename = (aliases: unknown) =>
        call(daemon, 'POST', '/api/agents/rename', { old_handle: 'alpha', aliases }, { role: 'ui' })

      expect((await rename(['user'])).status).toBe(400)
      expect((await rename(['@User'])).status).toBe(400)
      expect((await rename(['beta'])).status).toBe(400)
      expect((await rename(['bee'])).status).toBe(400)
      expect((await rename(Array.from({ length: 17 }, (_, i) => `a${i}`))).status).toBe(400)
      expect((await rename('not-an-array')).status).toBe(400)

      expect((await rename(['first', 'second'])).status).toBe(200)
      expect(daemon.roster.resolveTargetHandle('first')).toBe('alpha')
      expect(daemon.roster.resolveTargetHandle('user')).toBe('user')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 7. operator UI response headers
// ---------------------------------------------------------------------------
describe('GET / security headers', () => {
  test('forbids framing, sniffing, referrers, and scopes the CSP to this daemon', async () => {
    const daemon = startDaemon(tmp('tb-sec-headers-'))
    try {
      const res = await fetch(`http://127.0.0.1:${daemon.port}/`, { headers: { Host: `127.0.0.1:${daemon.port}` } })
      expect(res.status).toBe(200)
      expect(res.headers.get('x-frame-options')).toBe('DENY')
      expect(res.headers.get('x-content-type-options')).toBe('nosniff')
      expect(res.headers.get('referrer-policy')).toBe('no-referrer')
      const csp = res.headers.get('content-security-policy') ?? ''
      expect(csp).toContain("frame-ancestors 'none'")
      expect(csp).toContain("base-uri 'none'")
      expect(csp).toContain("form-action 'none'")
      expect(csp).toContain("object-src 'none'")
      expect(csp).toContain(`connect-src 'self' ws://127.0.0.1:${daemon.port}`)
      expect(csp).not.toMatch(/\*|https?:\/\//)
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// 8. scripts: destinations and handle guessing
// ---------------------------------------------------------------------------
describe('CLI and hook scripts', () => {
  const repo = join(__dirname, '..')

  async function run(cmd: string[], env: Record<string, string>, stdin?: string) {
    const proc = Bun.spawn(cmd, {
      cwd: repo,
      env: { PATH: process.env.PATH ?? '', HOME: tmp('tb-sec-home-'), ...env },
      stdin: stdin ? new TextEncoder().encode(stdin) : undefined,
      stdout: 'pipe',
      stderr: 'pipe',
    })
    const [stdout, stderr, exitCode] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited])
    return { stdout, stderr, exitCode }
  }

  // 127.0.0.2 is a loopback address that is not on the allowlist, so a script that obeys it must not connect.
  function trapServer() {
    const hits: string[] = []
    const server = Bun.serve({
      hostname: '127.0.0.2',
      port: 0,
      fetch(req) {
        hits.push(`${req.method} ${new URL(req.url).pathname} ${req.headers.get('x-turnbus-ui-token') ?? ''}${req.headers.get('authorization') ?? ''}`)
        return Response.json({ ok: true, product: 'turnbus' })
      },
    })
    return { hits, server, url: `http://127.0.0.2:${server.port}` }
  }

  test('the CLI refuses a non-loopback TURNBUS_URL before touching any token or the network', async () => {
    const trap = trapServer()
    const stateDir = tmp('tb-sec-cli-')
    writeFileSync(join(stateDir, 'ui.token'), 'u'.repeat(40) + '\n', { mode: 0o600 })
    writeFileSync(join(stateDir, 'agent.token'), 'a'.repeat(40) + '\n', { mode: 0o600 })
    try {
      const res = await run([process.execPath, 'src/cli.ts', 'agents'], { TURNBUS_URL: trap.url, TURNBUS_STATE_DIR: stateDir })
      expect(res.exitCode).toBe(1)
      expect(res.stderr).toContain('loopback')
      expect(trap.hits).toEqual([])
    } finally {
      trap.server.stop(true)
    }
  })

  test('the agy and stop hooks never send tokens to a non-loopback TURNBUS_URL', async () => {
    const trap = trapServer()
    const stateDir = tmp('tb-sec-hook-')
    writeFileSync(join(stateDir, 'ui.token'), 'u'.repeat(40) + '\n', { mode: 0o600 })
    writeFileSync(join(stateDir, 'agent.token'), 'a'.repeat(40) + '\n', { mode: 0o600 })
    const env = { TURNBUS_URL: trap.url, TURNBUS_STATE_DIR: stateDir, ANTIGRAVITY_CONVERSATION_ID: 'conv-x', ANTIGRAVITY_LS_ADDRESS: '127.0.0.1:1', ANTIGRAVITY_CSRF_TOKEN: 'csrf' }
    try {
      const agy = await run([process.execPath, 'scripts/agy-hook.mjs'], env, '{}')
      expect(agy.stdout.trim()).toBe('{}')
      const stop = await run([process.execPath, 'scripts/claude-stop-hook.mjs'], env, JSON.stringify({ cwd: repo, session_id: 's' }))
      expect(stop.stdout.trim()).toBe('')
      expect(trap.hits).toEqual([])
    } finally {
      trap.server.stop(true)
    }
  })

  test('the stop hook does not guess between sibling Claude sessions or drain one that is not its own', async () => {
    const stateDir = tmp('tb-sec-stop-')
    const daemon = startDaemon(stateDir)
    const cwd = ws('stophook', 'shared')
    try {
      // two live Claude sessions in one folder
      await register(daemon, { tool: 'claude', explicitAgentId: 'claude-shared', workspaceCwd: cwd, nativeSessionId: 'sess-1' })
      await register(daemon, { tool: 'claude', explicitAgentId: 'claude-shared-abc123', workspaceCwd: cwd, nativeSessionId: 'sess-2' })
      for (const to of ['claude-shared', 'claude-shared-abc123']) {
        await call(daemon, 'POST', '/api/messages/send', { to, message: `for ${to}` }, { role: 'ui' })
      }
      const env = { TURNBUS_URL: `http://127.0.0.1:${daemon.port}`, TURNBUS_STATE_DIR: stateDir }

      // an unknown third session in that folder: nothing to attribute the hook to
      const stranger = await run([process.execPath, 'scripts/claude-stop-hook.mjs'], env, JSON.stringify({ cwd, session_id: 'sess-unknown' }))
      expect(stranger.stdout.trim()).toBe('')
      const unread = (id: string) => daemon.db.getUnreadCounts(id).actionable
      expect(unread('claude-shared')).toBe(1)
      expect(unread('claude-shared-abc123')).toBe(1)

      // a session it can identify is served
      const mine = await run([process.execPath, 'scripts/claude-stop-hook.mjs'], env, JSON.stringify({ cwd, session_id: 'sess-2' }))
      expect(mine.stdout).toContain('for claude-shared-abc123')
      expect(unread('claude-shared-abc123')).toBe(0)
      expect(unread('claude-shared')).toBe(1)
    } finally {
      await daemon.stop()
    }
  }, 30_000)

  test('the stop hook will not fall back to a derived handle that belongs to a different live session', async () => {
    const stateDir = tmp('tb-sec-stop2-')
    const daemon = startDaemon(stateDir)
    const cwd = ws('stophook', 'solo')
    try {
      await register(daemon, { tool: 'claude', explicitAgentId: 'claude-solo', workspaceCwd: ws('stophook', 'elsewhere'), nativeSessionId: 'sess-real' })
      await call(daemon, 'POST', '/api/messages/send', { to: 'claude-solo', message: 'private to sess-real' }, { role: 'ui' })
      const env = { TURNBUS_URL: `http://127.0.0.1:${daemon.port}`, TURNBUS_STATE_DIR: stateDir }
      // this session's folder derives "claude-solo", but that handle is bound to another Claude session
      const res = await run([process.execPath, 'scripts/claude-stop-hook.mjs'], env, JSON.stringify({ cwd, session_id: 'sess-intruder' }))
      expect(res.stdout.trim()).toBe('')
      expect(daemon.db.getUnreadCounts('claude-solo').actionable).toBe(1)
    } finally {
      await daemon.stop()
    }
  }, 30_000)
})

// ---------------------------------------------------------------------------
// 9. stdio MCP server
// ---------------------------------------------------------------------------
describe('stdio MCP server security', () => {
  const mcpEntry = join(__dirname, '..', 'src', 'mcp-server.ts')

  function connect(opts: {
    tool: 'claude' | 'codex'
    handle?: string
    cwd: string
    url: string
    stateDir: string
    agentToken: string
    env?: Record<string, string>
  }) {
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpEntry, '--tool', opts.tool, ...(opts.handle ? ['--handle', opts.handle] : []), '--daemon-url', opts.url],
      cwd: opts.cwd,
      stderr: 'pipe',
      env: {
        ...process.env,
        HOME: tmp('tb-sec-mcp-home-'),
        TURNBUS_STATE_DIR: opts.stateDir,
        TURNBUS_TOKEN: opts.agentToken,
        CODEX_THREAD_ID: '',
        CODEX_SESSION_ID: '',
        ...opts.env,
      } as Record<string, string>,
    })
    const client = new Client({ name: 'sec', version: '1.0.0' }, { capabilities: {} })
    const call = async (name: string, args: Record<string, unknown> = {}) => {
      const res = await client.callTool({ name, arguments: args })
      return { raw: res, text: (res.content as any)[0].text as string }
    }
    let stderr = ''
    transport.stderr?.on('data', (d: Buffer) => (stderr += d.toString()))
    return { transport, client, call, ready: client.connect(transport), stderr: () => stderr }
  }

  test('bind_session never returns the session token or its hash to the model', async () => {
    const stateDir = tmp('tb-sec-mcp1-')
    const daemon = startDaemon(stateDir)
    const c = connect({ tool: 'codex', cwd: ws('mcp', 'bind'), url: `http://127.0.0.1:${daemon.port}`, stateDir, agentToken: daemon.auth.agentToken })
    try {
      await c.ready
      const res = await c.call('bind_session', {})
      const parsed = JSON.parse(res.text)
      expect(parsed.ok).toBe(true)
      expect(parsed.agentId).toBeTruthy()
      // the daemon really did mint one; it just must not reach the transcript
      const me = parsed.agentId as string
      const minted = daemon.db.getCurrentSession(me)?.session_token_hash
      expect(typeof minted).toBe('string')
      expect(res.text).not.toContain('sessionToken')
      expect(res.text).not.toContain(minted as string)
      expect(res.text).not.toContain('session_token_hash')
      // and the process still uses it: authenticated calls keep working
      expect(JSON.parse((await c.call('whoami')).text).lastRegisterError).toBeNull()
      expect((await c.call('check_messages', { wait_seconds: 0, auto_ack: false })).raw.isError).not.toBe(true)
    } finally {
      await c.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('a plain permission denial does not discard the session token', async () => {
    const stateDir = tmp('tb-sec-mcp2-')
    const daemon = startDaemon(stateDir)
    daemon.db.createChannel({ id: '#private', members: [{ agentId: 'someone-else' }] })
    const c = connect({ tool: 'codex', cwd: ws('mcp', 'denied'), url: `http://127.0.0.1:${daemon.port}`, stateDir, agentToken: daemon.auth.agentToken })
    try {
      await c.ready
      const me = JSON.parse((await c.call('whoami')).text).agentId as string
      const tokenHashBefore = daemon.db.getCurrentSession(me)?.session_token_hash

      // not a member of #private: the daemon answers a genuine 403 without any session-token error code
      const denied = await c.client.callTool({ name: 'archive_channel', arguments: { channel: '#private' } })
      expect(denied.isError).toBe(true)
      expect(JSON.stringify(denied.content)).toContain('not a member')

      // the client still holds, and still uses, its token: no re-registration happened, nothing is locked out
      expect(daemon.db.getCurrentSession(me)?.session_token_hash).toBe(tokenHashBefore)
      const after = JSON.parse((await c.call('whoami')).text)
      expect(after.lastRegisterError).toBeNull()
      expect((await c.call('check_messages', { wait_seconds: 0, auto_ack: false })).raw.isError).not.toBe(true)
    } finally {
      await c.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('refuses a non-loopback daemon URL before reading or sending any token', async () => {
    const trap = Bun.serve({ hostname: '127.0.0.2', port: 0, fetch: () => Response.json({ ok: true, product: 'turnbus' }) })
    const hits: string[] = []
    const trapped = Bun.serve({
      hostname: '127.0.0.2',
      port: 0,
      fetch(req) {
        hits.push(req.url)
        return Response.json({ ok: true, product: 'turnbus' })
      },
    })
    trap.stop(true)
    const stateDir = tmp('tb-sec-mcp3-')
    writeFileSync(join(stateDir, 'agent.token'), 'a'.repeat(40) + '\n', { mode: 0o600 })
    const c = connect({ tool: 'codex', cwd: ws('mcp', 'remote'), url: `http://127.0.0.2:${trapped.port}`, stateDir, agentToken: 'a'.repeat(40) })
    try {
      await expect(c.ready).rejects.toBeDefined()
      await sleep(300)
      expect(hits).toEqual([])
      expect(c.stderr()).toContain('non-loopback')
    } finally {
      await c.client.close().catch(() => {})
      trapped.stop(true)
    }
  }, 30_000)

  test('an anonymous Codex process (a short-lived status probe) registers nothing until it is actually used', async () => {
    const stateDir = tmp('tb-sec-mcp4-')
    const daemon = startDaemon(stateDir)
    const cwd = ws('mcp', 'probe')
    const c = connect({ tool: 'codex', cwd, url: `http://127.0.0.1:${daemon.port}`, stateDir, agentToken: daemon.auth.agentToken })
    try {
      await c.ready
      // exactly what a status probe does: handshake, list tools, go away
      const tools = await c.client.listTools()
      expect(tools.tools.length).toBeGreaterThan(5)
      await sleep(1500)
      expect(daemon.db.listAgents().filter(a => a.tool === 'codex')).toHaveLength(0)

      // a real call registers immediately
      const me = JSON.parse((await c.call('whoami')).text).agentId as string
      expect(daemon.db.getAgent(me)?.tool).toBe('codex')
    } finally {
      await c.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('a Codex process that has a thread id registers at once, without waiting for a call', async () => {
    const stateDir = tmp('tb-sec-mcp5-')
    const daemon = startDaemon(stateDir)
    const c = connect({
      tool: 'codex',
      handle: 'codex-eager',
      cwd: ws('mcp', 'eager'),
      url: `http://127.0.0.1:${daemon.port}`,
      stateDir,
      agentToken: daemon.auth.agentToken,
      env: { CODEX_THREAD_ID: 'thread-eager-1' },
    })
    try {
      await c.ready
      const start = Date.now()
      while (Date.now() - start < 4000 && !daemon.db.getCurrentSession('codex-eager')) await sleep(50)
      expect(daemon.db.getCurrentSession('codex-eager')?.native_session_id).toBe('thread-eager-1')
    } finally {
      await c.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('push frames are only acted on by a Claude adapter, and only when addressed to it', async () => {
    const acks: Array<{ requestId: string; ok: boolean; error?: string }> = []
    let sendFrames: ((to: string) => void) | null = null
    const server = Bun.serve<{ id: string }>({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req, srv) {
        const url = new URL(req.url)
        if (url.pathname === '/ws') return srv.upgrade(req, { data: { id: 'x' } }) ? undefined : new Response('no', { status: 400 })
        if (url.pathname === '/api/health') return Response.json({ ok: true, product: 'turnbus' })
        if (url.pathname === '/api/agents/register') {
          return Response.json({ ok: true, agentId: 'fake-claude', session: null, sessionToken: null })
        }
        if (url.pathname === '/api/agents') return Response.json({ agents: [] })
        return Response.json({ error: 'nope' }, { status: 404 })
      },
      websocket: {
        message(ws, raw) {
          const msg = JSON.parse(raw.toString())
          if (msg.type === 'auth_adapter') {
            ws.send(JSON.stringify({ type: 'auth_ok', role: 'adapter', agentId: 'fake-claude' }))
            sendFrames = (to: string) =>
              ws.send(
                JSON.stringify({
                  type: 'claude_channel_push',
                  requestId: `req-${to}`,
                  payload: { content: `for ${to}`, meta: { chat_id: 'turnbus', message_id: 'm', sender: 'codex', from: 'x', to, target_type: 'dm', ts: new Date().toISOString() } },
                })
              )
          }
          if (msg.type === 'claude_channel_ack') acks.push(msg)
        },
      },
    })
    const stateDir = tmp('tb-sec-mcp6-')
    writeFileSync(join(stateDir, 'agent.token'), 'a'.repeat(40) + '\n', { mode: 0o600 })
    const claude = connect({ tool: 'claude', handle: 'fake-claude', cwd: ws('mcp', 'push'), url: `http://127.0.0.1:${server.port}`, stateDir, agentToken: 'a'.repeat(40) })
    try {
      await claude.ready
      await claude.call('whoami').catch(() => {})
      const start = Date.now()
      while (Date.now() - start < 5000 && !sendFrames) await sleep(50)
      expect(sendFrames).not.toBeNull()
      sendFrames!('fake-claude')
      sendFrames!('somebody-else')
      while (acks.length < 2 && Date.now() - start < 8000) await sleep(50)
      const byId = Object.fromEntries(acks.map(a => [a.requestId, a]))
      expect(byId['req-somebody-else']?.ok).toBe(false)
      expect(byId['req-somebody-else']?.error).toContain('not addressed')
      expect(byId['req-fake-claude']?.ok).toBe(true)
    } finally {
      await claude.client.close().catch(() => {})
      server.stop(true)
    }
  }, 30_000)

  test('a Codex adapter ignores push frames outright', async () => {
    const acks: Array<{ requestId: string; ok: boolean }> = []
    let sendFrame: (() => void) | null = null
    const server = Bun.serve<{ id: string }>({
      hostname: '127.0.0.1',
      port: 0,
      fetch(req, srv) {
        const url = new URL(req.url)
        if (url.pathname === '/ws') return srv.upgrade(req, { data: { id: 'x' } }) ? undefined : new Response('no', { status: 400 })
        if (url.pathname === '/api/health') return Response.json({ ok: true, product: 'turnbus' })
        if (url.pathname === '/api/agents/register') return Response.json({ ok: true, agentId: 'fake-codex', session: null, sessionToken: null })
        if (url.pathname === '/api/agents') return Response.json({ agents: [] })
        return Response.json({ error: 'nope' }, { status: 404 })
      },
      websocket: {
        message(ws, raw) {
          const msg = JSON.parse(raw.toString())
          if (msg.type === 'auth_adapter') {
            ws.send(JSON.stringify({ type: 'auth_ok', role: 'adapter', agentId: 'fake-codex' }))
            sendFrame = () =>
              ws.send(JSON.stringify({ type: 'claude_channel_push', requestId: 'req-codex', payload: { content: 'x', meta: { to: 'fake-codex' } } }))
          }
          if (msg.type === 'claude_channel_ack') acks.push(msg)
        },
      },
    })
    const stateDir = tmp('tb-sec-mcp7-')
    writeFileSync(join(stateDir, 'agent.token'), 'a'.repeat(40) + '\n', { mode: 0o600 })
    const codex = connect({ tool: 'codex', handle: 'fake-codex', cwd: ws('mcp', 'push2'), url: `http://127.0.0.1:${server.port}`, stateDir, agentToken: 'a'.repeat(40), env: { CODEX_THREAD_ID: 'thread-fake' } })
    try {
      await codex.ready
      const start = Date.now()
      while (Date.now() - start < 5000 && !sendFrame) await sleep(50)
      expect(sendFrame).not.toBeNull()
      sendFrame!()
      while (acks.length < 1 && Date.now() - start < 8000) await sleep(50)
      expect(acks[0]?.ok).toBe(false)
    } finally {
      await codex.client.close().catch(() => {})
      server.stop(true)
    }
  }, 30_000)
})

describe('operator binding recovery', () => {
  test('releasing a legacy Antigravity binding requires operator authorization and preserves its inbox', async () => {
    const daemon = startDaemon(tmp('tb-release-agy-'))
    try {
      const base = {
        tool: 'agy',
        explicitAgentId: 'sage',
        workspaceCwd: ws('release-agy'),
        pid: 43001,
        processStartedAt: '9001',
      }
      const first = await register(daemon, base)
      expect(first.status).toBe(200)
      expect(first.json.session.native_session_id).toStartWith('pid:')
      await call(daemon, 'POST', '/api/messages/send', { to: 'sage', message: 'Preserve this message' }, { role: 'ui' })
      const blocked = await register(daemon, { ...base, nativeSessionId: 'sage-conversation' })
      expect(blocked.status).toBe(403)

      const agentView = await call(daemon, 'GET', '/api/agents')
      expect(agentView.json.agents.find((agent: { id: string }) => agent.id === 'sage')).not.toHaveProperty('bindingRevision')
      const uiView = await call(daemon, 'GET', '/api/ui/state', undefined, { role: 'ui' })
      const revision = uiView.json.agents.find((agent: { id: string }) => agent.id === 'sage').bindingRevision
      expect(typeof revision).toBe('string')
      const release = { agent_id: 'sage', binding_revision: revision }
      expect((await call(daemon, 'POST', '/api/ui/release-binding', release)).status).toBe(403)
      const wrongRevision = { ...release, binding_revision: 'stale' }
      expect((await call(daemon, 'POST', '/api/ui/release-binding', wrongRevision, { role: 'ui' })).status).toBe(409)

      const { sock, outcome } = await openAdapter(daemon, { agentId: 'sage', sessionToken: first.json.sessionToken })
      try {
        expect(outcome).toBe('ok')
        expect((await call(daemon, 'POST', '/api/ui/release-binding', release, { role: 'ui' })).status).toBe(409)
      } finally {
        await new Promise<void>(resolve => {
          sock.once('close', () => resolve())
          sock.close()
        })
      }

      expect((await call(daemon, 'POST', '/api/ui/release-binding', release, { role: 'ui' })).status).toBe(200)
      const inbox = { caller_id: 'sage', limit: 10 }
      const oldToken = await call(daemon, 'POST', '/api/messages/inbox', inbox, { sessionToken: first.json.sessionToken })
      expect(oldToken.json.code).toBe('INVALID_SESSION_TOKEN')

      const recovered = await register(daemon, { ...base, nativeSessionId: 'sage-conversation' })
      expect(recovered.status).toBe(200)
      expect(recovered.json.agentId).toBe('sage')
      expect(recovered.json.sessionToken).not.toBe(first.json.sessionToken)
      expect(daemon.db.getUnreadCounts('sage').actionable).toBe(1)
      expect((await call(daemon, 'POST', '/api/messages/inbox', inbox, { sessionToken: recovered.json.sessionToken })).status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })
})

describe('in-place MCP reconnect', () => {
  const dead = new Set<number>()
  const alive = (pid: number) => !dead.has(pid)
  let descends = true
  const start = (stateDir: string) =>
    startTurnBusDaemon({
      port: 0,
      stateDir,
      reconcileIntervalMs: 0,
      codexRpc: noopCodexRpc,
      isProcessAlive: alive,
      isDescendantProcess: () => descends,
    } as any)
  const HOST = { pid: 41001, processStartedAt: '9001' }
  const base = (mcpPid: number, extra: Record<string, unknown> = {}) => ({
    tool: 'claude',
    workspaceCwd: '',
    nativeSessionId: 'native-reconnect-1',
    ...HOST,
    mcpPid,
    mcpProcessStartedAt: `m${mcpPid}`,
    issueSessionToken: true,
    ...extra,
  })

  async function setup() {
    dead.clear()
    descends = true
    const daemon = start(tmp('tb-reattach-'))
    const cwd = ws('reattach')
    const first = await register(daemon, base(51001, { workspaceCwd: cwd }))
    expect(first.status).toBe(200)
    const id = first.json.agent_id ?? first.json.agentId ?? first.json.session?.agent_id
    expect(typeof id).toBe('string')
    return { daemon, cwd, first, id }
  }

  test('a new MCP child cannot re-attach while the token holder is still alive', async () => {
    const { daemon, cwd } = await setup()
    try {
      const r = await register(daemon, base(51002, { workspaceCwd: cwd }))
      expect(r.status).toBe(403)
      expect(r.json.code).toBe('SESSION_TOKEN_REQUIRED')
    } finally {
      await daemon.stop()
    }
  })

  test('once the token holder has exited, the same native session re-attaches and gets a fresh token', async () => {
    const { daemon, cwd, first } = await setup()
    try {
      dead.add(51001)
      const r = await register(daemon, base(51002, { workspaceCwd: cwd }))
      expect(r.status).toBe(200)
      expect(typeof r.json.sessionToken).toBe('string')
      expect(r.json.sessionToken).not.toBe(first.json.sessionToken)
      // The dead holder's token no longer authenticates, the new one does.
      const id = r.json.agent_id ?? r.json.agentId ?? r.json.session?.agent_id
      const stale = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: id, limit: 1 }, { sessionToken: first.json.sessionToken })
      expect(stale.status).toBe(403)
      const fresh = await call(daemon, 'POST', '/api/messages/inbox', { caller_id: id, limit: 1 }, { sessionToken: r.json.sessionToken })
      expect(fresh.status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })

  test('a session with no recorded holder is not re-attached without its token, even from a descendant of its host', async () => {
    dead.clear()
    descends = true
    const daemon = start(tmp('tb-reattach-legacy-'))
    try {
      const cwd = ws('reattach-legacy')
      const legacy = await register(daemon, base(0, { workspaceCwd: cwd, mcpPid: undefined, mcpProcessStartedAt: undefined }))
      expect(legacy.status).toBe(200)
      const id = legacy.json.agent_id ?? legacy.json.agentId ?? legacy.json.session?.agent_id

      const r = await register(daemon, base(53001, { workspaceCwd: cwd }))
      expect(r.status).toBe(403)
      expect(r.json.code).toBe('SESSION_TOKEN_REQUIRED')
    } finally {
      await daemon.stop()
    }
  })

  test('a background renewal that rewrites capabilities keeps the recorded MCP holder', async () => {
    const { daemon, cwd, id } = await setup()
    try {
      daemon.db.bindAgentSession({
        agentId: id,
        endpointKey: 'claude:local',
        nativeSessionId: 'native-reconnect-1',
        workspace: cwd,
        pid: HOST.pid,
        processStartedAt: HOST.processStartedAt,
        capabilities: { push: 'none' },
      })
      dead.add(51001)
      const r = await register(daemon, base(51002, { workspaceCwd: cwd }))
      expect(r.status).toBe(200)
    } finally {
      await daemon.stop()
    }
  })

  test('a dead holder does not let a different native session or a claim-less caller in', async () => {
    const { daemon, cwd, id } = await setup()
    try {
      dead.add(51001)
      // A different native session is a different agent: it must not inherit the first handle.
      const otherNative = await register(daemon, base(51002, { workspaceCwd: cwd, nativeSessionId: 'native-other' }))
      expect(otherNative.json.agent_id ?? otherNative.json.agentId ?? otherNative.json.session?.agent_id).not.toBe(id)
      const noClaim = await register(daemon, base(51003, { workspaceCwd: cwd, mcpPid: undefined, mcpProcessStartedAt: undefined }))
      expect(noClaim.status).toBe(403)
      const deadClaim = await register(daemon, base(51001, { workspaceCwd: cwd }))
      expect(deadClaim.status).toBe(403)
    } finally {
      await daemon.stop()
    }
  })

  test('a replacement child that does not descend from the session host, or whose host differs, is refused', async () => {
    const { daemon, cwd, id } = await setup()
    try {
      dead.add(51001)
      descends = false
      const stranger = await register(daemon, base(51002, { workspaceCwd: cwd }))
      expect(stranger.status).toBe(403)
      descends = true
      // A different host process is a different session, never the original handle.
      const otherHost = await register(daemon, base(51002, { workspaceCwd: cwd, pid: 41002, processStartedAt: '9002' }))
      expect(otherHost.json.agentId ?? otherHost.json.agent_id ?? otherHost.json.session?.agent_id).not.toBe(id)
    } finally {
      await daemon.stop()
    }
  })

  test('Antigravity: pid-bound session, replaced MCP child, then the real conversation id arrives', async () => {
    dead.clear()
    descends = true
    const daemon = start(tmp('tb-reattach-agy-'))
    try {
      const cwd = ws('reattach-agy')
      const agy = (mcpPid: number, extra: Record<string, unknown> = {}) => ({
        tool: 'agy',
        workspaceCwd: cwd,
        ...HOST,
        mcpPid,
        mcpProcessStartedAt: `m${mcpPid}`,
        issueSessionToken: true,
        ...extra,
      })
      const first = await register(daemon, agy(52001))
      expect(first.status).toBe(200)
      const id = first.json.agent_id ?? first.json.agentId ?? first.json.session?.agent_id
      expect(first.json.session.native_session_id.startsWith('pid:')).toBe(true)

      // The old child is still alive: refused.
      expect((await register(daemon, agy(52002))).status).toBe(403)

      // The old child exits while the agy host keeps running: the replacement re-attaches to the SAME handle.
      dead.add(52001)
      const again = await register(daemon, agy(52002))
      expect(again.status).toBe(200)
      expect(again.json.agent_id ?? again.json.agentId ?? again.json.session?.agent_id).toBe(id)
      expect(again.json.sessionToken).not.toBe(first.json.sessionToken)

      // A real conversation id then upgrades the provisional binding without a manual release.
      const upgraded = await register(daemon, agy(52002, { nativeSessionId: 'conv-real-1', sessionToken: undefined }), {
        sessionToken: again.json.sessionToken,
      })
      expect(upgraded.status).toBe(200)
      expect(upgraded.json.session.native_session_id).toBe('conv-real-1')
    } finally {
      await daemon.stop()
    }
  })
})
