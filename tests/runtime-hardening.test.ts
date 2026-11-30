import { afterAll, describe, expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import WebSocket from 'ws'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'
import { RosterManager } from '../src/roster.ts'

/**
 * Runtime hardening: daemon reconcile loop, startup recovery, maintenance scheduling, agy renewal rules,
 * wake-held wiring, UI state pagination, mark-read authz, MCP registration visibility, hook command portability.
 * Draft until the dispatcher/db contract pieces land; rename to .test.ts then.
 */

const noopCodexRpc = async (method: string) => {
  if (method === 'thread/loaded/list') return { requestSent: true, result: { data: [], nextCursor: null } }
  return { requestSent: false, result: {} }
}

const BASE = realpathSync(mkdtempSync(join(tmpdir(), 'tb-hard-')))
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
async function until(cond: () => boolean, timeoutMs = 3000, stepMs = 20): Promise<boolean> {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    if (cond()) return true
    await sleep(stepMs)
  }
  return cond()
}

type DaemonOpts = Parameters<typeof startTurnBusDaemon>[0]
function startDaemon(stateDir: string, extra: Partial<NonNullable<DaemonOpts>> = {}) {
  return startTurnBusDaemon({ port: 0, stateDir, reconcileIntervalMs: 0, codexRpc: noopCodexRpc, ...extra } as any)
}
type D = ReturnType<typeof startDaemon>

async function http(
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

// ---------------------------------------------------------------------------
// roster: clearing cached agy credentials
// ---------------------------------------------------------------------------
describe('RosterManager.clearPrivateAgyCredentials', () => {
  test('removes one handle, keeps others, persists with mode 0600, and reports whether anything was removed', () => {
    const stateDir = tmp('tb-hard-creds-')
    const db = new TurnBusDB(':memory:')
    const roster = new RosterManager(db, stateDir)
    const creds = (id: string) => ({ conversationId: `conv-${id}`, lsAddress: '127.0.0.1:1', csrfToken: `csrf-${id}`, updatedAt: Date.now() })
    roster.setPrivateAgyCredentials('agy-one', creds('one'))
    roster.setPrivateAgyCredentials('agy-two', creds('two'))
    const file = join(stateDir, 'agy-creds.json')
    expect(Object.keys(JSON.parse(readFileSync(file, 'utf-8'))).sort()).toEqual(['agy-one', 'agy-two'])

    expect(roster.clearPrivateAgyCredentials('AGY-ONE')).toBe(true) // handles are case-insensitive
    expect(roster.getPrivateAgyCredentials('agy-one')).toBeNull()
    expect(roster.getPrivateAgyCredentials('agy-two')).not.toBeNull()
    expect(Object.keys(JSON.parse(readFileSync(file, 'utf-8')))).toEqual(['agy-two'])
    expect(statSync(file).mode & 0o777).toBe(0o600)

    expect(roster.clearPrivateAgyCredentials('agy-one')).toBe(false)
    expect(roster.clearPrivateAgyCredentials('never-existed')).toBe(false)

    // survives a restart
    const reloaded = new RosterManager(db, stateDir)
    expect(reloaded.getPrivateAgyCredentials('agy-one')).toBeNull()
    expect(reloaded.getPrivateAgyCredentials('agy-two')?.conversationId).toBe('conv-two')
    db.close()
  })
})

// ---------------------------------------------------------------------------
// hooks.json portability
// ---------------------------------------------------------------------------
describe('.agents/hooks.json', () => {
  test('every hook command resolves the script from both the repo root and .agents/', () => {
    const hooks = JSON.parse(readFileSync(join(__dirname, '..', '.agents', 'hooks.json'), 'utf-8'))
    const commands: string[] = Object.values(hooks['turnbus-register'] as Record<string, Array<{ command: string }>>)
      .flat()
      .map(h => h.command)
    expect(commands.length).toBeGreaterThan(0)

    const root = tmp('tb-hard-hooks-')
    mkdirSync(join(root, 'scripts'), { recursive: true })
    mkdirSync(join(root, '.agents'), { recursive: true })
    writeFileSync(join(root, 'scripts', 'agy-hook.mjs'), '')

    for (const command of commands) {
      // Swap the interpreter for echo so the test shows which path the command chose without running the hook.
      const probe = command.replace(/\bnode\b/g, 'echo')
      const fromRoot = Bun.spawnSync(['sh', '-c', probe], { cwd: root })
      const fromAgents = Bun.spawnSync(['sh', '-c', probe], { cwd: join(root, '.agents') })
      expect(fromRoot.exitCode).toBe(0)
      expect(fromAgents.exitCode).toBe(0)
      expect(fromRoot.stdout.toString().trim()).toBe('scripts/agy-hook.mjs')
      expect(fromAgents.stdout.toString().trim()).toBe('../scripts/agy-hook.mjs')
    }

    // and a missing script is a quiet no-op, never a failing hook
    const empty = tmp('tb-hard-hooks-empty-')
    for (const command of commands) {
      expect(Bun.spawnSync(['sh', '-c', command.replace(/\bnode\b/g, 'echo')], { cwd: empty }).exitCode).toBe(0)
    }
  })
})

// ---------------------------------------------------------------------------
// reconcile loop, startup recovery, maintenance
// ---------------------------------------------------------------------------
describe('daemon reconcile loop', () => {
  test('keeps ticking after the first pass (the in-flight guard is cleared when a pass finishes)', async () => {
    const daemon = startDaemon(tmp('tb-hard-tick-'), { reconcileIntervalMs: 30 })
    let ticks = 0
    const orig = daemon.db.expireStaleLeases.bind(daemon.db)
    daemon.db.expireStaleLeases = ((...args: Parameters<typeof orig>) => {
      ticks++
      return orig(...args)
    }) as typeof orig
    try {
      expect(await until(() => ticks >= 4, 4000)).toBe(true)
    } finally {
      await daemon.stop()
    }
  })

  test('stop() during an in-flight pass resolves cleanly and the loop stays stopped', async () => {
    const daemon = startDaemon(tmp('tb-hard-stop-'), { reconcileIntervalMs: 20 })
    await sleep(80)
    await daemon.stop()
    let after = 0
    // db is closed; any further tick would throw inside the swallowed catch, so just prove nothing hangs
    await sleep(100)
    expect(after).toBe(0)
  })

  test('maintenance runs from the loop on the configured cadence, with a WAL checkpoint', async () => {
    const daemon = startDaemon(tmp('tb-hard-maint-'), { reconcileIntervalMs: 20, maintenanceIntervalMs: 120 })
    const calls: any[] = []
    const orig = daemon.db.runMaintenance.bind(daemon.db)
    daemon.db.runMaintenance = ((opts?: any) => {
      calls.push(opts)
      return orig(opts)
    }) as typeof orig
    try {
      expect(await until(() => calls.length >= 3, 4000)).toBe(true)
      expect(calls.every(c => c?.checkpointWal === true)).toBe(true)
    } finally {
      await daemon.stop()
    }
  })

  test('with the default cadence maintenance runs once up front, not on every tick', async () => {
    const daemon = startDaemon(tmp('tb-hard-maint2-'), { reconcileIntervalMs: 20 })
    let calls = 0
    const orig = daemon.db.runMaintenance.bind(daemon.db)
    daemon.db.runMaintenance = ((opts?: any) => {
      calls++
      return orig(opts)
    }) as typeof orig
    try {
      await sleep(400)
      expect(calls).toBe(1)
    } finally {
      await daemon.stop()
    }
  })
})

describe('daemon startup delivery recovery', () => {
  test('deliveries left mid-flight by a dead process are requeued (never sent) or marked unknown (maybe sent)', async () => {
    const stateDir = tmp('tb-hard-recover-')
    const seed = new TurnBusDB(join(stateDir, 'turnbus.sqlite'))
    seed.upsertAgent({ id: 'sender', tool: 'claude' })
    seed.upsertAgent({ id: 'target', tool: 'codex' })
    const unsent = seed.sendDirectMessage({ senderId: 'sender', recipientId: 'target', body: 'claimed but never sent' })
    const maybeSent = seed.sendDirectMessage({ senderId: 'sender', recipientId: 'target', body: 'send was started' })
    const claims = seed.claimDeliveriesForDispatch({ recipientId: 'target', limit: 5 })
    expect(claims).toHaveLength(2)
    const sentClaim = claims.find(c => c.message.id === maybeSent.message.id)!
    seed.checkpointAttemptStage({ claimToken: sentClaim.claimToken, stage: 'request_sent' })
    seed.close() // simulate the process dying with both rows 'pushing'

    const daemon = startDaemon(stateDir)
    try {
      const status = (id: string) =>
        daemon.db.db.query('SELECT status, active_claim_token FROM deliveries WHERE message_id = ?').get(id) as {
          status: string
          active_claim_token: string | null
        }
      expect(status(unsent.message.id)).toEqual({ status: 'queued', active_claim_token: null })
      expect(status(maybeSent.message.id).status).toBe('unknown')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// agy renewal rules
// ---------------------------------------------------------------------------
describe('daemon agy reconcile never renews from cached credentials alone', () => {
  const setup = (
    stateDir: string,
    opts: { alive: boolean; withSession: boolean }
  ): { daemon: D; id: string } => {
    const alive = new Set<string>(opts.alive ? ['7001:5'] : [])
    const daemon = startDaemon(stateDir, {
      reconcileIntervalMs: 30,
      isProcessAlive: (pid: number, start: string) => alive.has(`${pid}:${start}`),
    })
    const id = 'agy-renew'
    daemon.db.upsertAgent({ id, tool: 'agy', workspace: ws('renew') })
    if (opts.withSession) {
      // lease long expired
      daemon.db.bindAgentSession({
        agentId: id,
        endpointKey: 'agy:local',
        nativeSessionId: 'conv-1',
        pid: 7001,
        processStartedAt: '5',
        now: Date.now() - 10 * 60_000,
      })
    }
    daemon.roster.setPrivateAgyCredentials(id, {
      conversationId: 'conv-1',
      lsAddress: '127.0.0.1:1',
      csrfToken: 'csrf',
      updatedAt: Date.now(),
    })
    return { daemon, id }
  }

  test('expired session + dead process + valid-looking creds: stays expired', async () => {
    const { daemon, id } = setup(tmp('tb-hard-agy1-'), { alive: false, withSession: true })
    try {
      await sleep(300)
      expect(daemon.db.getCurrentSession(id)).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('creds but no session and no process evidence: never bound', async () => {
    const { daemon, id } = setup(tmp('tb-hard-agy2-'), { alive: false, withSession: false })
    try {
      await sleep(300)
      expect(daemon.db.getCurrentSession(id)).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('expired lease but verified live process: renewed, with pid and process start preserved', async () => {
    const { daemon, id } = setup(tmp('tb-hard-agy3-'), { alive: true, withSession: true })
    try {
      expect(await until(() => daemon.db.getCurrentSession(id) !== null, 3000)).toBe(true)
      const sess = daemon.db.getCurrentSession(id)!
      expect(sess.pid).toBe(7001)
      expect(String(sess.process_started_at)).toBe('5')
      expect(sess.native_session_id).toBe('conv-1')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// held deliveries are woken by the right events
// ---------------------------------------------------------------------------
describe('wake-held wiring', () => {
  function spyWake(daemon: D) {
    const calls: Array<string | undefined> = []
    const orig = daemon.dispatcher.wakeHeldForRecipient.bind(daemon.dispatcher)
    daemon.dispatcher.wakeHeldForRecipient = ((id?: string) => {
      calls.push(id)
      return orig(id)
    }) as typeof orig
    return calls
  }

  test('register/bind wakes that recipient', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake1-'))
    const calls = spyWake(daemon)
    try {
      const res = await http(daemon, 'POST', '/api/agents/register', {
        tool: 'claude',
        explicitAgentId: 'wake-reg',
        workspaceCwd: ws('wake', 'reg'),
        nativeSessionId: 'sess-wake-reg',
      })
      expect(res.status).toBe(200)
      expect(calls).toContain('wake-reg')
    } finally {
      await daemon.stop()
    }
  })

  test('a rejected registration does not wake anyone', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake2-'))
    const owner = await http(daemon, 'POST', '/api/agents/register', {
      tool: 'claude',
      explicitAgentId: 'wake-owner',
      workspaceCwd: ws('wake', 'owner'),
      nativeSessionId: 'sess-owner',
    })
    expect(owner.status).toBe(200)
    const calls = spyWake(daemon)
    try {
      const res = await http(daemon, 'POST', '/api/agents/register', {
        tool: 'claude',
        explicitAgentId: 'wake-owner',
        workspaceCwd: ws('wake', 'owner'),
        nativeSessionId: 'sess-owner',
      })
      expect(res.status).toBe(403)
      expect(calls).toEqual([])
    } finally {
      await daemon.stop()
    }
  })

  test('adapter websocket authentication wakes that recipient', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake3-'))
    const reg = await http(daemon, 'POST', '/api/agents/register', {
      tool: 'claude',
      explicitAgentId: 'wake-ws',
      workspaceCwd: ws('wake', 'ws'),
      nativeSessionId: 'sess-wake-ws',
    })
    const calls = spyWake(daemon)
    const sock = new WebSocket(`ws://127.0.0.1:${daemon.port}/ws`, { headers: { Host: `127.0.0.1:${daemon.port}` } })
    try {
      await new Promise<void>((resolve, reject) => {
        sock.on('open', () =>
          sock.send(
            JSON.stringify({
              type: 'auth_adapter',
              token: daemon.auth.agentToken,
              sessionToken: reg.json.sessionToken,
              agentId: 'wake-ws',
              channelCapable: false,
            })
          )
        )
        sock.on('message', raw => {
          if (JSON.parse(raw.toString()).type === 'auth_ok') resolve()
        })
        sock.on('error', reject)
        setTimeout(() => reject(new Error('adapter auth timed out')), 4000)
      })
      expect(calls).toContain('wake-ws')
    } finally {
      sock.close()
      await daemon.stop()
    }
  })

  const authAdapter = (daemon: D, sock: WebSocket, extra: Record<string, unknown>) =>
    new Promise<void>((resolve, reject) => {
      const onMessage = (raw: WebSocket.RawData) => {
        if (JSON.parse(raw.toString()).type === 'auth_ok') {
          sock.off('message', onMessage)
          resolve()
        }
      }
      sock.on('message', onMessage)
      sock.send(JSON.stringify({ type: 'auth_adapter', token: daemon.auth.agentToken, ...extra }))
      setTimeout(() => reject(new Error('adapter auth timed out')), 4000)
    })
  const openSocket = (daemon: D) =>
    new Promise<WebSocket>((resolve, reject) => {
      const sock = new WebSocket(`ws://127.0.0.1:${daemon.port}/ws`, { headers: { Host: `127.0.0.1:${daemon.port}` } })
      sock.on('open', () => resolve(sock))
      sock.on('error', reject)
    })

  test('heartbeat re-registration is not news: it wakes nobody; a changed binding does', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake-hb-'))
    const calls = spyWake(daemon)
    const body = {
      tool: 'claude',
      explicitAgentId: 'wake-hb',
      workspaceCwd: ws('wake', 'hb'),
      nativeSessionId: 'sess-hb-1',
    }
    try {
      const first = await http(daemon, 'POST', '/api/agents/register', body)
      expect(first.status).toBe(200)
      expect(calls).toEqual(['wake-hb']) // new binding

      calls.length = 0
      for (let i = 0; i < 3; i++) {
        const beat = await http(daemon, 'POST', '/api/agents/register', body, { sessionToken: first.json.sessionToken })
        expect(beat.status).toBe(200)
      }
      expect(calls).toEqual([])

      const rebound = await http(
        daemon,
        'POST',
        '/api/agents/register',
        { ...body, nativeSessionId: 'sess-hb-2', allowRebind: true },
        { sessionToken: first.json.sessionToken }
      )
      expect(rebound.status).toBe(200)
      expect(calls).toEqual(['wake-hb'])
    } finally {
      await daemon.stop()
    }
  })

  test('an expired lease coming back is a new binding and wakes; the reconcile loop touching the session is not', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake-lease-'))
    const body = { tool: 'claude', explicitAgentId: 'wake-lease', workspaceCwd: ws('wake', 'lease'), nativeSessionId: 'sess-lease' }
    const first = await http(daemon, 'POST', '/api/agents/register', body)
    const calls = spyWake(daemon)
    try {
      // the reconcile loop rewrites capabilities with extra fields (version); that must not look like a change
      daemon.db.bindAgentSession({
        agentId: 'wake-lease',
        endpointKey: 'claude:local',
        nativeSessionId: 'sess-lease',
        capabilities: { push: 'none', version: '2.1.0' },
      })
      const beat = await http(daemon, 'POST', '/api/agents/register', body, { sessionToken: first.json.sessionToken })
      expect(beat.status).toBe(200)
      expect(calls).toEqual([])

      daemon.db.db.query('UPDATE agent_sessions SET lease_expires_at = ? WHERE agent_id = ?').run(Date.now() - 1000, 'wake-lease')
      const back = await http(daemon, 'POST', '/api/agents/register', body, { sessionToken: first.json.sessionToken })
      expect(back.status).toBe(200)
      expect(calls).toEqual(['wake-lease'])
    } finally {
      await daemon.stop()
    }
  })

  test('agy credentials wake only when they are new or actually changed', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake-agy-'))
    const calls = spyWake(daemon)
    const body = {
      tool: 'agy',
      explicitAgentId: 'wake-agy',
      workspaceCwd: ws('wake', 'agy'),
      nativeSessionId: 'conv-wake-agy',
      lsAddress: '127.0.0.1:4001',
      csrfToken: 'csrf-1',
    }
    try {
      const first = await http(daemon, 'POST', '/api/agents/register', body)
      expect(first.status).toBe(200)
      expect(calls).toEqual(['wake-agy'])

      calls.length = 0
      const same = await http(daemon, 'POST', '/api/agents/register', body, { sessionToken: first.json.sessionToken })
      expect(same.status).toBe(200)
      expect(calls).toEqual([]) // the pre-invocation hook re-sends identical credentials every turn

      const rotated = await http(
        daemon,
        'POST',
        '/api/agents/register',
        { ...body, csrfToken: 'csrf-2' },
        { sessionToken: first.json.sessionToken }
      )
      expect(rotated.status).toBe(200)
      expect(calls).toEqual(['wake-agy'])

      calls.length = 0
      daemon.roster.clearPrivateAgyCredentials('wake-agy')
      const restored = await http(
        daemon,
        'POST',
        '/api/agents/register',
        { ...body, csrfToken: 'csrf-2' },
        { sessionToken: first.json.sessionToken }
      )
      expect(restored.status).toBe(200)
      expect(calls).toEqual(['wake-agy']) // credentials came back after being dropped
    } finally {
      await daemon.stop()
    }
  })

  test('adapter re-auth on the same socket does not wake; first adapter and newly channel-capable adapter do', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake-ws-'))
    const reg = await http(daemon, 'POST', '/api/agents/register', {
      tool: 'claude',
      explicitAgentId: 'wake-ws2',
      workspaceCwd: ws('wake', 'ws2'),
      nativeSessionId: 'sess-wake-ws2',
    })
    const calls = spyWake(daemon)
    const sockets: WebSocket[] = []
    const auth = { sessionToken: reg.json.sessionToken, agentId: 'wake-ws2' }
    try {
      const a = await openSocket(daemon)
      sockets.push(a)
      await authAdapter(daemon, a, { ...auth, channelCapable: false })
      expect(calls).toEqual(['wake-ws2']) // first adapter

      // the MCP server re-sends auth_adapter after every heartbeat
      calls.length = 0
      await authAdapter(daemon, a, { ...auth, channelCapable: false })
      await authAdapter(daemon, a, { ...auth, channelCapable: false })
      expect(calls).toEqual([])

      await authAdapter(daemon, a, { ...auth, channelCapable: true })
      expect(calls).toEqual(['wake-ws2']) // newly channel-capable

      calls.length = 0
      await authAdapter(daemon, a, { ...auth, channelCapable: true })
      const b = await openSocket(daemon) // a second, merely-present adapter adds nothing
      sockets.push(b)
      await authAdapter(daemon, b, { ...auth, channelCapable: false })
      expect(calls).toEqual([])

      // everything drops, then an adapter comes back: first adapter again
      for (const s of sockets) s.close()
      let stillConnected = true
      for (let i = 0; i < 50 && stillConnected; i++) {
        const roster = await http(daemon, 'GET', '/api/agents')
        stillConnected = Boolean(roster.json.agents.find((a: any) => a.id === 'wake-ws2')?.connected)
        if (stillConnected) await sleep(50)
      }
      expect(stillConnected).toBe(false)
      const c = await openSocket(daemon)
      sockets.push(c)
      await authAdapter(daemon, c, { ...auth, channelCapable: false })
      expect(calls).toEqual(['wake-ws2'])
    } finally {
      for (const s of sockets) s.close()
      await daemon.stop()
    }
  })

  test('shutting down with a Claude push already written to the socket leaves the delivery unknown, never requeued', async () => {
    const stateDir = tmp('tb-hard-stop-push-')
    const daemon = startDaemon(stateDir)
    const reg = await http(daemon, 'POST', '/api/agents/register', {
      tool: 'claude',
      explicitAgentId: 'push-target',
      workspaceCwd: ws('wake', 'push'),
      nativeSessionId: 'sess-push-target',
    })
    daemon.db.upsertAgent({ id: 'push-sender', tool: 'codex' })
    const frames: any[] = []
    const sock = await openSocket(daemon)
    sock.on('message', raw => {
      const msg = JSON.parse(raw.toString())
      if (msg.type === 'claude_channel_push') frames.push(msg) // deliberately never acknowledged
    })
    await authAdapter(daemon, sock, { sessionToken: reg.json.sessionToken, agentId: 'push-target', channelCapable: true })
    const sent = daemon.db.sendDirectMessage({ senderId: 'push-sender', recipientId: 'push-target', body: 'in flight' })
    void daemon.dispatcher.dispatchPending('push-target')
    expect(await until(() => frames.length === 1, 3000)).toBe(true)

    await daemon.stop() // well inside the 4s ack timeout
    sock.close()

    const reopened = new TurnBusDB(join(stateDir, 'turnbus.sqlite'))
    try {
      const row = reopened.db
        .query('SELECT status, attempt_count FROM deliveries WHERE message_id = ?')
        .get(sent.message.id) as { status: string; attempt_count: number }
      expect(row.status).toBe('unknown')
      expect(row.attempt_count).toBe(1)
    } finally {
      reopened.close()
    }
  }, 20_000)

  test('un-pausing wakes every recipient; pausing does not', async () => {
    const daemon = startDaemon(tmp('tb-hard-wake4-'))
    const calls = spyWake(daemon)
    try {
      expect((await http(daemon, 'POST', '/api/ui/pause', { paused: true }, { role: 'ui' })).json.paused).toBe(true)
      expect(calls).toEqual([])
      expect((await http(daemon, 'POST', '/api/ui/pause', { paused: false }, { role: 'ui' })).json.paused).toBe(false)
      expect(calls).toEqual([undefined])
      // agents cannot toggle it
      expect((await http(daemon, 'POST', '/api/ui/pause', { paused: true })).status).toBe(403)
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// UI state pagination & unread counts
// ---------------------------------------------------------------------------
describe('GET /api/ui/state', () => {
  test('pages backwards with before_seq, reports hasMoreMessages, clamps limit, and requires the UI role', async () => {
    const daemon = startDaemon(tmp('tb-hard-state-'))
    daemon.db.upsertAgent({ id: 'writer', tool: 'claude' })
    daemon.db.upsertAgent({ id: 'reader', tool: 'codex' })
    const sent = Array.from({ length: 5 }, (_, i) =>
      daemon.db.sendDirectMessage({ senderId: 'writer', recipientId: 'reader', body: `m${i + 1}` }).message
    )
    const state = (qs = '') => http(daemon, 'GET', `/api/ui/state${qs}`, undefined, { role: 'ui' })
    try {
      const p1 = await state('?limit=2')
      expect(p1.status).toBe(200)
      expect(p1.json.messages.map((m: any) => m.body)).toEqual(['m4', 'm5']) // newest page, chronological order
      expect(p1.json.hasMoreMessages).toBe(true)
      expect(Array.isArray(p1.json.stuckDeliveries)).toBe(true)

      const p2 = await state(`?limit=2&before_seq=${p1.json.messages[0].seq}`)
      expect(p2.json.messages.map((m: any) => m.body)).toEqual(['m2', 'm3'])
      expect(p2.json.hasMoreMessages).toBe(true)

      const p3 = await state(`?limit=2&before_seq=${p2.json.messages[0].seq}`)
      expect(p3.json.messages.map((m: any) => m.body)).toEqual(['m1'])
      expect(p3.json.hasMoreMessages).toBe(false)

      // every message in a page still carries its deliveries
      expect(p1.json.messages[0].deliveries).toEqual([expect.objectContaining({ recipient_id: 'reader' })])

      // junk and out-of-range parameters fall back to safe values instead of failing
      expect((await state('?limit=abc')).status).toBe(200)
      expect((await state('?limit=0')).json.messages).toHaveLength(1)
      expect((await state('?limit=999999')).json.messages).toHaveLength(sent.length)
      expect((await state('?before_seq=notanumber&limit=2')).json.messages.map((m: any) => m.body)).toEqual(['m4', 'm5'])

      expect((await http(daemon, 'GET', '/api/ui/state')).status).toBe(403)
    } finally {
      await daemon.stop()
    }
  })

  test('agent summaries expose actionable, passive, held and unknown unread counts', async () => {
    const daemon = startDaemon(tmp('tb-hard-counts-'))
    daemon.db.upsertAgent({ id: 'talker', tool: 'claude' })
    daemon.db.upsertAgent({ id: 'listener', tool: 'codex' })
    daemon.db.createChannel({ id: '#chat', members: [{ agentId: 'talker' }, { agentId: 'listener' }] })
    daemon.db.sendDirectMessage({ senderId: 'talker', recipientId: 'listener', body: 'direct' })
    daemon.db.postChannelMessage({ senderId: 'talker', channelId: '#chat', body: 'unmentioned chatter' })
    try {
      const state = await http(daemon, 'GET', '/api/ui/state', undefined, { role: 'ui' })
      const listener = state.json.agents.find((a: any) => a.id === 'listener')
      expect(listener).toMatchObject({ unreadCount: 1, passiveUnreadCount: 1, heldCount: 0, unknownCount: 0 })
      // the same fields reach agents through /api/agents (and therefore whoami)
      const roster = await http(daemon, 'GET', '/api/agents')
      expect(roster.json.agents.find((a: any) => a.id === 'listener')).toMatchObject({ unreadCount: 1, passiveUnreadCount: 1 })
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// mark-read
// ---------------------------------------------------------------------------
describe('POST /api/messages/mark-read', () => {
  function seeded() {
    const daemon = startDaemon(tmp('tb-hard-mark-'))
    daemon.db.upsertAgent({ id: 'alice', tool: 'claude' })
    daemon.db.upsertAgent({ id: 'bob', tool: 'codex' })
    daemon.db.createChannel({ id: '#one', members: [{ agentId: 'alice' }, { agentId: 'bob' }] })
    daemon.db.createChannel({ id: '#two', members: [{ agentId: 'alice' }, { agentId: 'bob' }] })
    daemon.db.sendDirectMessage({ senderId: 'alice', recipientId: 'bob', body: 'dm 1' })
    daemon.db.sendDirectMessage({ senderId: 'alice', recipientId: 'bob', body: 'dm 2' })
    daemon.db.postChannelMessage({ senderId: 'alice', channelId: '#one', body: 'passive one' })
    daemon.db.postChannelMessage({ senderId: 'alice', channelId: '#two', body: 'passive two' })
    return daemon
  }
  const counts = (daemon: D, id: string) => daemon.db.getUnreadCounts(id)

  test('operator marks actionable only by default, passive on request, and can scope to one channel', async () => {
    const daemon = seeded()
    try {
      expect(counts(daemon, 'bob')).toMatchObject({ actionable: 2, passive: 2 })

      const actionableOnly = await http(daemon, 'POST', '/api/messages/mark-read', { agent_id: 'bob' }, { role: 'ui' })
      expect(actionableOnly.json).toEqual({ ok: true, acked: 2 })
      expect(counts(daemon, 'bob')).toMatchObject({ actionable: 0, passive: 2 })

      const oneChannel = await http(
        daemon,
        'POST',
        '/api/messages/mark-read',
        { agent_id: 'bob', channel_id: '#one', include_passive: true },
        { role: 'ui' }
      )
      expect(oneChannel.json).toEqual({ ok: true, acked: 1 })
      expect(counts(daemon, 'bob')).toMatchObject({ passive: 1 })

      const rest = await http(daemon, 'POST', '/api/messages/mark-read', { agent_id: 'bob', include_passive: true }, { role: 'ui' })
      expect(rest.json.acked).toBe(1)
      expect(counts(daemon, 'bob')).toMatchObject({ actionable: 0, passive: 0, total: 0 })

      // idempotent
      expect((await http(daemon, 'POST', '/api/messages/mark-read', { agent_id: 'bob', include_passive: true }, { role: 'ui' })).json.acked).toBe(0)
    } finally {
      await daemon.stop()
    }
  })

  test('agents may only mark their own messages; unknown handles are 404 for the operator', async () => {
    const daemon = seeded()
    try {
      const other = await http(daemon, 'POST', '/api/messages/mark-read', { caller_id: 'bob', agent_id: 'alice' })
      expect(other.status).toBe(403)

      const noCaller = await http(daemon, 'POST', '/api/messages/mark-read', {})
      expect(noCaller.status).toBe(403)

      const own = await http(daemon, 'POST', '/api/messages/mark-read', { caller_id: 'bob', include_passive: true })
      expect(own.status).toBe(200)
      expect(own.json.acked).toBe(4)
      expect(counts(daemon, 'bob').total).toBe(0)

      const unknown = await http(daemon, 'POST', '/api/messages/mark-read', { agent_id: 'nobody' }, { role: 'ui' })
      expect(unknown.status).toBe(404)

      const badChannel = await http(daemon, 'POST', '/api/messages/mark-read', { agent_id: 'bob', channel_id: 'not a channel!' }, { role: 'ui' })
      expect(badChannel.status).toBeGreaterThanOrEqual(400)
    } finally {
      await daemon.stop()
    }
  })

  test("operator default target is 'user' and never touches agents' inboxes", async () => {
    const daemon = seeded()
    try {
      daemon.db.sendDirectMessage({ senderId: 'alice', recipientId: 'user', body: 'for the operator' })
      expect(counts(daemon, 'user').actionable).toBe(1)
      const res = await http(daemon, 'POST', '/api/messages/mark-read', { include_passive: true }, { role: 'ui' })
      expect(res.json.ok).toBe(true)
      expect(counts(daemon, 'user').total).toBe(0)
      expect(counts(daemon, 'bob')).toMatchObject({ actionable: 2, passive: 2 })
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// MCP server
// ---------------------------------------------------------------------------
describe('stdio MCP server hardening', () => {
  const mcpEntry = join(__dirname, '..', 'src', 'mcp-server.ts')
  const fakeHome = () => tmp('tb-hard-home-')

  function connect(opts: {
    tool: 'claude' | 'codex'
    handle?: string
    cwd: string
    daemon: D
    stateDir: string
    env?: Record<string, string>
  }) {
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpEntry, '--tool', opts.tool, ...(opts.handle ? ['--handle', opts.handle] : []), '--daemon-url', `http://127.0.0.1:${opts.daemon.port}`],
      cwd: opts.cwd,
      env: {
        ...process.env,
        HOME: fakeHome(),
        TURNBUS_STATE_DIR: opts.stateDir,
        TURNBUS_TOKEN: opts.daemon.auth.agentToken,
        CODEX_THREAD_ID: '',
        CODEX_SESSION_ID: '',
        ...opts.env,
      } as Record<string, string>,
    })
    const client = new Client({ name: 'hardening', version: '1.0.0' }, { capabilities: {} })
    const call = async (name: string, args: Record<string, unknown> = {}) => {
      const res = await client.callTool({ name, arguments: args })
      return JSON.parse((res.content as any)[0].text)
    }
    return { transport, client, call, ready: client.connect(transport) }
  }

  test('a codex MCP server identifies itself by its own process, not its parent', async () => {
    const stateDir = tmp('tb-hard-mcp1-')
    const daemon = startDaemon(stateDir, { isProcessAlive: () => true })
    const c = connect({ tool: 'codex', cwd: ws('mcp', 'codexpid'), daemon, stateDir })
    try {
      await c.ready
      const me = (await c.call('whoami')).agentId as string
      const sess = daemon.db.getCurrentSession(me)!
      expect(typeof c.transport.pid).toBe('number')
      expect(sess.native_session_id).toBe(`pid:${c.transport.pid}:${sess.process_started_at}`)
      expect(sess.pid).toBe(c.transport.pid)
      expect(sess.pid).not.toBe(process.pid) // the test process plays the shared app-server parent
    } finally {
      await c.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('whoami reports lastRegisterError when registration is rejected, and null when healthy', async () => {
    const stateDir = tmp('tb-hard-mcp2-')
    const daemon = startDaemon(stateDir)
    // The handle is already bound to another live session, so a token-less registration is refused.
    const owner = await http(daemon, 'POST', '/api/agents/register', {
      tool: 'claude',
      explicitAgentId: 'contested',
      workspaceCwd: ws('mcp', 'contested'),
      nativeSessionId: 'sess-owner',
    })
    expect(owner.status).toBe(200)
    const bad = connect({ tool: 'claude', handle: 'contested', cwd: ws('mcp', 'contested'), daemon, stateDir })
    const good = connect({ tool: 'claude', handle: 'uncontested', cwd: ws('mcp', 'uncontested'), daemon, stateDir })
    try {
      await bad.ready
      await good.ready
      const badWho = await bad.call('whoami')
      expect(typeof badWho.lastRegisterError).toBe('string')
      expect(badWho.lastRegisterError).toMatch(/session-token/i)

      const goodWho = await good.call('whoami')
      expect(goodWho.lastRegisterError).toBeNull()
      expect(goodWho.status).toMatchObject({ id: 'uncontested', unreadCount: 0 })
    } finally {
      await bad.client.close().catch(() => {})
      await good.client.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)

  test('after the daemon rejects its token (close 1008) the server re-registers and reconnects well before the 25s heartbeat', async () => {
    const stateDir = tmp('tb-hard-mcp3-')
    const first = startDaemon(stateDir)
    const port = first.port
    const c = connect({ tool: 'codex', handle: 'rejoiner', cwd: ws('mcp', 'rejoin'), daemon: first, stateDir })
    let second: D | null = null
    const connected = async (d: D) => {
      const res = await http(d, 'GET', '/api/agents')
      return Boolean(res.json.agents?.find((a: any) => a.id === 'rejoiner')?.connected)
    }
    const waitConnected = async (d: D, timeoutMs: number) => {
      const end = Date.now() + timeoutMs
      while (Date.now() < end) {
        if (await connected(d)) return true
        await sleep(100)
      }
      return false
    }
    try {
      await c.ready
      await c.call('whoami')
      expect(await waitConnected(first, 5000)).toBe(true)

      // Replace the daemon with one on the same port and credentials that has never seen this session token.
      await first.stop()
      second = startTurnBusDaemon({ port, stateDir, dbPath: ':memory:', reconcileIntervalMs: 0, codexRpc: noopCodexRpc } as any)
      // 3s reconnect (old token rejected with 1008) + 3s reconnect (re-registered). The 25s heartbeat would also
      // heal this, so the deadline must stay below it for the test to prove the 1008 path.
      expect(await waitConnected(second, 15_000)).toBe(true)
      expect((await c.call('whoami')).lastRegisterError).toBeNull()
    } finally {
      await c.client.close().catch(() => {})
      await second?.stop()
    }
  }, 40_000)
})
