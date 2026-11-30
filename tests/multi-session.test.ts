import { afterAll, describe, expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { createHash } from 'node:crypto'
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'
import { RosterManager } from '../src/roster.ts'
import WebSocket from 'ws'

/**
 * Contract under test (agreed in #turnbus with agy-turnbus):
 *  - hash6 = sha256(seed).slice(0, 6); seed = nativeSessionId || `${pid}:${processStartedAt}` || `${cwd}:${tool}`
 *    (never Date.now()); handle = `<base>-<hash6>` truncated so the whole id is <= 48 chars.
 *  - base = `<tool>-<folder>` or the workspace_rule handle.
 *  - "actively bound" = lease_expires_at > now AND (if pid + process_started_at recorded) isProcessAlive(pid, start).
 *  - RosterManager(db, stateDir?, { procRoot?, isProcessAlive? }); DaemonOptions exposes the same two options.
 *  - Provisional agy sessions use native_session_id `pid:${pid}:${processStartedAt}`.
 *  - A (pid, procStart) match attaches to an existing handle only for: ui role, a valid session token,
 *    a session whose session_token_hash is null, or an expired/dead old session. Otherwise 403.
 *  - Codex reconcile binds a loaded thread only on 1:1 elimination; never guesses with >= 2 candidates.
 *  - rename_agent / bind_session default set_workspace_default to false.
 */

const noopCodexRpc = async (method: string) => {
  if (method === 'thread/loaded/list') return { requestSent: true, result: { data: [], nextCursor: null } }
  return { requestSent: false, result: {} }
}

const BASE = realpathSync(mkdtempSync(join(tmpdir(), 'tb-multi-')))
const cleanups: string[] = [BASE]
afterAll(() => {
  for (const p of cleanups) rmSync(p, { recursive: true, force: true })
})

function ws(...parts: string[]): string {
  const p = join(BASE, ...parts)
  mkdirSync(p, { recursive: true })
  return p
}

const h6 = (seed: string) => createHash('sha256').update(seed).digest('hex').slice(0, 6)

// ---------------------------------------------------------------------------
// RosterManager (unit): models what the daemon does, resolve then bind
// ---------------------------------------------------------------------------
function mkRoster() {
  const alive = new Set<string>()
  const db = new TurnBusDB(':memory:')
  const roster = new RosterManager(db, undefined, {
    isProcessAlive: (pid: number, start: string) => alive.has(`${pid}:${start}`),
  })
  return { db, roster, alive }
}
type Ctx = ReturnType<typeof mkRoster>

function launch(
  ctx: Ctx,
  p: { tool: 'claude' | 'codex' | 'agy'; cwd: string; session?: string; pid?: number; start?: string; boundAt?: number }
) {
  const r = ctx.roster.resolveAgentIdentity({
    tool: p.tool,
    workspaceCwd: p.cwd,
    nativeSessionId: p.session ?? null,
    pid: p.pid ?? null,
    processStartedAt: p.start ?? null,
  })
  if (p.pid && p.start) ctx.alive.add(`${p.pid}:${p.start}`)
  const nativeId = p.session ?? (p.pid && p.start ? `pid:${p.pid}:${p.start}` : null)
  if (nativeId) {
    ctx.db.bindAgentSession({
      agentId: r.agentId,
      endpointKey: `${p.tool}:local`,
      nativeSessionId: nativeId,
      workspace: p.cwd,
      pid: p.pid ?? null,
      processStartedAt: p.start ?? null,
      now: p.boundAt,
    })
  }
  return r
}

describe('multi-session: handle allocation for several instances in one folder', () => {
  test('without a workspace_rule: <tool>-<folder>, then deterministic <tool>-<folder>-<hash6>', () => {
    const ctx = mkRoster()
    const cwd = ws('alloc', 'proj')
    const r1 = launch(ctx, { tool: 'claude', cwd, session: 'S1', pid: 1001, start: '10' })
    const r2 = launch(ctx, { tool: 'claude', cwd, session: 'S2', pid: 1002, start: '20' })
    const r3 = launch(ctx, { tool: 'claude', cwd, session: 'S3', pid: 1003, start: '30' })

    expect(r1.agentId).toBe('claude-proj')
    expect(r2.agentId).toBe(`claude-proj-${h6('S2')}`)
    expect(r3.agentId).toBe(`claude-proj-${h6('S3')}`)
    expect(new Set([r1.agentId, r2.agentId, r3.agentId]).size).toBe(3)

    // re-resolving each live session returns its own handle (no reshuffling)
    for (const [r, s] of [[r1, 'S1'], [r2, 'S2'], [r3, 'S3']] as const) {
      const again = ctx.roster.resolveAgentIdentity({ tool: 'claude', workspaceCwd: cwd, nativeSessionId: s })
      expect(again.agentId).toBe(r.agentId)
      expect(again.matchedBy).toBe('session')
    }
    ctx.db.close()
  })

  test('with a workspace_rule: first instance gets the rule handle, later ones <rule>-<hash6>', () => {
    const ctx = mkRoster()
    const cwd = ws('alloc', 'ruled')
    ctx.db.setWorkspaceRule(cwd, 'codex', 'atlas')
    const r1 = launch(ctx, { tool: 'codex', cwd, session: 'T1', pid: 2001, start: '10' })
    const r2 = launch(ctx, { tool: 'codex', cwd, session: 'T2', pid: 2002, start: '20' })
    const r3 = launch(ctx, { tool: 'codex', cwd, session: 'T3', pid: 2003, start: '30' })

    expect(r1).toMatchObject({ agentId: 'atlas', matchedBy: 'workspace_rule' })
    expect(r2.agentId).toBe(`atlas-${h6('T2')}`)
    expect(r3.agentId).toBe(`atlas-${h6('T3')}`)
    ctx.db.close()
  })

  test('a rule on a parent folder also yields hash handles for extra instances in a subfolder', () => {
    const ctx = mkRoster()
    const parent = ws('alloc', 'mono')
    const sub = ws('alloc', 'mono', 'svc')
    ctx.db.setWorkspaceRule(parent, 'claude', 'monolead')
    const r1 = launch(ctx, { tool: 'claude', cwd: sub, session: 'U1', pid: 3001, start: '10' })
    const r2 = launch(ctx, { tool: 'claude', cwd: sub, session: 'U2', pid: 3002, start: '20' })
    expect(r1.agentId).toBe('monolead')
    expect(r2.agentId).toBe(`monolead-${h6('U2')}`)
    ctx.db.close()
  })

  // Reported by codex-turnbus: the allocator used to collapse consecutive dashes before checking occupancy, so a
  // rule handle like `acme--lead` (valid per normalizeHandle) made the 2nd instance take the unrelated `acme-lead`.
  test('a rule handle with consecutive dashes is preserved: the 2nd instance gets <rule>-<hash6>, never the collapsed handle', () => {
    const ctx = mkRoster()
    const cwd = ws('alloc', 'dashes')
    ctx.db.setWorkspaceRule(cwd, 'codex', 'acme--lead')
    const r1 = launch(ctx, { tool: 'codex', cwd, session: 'D1', pid: 4501, start: '1' })
    const r2 = launch(ctx, { tool: 'codex', cwd, session: 'D2', pid: 4502, start: '2' })
    expect(r1.agentId).toBe('acme--lead')
    expect(r2.agentId).toBe(`acme--lead-${h6('D2')}`)
    ctx.db.close()
  })

  test('different tools in one folder never collide (they get independent <tool>-<folder> bases)', () => {
    const ctx = mkRoster()
    const cwd = ws('alloc', 'trio')
    const a = launch(ctx, { tool: 'claude', cwd, session: 'A1', pid: 4001, start: '1' })
    const b = launch(ctx, { tool: 'codex', cwd, session: 'B1', pid: 4002, start: '2' })
    const c = launch(ctx, { tool: 'agy', cwd, pid: 4003, start: '3' })
    expect([a.agentId, b.agentId, c.agentId]).toEqual(['claude-trio', 'codex-trio', 'agy-trio'])
    ctx.db.close()
  })

  test('hash suffix survives the 48-char limit for long folders and long rule handles', () => {
    const ctx = mkRoster()
    const longCwd = ws('alloc', 'f'.repeat(100))
    launch(ctx, { tool: 'codex', cwd: longCwd, session: 'L1', pid: 5001, start: '1' })
    const l2 = launch(ctx, { tool: 'codex', cwd: longCwd, session: 'L2', pid: 5002, start: '2' })
    expect(l2.agentId.length).toBeLessThanOrEqual(48)
    expect(l2.agentId.endsWith(`-${h6('L2')}`)).toBe(true)
    expect(l2.agentId.startsWith('codex-f')).toBe(true)

    const ruleCwd = ws('alloc', 'long-rule')
    const ruleHandle = 'r'.repeat(48)
    ctx.db.setWorkspaceRule(ruleCwd, 'claude', ruleHandle)
    launch(ctx, { tool: 'claude', cwd: ruleCwd, session: 'R1', pid: 5003, start: '3' })
    const r2 = launch(ctx, { tool: 'claude', cwd: ruleCwd, session: 'R2', pid: 5004, start: '4' })
    expect(r2.agentId.length).toBeLessThanOrEqual(48)
    expect(r2.agentId.endsWith(`-${h6('R2')}`)).toBe(true)
    ctx.db.close()
  })
})

describe('multi-session: pid-only instances (agy before its conversation id is known)', () => {
  test('seeds the hash from pid:procStart and never churns across repeated resolves', () => {
    const ctx = mkRoster()
    const cwd = ws('pid', 'proj')
    const a = launch(ctx, { tool: 'agy', cwd, pid: 6001, start: '100' })
    const b = launch(ctx, { tool: 'agy', cwd, pid: 6002, start: '200' })
    expect(a.agentId).toBe('agy-proj')
    expect(b.agentId).toBe(`agy-proj-${h6('6002:200')}`)

    const agentsBefore = ctx.db.listAgents().length
    for (let i = 0; i < 50; i++) {
      const ra = ctx.roster.resolveAgentIdentity({ tool: 'agy', workspaceCwd: cwd, pid: 6001, processStartedAt: '100' })
      const rb = ctx.roster.resolveAgentIdentity({ tool: 'agy', workspaceCwd: cwd, pid: 6002, processStartedAt: '200' })
      expect(ra.agentId).toBe(a.agentId)
      expect(rb.agentId).toBe(b.agentId)
    }
    expect(ctx.db.listAgents().length).toBe(agentsBefore) // no ghost agents minted
    ctx.db.close()
  })

  test('the hook (which already knows the conversation id) converges on the MCP-created handle by (pid, procStart)', () => {
    const ctx = mkRoster()
    const cwd = ws('pid', 'hook')
    launch(ctx, { tool: 'agy', cwd, pid: 6101, start: '1' }) // first agy instance: base handle
    const mcp = launch(ctx, { tool: 'agy', cwd, pid: 6102, start: '2' }) // 2nd instance via MCP, provisional
    expect(mcp.agentId).toBe(`agy-hook-${h6('6102:2')}`)

    const viaHook = ctx.roster.resolveAgentIdentity({
      tool: 'agy',
      workspaceCwd: cwd,
      nativeSessionId: 'conv-xyz',
      pid: 6102,
      processStartedAt: '2',
    })
    expect(viaHook.agentId).toBe(mcp.agentId)
    ctx.db.close()
  })
})

describe('multi-session: liveness decides who is "actively bound"', () => {
  test('a live bound process keeps its handle; once it dies a new instance reclaims the base handle', () => {
    const ctx = mkRoster()
    const cwd = ws('live', 'proj')
    const first = launch(ctx, { tool: 'claude', cwd, session: 'S1', pid: 7001, start: '10' })
    const second = launch(ctx, { tool: 'claude', cwd, session: 'S2', pid: 7002, start: '20' })
    expect(first.agentId).toBe('claude-proj')
    expect(second.agentId).toBe(`claude-proj-${h6('S2')}`)

    ctx.alive.delete('7001:10') // quick restart: lease (60s) still valid, process gone
    const restarted = launch(ctx, { tool: 'claude', cwd, session: 'S3', pid: 7003, start: '30' })
    expect(restarted.agentId).toBe('claude-proj')
    ctx.db.close()
  })

  test('the same applies to a workspace_rule handle', () => {
    const ctx = mkRoster()
    const cwd = ws('live', 'ruled')
    ctx.db.setWorkspaceRule(cwd, 'claude', 'captain')
    launch(ctx, { tool: 'claude', cwd, session: 'S1', pid: 7101, start: '10' })
    ctx.alive.delete('7101:10')
    const next = launch(ctx, { tool: 'claude', cwd, session: 'S2', pid: 7102, start: '20' })
    expect(next).toMatchObject({ agentId: 'captain', matchedBy: 'workspace_rule' })
    ctx.db.close()
  })

  test('an expired lease frees the handle even if the process is still alive', () => {
    const ctx = mkRoster()
    const cwd = ws('live', 'expired')
    launch(ctx, { tool: 'claude', cwd, session: 'S1', pid: 7201, start: '10', boundAt: Date.now() - 10 * 60_000 })
    const next = launch(ctx, { tool: 'claude', cwd, session: 'S2', pid: 7202, start: '20' })
    expect(next.agentId).toBe('claude-expired')
    ctx.db.close()
  })

  test('a session with no recorded pid counts as active while its lease is valid', () => {
    const ctx = mkRoster()
    const cwd = ws('live', 'nopid')
    launch(ctx, { tool: 'claude', cwd, session: 'S1' })
    const next = launch(ctx, { tool: 'claude', cwd, session: 'S2' })
    expect(next.agentId).toBe(`claude-nopid-${h6('S2')}`)
    ctx.db.close()
  })

  for (const variant of ['pid reused with a different start time', 'process gone']) {
    test(`default liveness check reads /proc: ${variant}`, () => {
      const procRoot = mkdtempSync(join(tmpdir(), 'tb-multi-proc-'))
      cleanups.push(procRoot)
      const statFor = (pid: number, start: string) =>
        `${pid} (claude) S 1 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 ${start} 0 0\n`
      mkdirSync(join(procRoot, '8001'), { recursive: true })
      writeFileSync(join(procRoot, '8001', 'stat'), statFor(8001, '555'))

      const db = new TurnBusDB(':memory:')
      const roster = new RosterManager(db, undefined, { procRoot })
      const cwd = ws('live', `proc-${variant.replace(/\W+/g, '-')}`)
      const bind = (id: string, session: string, pid: number, start: string) =>
        db.bindAgentSession({
          agentId: id,
          endpointKey: 'claude:local',
          nativeSessionId: session,
          workspace: cwd,
          pid,
          processStartedAt: start,
        })

      const r1 = roster.resolveAgentIdentity({ tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'S1', pid: 8001, processStartedAt: '555' })
      bind(r1.agentId, 'S1', 8001, '555')
      const r2 = roster.resolveAgentIdentity({ tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'S2', pid: 8002, processStartedAt: '777' })
      expect(r2.agentId).not.toBe(r1.agentId) // pid 8001 is alive with the recorded start time

      if (variant.startsWith('pid reused')) writeFileSync(join(procRoot, '8001', 'stat'), statFor(8001, '556'))
      else rmSync(join(procRoot, '8001'), { recursive: true, force: true })

      const r3 = roster.resolveAgentIdentity({ tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'S3', pid: 8003, processStartedAt: '888' })
      expect(r3.agentId).toBe(r1.agentId) // recorded process is dead: base handle reclaimed
      db.close()
    })
  }
})

// ---------------------------------------------------------------------------
// Live daemon
// ---------------------------------------------------------------------------
function startDaemon(
  stateDir: string,
  alive: Set<string> | ((pid: number, start: string) => boolean),
  codexRpc: any = noopCodexRpc
) {
  return startTurnBusDaemon({
    port: 0,
    stateDir,
    reconcileIntervalMs: 0,
    codexRpc,
    isProcessAlive:
      typeof alive === 'function' ? alive : (pid: number, start: string) => alive.has(`${pid}:${start}`),
  } as any)
}
type D = ReturnType<typeof startDaemon>

async function post(
  daemon: D,
  path: string,
  body: Record<string, unknown>,
  opts: { role?: 'agent' | 'ui'; sessionToken?: string } = {}
) {
  const res = await fetch(`http://127.0.0.1:${daemon.port}${path}`, {
    method: 'POST',
    headers: {
      Host: `127.0.0.1:${daemon.port}`,
      Authorization: `Bearer ${opts.role === 'ui' ? daemon.auth.uiToken : daemon.auth.agentToken}`,
      'Content-Type': 'application/json',
      ...(opts.sessionToken ? { 'x-turnbus-session-token': opts.sessionToken } : {}),
    },
    body: JSON.stringify(body),
  })
  return { status: res.status, json: (await res.json().catch(() => ({}))) as any }
}

const members = (db: TurnBusDB, ch: string) => db.getChannel(ch)!.members.filter(m => m !== 'user')

describe('multi-session: live daemon register flows', () => {
  test('three agy processes in one folder get distinct, stable handles and all join the folder channel', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d1-'))
    cleanups.push(stateDir)
    const alive = new Set(['9001:31', '9002:32', '9003:33'])
    const daemon = startDaemon(stateDir, alive)
    const cwd = ws('daemon', 'trio')

    try {
      const reg = (pid: number, start: string, explicitAgentId?: string, sessionToken?: string) =>
        post(
          daemon,
          '/api/agents/register',
          { tool: 'agy', workspaceCwd: cwd, pid, processStartedAt: start, explicitAgentId },
          { sessionToken }
        )

      const a = await reg(9001, '31')
      const b = await reg(9002, '32')
      const c = await reg(9003, '33')
      expect([a.json.agentId, b.json.agentId, c.json.agentId]).toEqual([
        'agy-trio',
        `agy-trio-${h6('9002:32')}`,
        `agy-trio-${h6('9003:33')}`,
      ])
      expect(members(daemon.db, '#trio').sort()).toEqual([a.json.agentId, b.json.agentId, c.json.agentId].sort())

      // a token-less pid-only registration must not attach to a live token-bound handle
      expect((await reg(9002, '32')).status).toBe(403)

      const agentCount = daemon.db.listAgents().length
      for (let i = 0; i < 3; i++) {
        // heartbeats carry the session token (as the real MCP server does), both pid-only and with the explicit handle
        expect((await reg(9002, '32', undefined, b.json.sessionToken)).json.agentId).toBe(b.json.agentId)
        expect((await reg(9003, '33', c.json.agentId, c.json.sessionToken)).json.agentId).toBe(c.json.agentId)
      }
      expect(daemon.db.listAgents().length).toBe(agentCount)
      expect(daemon.db.getAgentProcessClaim(a.json.agentId)).not.toBeNull()
      expect(daemon.db.getAgentProcessClaim('nobody-here')).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('hook upgrade: a provisional pid session becomes a real conversation id and the MCP session token keeps working', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d2-'))
    cleanups.push(stateDir)
    const alive = new Set(['9101:41'])
    const daemon = startDaemon(stateDir, alive)
    const cwd = ws('daemon', 'hookup')

    try {
      const mcp = await post(daemon, '/api/agents/register', { tool: 'agy', workspaceCwd: cwd, pid: 9101, processStartedAt: '41' })
      expect(mcp.json.ok).toBe(true)
      const handle: string = mcp.json.agentId
      const token: string = mcp.json.sessionToken
      expect(typeof token).toBe('string')
      expect(daemon.db.getCurrentSession(handle)!.native_session_id).toBe('pid:9101:41')

      const hook = await post(
        daemon,
        '/api/agents/register',
        {
          tool: 'agy',
          workspaceCwd: cwd,
          nativeSessionId: 'conv-real-1',
          pid: 9101,
          processStartedAt: '41',
          issueSessionToken: false,
        },
        { role: 'ui' }
      )
      expect(hook.json.ok).toBe(true)
      expect(hook.json.agentId).toBe(handle)
      expect(hook.json.sessionToken ?? null).toBeNull() // hook never receives the live token
      expect(daemon.db.getCurrentSession(handle)!.native_session_id).toBe('conv-real-1')

      // the token minted for the MCP server is still accepted
      const joined = await post(daemon, '/api/channels/join', { caller_id: handle, channel: '#general' }, { sessionToken: token })
      expect(joined.status).toBe(200)
      // and header-only identity (no token) is still refused for a bound handle
      const headerOnly = await post(daemon, '/api/channels/join', { caller_id: handle, channel: '#general' })
      expect(headerOnly.status).toBe(403)
    } finally {
      await daemon.stop()
    }
  })

  test('spoofing a live token-bound agent by (pid, procStart) is rejected and does not change its session', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d3-'))
    cleanups.push(stateDir)
    const alive = new Set(['9201:51'])
    const daemon = startDaemon(stateDir, alive)
    const cwd = ws('daemon', 'spoof')

    try {
      const victim = await post(daemon, '/api/agents/register', {
        tool: 'agy',
        workspaceCwd: cwd,
        nativeSessionId: 'conv-victim',
        pid: 9201,
        processStartedAt: '51',
      })
      const handle: string = victim.json.agentId
      const before = daemon.db.getCurrentSession(handle)!

      const spoof = await post(daemon, '/api/agents/register', {
        tool: 'agy',
        workspaceCwd: cwd,
        nativeSessionId: 'conv-evil',
        pid: 9201,
        processStartedAt: '51',
        allowRebind: true,
      })
      // One process = one agent: a different session claiming the victim's live (pid, procStart) is refused
      expect(spoof.status).toBe(403)
      expect(spoof.json.sessionToken ?? null).toBeNull()

      // ...also when it asks for a brand-new explicit handle with the victim's process coordinates
      const spoofExplicit = await post(daemon, '/api/agents/register', {
        tool: 'agy',
        workspaceCwd: cwd,
        explicitAgentId: 'imposter',
        nativeSessionId: 'conv-imposter',
        pid: 9201,
        processStartedAt: '51',
      })
      expect(spoofExplicit.status).toBe(403)
      expect(daemon.db.getAgent('imposter')).toBeNull()
      expect(daemon.db.listAgents().map(a => a.id).sort()).toEqual([handle, 'user'].sort())

      // pid-only (what a heartbeat looks like) cannot attach to the live token-bound handle without its token
      const pidOnly = await post(daemon, '/api/agents/register', { tool: 'agy', workspaceCwd: cwd, pid: 9201, processStartedAt: '51' })
      expect(pidOnly.status).toBe(403)
      expect(pidOnly.json.sessionToken ?? null).toBeNull()

      const after = daemon.db.getCurrentSession(handle)!
      expect(after.native_session_id).toBe(before.native_session_id)
      expect(after.id).toBe(before.id)
    } finally {
      await daemon.stop()
    }
  })

  test('registering a bound handle without its session token never returns the live token (explicit id, same native id, or heartbeat)', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d9-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir, new Set(['9401:71']))
    const cwd = ws('daemon', 'leak')

    try {
      const owner = await post(daemon, '/api/agents/register', {
        tool: 'agy',
        workspaceCwd: cwd,
        nativeSessionId: 'conv-owner',
        pid: 9401,
        processStartedAt: '71',
      })
      const handle: string = owner.json.agentId
      const token: string = owner.json.sessionToken
      expect(typeof token).toBe('string')

      const attempts: Array<Record<string, unknown>> = [
        { tool: 'agy', workspaceCwd: cwd, explicitAgentId: handle },
        { tool: 'agy', workspaceCwd: cwd, explicitAgentId: handle, nativeSessionId: 'conv-owner' },
        { tool: 'agy', workspaceCwd: cwd, nativeSessionId: 'conv-owner' },
        { tool: 'agy', workspaceCwd: cwd, nativeSessionId: 'conv-owner', pid: 9401, processStartedAt: '71' },
      ]
      for (const body of attempts) {
        const res = await post(daemon, '/api/agents/register', body)
        expect(res.status).toBe(403)
        expect(JSON.stringify(res.json)).not.toContain(token)
      }

      // the legitimate holder (heartbeat with its token) still works and keeps the same token
      const hb = await post(daemon, '/api/agents/register', { tool: 'agy', workspaceCwd: cwd, explicitAgentId: handle }, { sessionToken: token })
      expect(hb.status).toBe(200)
      expect(hb.json.sessionToken).toBe(token)

      // a UI-role hook update for the exact same native session succeeds without ever exposing the token
      const hook = await post(
        daemon,
        '/api/agents/register',
        { tool: 'agy', workspaceCwd: cwd, nativeSessionId: 'conv-owner', pid: 9401, processStartedAt: '71', issueSessionToken: false },
        { role: 'ui' }
      )
      expect(hook.status).toBe(200)
      expect(hook.json.sessionToken ?? null).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('upgrading a provisional pid session to a real thread needs the handle token (or UI role), even without pid in the payload', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d11-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir, new Set(['9701:A1']))
    const cwd = ws('daemon', 'upgrade')

    try {
      const prov = await post(daemon, '/api/agents/register', { tool: 'codex', workspaceCwd: cwd, pid: 9701, processStartedAt: 'A1' })
      const handle: string = prov.json.agentId
      const token: string = prov.json.sessionToken
      expect(daemon.db.getCurrentSession(handle)!.native_session_id).toBe('pid:9701:A1')

      const bind = { tool: 'codex', workspaceCwd: cwd, explicitAgentId: handle, nativeSessionId: 'th-real', allowRebind: true }

      const noToken = await post(daemon, '/api/agents/register', bind)
      expect(noToken.status).toBe(403)
      expect(JSON.stringify(noToken.json)).not.toContain(token)
      expect(daemon.db.getCurrentSession(handle)!.native_session_id).toBe('pid:9701:A1')

      const withToken = await post(daemon, '/api/agents/register', bind, { sessionToken: token })
      expect(withToken.status).toBe(200)
      expect(withToken.json.agentId).toBe(handle)
      expect(daemon.db.getCurrentSession(handle)!.native_session_id).toBe('th-real')
    } finally {
      await daemon.stop()
    }
  })

  test('a non-UI registration can never take a native session id that is actively bound to a different live handle', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d12-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir, new Set(['9801:B1']))
    const cwd = ws('daemon', 'steal')

    try {
      const owner = await post(daemon, '/api/agents/register', {
        tool: 'codex',
        workspaceCwd: cwd,
        explicitAgentId: 'thread-owner',
        nativeSessionId: 'th-owned',
        pid: 9801,
        processStartedAt: 'B1',
      })
      expect(owner.status).toBe(200)
      const before = daemon.db.getCurrentSession('thread-owner')!

      for (const extra of [{}, { allowRebind: true }]) {
        const thief = await post(daemon, '/api/agents/register', {
          tool: 'codex',
          workspaceCwd: cwd,
          explicitAgentId: 'thread-thief',
          nativeSessionId: 'th-owned',
          ...extra,
        })
        expect(thief.status).toBe(403)
        expect(JSON.stringify(thief.json)).not.toContain(owner.json.sessionToken)
      }

      const after = daemon.db.getCurrentSession('thread-owner')!
      expect(after.id).toBe(before.id)
      expect(after.native_session_id).toBe('th-owned')
      expect(daemon.db.getCurrentSession('thread-thief')?.native_session_id ?? null).not.toBe('th-owned')
    } finally {
      await daemon.stop()
    }
  })

  test('two unbound codex registrations with different verified pids get distinct handles and stay unbound', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d10-'))
    cleanups.push(stateDir)
    const cwd = ws('daemon', 'ambiguous')
    const rpc = async (method: string, params: any) => {
      const threads = [{ id: 'th-x', cwd }, { id: 'th-y', cwd }]
      if (method === 'thread/loaded/list') return { requestSent: true, result: { data: threads.map(t => t.id), nextCursor: null } }
      if (method === 'thread/read') {
        const t = threads.find(x => x.id === params.threadId)!
        return { requestSent: true, result: { thread: { id: t.id, cwd: t.cwd, status: { type: 'idle', activeFlags: [] } } } }
      }
      return { requestSent: false, result: {} }
    }
    const daemon = startDaemon(stateDir, new Set(['9501:81', '9502:82']), rpc)

    try {
      const reg = (pid: number, start: string, sessionToken?: string) =>
        post(daemon, '/api/agents/register', { tool: 'codex', workspaceCwd: cwd, pid, processStartedAt: start }, { sessionToken })
      const a = await reg(9501, '81')
      const b = await reg(9502, '82')
      expect(a.json.agentId).toBe('codex-ambiguous')
      expect(b.json.agentId).toBe(`codex-ambiguous-${h6('9502:82')}`)

      // heartbeats keep the handles stable
      expect((await reg(9502, '82', b.json.sessionToken)).json.agentId).toBe(b.json.agentId)
      expect((await reg(9501, '81', a.json.sessionToken)).json.agentId).toBe(a.json.agentId)

      // provisional claims are not real thread bindings: reconcile must not guess between th-x / th-y
      await daemon.dispatcher.reconcileCodexBindings()
      for (const id of [a.json.agentId, b.json.agentId]) {
        const sess = daemon.db.getCurrentSession(id)
        expect(sess?.native_session_id.startsWith('pid:')).toBe(true)
        expect(['th-x', 'th-y']).not.toContain(sess?.native_session_id)
      }
    } finally {
      await daemon.stop()
    }
  })

  test('a quick restart reclaims the base handle once the old process is dead (no token needed), but not before', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-d4-'))
    cleanups.push(stateDir)
    const alive = new Set(['9301:61'])
    const daemon = startDaemon(stateDir, alive)
    const cwd = ws('daemon', 'restart')

    try {
      const first = await post(daemon, '/api/agents/register', { tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'sess-1', pid: 9301, processStartedAt: '61' })
      expect(first.json.agentId).toBe('claude-restart')

      alive.add('9302:62')
      const concurrent = await post(daemon, '/api/agents/register', { tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'sess-2', pid: 9302, processStartedAt: '62', allowRebind: true })
      expect(concurrent.json.agentId).toBe(`claude-restart-${h6('sess-2')}`) // first is still alive: no takeover

      alive.delete('9301:61')
      alive.add('9303:63')
      const restarted = await post(daemon, '/api/agents/register', { tool: 'claude', workspaceCwd: cwd, nativeSessionId: 'sess-3', pid: 9303, processStartedAt: '63', allowRebind: true })
      expect(restarted.status).toBe(200)
      expect(restarted.json.ok).toBe(true)
      expect(restarted.json.agentId).toBe('claude-restart')
      expect(daemon.db.getCurrentSession('claude-restart')!.native_session_id).toBe('sess-3')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// Codex: 1:1 elimination only
// ---------------------------------------------------------------------------
describe('multi-session: codex thread claiming never guesses', () => {
  function codexRpcWith(threads: Array<{ id: string; cwd: string }>) {
    return async (method: string, params: any) => {
      if (method === 'thread/loaded/list') return { requestSent: true, result: { data: threads.map(t => t.id), nextCursor: null } }
      if (method === 'thread/read') {
        const t = threads.find(x => x.id === params.threadId)
        return { requestSent: true, result: { thread: { id: t!.id, cwd: t!.cwd, status: { type: 'idle', activeFlags: [] } } } }
      }
      return { requestSent: false, result: {} }
    }
  }
  const sessionOf = (db: TurnBusDB, id: string) => db.getCurrentSession(id)?.native_session_id ?? null
  // An agent only competes for a loaded thread when something proves it is running right now: a live provisional
  // `pid:` session (process verified by the daemon) or an authenticated adapter socket.
  const aliveProcs = (...pids: number[]) => new Set(pids.map(p => `${p}:77`))
  const liveProvisional = (db: TurnBusDB, id: string, cwd: string, pid: number) =>
    db.bindAgentSession({
      agentId: id,
      endpointKey: 'codex:local',
      nativeSessionId: `pid:${pid}:77`,
      workspace: cwd,
      pid,
      processStartedAt: '77',
    })

  test('1 thread + 1 unbound agent: claimed (existing behavior preserved)', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c1-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'one')
    const daemon = startDaemon(stateDir, aliveProcs(9001), codexRpcWith([{ id: 'th-1', cwd }]))
    try {
      daemon.db.upsertAgent({ id: 'codex-one', tool: 'codex', workspace: cwd })
      liveProvisional(daemon.db, 'codex-one', cwd, 9001)
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-one')).toBe('th-1')
    } finally {
      await daemon.stop()
    }
  })

  test('1 thread + 1 agent with no live evidence (no process, no socket): never bound', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c1b-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'one-stale')
    const daemon = startDaemon(stateDir, new Set(), codexRpcWith([{ id: 'th-1', cwd }]))
    try {
      daemon.db.upsertAgent({ id: 'codex-stale', tool: 'codex', workspace: cwd })
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-stale')).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('a provisional session whose process is dead is not live evidence', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c1c-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'one-dead')
    const daemon = startDaemon(stateDir, new Set(), codexRpcWith([{ id: 'th-1', cwd }])) // pid 9003 is not alive
    try {
      daemon.db.upsertAgent({ id: 'codex-dead', tool: 'codex', workspace: cwd })
      liveProvisional(daemon.db, 'codex-dead', cwd, 9003)
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-dead')).toBe('pid:9003:77')
    } finally {
      await daemon.stop()
    }
  })

  test('an authenticated adapter socket counts as live evidence for an agent with no session', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c1d-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'one-socket')
    const daemon = startDaemon(stateDir, new Set(), codexRpcWith([{ id: 'th-1', cwd }]))
    daemon.db.upsertAgent({ id: 'codex-socket', tool: 'codex', workspace: cwd })
    const sock = new WebSocket(`ws://127.0.0.1:${daemon.port}/ws`, { headers: { Host: `127.0.0.1:${daemon.port}` } })
    try {
      await new Promise<void>((resolve, reject) => {
        sock.on('open', () =>
          sock.send(JSON.stringify({ type: 'auth_adapter', token: daemon.auth.agentToken, agentId: 'codex-socket' }))
        )
        sock.on('message', raw => {
          if (JSON.parse(raw.toString()).type === 'auth_ok') resolve()
        })
        sock.on('error', reject)
        setTimeout(() => reject(new Error('adapter auth timed out')), 4000)
      })
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-socket')).toBe('th-1')
    } finally {
      sock.close()
      await daemon.stop()
    }
  })

  test('2 threads + 2 unbound agents in one cwd: nobody is bound (no guessing)', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c2-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'two')
    const daemon = startDaemon(stateDir, aliveProcs(9011, 9012), codexRpcWith([{ id: 'th-a', cwd }, { id: 'th-b', cwd }]))
    try {
      daemon.db.upsertAgent({ id: 'codex-two', tool: 'codex', workspace: cwd })
      daemon.db.upsertAgent({ id: 'codex-two-abc123', tool: 'codex', workspace: cwd })
      liveProvisional(daemon.db, 'codex-two', cwd, 9011)
      liveProvisional(daemon.db, 'codex-two-abc123', cwd, 9012)
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-two')).toBe('pid:9011:77')
      expect(sessionOf(daemon.db, 'codex-two-abc123')).toBe('pid:9012:77')
    } finally {
      await daemon.stop()
    }
  })

  test('1 unclaimed thread but 2 unbound agents: nobody is bound', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c3-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'three')
    const daemon = startDaemon(stateDir, aliveProcs(9021, 9022), codexRpcWith([{ id: 'th-only', cwd }]))
    try {
      daemon.db.upsertAgent({ id: 'codex-three', tool: 'codex', workspace: cwd })
      daemon.db.upsertAgent({ id: 'codex-three-def456', tool: 'codex', workspace: cwd })
      liveProvisional(daemon.db, 'codex-three', cwd, 9021)
      liveProvisional(daemon.db, 'codex-three-def456', cwd, 9022)
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-three')).toBe('pid:9021:77')
      expect(sessionOf(daemon.db, 'codex-three-def456')).toBe('pid:9022:77')
    } finally {
      await daemon.stop()
    }
  })

  test('2 threads, one already owned by agent A: the single remaining unbound agent claims the other (1:1 elimination)', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-c4-'))
    cleanups.push(stateDir)
    const cwd = ws('codex', 'four')
    const daemon = startDaemon(stateDir, aliveProcs(9032), codexRpcWith([{ id: 'th-1', cwd }, { id: 'th-2', cwd }]))
    try {
      daemon.db.upsertAgent({ id: 'codex-four', tool: 'codex', workspace: cwd })
      daemon.db.upsertAgent({ id: 'codex-four-123abc', tool: 'codex', workspace: cwd })
      daemon.db.bindAgentSession({ agentId: 'codex-four', endpointKey: 'codex:local', nativeSessionId: 'th-1', workspace: cwd })
      liveProvisional(daemon.db, 'codex-four-123abc', cwd, 9032)
      await daemon.dispatcher.reconcileCodexBindings()
      expect(sessionOf(daemon.db, 'codex-four')).toBe('th-1')
      expect(sessionOf(daemon.db, 'codex-four-123abc')).toBe('th-2')
    } finally {
      await daemon.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// MCP / UI defaults
// ---------------------------------------------------------------------------
describe('multi-session: workspace-default opt-in and CODEX_THREAD_ID precedence', () => {
  async function withMcp<T>(
    tool: 'claude' | 'codex',
    handle: string | null,
    cwd: string,
    extraEnv: Record<string, string>,
    fn: (ctx: {
      call: (name: string, args?: Record<string, unknown>) => Promise<any>
      raw: (name: string, args?: Record<string, unknown>) => Promise<any>
      daemon: D
    }) => Promise<T>,
    alive: Set<string> | ((pid: number, start: string) => boolean) = new Set()
  ): Promise<T> {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-multi-mcp-'))
    const fakeHome = mkdtempSync(join(tmpdir(), 'tb-multi-home-')) // keep the child away from the host's sessions
    cleanups.push(stateDir, fakeHome)
    const daemon = startDaemon(stateDir, alive)
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [
        join(__dirname, '..', 'src', 'mcp-server.ts'),
        '--tool',
        tool,
        ...(handle ? ['--handle', handle] : []),
        '--daemon-url',
        `http://127.0.0.1:${daemon.port}`,
      ],
      cwd,
      env: {
        ...process.env,
        HOME: fakeHome,
        TURNBUS_STATE_DIR: stateDir,
        TURNBUS_TOKEN: daemon.auth.agentToken,
        CODEX_THREAD_ID: '',
        CODEX_SESSION_ID: '',
        ...extraEnv,
      } as Record<string, string>,
    })
    const client = new Client({ name: `test-${handle ?? 'auto'}`, version: '1.0.0' }, { capabilities: {} })
    await client.connect(transport)
    const raw = (name: string, args: Record<string, unknown> = {}) => client.callTool({ name, arguments: args })
    const call = async (name: string, args: Record<string, unknown> = {}) => {
      const res = await raw(name, args)
      return JSON.parse((res.content as any)[0].text)
    }
    try {
      await call('whoami')
      return await fn({ call, raw, daemon })
    } finally {
      await client.close().catch(() => {})
      await daemon.stop()
    }
  }

  test('rename_agent does not create a workspace rule unless set_workspace_default is true', async () => {
    const cwd = ws('mcp', 'rename')
    await withMcp('claude', 'plain-handle', cwd, {}, async ({ call, daemon }) => {
      await call('rename_agent', { new_handle: 'atlas-one' })
      expect(daemon.db.listWorkspaceRules().find(r => r.handle === 'atlas-one')).toBeUndefined()

      await call('rename_agent', { new_handle: 'atlas-two', set_workspace_default: true })
      expect(daemon.db.listWorkspaceRules().find(r => r.handle === 'atlas-two')).toMatchObject({ workspace: cwd, tool: 'claude' })
    })
  }, 30_000)

  test('bind_session does not persist a workspace default unless asked', async () => {
    const cwd = ws('mcp', 'bind')
    await withMcp('claude', 'bind-handle', cwd, {}, async ({ call, daemon }) => {
      await call('bind_session', { agent_id: 'bound-one' })
      expect(daemon.db.listWorkspaceRules().find(r => r.handle === 'bound-one')).toBeUndefined()

      await call('bind_session', { agent_id: 'bound-two', set_workspace_default: true })
      expect(daemon.db.listWorkspaceRules().find(r => r.handle === 'bound-two')).toMatchObject({ workspace: cwd })
    })
  }, 30_000)

  test('CODEX_THREAD_ID from the environment wins over any cwd-based thread matching', async () => {
    const cwd = ws('mcp', 'codexenv')
    await withMcp('codex', 'codex-envtest', cwd, { CODEX_THREAD_ID: 'thread-from-env' }, async ({ daemon }) => {
      expect(daemon.db.getCurrentSession('codex-envtest')?.native_session_id).toBe('thread-from-env')
    })
  }, 30_000)

  // Reported by codex-turnbus: bind_session used to omit pid/processStartedAt, so the daemon treated the requested
  // thread as a conflict with the live provisional pid session.
  test('bind_session upgrades a provisional codex registration to a real thread (ambiguous -> bound)', async () => {
    const cwd = ws('mcp', 'ambigbind')
    await withMcp(
      'codex',
      null,
      cwd,
      {},
      async ({ call, raw, daemon }) => {
        const me = (await call('whoami')).agentId as string
        expect(daemon.db.getCurrentSession(me)?.native_session_id.startsWith('pid:')).toBe(true)

        // a second, different codex instance in the same folder (fake pid) is also provisional
        const other = await post(daemon, '/api/agents/register', { tool: 'codex', workspaceCwd: cwd, pid: 9601, processStartedAt: '91' })
        expect(other.json.agentId).not.toBe(me)
        expect(daemon.db.getCurrentSession(other.json.agentId)?.native_session_id).toBe('pid:9601:91')

        const res = await raw('bind_session', { native_session_id: 'th-mcp' })
        expect(res.isError).not.toBe(true)
        expect(daemon.db.getCurrentSession(me)?.native_session_id).toBe('th-mcp')
        expect((await call('whoami')).agentId).toBe(me) // handle is stable across the upgrade
        // the other instance is untouched and still provisional
        expect(daemon.db.getCurrentSession(other.json.agentId)?.native_session_id).toBe('pid:9601:91')
      },
      () => true
    )
  }, 30_000)

  test('the Web UI no longer hardcodes set_workspace_default: true in its rename flow', () => {
    const html = readFileSync(join(__dirname, '..', 'src', 'ui.html'), 'utf-8')
    expect(html).not.toMatch(/set_workspace_default:\s*true/)
  })
})
