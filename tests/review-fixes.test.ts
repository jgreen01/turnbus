import { RosterManager } from '../src/roster.ts'
import { PushDispatcher } from '../src/push-dispatcher.ts'
import { describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ClaudeSessionToken } from '../src/claude-session-token.ts'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'

const cliPath = join(import.meta.dir, '..', 'src', 'cli.ts')

describe('ghost cleanup', () => {
  test('channel membership does not keep a dead process-bound handle, but does keep other handles', () => {
    const db = new TurnBusDB()
    const bind = (agentId: string, nativeSessionId: string) => {
      db.upsertAgent({ id: agentId, displayName: agentId, tool: 'codex', now: 1 })
      db.bindAgentSession({ agentId, endpointKey: `codex:${nativeSessionId}`, nativeSessionId, now: 1, leaseMs: 1 })
    }
    bind('rowan-abc123', 'pid:11:1')
    bind('rowan-def456', '01a11111-2222-7333-8444-555555555555')
    bind('sam', 'pid:12:1')
    bind('rowan-aaa111', 'pid:13:1')
    db.createChannel({
      id: '#jobs',
      members: ['rowan-abc123', 'rowan-def456', 'sam'].map(agentId => ({ agentId, wakeMode: 'passive' as const })),
    })

    db.joinChannel('#jobs', 'rowan-aaa111', 'always')

    db.runMaintenance()

    expect(db.getAgent('rowan-abc123')).toBeNull()
    expect(db.getAgent('rowan-def456')).not.toBeNull()
    expect(db.getAgent('sam')).not.toBeNull()
    expect(db.getAgent('rowan-aaa111')).not.toBeNull()
  })
})

describe('ended extra sessions', () => {
  test('drop out of lists and fan-out, lose queued copies, and keep history', () => {
    const db = new TurnBusDB()
    const now = Date.now()
    const old = now - 60 * 60_000
    // A folder name can end in six digits too; with no 'claude-release' handle this is not a copy of anything.
    for (const id of ['rowan', 'rowan-abc123', 'rowan-def456', 'claude-release-202612']) {
      db.upsertAgent({ id, displayName: id, tool: 'codex', now: old })
    }
    db.createChannel({ id: '#jobs', members: ['rowan', 'rowan-abc123', 'rowan-def456'].map(agentId => ({ agentId })) })
    const bind = (agentId: string, leaseMs: number) =>
      db.bindAgentSession({ agentId, endpointKey: `codex:${agentId}`, nativeSessionId: `thread-${agentId}`, now: old, leaseMs })
    bind('rowan-abc123', 1)
    bind('rowan-def456', 2 * 60 * 60_000)
    db.postChannelMessage({ senderId: 'rowan-abc123', channelId: '#jobs', body: 'kept in history', now: old })
    db.postChannelMessage({ senderId: 'rowan-def456', channelId: '#jobs', body: 'queued before retiring', now: old })

    expect([...db.retiredHandles(now)]).toEqual(['rowan-abc123'])
    expect(db.listChannels().find(c => c.id === '#jobs')!.members).not.toContain('rowan-abc123')
    const later = db.postChannelMessage({ senderId: 'rowan', channelId: '#jobs', body: 'hello' })
    expect(later.deliveries.map(d => d.recipient_id)).not.toContain('rowan-abc123')
    const named = db.postChannelMessage({ senderId: 'rowan', channelId: '#jobs', body: '@rowan-abc123 ping' })
    expect(named.deliveries.map(d => d.recipient_id)).toContain('rowan-abc123')

    expect(db.runMaintenance().droppedDeliveries).toBeGreaterThan(0)
    // This handle has a real thread id and can come back, so the copy that would wake it is kept.
    const left = db.db.query("SELECT wake_required, status FROM deliveries WHERE recipient_id = 'rowan-abc123'").all()
    expect(left).toEqual([{ wake_required: 1, status: 'queued' }])
    expect(db.db.query('SELECT COUNT(*) AS n FROM messages').get()).toEqual({ n: 4 })
    expect(db.getAgent('rowan-abc123')).not.toBeNull()
  })
})

describe('thread ownership after an MCP process exits', () => {
  test('a named handle keeps its thread; a generated one gives it up', async () => {
    const db = new TurnBusDB()
    const roster = new RosterManager(db)
    const dispatcher = new PushDispatcher({ db, roster, sendViaClaudeAdapterWs: (async () => {}) as any })
    for (const id of ['rowan', 'rowan-abc123']) {
      db.upsertAgent({ id, displayName: id, tool: 'codex' })
      db.bindAgentSession({ agentId: id, endpointKey: `codex:${id}`, nativeSessionId: `thread-${id}`, now: 1, leaseMs: 1 })
    }
    const owned = (thread: string) => (dispatcher as any).isCodexThreadActivelyOwnedByOther(thread, 'someone-else')
    expect(owned('thread-rowan')).toBe(true)
    expect(owned('thread-rowan-abc123')).toBe(false)
  })
})

describe('MCP child record', () => {
  test('a renewal through an aliased endpoint keeps the recorded MCP child', () => {
    const db = new TurnBusDB()
    db.upsertAgent({ id: 'codex-a', displayName: 'a', tool: 'codex' })
    const base = { agentId: 'codex-a', nativeSessionId: 'thread-1' }
    db.bindAgentSession({ ...base, endpointKey: 'codex:/run/real.sock', capabilities: { mcp: { pid: 7, startedAt: '9' } } })
    db.bindAgentSession({ ...base, endpointKey: 'codex:local', capabilities: { push: 'codex_control' } })

    expect(JSON.parse(db.getCurrentSession('codex-a')!.capabilities).mcp).toEqual({ pid: 7, startedAt: '9' })
  })
})

describe('CLI inside an agent session', () => {
  test('acts as the handle bound to the thread, using the saved session credential', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-cli-own-'))
    const daemon = await startTurnBusDaemon({
      port: 0,
      stateDir,
      reconcileIntervalMs: 0,
      codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    })
    try {
      const url = `http://127.0.0.1:${daemon.port}`
      const thread = '01a11111-2222-7333-8444-666666666666'
      const reg = (await (
        await fetch(`${url}/api/agents/register`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${daemon.auth.agentToken}`, 'Content-Type': 'application/json' },
          body: JSON.stringify({ tool: 'codex', workspace: stateDir, nativeSessionId: thread, explicitAgentId: 'rowan' }),
        })
      ).json()) as { sessionToken: string }
      expect(new ClaudeSessionToken(stateDir, url, thread).save(reg.sessionToken)).toBe(true)

      const proc = Bun.spawn([process.execPath, cliPath, 'send', 'user', 'hi'], {
        env: {
          PATH: process.env.PATH,
          HOME: stateDir,
          TURNBUS_URL: url,
          TURNBUS_STATE_DIR: stateDir,
          CODEX_THREAD_ID: thread,
        },
        stdout: 'pipe',
        stderr: 'pipe',
      })
      const [stderr, status] = await Promise.all([new Response(proc.stderr).text(), proc.exited])
      expect(stderr).toBe('')
      expect(status).toBe(0)
    } finally {
      await daemon.stop()
      rmSync(stateDir, { recursive: true, force: true })
    }
  })
})
