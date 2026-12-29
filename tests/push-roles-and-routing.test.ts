import { afterEach, beforeEach, describe, expect, test } from 'bun:test'
import { chmodSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs'
import { createServer as createHttpServer } from 'node:http'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { WebSocketServer } from 'ws'
import { closeCodexControlConnections, codexControlRpc } from '../src/adapters/codex.ts'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'
import { ProfileStore } from '../src/profile.ts'
import { PushDispatcher } from '../src/push-dispatcher.ts'
import { RosterManager } from '../src/roster.ts'

describe('push role propagation, codex socket directory permissions, and status/role CLI', () => {
  let rootDir: string
  let db: TurnBusDB

  beforeEach(() => {
    rootDir = mkdtempSync(join(tmpdir(), 'turnbus-push-roles-'))
    chmodSync(rootDir, 0o700)
    db = new TurnBusDB(':memory:')
  })

  afterEach(() => {
    closeCodexControlConnections()
    db.close()
    rmSync(rootDir, { recursive: true, force: true })
  })

  test('propagates snapshotted channel role titles into Codex and Antigravity push envelopes without leaking emoji', async () => {
    db.upsertAgent({ id: 'lead', tool: 'claude' })
    db.upsertAgent({ id: 'codex-peer', tool: 'codex' })
    db.upsertAgent({ id: 'agy-peer', tool: 'agy' })

    db.bindAgentSession({
      agentId: 'codex-peer',
      endpointKey: 'codex:test',
      nativeSessionId: 'thread-codex-1',
    })
    db.bindAgentSession({
      agentId: 'agy-peer',
      endpointKey: 'agy:local',
      nativeSessionId: 'conv-agy-1',
    })

    const roster = new RosterManager(db, rootDir, { isProcessAlive: () => true })
    roster.setPrivateAgyCredentials('agy-peer', {
      conversationId: 'conv-agy-1',
      lsAddress: '127.0.0.1:41234',
      csrfToken: 'csrf-secret-value',
      updatedAt: Date.now(),
    })

    const profile = new ProfileStore(db.db)
    profile.setRole({
      channelId: '#general',
      agentId: 'lead',
      title: 'Tech Lead',
      emoji: '🧭',
      assignedBy: 'lead',
    })

    const selfPost = db.postChannelMessage({
      senderId: 'lead',
      channelId: '#general',
      body: '@codex-peer @agy-peer check self-assigned role',
    })
    profile.snapshotMessageRole(selfPost.message.id, '#general', 'lead')

    // Reassign role via operator after the first post, then post a second message
    profile.setRole({
      channelId: '#general',
      agentId: 'lead',
      title: 'Release Captain',
      emoji: '🚀',
      assignedBy: 'user',
      allowReserved: true,
    })
    const peerAssignedPost = db.postChannelMessage({
      senderId: 'lead',
      channelId: '#general',
      body: '@codex-peer @agy-peer check peer-assigned role',
    })
    profile.snapshotMessageRole(peerAssignedPost.message.id, '#general', 'lead')

    const codexEnvelopes: string[] = []
    const agyEnvelopes: string[] = []

    const dispatcher = new PushDispatcher({
      db,
      roster,
      sendViaClaudeAdapterWs: async () => ({ sent: false, ackedByAdapter: false }),
      codexRpc: async (method, params: any) => {
        if (method === 'thread/read') {
          return { requestSent: true, result: { thread: { id: 'thread-codex-1', status: { type: 'idle', activeFlags: [] } } } }
        }
        if (method === 'thread/queue/add') {
          codexEnvelopes.push(String(params?.input?.[0]?.text ?? ''))
          return { requestSent: true, result: { queuedSubmission: { id: `sub-${codexEnvelopes.length}` } } }
        }
        if (method === 'thread/queue/start') {
          return { requestSent: true, result: {} }
        }
        throw new Error(`Unexpected Codex RPC: ${method}`)
      },
      agyRunner: async args => {
        agyEnvelopes.push(String(args.at(-1) ?? ''))
        return { exitCode: 0, stdout: '', stderr: '', timedOut: false }
      },
    })

    await dispatcher.dispatchPending('codex-peer')
    await dispatcher.dispatchPending('agy-peer')

    expect(codexEnvelopes).toHaveLength(2)
    expect(codexEnvelopes[0]).toContain('[Tech Lead]')
    expect(codexEnvelopes[0]).not.toContain('assigned by')
    expect(codexEnvelopes[0]).not.toContain('🧭')
    expect(codexEnvelopes[1]).toContain('[Release Captain, assigned by user]')
    expect(codexEnvelopes[1]).not.toContain('🚀')

    expect(agyEnvelopes).toHaveLength(2)
    expect(agyEnvelopes[0]).toContain('[Tech Lead]')
    expect(agyEnvelopes[0]).not.toContain('🧭')
    expect(agyEnvelopes[1]).toContain('[Release Captain, assigned by user]')
    expect(agyEnvelopes[1]).not.toContain('🚀')

    await dispatcher.shutdown()
  })

  test('Codex Unix socket validation accepts 0775 parent dir and rejects world-writable 0777 parent dir', async () => {
    const groupWritableDir = join(rootDir, 'group-writable')
    mkdirSync(groupWritableDir, { mode: 0o700 })
    chmodSync(groupWritableDir, 0o775)
    const okSock = join(groupWritableDir, 'ok.sock')

    const httpSrv = createHttpServer()
    const wss = new WebSocketServer({ server: httpSrv })
    wss.on('connection', ws => {
      ws.on('message', raw => {
        const msg = JSON.parse(raw.toString())
        if (msg.method === 'initialize') {
          ws.send(JSON.stringify({ id: msg.id, result: { protocolVersion: '2' } }))
        } else if (msg.method === 'thread/loaded/list') {
          ws.send(JSON.stringify({ id: msg.id, result: { data: ['th-ok'] } }))
        }
      })
    })
    await new Promise<void>((resolve, reject) => httpSrv.once('error', reject).listen(okSock, resolve))
    chmodSync(okSock, 0o600)

    try {
      const okRes = await codexControlRpc('thread/loaded/list', {}, { socketPath: okSock, timeoutMs: 2000 })
      expect(okRes.result?.data).toEqual(['th-ok'])
    } finally {
      closeCodexControlConnections()
      wss.close()
      await new Promise<void>(resolve => httpSrv.close(() => resolve()))
    }

    const worldWritableDir = join(rootDir, 'world-writable')
    mkdirSync(worldWritableDir, { mode: 0o700 })
    chmodSync(worldWritableDir, 0o777)
    const badSock = join(worldWritableDir, 'bad.sock')
    let accepted = 0
    const rawSrv = createServer(s => {
      accepted++
      s.destroy()
    })
    await new Promise<void>((resolve, reject) => rawSrv.once('error', reject).listen(badSock, resolve))
    chmodSync(badSock, 0o600)

    try {
      await expect(codexControlRpc('thread/loaded/list', {}, { socketPath: badSock, timeoutMs: 500 })).rejects.toThrow()
      expect(accepted).toBe(0)
    } finally {
      await new Promise<void>(resolve => rawSrv.close(() => resolve()))
      chmodSync(worldWritableDir, 0o700)
    }
  })

  test('CLI set-status, status, set-role, and roles subcommands manage profiles end-to-end', async () => {
    const stateDir = join(rootDir, 'cli-state')
    mkdirSync(stateDir, { mode: 0o700 })
    chmodSync(stateDir, 0o700)
    const daemon = startTurnBusDaemon({
      port: 0,
      stateDir,
      reconcileIntervalMs: 0,
      codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    })

    try {
      daemon.db.upsertAgent({ id: 'worker-a', tool: 'claude' })
      const env = {
        ...process.env,
        TURNBUS_URL: `http://127.0.0.1:${daemon.port}`,
        TURNBUS_STATE_DIR: stateDir,
      }
      const cliPath = join(import.meta.dir, '..', 'src', 'cli.ts')
      const runCli = async (cliArgs: string[]) => {
        const proc = Bun.spawn([process.execPath, cliPath, ...cliArgs], {
          env,
          stdout: 'pipe',
          stderr: 'pipe',
        })
        const [stdout, stderr, status] = await Promise.all([
          new Response(proc.stdout).text(),
          new Response(proc.stderr).text(),
          proc.exited,
        ])
        return { status, stdout, stderr }
      }

      const setSt = await runCli(['set-status', '--for', 'worker-a', '--emoji', '🧪', '--msg', 'Running audit suite'])
      expect(setSt.status).toBe(0)
      expect(JSON.parse(setSt.stdout).status).toMatchObject({ emoji: '🧪', message: 'Running audit suite' })

      const getSt = await runCli(['status', 'worker-a'])
      expect(getSt.status).toBe(0)
      expect(JSON.parse(getSt.stdout).statuses[0].status).toMatchObject({ emoji: '🧪', message: 'Running audit suite' })

      const setRole = await runCli(['--as-operator', 'set-role', '#general', 'worker-a', 'Verifier', '--emoji', '✅'])
      expect(setRole.status).toBe(0)
      expect(JSON.parse(setRole.stdout).role).toMatchObject({ title: 'Verifier', emoji: '✅', assigned_by: 'user' })

      const listRoles = await runCli(['roles', '#general'])
      expect(listRoles.status).toBe(0)
      expect(JSON.parse(listRoles.stdout).roles).toHaveLength(1)
    } finally {
      await daemon.stop()
    }
  }, 15_000)
})
