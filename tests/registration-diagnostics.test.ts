import { expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'
import { RegistrationDiagnostics } from '../src/registration-diagnostics.ts'
import { ClaudeSessionToken } from '../src/claude-session-token.ts'

test('registration diagnostics keep a provisional Codex binding’s first trigger after its agent is removed', () => {
  const db = new TurnBusDB()
  try {
    const diagnostics = new RegistrationDiagnostics(db.db)
    db.upsertAgent({ id: 'codex-project', tool: 'codex' })
    const provisional = db.bindAgentSession({
      agentId: 'codex-project', endpointKey: 'codex:test', nativeSessionId: 'pid:123:456',
      pid: 123, processStartedAt: '456', now: 1000,
    }).session!
    diagnostics.recordProvisionalCodexSession(provisional, 'tool_call')
    diagnostics.recordProvisionalCodexSession(provisional, 'startup_timer')

    const bound = db.bindAgentSession({
      agentId: 'codex-project', endpointKey: 'codex:test', nativeSessionId: 'thread-test',
      allowRebind: true, now: 1100,
    }).session!
    diagnostics.recordProvisionalCodexSession(bound, 'tool_call')
    db.db.query('DELETE FROM agents WHERE id = ?').run('codex-project')

    expect(diagnostics.listProvisionalCodexRegistrations()).toEqual([
      { agentId: 'codex-project', trigger: 'tool_call', registeredAt: 1000 },
    ])
  } finally {
    db.close()
  }
})

test('registration diagnostics retain the latest 512 events and discard unrecognized trigger text', () => {
  const db = new TurnBusDB()
  try {
    const diagnostics = new RegistrationDiagnostics(db.db)
    db.upsertAgent({ id: 'codex-project', tool: 'codex' })
    const session = db.bindAgentSession({
      agentId: 'codex-project', endpointKey: 'codex:test', nativeSessionId: 'pid:123:456',
      pid: 123, processStartedAt: '456',
    }).session!

    for (let i = 0; i < 515; i++) {
      diagnostics.recordProvisionalCodexSession({ ...session, id: `diagnostic-${i}`, last_seen_at: i },
        i === 514 ? 'unrecognized' : 'startup_timer')
    }
    const entries = diagnostics.listProvisionalCodexRegistrations()
    expect(entries).toHaveLength(512)
    expect(entries[0]).toEqual({ agentId: 'codex-project', trigger: 'unknown', registeredAt: 514 })
    expect(entries.at(-1)).toEqual({ agentId: 'codex-project', trigger: 'startup_timer', registeredAt: 3 })
  } finally {
    db.close()
  }
})

test('Codex binds through tool metadata and leaves long-lived discovery clients unregistered', async () => {
  const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-registration-diagnostics-'))
  const daemon = startTurnBusDaemon({
    port: 0,
    stateDir,
    reconcileIntervalMs: 0,
    codexRpc: async () => ({ requestSent: true, result: { data: [], nextCursor: null } }),
  })
  const daemonUrl = `http://127.0.0.1:${daemon.port}`
  const endpoint = `${daemonUrl}/api/ui/codex-registrations`
  const clients: Client[] = []
  const threadId = '018f0e00-1234-7123-8123-123456789abc'

  const conversationId = 'agy-test-conversation'
  async function connect(handle: string, tool: 'codex' | 'agy' = 'codex') {
    const client = new Client({ name: handle, version: '1.0.0' })
    clients.push(client)
    await client.connect(new StdioClientTransport({
      command: process.execPath,
      args: [join(import.meta.dir, '../src/mcp-server.ts'), '--tool', tool, '--handle', handle, '--daemon-url', daemonUrl],
      env: {
        ...process.env,
        CODEX_THREAD_ID: '',
        CODEX_SESSION_ID: '',
        ANTIGRAVITY_CONVERSATION_ID: tool === 'agy' ? conversationId : '',
        HOME: stateDir,
        TURNBUS_STATE_DIR: stateDir,
        TURNBUS_TOKEN: daemon.auth.agentToken,
      },
    }))
    return client
  }

  async function getEvents() {
    const response = await fetch(endpoint, {
      headers: { Authorization: `Bearer ${daemon.auth.uiToken}` },
    })
    expect(response.status).toBe(200)
    const body = await response.json() as { registrations: ReturnType<RegistrationDiagnostics['listProvisionalCodexRegistrations']> }
    return body.registrations
  }

  try {
    const [toolClient, discoveryClient, threadClient, agyClient] = await Promise.all([
      connect('codex-tool'), connect('codex-discovery'), connect('codex-thread'), connect('agy-conversation', 'agy'),
    ])
    await Promise.all([toolClient.listTools(), discoveryClient.listTools(), threadClient.listTools()])
    expect(await getEvents()).toEqual([])

    const result = await toolClient.callTool({ name: 'whoami' })
    expect(result.isError).toBeFalsy()
    expect(await getEvents()).toEqual([
      { agentId: 'codex-tool', trigger: 'tool_call', registeredAt: expect.any(Number) },
    ])

    const unauthorized = await fetch(endpoint, {
      headers: { Authorization: `Bearer ${daemon.auth.agentToken}` },
    })
    expect(unauthorized.status).toBe(403)

    const bound = await threadClient.callTool({ name: 'whoami', _meta: { threadId } })
    expect(bound.isError).toBeFalsy()
    expect(daemon.db.getCurrentSession('codex-thread')?.native_session_id).toBe(threadId)
    expect(new ClaudeSessionToken(stateDir, daemonUrl, threadId).read()).toMatch(/^[a-f0-9]{48}$/)
    const other = await threadClient.callTool({
      name: 'whoami', _meta: { threadId: '018f0e00-1234-7123-8123-123456789abd' },
    })
    expect(other.isError).toBe(true)

    const previousBinding = daemon.db.getCurrentSession('codex-thread')!
    await threadClient.close()
    const restartedThread = await connect('codex-thread')
    const resumed = await restartedThread.callTool({ name: 'whoami', _meta: { threadId } })
    expect(resumed.isError).toBeFalsy()
    const resumedBinding = daemon.db.getCurrentSession('codex-thread')!
    expect(resumedBinding.native_session_id).toBe(threadId)
    expect(resumedBinding.pid).not.toBe(previousBinding.pid)
    expect(resumedBinding.session_token_hash).toBe(previousBinding.session_token_hash)

    expect((await agyClient.callTool({ name: 'whoami' })).isError).toBeFalsy()
    expect(daemon.db.getCurrentSession('agy-conversation')?.native_session_id).toBe(conversationId)
    expect(new ClaudeSessionToken(stateDir, daemonUrl, conversationId).read()).toMatch(/^[a-f0-9]{48}$/)

    await Bun.sleep(5_200)
    expect(daemon.db.getAgent('codex-discovery')).toBeNull()
    expect(await getEvents()).toEqual([
      { agentId: 'codex-tool', trigger: 'tool_call', registeredAt: expect.any(Number) },
    ])
  } finally {
    await Promise.allSettled(clients.map(client => client.close()))
    await daemon.stop()
    rmSync(stateDir, { recursive: true, force: true })
  }
}, 15_000)
