import { expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { chmodSync, mkdtempSync, readdirSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { ClaudeSessionToken } from '../src/claude-session-token.ts'
import { startTurnBusDaemon } from '../src/daemon.ts'

test('Claude recovery credentials are private and scoped to the conversation and daemon', () => {
  const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-claude-credential-'))
  try {
    const url = 'http://127.0.0.1:8790'
    const token = 'c'.repeat(48)
    const saved = new ClaudeSessionToken(stateDir, url, 'conversation')
    expect(saved.read()).toBeNull()
    expect(saved.save(token)).toBe(true)
    expect(saved.read()).toBe(token)
    expect(new ClaudeSessionToken(stateDir, 'http://localhost:8790', 'conversation').read()).toBe(token)
    expect(new ClaudeSessionToken(stateDir, url, 'other-conversation').read()).toBeNull()
    expect(new ClaudeSessionToken(stateDir, 'http://localhost:8791', 'conversation').read()).toBeNull()

    const directory = join(stateDir, 'claude-session-tokens')
    const file = join(directory, readdirSync(directory)[0]!)
    expect(statSync(directory).mode & 0o777).toBe(0o700)
    expect(statSync(file).mode & 0o777).toBe(0o600)
    chmodSync(file, 0o644)
    expect(saved.read()).toBeNull()
  } finally {
    rmSync(stateDir, { recursive: true, force: true })
  }
})

test('a replacement Claude process resumes its protected conversation and can send', async () => {
  const home = mkdtempSync(join(tmpdir(), 'turnbus-claude-recovery-'))
  const stateDir = join(home, 'state')
  const daemon = startTurnBusDaemon({
    port: 0,
    stateDir,
    reconcileIntervalMs: 0,
    // Keep the protected binding live during the simulated host replacement, just as a lease renewal can.
    isProcessAlive: () => true,
    codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
  })
  const daemonUrl = `http://127.0.0.1:${daemon.port}`
  const nativeId = 'resumed-claude-conversation'
  const wrapper = join(home, 'claude-host.ts')
  const rosterPath = join(import.meta.dir, '../src/roster.ts')
  const mcpPath = join(import.meta.dir, '../src/mcp-server.ts')
  writeFileSync(wrapper, `
    import { mkdirSync, writeFileSync } from 'node:fs'
    import { readProcStat } from ${JSON.stringify(rosterPath)}
    const dir = ${JSON.stringify(join(home, '.claude', 'sessions'))}
    mkdirSync(dir, { recursive: true })
    writeFileSync(dir + '/' + process.pid + '.json', JSON.stringify({
      sessionId: ${JSON.stringify(nativeId)},
      cwd: process.cwd(),
      procStart: readProcStat(process.pid).starttime,
    }))
    const child = Bun.spawn([process.execPath, ${JSON.stringify(mcpPath)}, ...process.argv.slice(2)], {
      stdin: 'inherit', stdout: 'inherit', stderr: 'inherit',
    })
    process.on('SIGTERM', () => child.kill())
    process.exitCode = await child.exited
  `)
  const clients: Client[] = []

  async function connect(args: string[] = []) {
    const client = new Client({ name: 'claude-restart', version: '1.0.0' })
    clients.push(client)
    await client.connect(new StdioClientTransport({
      command: process.execPath,
      args: [wrapper, '--tool', 'claude', '--daemon-url', daemonUrl, ...args],
      cwd: home,
      env: {
        ...process.env,
        HOME: home,
        TURNBUS_STATE_DIR: stateDir,
        TURNBUS_TOKEN: daemon.auth.agentToken,
        TURNBUS_HANDLE: '',
        TURNBUS_DISPLAY_NAME: '',
      },
    }))
    return client
  }

  try {
    daemon.db.upsertAgent({ id: 'recipient', tool: 'claude' })
    const first = await connect(['--handle', 'wren'])
    await first.callTool({ name: 'whoami' })
    const original = daemon.db.getCurrentSession('wren')!
    expect(original.native_session_id).toBe(nativeId)
    expect(original.session_token_hash).toBeTruthy()
    await first.close()
    clients.shift()

    const replacement = await connect()
    const who = await replacement.callTool({ name: 'whoami' })
    expect(who.isError).toBeFalsy()
    const current = daemon.db.getCurrentSession('wren')!
    expect(current.pid).not.toBe(original.pid)
    expect(current.session_token_hash).toBe(original.session_token_hash)
    const send = await replacement.callTool({
      name: 'send_message',
      arguments: { to: 'recipient', message: 'After restarting Claude' },
    })
    expect(send.isError).toBeFalsy()
    expect(daemon.db.getUnreadCounts('recipient').actionable).toBe(1)
  } finally {
    await Promise.allSettled(clients.map(client => client.close()))
    await daemon.stop()
    rmSync(home, { recursive: true, force: true })
  }
}, 20_000)
