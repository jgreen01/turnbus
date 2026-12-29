import { describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync, unlinkSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { startTurnBusDaemon } from '../src/daemon.ts'

const cliPath = join(import.meta.dir, '..', 'src', 'cli.ts')

async function runCli(
  cliArgs: string[],
  env: Record<string, string | undefined>
): Promise<{ status: number; stdout: string; stderr: string }> {
  const proc = Bun.spawn([process.execPath, cliPath, ...cliArgs], {
    env: { ...process.env, ...env },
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

describe('CLI least-privilege authentication (item D)', () => {
  test('CLI defaults to agent.token, blocks operator-only actions without --as-operator, and supports TURNBUS_SESSION_TOKEN + --as-operator', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-cli-auth-'))
    const daemon = await startTurnBusDaemon({
      port: 0,
      stateDir,
      reconcileIntervalMs: 0,
      codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    })

    try {
      const baseUrl = `http://127.0.0.1:${daemon.port}`
      const baseEnv = {
        TURNBUS_URL: baseUrl,
        TURNBUS_STATE_DIR: stateDir,
        TURNBUS_CLI_OPERATOR: undefined,
        TURNBUS_SESSION_TOKEN: undefined,
        TURNBUS_HANDLE: undefined,
        ANTIGRAVITY_CONVERSATION_ID: undefined,
        CODEX_THREAD_ID: undefined,
        CODEX_SESSION_ID: undefined,
      }

      // Register a session-token-protected agent.
      const regRes = await fetch(`${baseUrl}/api/agents/register`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${daemon.auth.agentToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          tool: 'codex',
          explicitAgentId: 'bob',
          nativeSessionId: 'thread-bob-cli-auth',
        }),
      })
      const regData = (await regRes.json()) as { sessionToken: string }
      expect(regData.sessionToken).toBeTruthy()

      // 1. Default CLI rejects operator-only pause without --as-operator.
      const pauseDenied = await runCli(['pause'], baseEnv)
      expect(pauseDenied.status).toBe(1)
      expect(pauseDenied.stderr).toContain('403')
      expect(pauseDenied.stderr).toContain('--as-operator')

      // 2. Default CLI rejects impersonating 'user' without --as-operator.
      const sendAsUserDenied = await runCli(['send', 'bob', 'hello from fake user', '--from', 'user'], baseEnv)
      expect(sendAsUserDenied.status).toBe(1)
      expect(sendAsUserDenied.stderr).toContain('403')

      // 3. Default CLI rejects reading a session-token-protected inbox without its session token.
      const inboxDenied = await runCli(['inbox', '--for', 'bob'], baseEnv)
      expect(inboxDenied.status).toBe(1)
      expect(inboxDenied.stderr).toContain('403')

      // 4. Operator opt-in via --as-operator succeeds for user sends and pause/unpause.
      const sendAsUserOk = await runCli(['--as-operator', 'send', 'bob', 'hello from operator', '--from', 'user'], baseEnv)
      expect(sendAsUserOk.status).toBe(0)
      expect(JSON.parse(sendAsUserOk.stdout).ok).toBe(true)

      const pauseOk = await runCli(['pause', '--as-operator'], baseEnv)
      expect(pauseOk.status).toBe(0)
      expect(JSON.parse(pauseOk.stdout).paused).toBe(true)

      const unpauseOk = await runCli(['unpause'], { ...baseEnv, TURNBUS_CLI_OPERATOR: '1' })
      expect(unpauseOk.status).toBe(0)
      expect(JSON.parse(unpauseOk.stdout).paused).toBe(false)

      // 5. Agent can read its own protected inbox via TURNBUS_SESSION_TOKEN without touching ui.token.
      const inboxWithSession = await runCli(['inbox', '--for', 'bob'], {
        ...baseEnv,
        TURNBUS_SESSION_TOKEN: regData.sessionToken,
      })
      expect(inboxWithSession.status).toBe(0)
      expect(JSON.parse(inboxWithSession.stdout).messages).toHaveLength(1)

      // 6. Read-only agent commands still work with agent.token even when ui.token is absent on disk.
      unlinkSync(join(stateDir, 'ui.token'))
      const agentsOk = await runCli(['agents'], baseEnv)
      expect(agentsOk.status).toBe(0)
      expect(JSON.parse(agentsOk.stdout).some((a: any) => a.id === 'bob')).toBe(true)
    } finally {
      await daemon.stop()
      rmSync(stateDir, { recursive: true, force: true })
    }
  }, 15_000)
})
