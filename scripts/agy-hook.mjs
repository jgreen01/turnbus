#!/usr/bin/env node
import { existsSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'

const daemonUrl = process.env.TURNBUS_URL ?? 'http://127.0.0.1:8790'
const stateDir = process.env.TURNBUS_STATE_DIR ?? join(homedir(), '.local', 'share', 'turnbus')
const uiTokenPath = join(stateDir, 'ui.token')
const agentTokenPath = join(stateDir, 'agent.token')

async function readHookStdin() {
  if (process.stdin.isTTY) return {}
  return new Promise(resolve => {
    let raw = ''
    const timer = setTimeout(() => resolve({}), 250)
    process.stdin.setEncoding('utf-8')
    process.stdin.on('data', chunk => {
      raw += chunk
    })
    process.stdin.on('end', () => {
      clearTimeout(timer)
      try {
        resolve(raw.trim() ? JSON.parse(raw) : {})
      } catch {
        resolve({})
      }
    })
    process.stdin.on('error', () => {
      clearTimeout(timer)
      resolve({})
    })
  })
}

async function main() {
  const hookInput = await readHookStdin()
  const convId = process.env.ANTIGRAVITY_CONVERSATION_ID || hookInput.conversationId
  const lsAddress = process.env.ANTIGRAVITY_LS_ADDRESS
  const csrfToken = process.env.ANTIGRAVITY_CSRF_TOKEN
  const workspaceCwd =
    hookInput.cwd ||
    (Array.isArray(hookInput.workspacePaths) && hookInput.workspacePaths[0]) ||
    process.cwd()

  const finish = () => {
    process.stdout.write('{}\n')
  }

  const useUi = existsSync(uiTokenPath)
  const tokenPath = useUi ? uiTokenPath : agentTokenPath
  if (!convId || !lsAddress || !csrfToken || !existsSync(tokenPath)) {
    finish()
    return
  }

  const host = new URL(daemonUrl).host
  try {
    const healthRes = await fetch(`${daemonUrl}/api/health`, {
      headers: { Host: host },
      signal: AbortSignal.timeout(1200),
    })
    if (!healthRes.ok) {
      finish()
      return
    }
    const health = await healthRes.json()
    if (!health?.ok || health?.product !== 'turnbus') {
      finish()
      return
    }
  } catch {
    finish()
    return
  }

  const token = readFileSync(tokenPath, 'utf-8').trim()
  if (!token) {
    finish()
    return
  }

  try {
    await fetch(`${daemonUrl}/api/agents/register`, {
      method: 'POST',
      headers: {
        Host: host,
        ...(useUi ? { 'x-turnbus-ui-token': token } : { Authorization: `Bearer ${token}` }),
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        tool: 'agy',
        workspaceCwd,
        explicitAgentId: process.env.TURNBUS_HANDLE ?? undefined,
        displayName: process.env.TURNBUS_DISPLAY_NAME ?? undefined,
        nativeSessionId: convId,
        lsAddress,
        csrfToken,
        agentApiExe: process.env.ANTIGRAVITY_AGENTAPI_EXE ?? null,
        allowRebind: useUi,
        issueSessionToken: false,
      }),
      signal: AbortSignal.timeout(2000),
    })
  } catch {}

  finish()
}

main()
