#!/usr/bin/env node
import { existsSync, readFileSync, realpathSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, join } from 'node:path'

const daemonUrl = process.env.TURNBUS_URL ?? 'http://127.0.0.1:8790'
const stateDir = process.env.TURNBUS_STATE_DIR ?? join(homedir(), '.local', 'share', 'turnbus')
const uiTokenPath = join(stateDir, 'ui.token')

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

function deriveClaudeHandle(cwd) {
  let canon = cwd
  try {
    if (existsSync(cwd)) canon = realpathSync(cwd)
  } catch {}
  const folder =
    basename(canon)
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '') || 'session'
  return `claude-${folder}`.slice(0, 48)
}

async function main() {
  if (!existsSync(uiTokenPath)) return
  const hookInput = await readHookStdin()
  if (hookInput?.stop_hook_active) return

  const host = new URL(daemonUrl).host
  try {
    const healthRes = await fetch(`${daemonUrl}/api/health`, {
      headers: { Host: host },
      signal: AbortSignal.timeout(1200),
    })
    if (!healthRes.ok) return
    const health = await healthRes.json()
    if (!health?.ok || health?.product !== 'turnbus') return
  } catch {
    return
  }

  const uiToken = readFileSync(uiTokenPath, 'utf-8').trim()
  if (!uiToken) return

  const cwd = hookInput?.cwd || process.cwd()
  let handle = process.env.TURNBUS_HANDLE?.trim().toLowerCase()

  if (!handle) {
    try {
      const rosterRes = await fetch(`${daemonUrl}/api/agents`, {
        headers: { Host: host, 'x-turnbus-ui-token': uiToken },
        signal: AbortSignal.timeout(1500),
      })
      if (rosterRes.ok) {
        const rosterData = await rosterRes.json()
        const agents = Array.isArray(rosterData?.agents) ? rosterData.agents : []
        const bySession =
          hookInput?.session_id &&
          agents.find(a => a.tool === 'claude' && a.nativeSessionId === hookInput.session_id)
        if (bySession) {
          handle = bySession.id
        } else {
          let canonCwd = cwd
          try {
            if (existsSync(cwd)) canonCwd = realpathSync(cwd)
          } catch {}
          const byWorkspace = agents.filter(a => a.tool === 'claude' && a.workspace === canonCwd)
          if (byWorkspace.length === 1) handle = byWorkspace[0].id
        }
      }
    } catch {}
  }

  if (!handle) {
    handle = deriveClaudeHandle(cwd)
  }

  try {
    const res = await fetch(`${daemonUrl}/api/messages/inbox`, {
      method: 'POST',
      headers: {
        Host: host,
        'x-turnbus-ui-token': uiToken,
        'x-turnbus-caller': handle,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ caller_id: handle, limit: 10, auto_ack: true, ack_source: 'claude_stop_hook' }),
      signal: AbortSignal.timeout(2000),
    })
    if (!res.ok) return
    const data = await res.json()
    const msgs = data?.messages ?? []
    if (msgs.length > 0) {
      const summary = msgs.map(m => `[#${m.message_id} from ${m.from}]: ${m.body}`).join('\n\n')
      process.stdout.write(
        JSON.stringify({
          decision: 'block',
          reason: `Unread turnbus messages arrived:\n\n${summary}`,
        }) + '\n'
      )
    }
  } catch {}
}

main()
