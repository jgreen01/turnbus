#!/usr/bin/env node
import { existsSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'

const daemonUrl = process.env.TURNBUS_URL ?? 'http://127.0.0.1:8790'
const stateDir = process.env.TURNBUS_STATE_DIR ?? join(homedir(), '.local', 'share', 'turnbus')
const uiTokenPath = join(stateDir, 'ui.token')
const agentTokenPath = join(stateDir, 'agent.token')

function isLoopbackDaemonUrl(raw) {
  try {
    const u = new URL(raw)
    return (u.protocol === 'http:' || u.protocol === 'https:') && ['127.0.0.1', 'localhost', '[::1]', '::1'].includes(u.hostname)
  } catch {
    return false
  }
}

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

function readProcStat(pid) {
  const statPath = `/proc/${pid}/stat`
  if (!existsSync(statPath)) return null
  try {
    const raw = readFileSync(statPath, 'utf-8')
    const closeParenIdx = raw.lastIndexOf(')')
    if (closeParenIdx === -1) return null
    const afterComm = raw.slice(closeParenIdx + 2).trim().split(/\s+/)
    const ppid = Number(afterComm[1])
    const starttime = afterComm[19]
    if (!Number.isFinite(ppid) || !starttime) return null
    return { ppid, starttime }
  } catch {
    return null
  }
}

function discoverAgyAncestorProcess(startPid, maxDepth = 6) {
  let currentPid = startPid
  let firstStat = null
  for (let depth = 0; depth < maxDepth && currentPid > 1; depth++) {
    const stat = readProcStat(currentPid)
    if (!stat) break
    if (!firstStat) firstStat = { pid: currentPid, starttime: stat.starttime }
    let comm = ''
    let cmdline = ''
    try { comm = readFileSync(`/proc/${currentPid}/comm`, 'utf-8').trim().toLowerCase() } catch {}
    try { cmdline = readFileSync(`/proc/${currentPid}/cmdline`, 'utf-8').replace(/\0/g, ' ').trim().toLowerCase() } catch {}
    if (comm === 'agy' || comm.includes('antigravity') || /(?:^|\s|\/)agy(?:\s|$)/.test(cmdline)) {
      return { pid: currentPid, starttime: stat.starttime }
    }
    currentPid = stat.ppid
  }
  return firstStat
}

async function main() {
  const hookInput = await readHookStdin()
  const agyProc = discoverAgyAncestorProcess(process.ppid)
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
  // The token is only ever read for, and sent to, the local daemon: a redirected TURNBUS_URL must not receive it.
  if (!isLoopbackDaemonUrl(daemonUrl) || !convId || !lsAddress || !csrfToken || !existsSync(tokenPath)) {
    finish()
    return
  }

  const host = new URL(daemonUrl).host
  try {
    const healthRes = await fetch(`${daemonUrl}/api/health`, {
      headers: { Host: host },
      redirect: 'error',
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
      redirect: 'error',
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
        pid: agyProc?.pid ?? null,
        processStartedAt: agyProc?.starttime ?? null,
        lsAddress,
        csrfToken,
        allowRebind: useUi,
        issueSessionToken: false,
      }),
      signal: AbortSignal.timeout(2000),
    })
  } catch {}

  finish()
}

main()
