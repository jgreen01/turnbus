import { createHash } from 'node:crypto'
import { chmodSync, existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, join } from 'node:path'
import {
  AgentSessionRecord,
  canonicalizePath,
  canonicalizeWorkspace,
  isBroadRootWorkspace,
  isSameOrSubpath,
  normalizeHandle,
  ToolType,
  TurnBusDB,
  workspaceChannelSlug,
  isPlaceholderText,
} from './db.ts'

export { canonicalizePath, canonicalizeWorkspace, isBroadRootWorkspace, isSameOrSubpath, workspaceChannelSlug }

export interface DiscoveredClaudeSession {
  pid: number
  sessionId: string
  cwd: string
  procStart: string
  version: string
  status: string
  channelPushEnabled: boolean
}

export interface PrivateAgyCredentials {
  conversationId: string
  lsAddress: string
  csrfToken: string
  agentApiExe?: string
  updatedAt: number
}

export function readProcStat(pid: number, procRoot = '/proc'): { ppid: number; starttime: string } | null {
  const statPath = join(procRoot, String(pid), 'stat')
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

export function readProcCmdline(pid: number, procRoot = '/proc'): string | null {
  const cmdPath = join(procRoot, String(pid), 'cmdline')
  if (!existsSync(cmdPath)) return null
  try {
    return readFileSync(cmdPath, 'utf-8').replace(/\0/g, ' ').trim()
  } catch {
    return null
  }
}

export function readProcComm(pid: number, procRoot = '/proc'): string | null {
  const commPath = join(procRoot, String(pid), 'comm')
  if (!existsSync(commPath)) return null
  try {
    return readFileSync(commPath, 'utf-8').trim()
  } catch {
    return null
  }
}

export function discoverAgyAncestorProcess(
  startPid: number,
  procRoot = '/proc',
  maxDepth = 6
): { pid: number; starttime: string } | null {
  let currentPid = startPid
  let firstStat: { pid: number; starttime: string } | null = null
  for (let depth = 0; depth < maxDepth && currentPid > 1; depth++) {
    const stat = readProcStat(currentPid, procRoot)
    if (!stat) break
    if (!firstStat) firstStat = { pid: currentPid, starttime: stat.starttime }
    const comm = (readProcComm(currentPid, procRoot) ?? '').toLowerCase()
    const cmdline = (readProcCmdline(currentPid, procRoot) ?? '').toLowerCase()
    if (
      comm === 'agy' ||
      comm.includes('antigravity') ||
      /(?:^|\s|\/)agy(?:\s|$)/.test(cmdline)
    ) {
      return { pid: currentPid, starttime: stat.starttime }
    }
    currentPid = stat.ppid
  }
  return firstStat
}

export function hasClaudeChannelServerFlag(cmdline: string, serverKey = 'turnbus'): boolean {
  if (!cmdline.includes('--dangerously-load-development-channels')) return false
  const escaped = serverKey.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  return new RegExp(`(?:^|\\s|=|,)server:${escaped}(?:$|\\s|,)`).test(cmdline)
}

export function discoverClaudeSessionByParentWalk(
  startPid: number,
  options: {
    claudeSessionsDir?: string
    procRoot?: string
    maxDepth?: number
    channelServerKey?: string
  } = {}
): DiscoveredClaudeSession | null {
  const sessionsDir = options.claudeSessionsDir ?? join(homedir(), '.claude', 'sessions')
  const procRoot = options.procRoot ?? '/proc'
  const maxDepth = options.maxDepth ?? 6
  const channelServerKey = options.channelServerKey ?? 'turnbus'

  let currentPid = startPid
  for (let depth = 0; depth < maxDepth && currentPid > 1; depth++) {
    const sessionFile = join(sessionsDir, `${currentPid}.json`)
    const stat = readProcStat(currentPid, procRoot)
    if (existsSync(sessionFile) && stat) {
      try {
        const parsed = JSON.parse(readFileSync(sessionFile, 'utf-8'))
        if (
          parsed &&
          typeof parsed.sessionId === 'string' &&
          typeof parsed.cwd === 'string' &&
          String(parsed.procStart) === String(stat.starttime)
        ) {
          const cmdline = readProcCmdline(currentPid, procRoot) ?? ''
          return {
            pid: currentPid,
            sessionId: parsed.sessionId,
            cwd: parsed.cwd,
            procStart: String(parsed.procStart),
            version: String(parsed.version ?? 'unknown'),
            status: String(parsed.status ?? 'online'),
            channelPushEnabled: hasClaudeChannelServerFlag(cmdline, channelServerKey),
          }
        }
      } catch {}
    }
    if (!stat) break
    currentPid = stat.ppid
  }
  return null
}

export function scanAllLiveClaudeSessions(options: {
  claudeSessionsDir?: string
  procRoot?: string
  channelServerKey?: string
} = {}): DiscoveredClaudeSession[] {
  const sessionsDir = options.claudeSessionsDir ?? join(homedir(), '.claude', 'sessions')
  const procRoot = options.procRoot ?? '/proc'
  const channelServerKey = options.channelServerKey ?? 'turnbus'
  if (!existsSync(sessionsDir)) return []

  const results: DiscoveredClaudeSession[] = []
  try {
    const files = readdirSync(sessionsDir).filter(f => /^\d+\.json$/.test(f))
    for (const file of files) {
      const pid = Number(file.slice(0, -5))
      const stat = readProcStat(pid, procRoot)
      if (!stat) continue
      try {
        const parsed = JSON.parse(readFileSync(join(sessionsDir, file), 'utf-8'))
        if (
          parsed &&
          typeof parsed.sessionId === 'string' &&
          typeof parsed.cwd === 'string' &&
          String(parsed.procStart) === String(stat.starttime)
        ) {
          const cmdline = readProcCmdline(pid, procRoot) ?? ''
          results.push({
            pid,
            sessionId: parsed.sessionId,
            cwd: parsed.cwd,
            procStart: String(parsed.procStart),
            version: String(parsed.version ?? 'unknown'),
            status: String(parsed.status ?? 'online'),
            channelPushEnabled: hasClaudeChannelServerFlag(cmdline, channelServerKey),
          })
        }
      } catch {}
    }
  } catch {}
  return results
}

export interface RosterManagerOptions {
  procRoot?: string
  isProcessAlive?: (pid: number, processStartedAt: string) => boolean
}

export class RosterManager {
  private readonly db: TurnBusDB
  private readonly agyCredsPath: string | null
  private readonly procRoot: string
  private readonly isProcessAliveFn: (pid: number, processStartedAt: string) => boolean
  private readonly privateAgyCredentials = new Map<string, PrivateAgyCredentials>()

  constructor(db: TurnBusDB, stateDir?: string, options: RosterManagerOptions = {}) {
    this.db = db
    this.agyCredsPath = stateDir ? join(stateDir, 'agy-creds.json') : null
    this.procRoot = options.procRoot ?? '/proc'
    this.isProcessAliveFn =
      options.isProcessAlive ??
      ((pid: number, processStartedAt: string) => {
        const stat = readProcStat(pid, this.procRoot)
        return Boolean(stat && String(stat.starttime) === String(processStartedAt))
      })
    this.loadPersistedAgyCredentials()
  }

  isProcessAlive(pid: number, processStartedAt: string): boolean {
    if (!Number.isFinite(pid) || pid <= 0 || !processStartedAt) return false
    return this.isProcessAliveFn(pid, String(processStartedAt))
  }

  isSessionActive(sess: AgentSessionRecord | null | undefined, now = Date.now()): boolean {
    if (!sess || sess.lease_expires_at <= now) return false
    if (sess.pid && sess.process_started_at) {
      return this.isProcessAlive(sess.pid, sess.process_started_at)
    }
    return true
  }

  private loadPersistedAgyCredentials(): void {
    if (!this.agyCredsPath || !existsSync(this.agyCredsPath)) return
    try {
      const raw = JSON.parse(readFileSync(this.agyCredsPath, 'utf-8')) as Record<string, PrivateAgyCredentials>
      for (const [id, creds] of Object.entries(raw)) {
        if (creds?.conversationId && creds?.lsAddress && creds?.csrfToken) {
          this.privateAgyCredentials.set(id.toLowerCase(), creds)
        }
      }
    } catch {}
  }

  private savePersistedAgyCredentials(): void {
    if (!this.agyCredsPath) return
    try {
      const obj = Object.fromEntries(this.privateAgyCredentials.entries())
      writeFileSync(this.agyCredsPath, JSON.stringify(obj, null, 2), { mode: 0o600 })
      chmodSync(this.agyCredsPath, 0o600)
    } catch {}
  }

  setPrivateAgyCredentials(agentId: string, creds: PrivateAgyCredentials): void {
    this.privateAgyCredentials.set(agentId.toLowerCase(), creds)
    this.savePersistedAgyCredentials()
  }

  /**
   * Forgets a handle's cached Antigravity credentials (in memory and in agy-creds.json, rewritten 0600).
   * Used when the cached language-server address is unreachable so dispatch stops retrying a dead port.
   */
  clearPrivateAgyCredentials(agentId: string): boolean {
    const key = agentId.toLowerCase()
    const existed = this.privateAgyCredentials.delete(key)
    if (existed) this.savePersistedAgyCredentials()
    return existed
  }

  getPrivateAgyCredentials(agentId: string): PrivateAgyCredentials | null {
    return this.privateAgyCredentials.get(agentId.toLowerCase()) ?? null
  }

  /**
   * Resolves an agent handle dynamically from (tool, workspaceCwd, explicitAgentId?, displayName?, nativeSessionId?).
   * Zero hardcoded team handles or paths.
   */
  resolveAgentIdentity(params: {
    tool: ToolType
    workspaceCwd?: string | null
    explicitAgentId?: string | null
    displayName?: string | null
    nativeSessionId?: string | null
    pid?: number | null
    processStartedAt?: string | null
    setWorkspaceDefault?: boolean
    autoCreate?: boolean
    /** Compute the handle without writing anything (used to authorize a registration before it mutates state). */
    dryRun?: boolean
    now?: number
  }): {
    agentId: string
    displayName: string
    matchedBy: 'explicit' | 'session' | 'workspace_rule' | 'auto' | 'unmatched'
  } {
    const now = params.now ?? Date.now()
    const upsert = (args: { id: string; displayName?: string; tool: ToolType; workspace: string | null }) => {
      if (!params.dryRun) return this.db.upsertAgent(args)
      const existing = this.db.getAgent(args.id)
      return { id: args.id, display_name: args.displayName || existing?.display_name || args.id }
    }
    const canonCwd = canonicalizePath(params.workspaceCwd)
    const verifiedPid =
      params.pid && params.processStartedAt && this.isProcessAlive(params.pid, params.processStartedAt)
        ? { pid: params.pid, processStartedAt: String(params.processStartedAt) }
        : null

    if (params.explicitAgentId) {
      const explicit = normalizeHandle(params.explicitAgentId)
      if (explicit === 'user' && params.tool !== 'user') {
        throw new Error(`Agent tool '${params.tool}' cannot claim reserved 'user' identity`)
      }
      const existing = this.db.getAgent(explicit)
      if (existing && existing.tool !== params.tool) {
        throw new Error(
          `Agent handle '${explicit}' is registered for tool '${existing.tool}', cannot bind as '${params.tool}'`
        )
      }
      const saved = upsert({
        id: explicit,
        displayName: params.displayName ?? undefined,
        tool: params.tool,
        workspace: canonCwd,
      })
      if (params.setWorkspaceDefault && canonCwd && params.tool !== 'user' && !params.dryRun) {
        this.db.setWorkspaceRule(canonCwd, params.tool, saved.id)
      }
      return {
        agentId: saved.id,
        displayName: saved.display_name,
        matchedBy: 'explicit',
      }
    }

    if (params.nativeSessionId) {
      const boundRow = this.db.db
        .query(`SELECT agent_id FROM agent_sessions WHERE native_session_id = ? AND is_current = 1 LIMIT 1`)
        .get(params.nativeSessionId) as { agent_id: string } | null
      if (boundRow) {
        const existing = this.db.getAgent(boundRow.agent_id)
        if (existing && existing.tool === params.tool) {
          if (params.displayName) {
            const upd = upsert({
              id: existing.id,
              displayName: params.displayName,
              tool: params.tool,
              workspace: canonCwd,
            })
            return { agentId: upd.id, displayName: upd.display_name, matchedBy: 'session' }
          }
          return { agentId: existing.id, displayName: existing.display_name, matchedBy: 'session' }
        }
      }
    }

    if (verifiedPid && (params.tool === 'agy' || (params.tool === 'codex' && !params.nativeSessionId))) {
      const pidSess = this.db.findCurrentSessionByPid(
        params.tool,
        verifiedPid.pid,
        verifiedPid.processStartedAt,
        now,
        // Codex MCP servers can share a process identity across folders, so scope provisional lookups to the folder.
        params.tool === 'codex' ? canonCwd : undefined
      )
      if (
        pidSess &&
        this.isSessionActive(pidSess, now) &&
        (!params.nativeSessionId ||
          pidSess.native_session_id === params.nativeSessionId ||
          pidSess.native_session_id.startsWith('pid:'))
      ) {
        const existing = this.db.getAgent(pidSess.agent_id)
        if (existing && existing.tool === params.tool) {
          if (params.displayName) {
            const upd = upsert({
              id: existing.id,
              displayName: params.displayName,
              tool: params.tool,
              workspace: canonCwd,
            })
            return { agentId: upd.id, displayName: upd.display_name, matchedBy: 'session' }
          }
          return { agentId: existing.id, displayName: existing.display_name, matchedBy: 'session' }
        }
      }
    }

    const isSameClaim = (sess: AgentSessionRecord): boolean => {
      if (params.nativeSessionId && sess.native_session_id === params.nativeSessionId) return true
      if (
        verifiedPid &&
        sess.pid === verifiedPid.pid &&
        String(sess.process_started_at ?? '') === verifiedPid.processStartedAt &&
        ((params.tool === 'agy' && (!params.nativeSessionId || sess.native_session_id.startsWith('pid:'))) ||
          (params.tool === 'codex' && !params.nativeSessionId && sess.native_session_id.startsWith('pid:')))
      ) {
        return true
      }
      return false
    }

    const hasActiveSessionConflict = (sess: AgentSessionRecord | null): boolean => {
      if (!this.isSessionActive(sess, now)) return false
      if (isSameClaim(sess!)) return false
      return true
    }

    let preferredBaseId: string | null = null
    if (canonCwd && params.tool !== 'user') {
      const rules = this.db.listWorkspaceRules().filter(r => r.tool === params.tool)
      let matchedRuleHandle: string | null = null
      for (const r of rules) {
        if (isSameOrSubpath(canonCwd, r.workspace).exact) {
          matchedRuleHandle = r.handle
          break
        }
      }
      if (!matchedRuleHandle) {
        const subpathMatches = rules.filter(r => {
          const rel = isSameOrSubpath(canonCwd, r.workspace)
          return rel.match && !rel.exact
        })
        if (subpathMatches.length === 1) {
          matchedRuleHandle = subpathMatches[0].handle
        }
      }

      if (matchedRuleHandle) {
        const existingRuleAgent = this.db.getAgent(matchedRuleHandle)
        const activeRuleSess = existingRuleAgent ? this.db.getCurrentSession(matchedRuleHandle, now) : null
        const toolMismatch = Boolean(existingRuleAgent && existingRuleAgent.tool !== params.tool)
        if (!toolMismatch && !hasActiveSessionConflict(activeRuleSess)) {
          const agent = upsert({
            id: matchedRuleHandle,
            displayName: params.displayName ?? undefined,
            tool: params.tool,
            workspace: canonCwd,
          })
          return { agentId: agent.id, displayName: agent.display_name, matchedBy: 'workspace_rule' }
        }
        preferredBaseId = matchedRuleHandle
      }
    }

    if (params.autoCreate === false) {
      return {
        agentId: '',
        displayName: '',
        matchedBy: 'unmatched',
      }
    }

    const folderRaw = canonCwd
      ? basename(canonCwd)
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, '-')
          .replace(/^-+|-+$/g, '')
      : 'session'
    const baseFolder = folderRaw.slice(0, Math.max(8, 40 - params.tool.length)).replace(/-+$/g, '') || 'session'
    const cleanBaseId = preferredBaseId
      ? preferredBaseId.slice(0, 48)
      : `${params.tool}-${baseFolder}`.replace(/-+/g, '-').slice(0, 48)

    // Use clean base handle if free or owned by this session/dead process; otherwise append deterministic 6-char hash
    const existingBase = this.db.getAgent(cleanBaseId)
    const activeBaseSess = existingBase ? this.db.getCurrentSession(cleanBaseId, now) : null
    const baseConflict =
      Boolean(existingBase && existingBase.tool !== params.tool) || hasActiveSessionConflict(activeBaseSess)

    let targetId = cleanBaseId
    let defaultDisplay = params.displayName?.trim() || (preferredBaseId ?? `${params.tool}:${baseFolder}`)
    if (baseConflict) {
      const seed =
        params.nativeSessionId ||
        (params.pid && params.processStartedAt
          ? `${params.pid}:${params.processStartedAt}`
          : `${canonCwd ?? ''}:${params.tool}`)
      const shortHash = createHash('sha256').update(seed).digest('hex').slice(0, 6)
      const maxPrefixLen = Math.max(1, 48 - shortHash.length - 1)
      const prefixBase = cleanBaseId.slice(0, maxPrefixLen).replace(/-+$/g, '') || params.tool
      targetId = preferredBaseId
        ? `${prefixBase}-${shortHash}`.slice(0, 48)
        : `${prefixBase}-${shortHash}`.replace(/-+/g, '-').slice(0, 48)
      defaultDisplay =
        params.displayName?.trim() ||
        (preferredBaseId ? `${preferredBaseId} (${shortHash})` : `${params.tool}:${baseFolder} (${shortHash})`)
    }

    const created = upsert({
      id: targetId,
      displayName: defaultDisplay,
      tool: params.tool,
      workspace: canonCwd,
    })
    return {
      agentId: created.id,
      displayName: created.display_name,
      matchedBy: 'auto',
    }
  }

  /**
   * Resolves a target handle by exact ID, alias, or '<tool>:<folder>' selector.
   */
  resolveTargetHandle(target: string): string {
    if (typeof target !== 'string') throw new Error('A recipient must be a handle string. Nothing was sent')
    const clean = target.trim().toLowerCase().replace(/^@+/, '')
    if (clean.startsWith('#')) throw new Error(`'${target}' is a channel: use post_channel, not a direct message`)
    if (this.db.getAgent(clean)) return clean

    for (const a of this.db.listAgents()) {
      try {
        const aliases = JSON.parse(a.aliases || '[]') as string[]
        if (aliases.includes(clean)) return a.id
      } catch {}
    }

    if (clean.includes(':')) {
      const [toolPart, wsPart] = clean.split(':', 2)
      const matches = this.db
        .listAgents()
        .filter(a => a.tool === toolPart && a.workspace && basename(a.workspace).toLowerCase() === wsPart)
        .map(a => a.id)
      if (matches.length === 1) return matches[0]
      if (matches.length > 1) {
        throw new Error(`Ambiguous workspace target '${target}': matches [${matches.join(', ')}]`)
      }
    }
    if (isPlaceholderText(clean)) throw new Error('No recipient given: pass the handle in `to`. Nothing was sent')
    throw new Error(`Unknown recipient handle: '${target}' (list_agents shows the valid handles)`)
  }
}
