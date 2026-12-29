#!/usr/bin/env bun
import { EventEmitter } from 'node:events'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import { existsSync, readFileSync, unlinkSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  authenticateRequest,
  AuthResult,
  BusAuthConfig,
  ensureStateDir,
  getDefaultStateDir,
  initBusAuth,
  safeTokenEquals,
  validateLoopbackHostAndOrigin,
} from './auth.ts'
import {
  AgentSessionRecord,
  canonicalizePath,
  isSameOrSubpath,
  MessageRecord,
  normalizeChannelId,
  ToolType,
  TurnBusDB,
  WakeMode,
} from './db.ts'
import { ClaudeChannelNotificationPayload } from './adapters/claude.ts'
import { AgyCommandRunner } from './adapters/agy.ts'
import { CodexRpcCaller } from './adapters/codex.ts'
import { PushDispatcher } from './push-dispatcher.ts'
import { normalizeDisplayName, ProfileStore } from './profile.ts'
import { RegistrationDiagnostics } from './registration-diagnostics.ts'
import { createProfileRoutes } from './profile-routes.ts'
import {
  hasClaudeChannelServerFlag,
  readProcCmdline,
  readProcStat,
  RosterManager,
  scanAllLiveClaudeSessions,
} from './roster.ts'

const __dirname = dirname(fileURLToPath(import.meta.url))
const PKG_VERSION: string = (() => {
  try {
    const pkg = JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf-8'))
    return typeof pkg.version === 'string' ? pkg.version : '1.0.0'
  } catch {
    return '1.0.0'
  }
})()

export interface DaemonOptions {
  port?: number
  hostname?: string
  stateDir?: string
  dbPath?: string
  seedDefaultChannel?: boolean
  codexRpc?: CodexRpcCaller
  agyRunner?: AgyCommandRunner
  procRoot?: string
  isProcessAlive?: (pid: number, processStartedAt: string) => boolean
  /** Test seam: whether `pid` descends from the live process (ancestorPid, ancestorStart). */
  isDescendantProcess?: (pid: number, ancestorPid: number, ancestorStart: string) => boolean
  reconcileIntervalMs?: number
  /** How often retention/WAL maintenance runs inside the reconcile loop (default 10 minutes). */
  maintenanceIntervalMs?: number
  maxWakesPerMinute?: number
  maxAgentReplyDepth?: number
}

interface WsClientData {
  id: string
  role: 'unauthenticated' | 'ui' | 'adapter'
  agentId?: string
  sessionId?: string
  connectionEpoch?: string
  channelCapable?: boolean
  authTimer?: Timer
}

export interface RunningDaemon {
  readonly port: number
  readonly instanceId: string
  readonly db: TurnBusDB
  readonly roster: RosterManager
  readonly dispatcher: PushDispatcher
  readonly auth: BusAuthConfig
  stop(): Promise<void>
}

function hashSessionToken(token: string): string {
  return createHash('sha256').update(token, 'utf-8').digest('hex')
}

async function readJsonBody<T = any>(req: Request, maxBytes = 512 * 1024): Promise<T> {
  const contentLength = Number(req.headers.get('content-length') ?? 0)
  if (contentLength > maxBytes) {
    throw Object.assign(new Error(`Payload Too Large (max ${maxBytes} bytes)`), { status: 413 })
  }
  if (!req.body) return {} as T
  const reader = req.body.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      if (value) {
        totalBytes += value.byteLength
        if (totalBytes > maxBytes) {
          await reader.cancel().catch(() => {})
          throw Object.assign(new Error(`Payload Too Large (max ${maxBytes} bytes)`), { status: 413 })
        }
        chunks.push(value)
      }
    }
  } finally {
    reader.releaseLock()
  }
  if (totalBytes === 0) return {} as T
  const raw = Buffer.concat(chunks, totalBytes).toString('utf-8')
  return (raw ? JSON.parse(raw) : {}) as T
}

type SessionErrorCode = 'INVALID_SESSION_TOKEN' | 'SESSION_TOKEN_REQUIRED'

const MAX_NATIVE_SESSION_ID_LENGTH = 256

/** Loopback host:port only. Antigravity's language server always listens locally; anything else is an SSRF target. */
export function isLoopbackHostPort(value: string): boolean {
  const m = /^(127\.0\.0\.1|localhost|\[::1\]):(\d{1,5})$/i.exec(value.trim())
  if (!m) return false
  const port = Number(m[2])
  return port >= 1 && port <= 65535
}

function resolveChannelTargetAgent(role: string | undefined, callerId: string, bodyAgentId?: string): string {
  return role === 'ui' && bodyAgentId ? bodyAgentId : callerId
}

export function startTurnBusDaemon(options: DaemonOptions = {}): RunningDaemon {
  const port = options.port ?? Number(process.env.TURNBUS_PORT ?? 8790)
  const hostname = options.hostname ?? '127.0.0.1'
  const stateDir = ensureStateDir(options.stateDir ?? getDefaultStateDir())
  const auth = initBusAuth(stateDir)
  const db = new TurnBusDB(options.dbPath ?? join(stateDir, 'turnbus.sqlite'), {
    seedDefaultChannel: options.seedDefaultChannel,
  })
  const roster = new RosterManager(db, stateDir, {
    procRoot: options.procRoot,
    isProcessAlive: options.isProcessAlive,
  })
  const profile = new ProfileStore(db.db)
  const registrationDiagnostics = new RegistrationDiagnostics(db.db)
  const instanceId = randomUUID()
  const events = new EventEmitter()
  events.setMaxListeners(200)

  const adapterSockets = new Map<string, Set<any>>()
  const uiSockets = new Set<any>()
  const unauthSockets = new Set<any>()
  const sessionTokens = new Map<string, { agentId: string; sessionId: string | null }>()
  const agentSessionTokens = new Map<string, string>()
  const syncedAgentWorkspaces = new Map<string, string>()
  const pendingWsPushAcks = new Map<
    string,
    { resolve: (res: { sent: boolean; ackedByAdapter: boolean; error?: string }) => void; timer: Timer; ws: any }
  >()

  // Silent startup backfill for pre-existing workspace agents (no announcement storm on daemon restart)
  for (const existingAgent of db.listAgents()) {
    if (existingAgent.tool !== 'user' && existingAgent.workspace) {
      const canon = canonicalizePath(existingAgent.workspace)
      if (canon) {
        db.syncWorkspaceChannels(existingAgent.id, {
          workspace: canon,
          announce: false,
          excludeExpiredSessions: true,
        })
        syncedAgentWorkspaces.set(existingAgent.id, canon)
      }
    }
  }

  const getActiveAdapterSocket = (agentId: string, requireChannelCapable = false): any | null => {
    const target = agentId.toLowerCase()
    const set = adapterSockets.get(target)
    if (!set || set.size === 0) return null
    const arr = Array.from(set).reverse()
    if (requireChannelCapable) {
      const currentSess = db.getCurrentSession(target)
      if (currentSess?.pid) {
        const liveCmdline = readProcCmdline(currentSess.pid, options.procRoot)
        if (liveCmdline !== null && !hasClaudeChannelServerFlag(liveCmdline, 'turnbus')) {
          return null
        }
      }
      return arr.find(s => s.data?.channelCapable) ?? null
    }
    return arr[0] ?? null
  }

  // The handle's current session row even after its lease lapsed: that is where its token hash lives.
  const latestCurrentSession = (agentId: string): AgentSessionRecord | null =>
    (db.db
      .query('SELECT * FROM agent_sessions WHERE agent_id = ? AND is_current = 1 LIMIT 1')
      .get(agentId.toLowerCase()) as AgentSessionRecord | null) ?? null
  const handleHasSessionToken = (agentId: string): boolean =>
    Boolean(latestCurrentSession(agentId)?.session_token_hash)

  // A session token proves identity; the lease only measures liveness. A token therefore stays valid for as long as
  // its session row is current (a lapsed heartbeat must not lock the owner out) and dies when the row is replaced.
  const verifySessionToken = (rawToken: string): { agentId: string; sessionId: string | null } | null => {
    const tok = rawToken.trim()
    if (!tok) return null
    const tokenHash = hashSessionToken(tok)
    const mem = sessionTokens.get(tok)
    if (mem) {
      const cur = latestCurrentSession(mem.agentId)
      if (!cur || cur.id !== mem.sessionId || cur.session_token_hash !== tokenHash) {
        sessionTokens.delete(tok)
        if (agentSessionTokens.get(mem.agentId) === tok) agentSessionTokens.delete(mem.agentId)
        return null
      }
      return mem
    }
    const persisted = db.db
      .query('SELECT * FROM agent_sessions WHERE session_token_hash = ? AND is_current = 1 LIMIT 1')
      .get(tokenHash) as AgentSessionRecord | null
    if (persisted) {
      const entry = { agentId: persisted.agent_id, sessionId: persisted.id }
      sessionTokens.set(tok, entry)
      agentSessionTokens.set(persisted.agent_id, tok)
      return entry
    }
    return null
  }

  // Pure check. It used to drop the handle's in-memory token as a side effect, which destroyed tokens that were
  // about to be verified (WebSocket auth checks this first).
  const isDescendantProcess =
    options.isDescendantProcess ??
    ((pid: number, ancestorPid: number, ancestorStart: string): boolean => {
      let cur = pid
      for (let depth = 0; depth < 32; depth++) {
        const stat = readProcStat(cur, options.procRoot)
        if (!stat || stat.ppid <= 1) return false
        if (stat.ppid === ancestorPid) return String(readProcStat(ancestorPid, options.procRoot)?.starttime) === ancestorStart
        cur = stat.ppid
      }
      return false
    })

  const readMcpClaim = (
    sess: import('./db.ts').AgentSessionRecord | null | undefined
  ): { pid: number; startedAt: string } | null => {
    if (!sess) return null
    try {
      const mcp = (JSON.parse(sess.capabilities || '{}') as { mcp?: { pid?: unknown; startedAt?: unknown } }).mcp
      return typeof mcp?.pid === 'number' && typeof mcp.startedAt === 'string' ? { pid: mcp.pid, startedAt: mcp.startedAt } : null
    } catch {
      return null
    }
  }

  const hasActiveBoundSession = (agentId: string): boolean =>
    roster.isSessionActive(db.getCurrentSession(agentId.toLowerCase()))

  const matchesHandleSessionToken = (agentId: string, providedToken: string | undefined): boolean => {
    if (!providedToken) return false
    const verified = verifySessionToken(providedToken)
    return Boolean(verified && verified.agentId === agentId.toLowerCase())
  }

  const resolveCallerIdentity = (
    req: Request,
    bodyCallerId?: string,
    role?: string
  ): { ok: boolean; callerId: string; error?: string; code?: SessionErrorCode } => {
    if (role === 'ui') {
      const explicitFor = (req.headers.get('x-turnbus-caller') || bodyCallerId || 'user').trim().toLowerCase()
      return { ok: true, callerId: explicitFor || 'user' }
    }
    const sessTok = req.headers.get('x-turnbus-session-token')?.trim()
    if (sessTok) {
      const bound = verifySessionToken(sessTok)
      if (!bound) {
        return {
          ok: false,
          callerId: '',
          error: 'Invalid or expired x-turnbus-session-token',
          code: 'INVALID_SESSION_TOKEN',
        }
      }
      const claimed = (req.headers.get('x-turnbus-caller') || bodyCallerId || '').trim().toLowerCase()
      if (claimed && claimed !== bound.agentId) {
        return {
          ok: false,
          callerId: '',
          error: `Caller identity '${claimed}' does not match session token bound to '${bound.agentId}'`,
        }
      }
      return { ok: true, callerId: bound.agentId }
    }
    const callerId = (req.headers.get('x-turnbus-caller') || bodyCallerId || '').trim().toLowerCase()
    if (!callerId) return { ok: false, callerId: '', error: 'Missing caller_id' }
    // The operator never has a session, so without this every agent token could speak, edit, and read as the human.
    if (callerId === 'user') {
      return { ok: false, callerId: '', error: "Only the UI token may act as 'user'" }
    }
    if (hasActiveBoundSession(callerId) || handleHasSessionToken(callerId)) {
      return {
        ok: false,
        callerId: '',
        error: `Agent '${callerId}' is protected by a session token and requires x-turnbus-session-token`,
        code: 'SESSION_TOKEN_REQUIRED',
      }
    }
    return { ok: true, callerId }
  }

  // What makes a session "the same binding" for wake purposes. Lease timestamps, connection epochs and the
  // reconcile loop's extra capability fields change on every heartbeat, so only the identity and push mode count.
  const bindingSignature = (s: AgentSessionRecord | null): string | null => {
    if (!s) return null
    let push = ''
    try {
      push = String(JSON.parse(s.capabilities || '{}').push ?? '')
    } catch {}
    return [s.id, s.generation, s.native_session_id, s.endpoint_key, push].join('|')
  }

  const notifyUiStateChanged = () => {
    const frame = JSON.stringify({ type: 'state_changed', ts: Date.now() })
    for (const ws of uiSockets) {
      try {
        ws.send(frame)
      } catch {}
    }
  }

  const sendViaClaudeAdapterWs = async (
    agentId: string,
    payload: ClaudeChannelNotificationPayload
  ): Promise<{ sent: boolean; ackedByAdapter: boolean; error?: string }> => {
    const target = agentId.toLowerCase()
    const ws = getActiveAdapterSocket(target, true)
    if (!ws || !ws.data?.channelCapable) {
      return {
        sent: false,
        ackedByAdapter: false,
        error: `Claude agent '${target}' does not have an active channel-capable adapter socket (requires --dangerously-load-development-channels server:turnbus)`,
      }
    }

    const requestId = randomUUID()
    return new Promise(resolve => {
      const timer = setTimeout(() => {
        pendingWsPushAcks.delete(requestId)
        resolve({
          sent: true,
          ackedByAdapter: false,
          error: 'Timed out waiting for stdio MCP adapter channel notification ack',
        })
      }, 4000)

      pendingWsPushAcks.set(requestId, { resolve, timer, ws })
      try {
        ws.send(JSON.stringify({ type: 'claude_channel_push', requestId, payload }))
      } catch (err: any) {
        clearTimeout(timer)
        pendingWsPushAcks.delete(requestId)
        resolve({ sent: false, ackedByAdapter: false, error: err?.message ?? String(err) })
      }
    })
  }

  const dispatcher = new PushDispatcher({
    db,
    roster,
    sendViaClaudeAdapterWs,
    codexRpc: options.codexRpc,
    agyRunner: options.agyRunner,
    maxWakesPerMinute: options.maxWakesPerMinute,
    maxAgentReplyDepth: options.maxAgentReplyDepth,
    hasLiveConnection: agentId => Boolean(getActiveAdapterSocket(agentId)),
    onHoldTransition: (deliveryId, recipientId, reason) => {
      console.info(`[turnbus] delivery ${deliveryId} held for ${recipientId}: ${reason}`)
    },
    onDeliveryStateChange: (_deliveryId, _messageId, recipientId) => {
      events.emit(`inbox:${recipientId}`)
      notifyUiStateChanged()
    },
  })

  let stopping = false
  let inFlightReconcile: Promise<void> | null = null

  // Deliveries left 'pushing' by a previous process are resolved before any new dispatch happens.
  try {
    db.recoverInterruptedDeliveries()
  } catch (err: any) {
    console.error(`[turnbus] startup delivery recovery failed: ${err?.message ?? err}`)
  }

  const maintenanceIntervalMs = options.maintenanceIntervalMs ?? 10 * 60_000
  let lastMaintenanceAt = 0
  const runMaintenanceIfDue = () => {
    const now = Date.now()
    if (now - lastMaintenanceAt < maintenanceIntervalMs) return
    lastMaintenanceAt = now
    try {
      const { prunedAgents, droppedDeliveries } = db.runMaintenance({ checkpointWal: true })
      if (droppedDeliveries) console.log(`[turnbus] maintenance cleared ${droppedDeliveries} undelivered copies for retired handles`)
      if (prunedAgents) console.log(`[turnbus] maintenance removed ${prunedAgents} inactive agent handle(s)`)
    } catch (err: any) {
      console.error(`[turnbus] maintenance failed: ${err?.message ?? err}`)
    }
  }

  const boundAgentIds = () =>
    new Set(
      db
        .listAgents()
        .filter(a => a.tool !== 'user' && db.getCurrentSession(a.id))
        .map(a => a.id)
    )

  const runReconciliation = async () => {
    if (stopping) return
    if (inFlightReconcile) return inFlightReconcile
    const p = (async () => {
      try {
        if (stopping) return
        const boundBefore = boundAgentIds()
        db.expireStaleLeases()
        await dispatcher.reconcileCodexBindings()
        if (stopping) return
        const claudeSessions = scanAllLiveClaudeSessions()
        for (const cs of claudeSessions) {
          if (stopping) return
          const resolved = roster.resolveAgentIdentity({
            tool: 'claude',
            workspaceCwd: cs.cwd,
            nativeSessionId: cs.sessionId,
            autoCreate: false,
          })
          if (resolved.matchedBy === 'session' || resolved.matchedBy === 'workspace_rule') {
            db.bindAgentSession({
              agentId: resolved.agentId,
              endpointKey: 'claude:local',
              nativeSessionId: cs.sessionId,
              workspace: cs.cwd,
              pid: cs.pid,
              processStartedAt: cs.procStart,
              nativeStatus: cs.status,
              capabilities: {
                push: cs.channelPushEnabled ? 'channel' : 'none',
                version: cs.version,
              },
            })
          }
        }
        for (const a of db.listAgents().filter(ag => ag.tool === 'agy')) {
          if (stopping) return
          // The last known session row, even if its lease already lapsed: that is where the process identity lives.
          const lastSess = db.db
            .query(`SELECT * FROM agent_sessions WHERE agent_id = ? AND is_current = 1 LIMIT 1`)
            .get(a.id) as AgentSessionRecord | null
          const ws = getActiveAdapterSocket(a.id)
          const processAlive = Boolean(
            lastSess?.pid && lastSess.process_started_at && roster.isProcessAlive(lastSess.pid, lastSess.process_started_at)
          )
          // Cached credentials alone never prove the agent is still running: renew only with a live
          // connection or a verified live process.
          if (!ws && !processAlive) continue
          const agyCreds = roster.getPrivateAgyCredentials(a.id)
          const nativeSessionId = agyCreds?.conversationId ?? lastSess?.native_session_id ?? null
          if (nativeSessionId) {
            db.bindAgentSession({
              agentId: a.id,
              endpointKey: 'agy:local',
              nativeSessionId,
              workspace: lastSess?.workspace ?? a.workspace,
              pid: lastSess?.pid ?? null,
              processStartedAt: lastSess?.process_started_at ?? null,
              nativeStatus: 'online',
              capabilities: { push: agyCreds ? 'agentapi' : 'none' },
              pushConfig: agyCreds ? { lsAddress: agyCreds.lsAddress } : {},
            })
          }
        }
        // Whoever became reachable during this pass gets their held deliveries retried now, not at the next backoff.
        for (const id of boundAgentIds()) {
          if (!boundBefore.has(id)) dispatcher.wakeHeldForRecipient(id)
        }
        runMaintenanceIfDue()
        if (!stopping) {
          await dispatcher.dispatchPending()
        }
      } catch {}
    })()
    const pending: Promise<void> = p.finally(() => {
      if (inFlightReconcile === pending) inFlightReconcile = null
    })
    inFlightReconcile = pending
    return pending
  }

  const reconcileIntervalMs = options.reconcileIntervalMs ?? 5000
  const reconcileTimer = reconcileIntervalMs > 0 ? setInterval(runReconciliation, reconcileIntervalMs) : null
  if (reconcileIntervalMs > 0) void runReconciliation()

  const bindingRevision = (session: AgentSessionRecord): string =>
    `${session.id}:${session.generation}:${session.connection_epoch ?? ''}`

  function buildAgentRosterSummary(includeRecovery = false) {
    const now = Date.now()
    const statuses = profile.listStatuses()
    const retired = db.retiredHandles(now)
    return db.listAgents().filter(a => !retired.has(a.id)).map(a => {
      const sess = db.getCurrentSession(a.id)
      const isBound = Boolean(sess && sess.lease_expires_at > now)
      const wsConnected = Boolean(getActiveAdapterSocket(a.id))
      const recoverable = includeRecovery && !wsConnected ? sess ?? latestCurrentSession(a.id) : null
      let pushCapability = 'none'
      if (a.tool === 'claude') {
        const capObj = sess ? JSON.parse(sess.capabilities || '{}') : {}
        pushCapability = Boolean(getActiveAdapterSocket(a.id, true)) || capObj.push === 'channel' ? 'channel' : 'none'
      } else if (a.tool === 'codex') {
        pushCapability = isBound && !sess!.native_session_id.startsWith('pid:') ? 'codex_control' : 'none'
      } else if (a.tool === 'agy') {
        pushCapability = roster.getPrivateAgyCredentials(a.id) ? 'agentapi' : 'none'
      }

      const unread = db.getUnreadCounts(a.id)

      let parsedAliases: string[] = []
      try {
        parsedAliases = JSON.parse(a.aliases || '[]')
      } catch {}

      return {
        id: a.id,
        displayName: a.display_name,
        tool: a.tool,
        workspace: sess?.workspace ?? a.workspace,
        aliases: parsedAliases,
        bound: isBound,
        connected: wsConnected,
        ...(recoverable?.session_token_hash ? { bindingRevision: bindingRevision(recoverable) } : {}),
        nativeSessionId: sess?.native_session_id ?? null,
        nativeStatus: isBound ? sess!.native_status : 'offline',
        pushCapability,
        unreadCount: unread.actionable,
        passiveUnreadCount: unread.passive,
        heldCount: unread.held,
        unknownCount: unread.unknown,
        lastSeenAt: sess?.last_seen_at ?? null,
        status: statuses.get(a.id) ?? null,
      }
    })
  }

  async function waitForReplyInline(
    waitId: string,
    waitSeconds: number,
    abortSignal?: AbortSignal
  ): Promise<MessageRecord | null> {
    const deadline = Date.now() + Math.min(waitSeconds, 120) * 1000
    const immediate = db.claimReservedWaitReply(waitId)
    if (immediate) return immediate

    while (Date.now() < deadline) {
      if (abortSignal?.aborted) {
        db.cancelOrExpireWait(waitId, 'cancelled')
        return null
      }
      const remainingMs = Math.max(50, deadline - Date.now())
      await new Promise<void>(resolve => {
        const timer = setTimeout(() => {
          cleanup()
          resolve()
        }, Math.min(remainingMs, 1000))
        const onReady = () => {
          cleanup()
          resolve()
        }
        const cleanup = () => {
          clearTimeout(timer)
          events.off(`wait:${waitId}`, onReady)
          abortSignal?.removeEventListener('abort', onReady)
        }
        events.once(`wait:${waitId}`, onReady)
        abortSignal?.addEventListener('abort', onReady, { once: true })
      })

      if (abortSignal?.aborted) {
        db.cancelOrExpireWait(waitId, 'cancelled')
        return null
      }

      const claimed = db.claimReservedWaitReply(waitId)
      if (claimed) return claimed
    }

    db.cancelOrExpireWait(waitId, 'expired')
    return null
  }

  async function waitForFanoutRepliesInline(params: {
    fanoutId: string
    senderId: string
    waitIds: string[]
    waitSeconds: number
    waitFor: 'all' | 'any' | number
    abortSignal?: AbortSignal
  }) {
    const total = params.waitIds.length
    const needed =
      params.waitFor === 'any'
        ? 1
        : typeof params.waitFor === 'number'
          ? Math.max(1, Math.min(total, params.waitFor))
          : total
    const deadline = Date.now() + Math.min(params.waitSeconds, 120) * 1000

    while (Date.now() < deadline && !params.abortSignal?.aborted) {
      const snap = db.getFanoutStatus({ fanoutId: params.fanoutId, callerId: params.senderId, autoAck: false })
      if (snap.replied_count >= needed) break

      const rem = Math.max(50, deadline - Date.now())
      await new Promise<void>(resolve => {
        const timer = setTimeout(() => {
          cleanup()
          resolve()
        }, Math.min(rem, 1000))
        const onReady = () => {
          cleanup()
          resolve()
        }
        const cleanup = () => {
          clearTimeout(timer)
          events.off(`fanout:${params.fanoutId}`, onReady)
          params.abortSignal?.removeEventListener('abort', onReady)
        }
        events.once(`fanout:${params.fanoutId}`, onReady)
        params.abortSignal?.addEventListener('abort', onReady, { once: true })
      })
    }

    if (params.abortSignal?.aborted) {
      for (const wId of params.waitIds) db.cancelOrExpireWait(wId, 'cancelled')
      return null
    }

    const finalSnap = db.getFanoutStatus({ fanoutId: params.fanoutId, callerId: params.senderId, autoAck: true })
    for (const wId of params.waitIds) {
      db.cancelOrExpireWait(wId, 'expired')
    }
    return finalSnap
  }

  type RouteHandler = (req: Request, url: URL, authRes: AuthResult) => Promise<Response> | Response

  const routes: Record<string, RouteHandler> = {
    ...createProfileRoutes({ db, profile, readJsonBody, resolveCallerIdentity, notifyUiStateChanged }),

    'POST /api/agents/register': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        tool: ToolType
        registrationTrigger?: unknown
        workspaceCwd?: string | null
        explicitAgentId?: string | null
        displayName?: string | null
        setWorkspaceDefault?: boolean
        nativeSessionId?: string | null
        endpointKey?: string | null
        pid?: number | null
        processStartedAt?: string | null
        mcpPid?: number | null
        mcpProcessStartedAt?: string | null
        nativeStatus?: string
        channelCapable?: boolean
        lsAddress?: string | null
        csrfToken?: string | null
        agentApiExe?: string | null
        allowRebind?: boolean
        issueSessionToken?: boolean
      }>(req)

      if (body.tool === 'user' && authRes.role !== 'ui') {
        return Response.json({ error: "Only UI token may act as 'user'" }, { status: 403 })
      }
      // An empty string means "not provided" (an unset-but-exported environment variable), not an identity.
      if (body.nativeSessionId != null && String(body.nativeSessionId) !== '') {
        const nativeId = String(body.nativeSessionId)
        // A leading '-' would be parsed as a flag once the id reaches a platform CLI's argv.
        if (nativeId.length > MAX_NATIVE_SESSION_ID_LENGTH || nativeId.startsWith('-')) {
          return Response.json({ error: 'Invalid nativeSessionId' }, { status: 400 })
        }
      }
      if (body.lsAddress && !isLoopbackHostPort(String(body.lsAddress))) {
        return Response.json({ error: 'lsAddress must be a loopback host:port' }, { status: 400 })
      }

      const rawPid = typeof body.pid === 'number' && Number.isFinite(body.pid) ? body.pid : null
      const rawProcStart = body.processStartedAt ? String(body.processStartedAt) : null
      const verifiedPidClaim =
        rawPid && rawProcStart && roster.isProcessAlive(rawPid, rawProcStart)
          ? { pid: rawPid, processStartedAt: rawProcStart }
          : null

      // The MCP child process that holds a handle's session token. When it has verifiably exited, an in-place
      // reconnect of the same native session (the host process is still alive) is that session continuing, not a
      // takeover, so it may re-attach and receive a fresh token. A token holder that is still alive blocks this.
      const rawMcpPid = typeof body.mcpPid === 'number' && Number.isFinite(body.mcpPid) ? body.mcpPid : null
      const rawMcpStart = body.mcpProcessStartedAt ? String(body.mcpProcessStartedAt) : null
      const verifiedMcpClaim =
        rawMcpPid && rawMcpStart && roster.isProcessAlive(rawMcpPid, rawMcpStart)
          ? { pid: rawMcpPid, startedAt: rawMcpStart }
          : null

      let effectiveInputNativeId = body.nativeSessionId || null
      let effectiveEndpointKey = body.endpointKey ?? null
      let effectiveWorkspaceCwd = body.workspaceCwd ?? null
      let effectiveNativeStatus = body.nativeStatus ?? 'online'

      if (body.tool === 'codex' && !effectiveInputNativeId && effectiveWorkspaceCwd) {
        const claimedCodex = await dispatcher.claimUnboundCodexThread(
          effectiveWorkspaceCwd,
          body.explicitAgentId ?? null
        )
        if (claimedCodex) {
          effectiveInputNativeId = claimedCodex.threadId
          effectiveEndpointKey = claimedCodex.endpointKey
          effectiveWorkspaceCwd = claimedCodex.cwd || effectiveWorkspaceCwd
          effectiveNativeStatus = claimedCodex.statusType || effectiveNativeStatus
        }
      }

      const providedHeaderTok = req.headers.get('x-turnbus-session-token')?.trim()

      // Enforce "one process = one agent" for Antigravity before mutating roster state
      if (body.tool === 'agy' && verifiedPidClaim) {
        const existingPidHolder = db.findCurrentSessionByPid(
          'agy',
          verifiedPidClaim.pid,
          verifiedPidClaim.processStartedAt
        )
        if (existingPidHolder && roster.isSessionActive(existingPidHolder)) {
          const holderHasToken =
            authRes.role === 'ui' || matchesHandleSessionToken(existingPidHolder.agent_id, providedHeaderTok)
          const isExplicitDifferentHandle = Boolean(
            body.explicitAgentId && body.explicitAgentId.trim().toLowerCase() !== existingPidHolder.agent_id
          )
          const isDifferentNonProvisionalSession = Boolean(
            effectiveInputNativeId &&
            !existingPidHolder.native_session_id.startsWith('pid:') &&
            effectiveInputNativeId !== existingPidHolder.native_session_id
          )
          if (!holderHasToken && (isExplicitDifferentHandle || isDifferentNonProvisionalSession)) {
            return Response.json(
              {
                error: `Process (${verifiedPidClaim.pid}, ${verifiedPidClaim.processStartedAt}) is already claimed by live handle '${existingPidHolder.agent_id}'`,
              },
              { status: 403 }
            )
          }
        }
      }

      const cleanRegisterDisplayName =
        body.displayName === undefined || body.displayName === null || String(body.displayName).trim() === ''
          ? undefined
          : normalizeDisplayName(body.displayName)
      const identityParams = {
        tool: body.tool,
        workspaceCwd: effectiveWorkspaceCwd,
        explicitAgentId: body.explicitAgentId,
        displayName: cleanRegisterDisplayName,
        nativeSessionId: effectiveInputNativeId,
        pid: verifiedPidClaim?.pid ?? null,
        processStartedAt: verifiedPidClaim?.processStartedAt ?? null,
        setWorkspaceDefault: body.setWorkspaceDefault,
      }
      // Work out which handle this registration targets without writing anything: a request that fails the
      // authorization gates below must not be able to rename, move, or retarget workspace defaults of that handle.
      let resolved = roster.resolveAgentIdentity({ ...identityParams, dryRun: true })

      const existingAgyCreds = body.tool === 'agy' ? roster.getPrivateAgyCredentials(resolved.agentId) : null
      const currentBoundSess = db.getCurrentSession(resolved.agentId)
      const bindingBefore = bindingSignature(currentBoundSess)
      const isHandleBound = hasActiveBoundSession(resolved.agentId)
      const hasMatchingHandleToken =
        authRes.role === 'ui' || matchesHandleSessionToken(resolved.agentId, providedHeaderTok)

      // Hook refreshes run with the UI token; an agent token must present the handle's own session token instead.
      const isSameNativeHookUpdate = Boolean(
        authRes.role === 'ui' &&
        body.issueSessionToken === false &&
        effectiveInputNativeId &&
        currentBoundSess?.native_session_id === effectiveInputNativeId
      )

      const previousMcp = readMcpClaim(currentBoundSess)
      const tokenHolderGone = Boolean(
        verifiedMcpClaim &&
        verifiedPidClaim &&
        // There must be a recorded holder and it must have exited. A session without that record cannot be
        // re-attached this way: it needs its token or an operator Release.
        previousMcp &&
        previousMcp.pid !== verifiedMcpClaim.pid &&
        !roster.isProcessAlive(previousMcp.pid, previousMcp.startedAt) &&
        currentBoundSess &&
        // The session's own host process (Claude, Antigravity) is the one still running ...
        currentBoundSess.pid === verifiedPidClaim.pid &&
        String(currentBoundSess.process_started_at ?? '') === verifiedPidClaim.processStartedAt &&
        // ... and it is the same conversation, or a pid-bound session being upgraded to its real id ...
        (!effectiveInputNativeId ||
          currentBoundSess.native_session_id === effectiveInputNativeId ||
          currentBoundSess.native_session_id.startsWith('pid:')) &&
        // ... and the replacement MCP child actually descends from that host, so a bystander process that merely
        // copied the readable pid/start values does not qualify.
        isDescendantProcess(verifiedMcpClaim.pid, verifiedPidClaim.pid, verifiedPidClaim.processStartedAt)
      )
      const mayReattach = hasMatchingHandleToken || tokenHolderGone

      if (
        isHandleBound &&
        currentBoundSess?.session_token_hash !== null &&
        !mayReattach &&
        !isSameNativeHookUpdate
      ) {
        return Response.json(
          {
            error: `Attaching to or rebinding live handle '${resolved.agentId}' requires its x-turnbus-session-token or UI role`,
            code: 'SESSION_TOKEN_REQUIRED',
          },
          { status: 403 }
        )
      }

      if (
        isHandleBound &&
        body.allowRebind &&
        effectiveInputNativeId &&
        currentBoundSess?.native_session_id &&
        effectiveInputNativeId !== currentBoundSess.native_session_id &&
        !mayReattach
      ) {
        return Response.json(
          {
            error: `Rebinding active handle '${resolved.agentId}' requires its x-turnbus-session-token or UI role`,
            code: 'SESSION_TOKEN_REQUIRED',
          },
          { status: 403 }
        )
      }

      let effectiveChannelCapable = Boolean(body.channelCapable)
      if (body.tool === 'claude' && body.pid) {
        const liveCmdline = readProcCmdline(body.pid, options.procRoot)
        if (liveCmdline !== null) {
          effectiveChannelCapable = hasClaudeChannelServerFlag(liveCmdline, 'turnbus')
        }
      }

      const isProvisionalPidUpgrade = Boolean(
        (body.tool === 'agy' || body.tool === 'codex') &&
        effectiveInputNativeId &&
        !effectiveInputNativeId.startsWith('pid:') &&
        currentBoundSess?.native_session_id.startsWith('pid:') &&
        (mayReattach ||
          // A pid/start pair is readable by anyone from /proc, so it can only stand in for a token that was never issued.
          (verifiedPidClaim &&
            !currentBoundSess?.session_token_hash &&
            currentBoundSess?.pid === verifiedPidClaim.pid &&
            String(currentBoundSess?.process_started_at ?? '') === verifiedPidClaim.processStartedAt))
      )

      let effectiveNativeSessionId = effectiveInputNativeId ?? currentBoundSess?.native_session_id ?? null
      if (!effectiveNativeSessionId && (body.tool === 'agy' || body.tool === 'codex') && verifiedPidClaim) {
        effectiveNativeSessionId = `pid:${verifiedPidClaim.pid}:${verifiedPidClaim.processStartedAt}`
      }

      if (effectiveNativeSessionId && !effectiveNativeSessionId.startsWith('pid:') && authRes.role !== 'ui') {
        const existingNativeOwner = db.db
          .query(`SELECT * FROM agent_sessions WHERE native_session_id = ? AND is_current = 1 LIMIT 1`)
          .get(effectiveNativeSessionId) as import('./db.ts').AgentSessionRecord | null
        if (
          existingNativeOwner &&
          existingNativeOwner.agent_id !== resolved.agentId &&
          roster.isSessionActive(existingNativeOwner)
        ) {
          return Response.json(
            {
              error: `Native session '${effectiveNativeSessionId}' is already bound to live handle '${existingNativeOwner.agent_id}'`,
            },
            { status: 403 }
          )
        }
      }

      // Every authorization gate has passed: only now may resolution write agents and workspace rules.
      const committed = roster.resolveAgentIdentity(identityParams)
      if (committed.agentId !== resolved.agentId) {
        return Response.json(
          { error: `Handle resolution changed during registration ('${resolved.agentId}' -> '${committed.agentId}'); retry` },
          { status: 409 }
        )
      }
      resolved = committed

      const deadProcessReclaim = Boolean(currentBoundSess && !isHandleBound)
      const effectiveAllowRebind =
        deadProcessReclaim ||
        (Boolean(body.allowRebind || isProvisionalPidUpgrade) && (!isHandleBound || mayReattach))

      let bindResult = null
      if (effectiveNativeSessionId) {
        bindResult = db.bindAgentSession({
          agentId: resolved.agentId,
          endpointKey: effectiveEndpointKey ?? `${body.tool}:local`,
          nativeSessionId: effectiveNativeSessionId,
          workspace: effectiveWorkspaceCwd,
          pid: verifiedPidClaim?.pid ?? (body.tool === 'agy' ? null : rawPid),
          processStartedAt: verifiedPidClaim?.processStartedAt ?? (body.tool === 'agy' ? null : rawProcStart),
          nativeStatus: effectiveNativeStatus,
          capabilities: {
            ...(verifiedMcpClaim ? { mcp: verifiedMcpClaim } : {}),
            push:
              body.tool === 'claude'
                ? effectiveChannelCapable
                  ? 'channel'
                  : 'none'
                : body.tool === 'codex'
                  ? effectiveNativeSessionId.startsWith('pid:')
                    ? 'none'
                    : 'codex_control'
                  : body.tool === 'agy' && ((body.lsAddress && body.csrfToken) || existingAgyCreds)
                    ? 'agentapi'
                    : 'none',
          },
          pushConfig: body.lsAddress
            ? { lsAddress: body.lsAddress }
            : existingAgyCreds
              ? { lsAddress: existingAgyCreds.lsAddress }
              : {},
          connectionEpoch: randomUUID(),
          allowRebind: effectiveAllowRebind,
        })
      }

      const bindOk = bindResult ? bindResult.ok : true
      let credentialsChanged = false
      if (
        bindOk &&
        body.tool === 'agy' &&
        body.lsAddress &&
        body.csrfToken &&
        effectiveNativeSessionId &&
        !effectiveNativeSessionId.startsWith('pid:')
      ) {
        credentialsChanged =
          !existingAgyCreds ||
          existingAgyCreds.conversationId !== effectiveNativeSessionId ||
          existingAgyCreds.lsAddress !== body.lsAddress ||
          existingAgyCreds.csrfToken !== body.csrfToken
        roster.setPrivateAgyCredentials(resolved.agentId, {
          conversationId: effectiveNativeSessionId,
          lsAddress: body.lsAddress,
          csrfToken: body.csrfToken,
          // agentApiExe is deliberately not taken from the request: the daemon executes it.
          updatedAt: Date.now(),
        })
      }

      let returnedSessionToken: string | null = null
      const sessionAfterBind = bindOk ? db.getCurrentSession(resolved.agentId) : null
      if (body.tool === 'codex' && verifiedPidClaim && sessionAfterBind && sessionAfterBind.id !== currentBoundSess?.id) {
        try {
          registrationDiagnostics.recordProvisionalCodexSession(sessionAfterBind, body.registrationTrigger)
        } catch {
          console.error('[turnbus] could not record provisional Codex registration')
        }
      }
      if (bindOk && !sessionAfterBind) {
        // Nothing to bind a token to. A dead or expired session left behind would keep demanding its old token
        // from this (legitimately reclaiming) caller, so release it.
        const stale = latestCurrentSession(resolved.agentId)
        if (stale && !roster.isSessionActive(stale)) {
          db.db.query('UPDATE agent_sessions SET is_current = 0 WHERE id = ?').run(stale.id)
          const staleTok = agentSessionTokens.get(resolved.agentId)
          if (staleTok) {
            sessionTokens.delete(staleTok)
            agentSessionTokens.delete(resolved.agentId)
          }
        }
      }
      if (bindOk && sessionAfterBind) {
        const prevTok = agentSessionTokens.get(resolved.agentId)
        const preservePrevTok = Boolean(prevTok && (!bindResult?.rebound || isProvisionalPidUpgrade))
        if (body.issueSessionToken === false) {
          if (preservePrevTok && prevTok) {
            db.setSessionTokenHash(resolved.agentId, hashSessionToken(prevTok))
            sessionTokens.set(prevTok, {
              agentId: resolved.agentId,
              sessionId: bindResult?.session?.id ?? db.getCurrentSession(resolved.agentId)?.id ?? null,
            })
          }
        } else {
          let mintedSessionToken: string
          if (preservePrevTok && prevTok && hasMatchingHandleToken) {
            mintedSessionToken = prevTok
          } else if (
            providedHeaderTok &&
            (!bindResult?.rebound || isProvisionalPidUpgrade) &&
            matchesHandleSessionToken(resolved.agentId, providedHeaderTok)
          ) {
            mintedSessionToken = providedHeaderTok
          } else {
            if (prevTok) sessionTokens.delete(prevTok)
            mintedSessionToken = randomBytes(24).toString('hex')
          }
          agentSessionTokens.set(resolved.agentId, mintedSessionToken)
          db.setSessionTokenHash(resolved.agentId, hashSessionToken(mintedSessionToken))
          sessionTokens.set(mintedSessionToken, {
            agentId: resolved.agentId,
            sessionId: bindResult?.session?.id ?? db.getCurrentSession(resolved.agentId)?.id ?? null,
          })
          returnedSessionToken = mintedSessionToken
        }
      }

      let workspaceSync: {
        created: string[]
        joined: Array<{ channelId: string; agentId: string }>
        announcements: string[]
      } = { created: [], joined: [], announcements: [] }

      if (bindOk && body.tool !== 'user') {
        const agentRow = db.getAgent(resolved.agentId)
        const effectiveCanonWs = canonicalizePath(body.workspaceCwd ?? agentRow?.workspace)
        if (effectiveCanonWs) {
          const prevSyncedWs = syncedAgentWorkspaces.get(resolved.agentId)
          const needsSync =
            prevSyncedWs !== effectiveCanonWs ||
            !currentBoundSess ||
            Boolean(bindResult?.rebound) ||
            !db.getWorkspaceChannel(effectiveCanonWs)
          if (needsSync) {
            workspaceSync = db.syncWorkspaceChannels(resolved.agentId, {
              workspace: effectiveCanonWs,
              announce: true,
            })
            syncedAgentWorkspaces.set(resolved.agentId, effectiveCanonWs)
          }
        }
      }

      notifyUiStateChanged()
      // Heartbeats re-register every ~25s; only a real transition may cut a hold's backoff short.
      if (bindOk && (bindingSignature(db.getCurrentSession(resolved.agentId)) !== bindingBefore || credentialsChanged)) {
        dispatcher.wakeHeldForRecipient(resolved.agentId)
      }

      return Response.json({
        ok: bindOk,
        agentId: resolved.agentId,
        displayName: resolved.displayName,
        matchedBy: resolved.matchedBy,
        conflict: bindResult?.conflict ?? null,
        session: db.getCurrentSession(resolved.agentId) ?? bindResult?.session ?? null,
        sessionToken: returnedSessionToken,
        workspaceChannels: workspaceSync,
      })
    },

    'POST /api/agents/rename': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        old_handle?: string
        new_handle?: string
        display_name?: string
        aliases?: string[]
        set_workspace_default?: boolean
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id ?? body.old_handle, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const targetOld = (body.old_handle || callerCheck.callerId).trim().toLowerCase()
      if (authRes.role !== 'ui' && callerCheck.callerId !== targetOld) {
        return Response.json({ error: `Agent '${callerCheck.callerId}' may only rename its own handle` }, { status: 403 })
      }
      if (body.aliases !== undefined) {
        if (!Array.isArray(body.aliases) || body.aliases.length > 16) {
          return Response.json({ error: 'aliases must be an array of at most 16 handles' }, { status: 400 })
        }
        const selfIds = new Set([targetOld, (body.new_handle ?? '').trim().toLowerCase()])
        for (const raw of body.aliases) {
          const alias = String(raw ?? '').trim().toLowerCase().replace(/^@+/, '')
          if (!alias || alias === 'user' || (!selfIds.has(alias) && db.getAgent(alias))) {
            return Response.json({ error: `Alias '${String(raw)}' is reserved or belongs to another agent` }, { status: 400 })
          }
          const owner = db
            .listAgents()
            .find(a => a.id !== targetOld && (JSON.parse(a.aliases || '[]') as string[]).includes(alias))
          if (owner) {
            return Response.json({ error: `Alias '${alias}' already belongs to '${owner.id}'` }, { status: 400 })
          }
        }
      }
      const cleanDisplayName = body.display_name === undefined || body.display_name === null ? undefined : normalizeDisplayName(body.display_name)
      // The rename deletes the old agent row, which cascades away status and roles: carry them across.
      const updated = db.db.transaction(() => {
        const profileBefore = body.new_handle ? profile.snapshotAgent(targetOld) : null
        const renamed = db.renameAgent({
          oldId: targetOld,
          newId: body.new_handle,
          displayName: cleanDisplayName,
          aliases: body.aliases,
          setWorkspaceDefault: body.set_workspace_default,
        })
        if (profileBefore && renamed.id !== targetOld) profile.restoreAgent(profileBefore, targetOld, renamed.id)
        return renamed
      }).immediate()
      if (body.new_handle && updated.id !== targetOld) {
        const tok = agentSessionTokens.get(targetOld)
        if (tok) {
          agentSessionTokens.delete(targetOld)
          agentSessionTokens.set(updated.id, tok)
          const st = sessionTokens.get(tok)
          if (st) st.agentId = updated.id
        }
        const socks = adapterSockets.get(targetOld)
        if (socks) {
          adapterSockets.delete(targetOld)
          for (const s of socks) s.data.agentId = updated.id
          adapterSockets.set(updated.id, socks)
        }
        const creds = roster.getPrivateAgyCredentials(targetOld)
        if (creds) roster.setPrivateAgyCredentials(updated.id, creds)
        const prevWs = syncedAgentWorkspaces.get(targetOld)
        if (prevWs !== undefined) {
          syncedAgentWorkspaces.delete(targetOld)
          syncedAgentWorkspaces.set(updated.id, prevWs)
        }
      }
      notifyUiStateChanged()
      return Response.json({ ok: true, agent: updated })
    },

    'GET /api/agents': async () => {
      await dispatcher.reconcileCodexBindings()
      return Response.json({ agents: buildAgentRosterSummary(), workspaceRules: db.listWorkspaceRules() })
    },

    'POST /api/messages/send': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        caller_session_id?: string | null
        to: string
        message: string
        reply_to_id?: string | null
        client_message_id?: string
        wait_seconds?: number
        wake?: boolean
        metadata?: Record<string, unknown>
      }>(req)

      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const senderId = callerCheck.callerId
      if (senderId === 'user' && authRes.role !== 'ui') {
        return Response.json({ error: "Agent token may not impersonate 'user'" }, { status: 403 })
      }
      if (typeof body.to !== 'string' || !body.to.trim()) {
        return Response.json({ error: "Missing 'to': pass one recipient handle as a string (several recipients: fanout)" }, { status: 400 })
      }

      const recipientId = roster.resolveTargetHandle(body.to)
      const waitSeconds = Math.max(0, Math.min(Number(body.wait_seconds ?? 0), 120))
      const sent = db.sendDirectMessage({
        senderId,
        senderSessionId: body.caller_session_id ?? null,
        recipientId,
        body: body.message,
        clientMessageId: body.client_message_id,
        replyToId: body.reply_to_id ?? null,
        metadata: body.metadata,
        wakeRequired: body.wake !== false,
        waitSeconds,
      })

      const notifyFanoutId = sent.matchedFanoutId ?? sent.parentFanoutId
      if (sent.matchedWaitId) {
        events.emit(`wait:${sent.matchedWaitId}`)
        if (notifyFanoutId) {
          events.emit(`fanout:${notifyFanoutId}`)
        }
      } else {
        events.emit(`inbox:${recipientId}`)
        if (notifyFanoutId) {
          events.emit(`fanout:${notifyFanoutId}`)
        }
        void dispatcher.dispatchPending(recipientId)
      }

      notifyUiStateChanged()

      if (waitSeconds > 0 && sent.waitId) {
        const replyMsg = await waitForReplyInline(sent.waitId, waitSeconds, req.signal)
        if (replyMsg) {
          if (req.signal.aborted) {
            db.cancelOrExpireWait(sent.waitId, 'unknown')
            return Response.json({ error: 'Client disconnected during reply handoff' }, { status: 499 })
          }
          db.completeWaitReplyHandoff(sent.waitId)
          notifyUiStateChanged()
          const latestDeliv = db.db
            .query('SELECT status FROM deliveries WHERE id = ?')
            .get(sent.delivery.id) as { status: string } | null
          return Response.json({
            ok: true,
            status: 'replied',
            message_id: sent.message.id,
            client_message_id: sent.message.client_message_id,
            from: senderId,
            to: recipientId,
            delivery_status: latestDeliv?.status ?? sent.delivery.status,
            reply: {
              message_id: replyMsg.id,
              from: replyMsg.sender_id,
              body: replyMsg.body,
              created_at: replyMsg.created_at,
            },
          })
        }
      }

      const latestDeliv = db.db
        .query('SELECT status, hold_reason, last_error FROM deliveries WHERE id = ?')
        .get(sent.delivery.id) as { status: string; hold_reason: string | null; last_error: string | null } | null

      const deliveryStatus = latestDeliv?.status ?? sent.delivery.status
      let holdReason: string | null = latestDeliv?.hold_reason ?? null
      let held = holdReason !== null
      let deliveryNotice: string | null = held
        ? latestDeliv?.last_error || `Delivery held (${holdReason ?? 'held'}); message is queued in '${recipientId}'s durable inbox.`
        : null

      if (!held && body.wake !== false && !sent.matchedWaitId && (deliveryStatus === 'queued' || deliveryStatus === 'pushing')) {
        const targetAgent = db.getAgent(recipientId)
        if (targetAgent?.tool === 'codex') {
          const curSess = db.getCurrentSession(recipientId)
          if (!curSess || !curSess.native_session_id || curSess.native_session_id.startsWith('pid:')) {
            held = true
            holdReason = 'codex_unbound'
            deliveryNotice = `Codex agent '${recipientId}' has no bound loaded thread yet (codex_unbound); message is held in its durable inbox until bound or polled.`
          }
        }
      }

      return Response.json({
        ok: true,
        status: waitSeconds > 0 ? 'pending' : 'accepted',
        message_id: sent.message.id,
        client_message_id: sent.message.client_message_id,
        from: senderId,
        to: recipientId,
        delivery_status: deliveryStatus,
        held,
        hold_reason: holdReason,
        delivery_notice: deliveryNotice,
        last_error: latestDeliv?.last_error ?? null,
        deduplicated: sent.deduplicated,
      })
    },

    'POST /api/messages/fanout': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        caller_session_id?: string | null
        to: string[]
        message: string
        client_message_id?: string
        wake?: boolean
        wait_seconds?: number
        wait_for?: 'all' | 'any' | number
      }>(req)

      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const senderId = callerCheck.callerId
      if (!Array.isArray(body.to) || body.to.length === 0 || !body.to.every(to => typeof to === 'string' && to.trim())) {
        return Response.json({ error: "Missing 'to' array of recipient handles (strings)" }, { status: 400 })
      }
      // Checked before sending: a bad value found afterwards would report failure for a fan-out that went out.
      const waitFor = body.wait_for ?? 'all'
      if (waitFor !== 'all' && waitFor !== 'any' && !(Number.isInteger(waitFor) && waitFor > 0)) {
        return Response.json({ error: "'wait_for' must be \"all\", \"any\" or a whole number of replies. Nothing was sent" }, { status: 400 })
      }

      const resolvedRecipients = body.to.map(t => roster.resolveTargetHandle(t))
      const waitSeconds = Math.max(0, Math.min(Number(body.wait_seconds ?? 0), 120))
      const fanout = db.sendFanoutMessage({
        senderId,
        senderSessionId: body.caller_session_id ?? null,
        recipients: resolvedRecipients,
        body: body.message,
        clientMessageId: body.client_message_id,
        wakeRequired: body.wake !== false,
        waitSeconds,
      })

      for (const d of fanout.deliveries) {
        events.emit(`inbox:${d.recipient_id}`)
        if (d.wake_required === 1) {
          void dispatcher.dispatchPending(d.recipient_id)
        }
      }
      notifyUiStateChanged()

      if (waitSeconds > 0 && fanout.waitIds.length > 0) {
        const snap = await waitForFanoutRepliesInline({
          fanoutId: fanout.fanoutId,
          senderId,
          waitIds: fanout.waitIds,
          waitSeconds,
          waitFor,
          abortSignal: req.signal,
        })
        if (!snap) {
          return Response.json({ error: 'Client disconnected during fan-out wait' }, { status: 499 })
        }
        notifyUiStateChanged()
        return Response.json(snap)
      }

      return Response.json(db.getFanoutStatus({ fanoutId: fanout.fanoutId, callerId: senderId, autoAck: false }))
    },

    'GET /api/messages/fanout-status': async (req, url, authRes) => {
      return handleFanoutStatus(req, url, authRes)
    },
    'POST /api/messages/fanout-status': async (req, url, authRes) => {
      return handleFanoutStatus(req, url, authRes)
    },

    'POST /api/messages/inbox': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        from?: string
        limit?: number
        after_seq?: number
        wait_seconds?: number
        auto_ack?: boolean
        ack_source?: string
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const callerId = callerCheck.callerId
      const waitSeconds = Math.max(0, Math.min(Number(body.wait_seconds ?? 0), 110))
      const deadline = Date.now() + waitSeconds * 1000

      let items = db.readInbox({
        recipientId: callerId,
        fromSenderId: body.from,
        limit: body.limit,
        afterSeq: body.after_seq,
        autoAck: Boolean(body.auto_ack),
        ackSource: body.ack_source ?? 'inbox_read',
      })

      while (items.length === 0 && Date.now() < deadline && !req.signal.aborted) {
        const rem = Math.max(50, deadline - Date.now())
        await new Promise<void>(resolve => {
          const t = setTimeout(() => {
            events.off(`inbox:${callerId}`, onInbox)
            resolve()
          }, Math.min(rem, 1000))
          const onInbox = () => {
            clearTimeout(t)
            resolve()
          }
          events.once(`inbox:${callerId}`, onInbox)
        })
        items = db.readInbox({
          recipientId: callerId,
          fromSenderId: body.from,
          limit: body.limit,
          afterSeq: body.after_seq,
          autoAck: Boolean(body.auto_ack),
          ackSource: body.ack_source ?? 'inbox_read',
        })
      }

      if (items.length > 0 && body.auto_ack) notifyUiStateChanged()

      const inboxRoles = profile.getMessageRoles(items.map(i => i.message.id))
      return Response.json({
        ok: true,
        recipient: callerId,
        messages: items.map(({ message, delivery }) => ({
          seq: message.seq,
          message_id: message.id,
          from: message.sender_id,
          sender_role: inboxRoles.get(message.id) ?? null,
          to: message.recipient_id,
          channel_id: message.channel_id,
          fanout_id: message.fanout_id,
          body: message.body,
          reply_to_id: message.reply_to_id,
          created_at: message.created_at,
          delivery_status: delivery.status,
          wake_required: delivery.wake_required === 1,
        })),
      })
    },

    'POST /api/messages/ack': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; ids: string[]; ack_source?: string }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const count = db.ackMessages(
        callerCheck.callerId,
        Array.isArray(body.ids) ? body.ids : [],
        body.ack_source ?? 'mcp_ack'
      )
      notifyUiStateChanged()
      return Response.json({ ok: true, acked_count: count })
    },

    'POST /api/messages/mark-read': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        agent_id?: string
        channel_id?: string
        include_passive?: boolean
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const requested = body.agent_id?.trim().toLowerCase()
      if (authRes.role !== 'ui' && requested && requested !== callerCheck.callerId) {
        return Response.json({ error: "Only the operator may mark another agent's messages read" }, { status: 403 })
      }
      const target = authRes.role === 'ui' ? requested || callerCheck.callerId : callerCheck.callerId
      if (!db.getAgent(target)) {
        return Response.json({ error: `Unknown agent handle: '${target}'` }, { status: 404 })
      }
      const channelId = body.channel_id ? normalizeChannelId(body.channel_id) : undefined
      const acked = db.ackAllUnread(target, { channelId, includePassive: Boolean(body.include_passive) })
      events.emit(`inbox:${target}`)
      notifyUiStateChanged()
      return Response.json({ ok: true, acked })
    },

    'GET /api/messages/lookup': (req, url, authRes) => {
      const rawId = url.searchParams.get('id')
      if (!rawId) return Response.json({ error: 'Missing id' }, { status: 400 })
      const callerCheck = resolveCallerIdentity(req, url.searchParams.get('caller_id') ?? undefined, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const msg = db.db.query('SELECT * FROM messages WHERE id = ?').get(rawId) as MessageRecord | null
      if (!msg) return Response.json({ error: `Unknown message_id: ${rawId}` }, { status: 404 })
      if (authRes.role !== 'ui' && callerCheck.callerId !== 'user') {
        const callerId = callerCheck.callerId
        const isParticipant = msg.sender_id === callerId || msg.recipient_id === callerId
        const isChannelMember = msg.channel_id
          ? Boolean(
              db.db
                .query('SELECT 1 FROM channel_members WHERE channel_id = ? AND agent_id = ?')
                .get(msg.channel_id, callerId)
            )
          : false
        if (!isParticipant && !isChannelMember) {
          return Response.json({ error: 'Access denied for message lookup' }, { status: 403 })
        }
      }
      return Response.json({ ok: true, message: msg, revisions: db.listMessageRevisions(msg.id) })
    },

    'POST /api/messages/edit': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; message_id: string; text: string }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const rev = db.addMessageRevision({
        editorId: callerCheck.callerId,
        messageId: body.message_id,
        newBody: body.text,
        allowOperatorOverride: authRes.role === 'ui',
      })
      notifyUiStateChanged()
      return Response.json({ ok: true, ...rev })
    },

    'GET /api/channels': (_req, url) => {
      const includeArchived = url.searchParams.get('include_archived') === 'true'
      return Response.json({ ok: true, channels: db.listChannels(includeArchived) })
    },

    'POST /api/channels/create': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        channel: string
        description?: string
        wake_mode?: WakeMode
        members?: string[]
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const initialMembers: Array<{ agentId: string; wakeMode?: WakeMode }> = [
        {
          agentId: callerCheck.callerId,
          wakeMode: callerCheck.callerId === 'user' ? 'passive' : (body.wake_mode ?? 'mention'),
        },
      ]
      for (const m of body.members ?? []) {
        initialMembers.push({ agentId: m, wakeMode: 'mention' })
      }
      const chan = db.createChannel({
        id: body.channel,
        description: body.description,
        members: initialMembers,
        allowModifyExisting: authRes.role === 'ui',
      })
      notifyUiStateChanged()
      return Response.json({ ok: true, channel: chan })
    },

    'POST /api/channels/join': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; channel: string; agent_id?: string; wake_mode?: WakeMode }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const targetAgent = resolveChannelTargetAgent(authRes.role, callerCheck.callerId, body.agent_id)
      const joined = db.joinChannel(body.channel, targetAgent, body.wake_mode)
      notifyUiStateChanged()
      return Response.json({ ok: true, ...joined })
    },

    'POST /api/channels/leave': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; channel: string; agent_id?: string }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const targetAgent = resolveChannelTargetAgent(authRes.role, callerCheck.callerId, body.agent_id)
      const left = db.leaveChannel(body.channel, targetAgent)
      if (left) profile.clearRole(normalizeChannelId(body.channel), targetAgent)
      notifyUiStateChanged()
      return Response.json({ ok: true, removed: left })
    },

    'POST /api/channels/wake-mode': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; channel: string; agent_id?: string; wake_mode: WakeMode }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const targetAgent = resolveChannelTargetAgent(authRes.role, callerCheck.callerId, body.agent_id)
      db.setChannelWakeMode(body.channel, targetAgent, body.wake_mode)
      notifyUiStateChanged()
      return Response.json({ ok: true, channel: body.channel, agent_id: targetAgent, wake_mode: body.wake_mode })
    },

    'POST /api/channels/archive': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; channel: string; archived?: boolean }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const chanId = normalizeChannelId(body.channel)
      if (chanId === '#general' && authRes.role !== 'ui') {
        return Response.json({ error: "Default channel '#general' may only be archived by Operator (UI)" }, { status: 403 })
      }
      if (authRes.role !== 'ui' && callerCheck.callerId !== 'user') {
        const member = db.db
          .query('SELECT 1 FROM channel_members WHERE channel_id = ? AND agent_id = ?')
          .get(chanId, callerCheck.callerId)
        if (!member) {
          return Response.json({ error: `Access denied: '${callerCheck.callerId}' is not a member of '${chanId}'` }, { status: 403 })
        }
      }
      const shouldArchive = body.archived !== false
      db.archiveChannel(chanId, shouldArchive)
      if (!shouldArchive) {
        const unarchived = db.getChannel(chanId)
        if (unarchived?.workspace) {
          const matching = db
            .listAgents()
            .filter(a => a.tool !== 'user' && a.workspace && isSameOrSubpath(a.workspace, unarchived.workspace!).match)
          const trigger =
            matching.find(a => isSameOrSubpath(a.workspace!, unarchived.workspace!).exact) ?? matching[0]
          if (trigger) {
            db.syncWorkspaceChannels(trigger.id, { workspace: unarchived.workspace, announce: true })
          }
        }
      }
      notifyUiStateChanged()
      return Response.json({ ok: true, channel: chanId, archived: shouldArchive })
    },

    'POST /api/channels/post': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        channel: string
        message: string
        reply_to_id?: string | null
        client_message_id?: string
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const senderId = callerCheck.callerId
      if (senderId === 'user' && authRes.role !== 'ui') {
        return Response.json({ error: "Agent token may not impersonate 'user'" }, { status: 403 })
      }

      const { res, senderRole } = db.db.transaction(() => {
        const res = db.postChannelMessage({
          senderId,
          channelId: body.channel,
          body: body.message,
          replyToId: body.reply_to_id ?? null,
          clientMessageId: body.client_message_id,
          allowMentionAll: authRes.role === 'ui',
        })
        const senderRole = res.deduplicated ? null : profile.snapshotMessageRole(res.message.id, res.message.channel_id!, senderId)
        return { res, senderRole }
      }).immediate()

      for (const d of res.deliveries) {
        events.emit(`inbox:${d.recipient_id}`)
        if (d.wake_required === 1) {
          void dispatcher.dispatchPending(d.recipient_id)
        }
      }
      notifyUiStateChanged()

      return Response.json({
        ok: true,
        message_id: res.message.id,
        channel: res.message.channel_id,
        sender_role: senderRole,
        mentions: res.mentions,
        deliveries: res.deliveries.map(d => ({
          recipient_id: d.recipient_id,
          wake_required: d.wake_required === 1,
          status: d.status,
        })),
      })
    },

    'POST /api/channels/read': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        channel: string
        limit?: number
        after_seq?: number
        before_seq?: number
        ack_returned?: boolean
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) {
        return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
      }
      const messages = db.readChannelHistory({
        callerId: callerCheck.callerId,
        channelId: body.channel,
        limit: body.limit,
        afterSeq: body.after_seq,
        beforeSeq: body.before_seq,
        ackReturnedForCaller: body.ack_returned !== false,
      })
      return Response.json({ ok: true, channel: body.channel, messages: profile.withSenderRoles(messages) })
    },

    'POST /api/ui/release-binding': async (req, _url, authRes) => {
      if (authRes.role !== 'ui') {
        return Response.json({ error: 'UI token required to release a binding' }, { status: 403 })
      }
      const body = await readJsonBody<{ agent_id?: string; binding_revision?: string }>(req)
      if (typeof body.agent_id !== 'string' || typeof body.binding_revision !== 'string') {
        return Response.json({ error: 'Agent ID and binding revision are required' }, { status: 400 })
      }
      const agentId = body.agent_id.trim().toLowerCase()
      const session = latestCurrentSession(agentId)
      if (!session?.session_token_hash ||
          bindingRevision(session) !== body.binding_revision ||
          getActiveAdapterSocket(agentId)) {
        return Response.json({ error: 'The binding has changed or the agent is connected. Refresh and try again.' }, { status: 409 })
      }

      db.db.query(`
        UPDATE agent_sessions SET is_current = 0, session_token_hash = NULL
        WHERE id = ?
      `).run(session.id)
      const token = agentSessionTokens.get(agentId)
      if (token) sessionTokens.delete(token)
      agentSessionTokens.delete(agentId)
      roster.clearPrivateAgyCredentials(agentId)
      notifyUiStateChanged()
      return Response.json({ ok: true })
    },

    'GET /api/ui/codex-registrations': (_req, _url, authRes) => {
      if (authRes.role !== 'ui') {
        return Response.json({ error: 'UI token required for Codex registration diagnostics' }, { status: 403 })
      }
      return Response.json({ registrations: registrationDiagnostics.listProvisionalCodexRegistrations() })
    },

    'GET /api/ui/state': (_req, url, authRes) => {
      if (authRes.role !== 'ui') {
        return Response.json({ error: 'UI token required for firehose view' }, { status: 403 })
      }
      const rawLimit = Number(url.searchParams.get('limit') ?? 120)
      const limit = Number.isFinite(rawLimit) ? Math.min(Math.max(Math.trunc(rawLimit), 1), 500) : 120
      const rawBefore = url.searchParams.get('before_seq')
      const beforeSeq =
        rawBefore !== null && rawBefore !== '' && Number.isFinite(Number(rawBefore)) ? Number(rawBefore) : undefined

      const agents = buildAgentRosterSummary(true)
      const chans = db.listChannels(false)
      const page = db.getRecentMessages(limit, beforeSeq)
      const uiRoles = profile.getMessageRoles(page.messages.map(m => m.id))
      const retired = db.retiredHandles()
      const enrichedMsgs = page.messages.map(m => {
        const delivs = db.db
          .query<{ recipient_id: string; status: string; last_error: string | null }, [string]>(
            'SELECT recipient_id, status, last_error FROM deliveries WHERE message_id = ?')
          .all(m.id)
          .filter(d => !retired.has(d.recipient_id))
        return { ...m, deliveries: delivs, sender_role: uiRoles.get(m.id) ?? null }
      })
      return Response.json({
        paused: dispatcher.paused,
        agents,
        channels: chans,
        channelRoles: profile.listAllRoles(),
        messages: enrichedMsgs,
        hasMoreMessages: page.hasMore,
        stuckDeliveries: db.getStuckDeliveries(),
        deliveryIssueCounts: db.getDeliveryIssueCounts(),
      })
    },

    'POST /api/ui/pause': async (req, _url, authRes) => {
      if (authRes.role !== 'ui') {
        return Response.json({ error: 'UI token required to toggle dispatcher pause state' }, { status: 403 })
      }
      const body = await readJsonBody<{ paused?: boolean }>(req)
      dispatcher.paused = Boolean(body.paused)
      notifyUiStateChanged()
      if (!dispatcher.paused) {
        dispatcher.wakeHeldForRecipient()
      }
      return Response.json({ ok: true, paused: dispatcher.paused })
    },
  }

  async function handleFanoutStatus(req: Request, url: URL, authRes: AuthResult): Promise<Response> {
    const body = req.method === 'POST' ? await readJsonBody<any>(req) : {}
    const fanoutId = String(url.searchParams.get('id') || body.fanout_id || '')
    if (!fanoutId) return Response.json({ error: 'Missing fanout_id' }, { status: 400 })
    const callerCheck = resolveCallerIdentity(
      req,
      body.caller_id ?? url.searchParams.get('caller_id') ?? undefined,
      authRes.role
    )
    if (!callerCheck.ok) {
      return Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })
    }
    const callerId = callerCheck.callerId
    const initialSnap = db.getFanoutStatus({ fanoutId, callerId, autoAck: false })
    if (authRes.role !== 'ui' && callerId !== 'user') {
      const isRecipient = initialSnap.deliveries.some(d => d.recipient_id === callerId)
      if (initialSnap.from !== callerId && !isRecipient) {
        return Response.json({ error: 'Access denied for fanout status' }, { status: 403 })
      }
    }
    const waitSec = Math.max(0, Math.min(Number(body.wait_seconds ?? 0), 110))
    const autoAck = body.auto_ack !== false

    if (waitSec > 0) {
      const deadline = Date.now() + waitSec * 1000
      while (Date.now() < deadline && !req.signal.aborted) {
        const s = db.getFanoutStatus({ fanoutId, callerId, autoAck: false })
        if (s.status === 'complete') break
        const rem = Math.max(50, deadline - Date.now())
        await new Promise<void>(resolve => {
          const t = setTimeout(() => {
            events.off(`fanout:${fanoutId}`, onEv)
            resolve()
          }, Math.min(rem, 1000))
          const onEv = () => {
            clearTimeout(t)
            resolve()
          }
          events.once(`fanout:${fanoutId}`, onEv)
        })
      }
    }

    const res = db.getFanoutStatus({ fanoutId, callerId, autoAck })
    if (autoAck) notifyUiStateChanged()
    return Response.json(res)
  }

  const server = Bun.serve<WsClientData>({
    hostname,
    port,
    async fetch(req, srv) {
      const actualPort = srv.port!
      const url = new URL(req.url)
      const path = url.pathname

      const hostOriginCheck = validateLoopbackHostAndOrigin(req, actualPort)
      if (!hostOriginCheck.ok) {
        return Response.json({ error: hostOriginCheck.reason }, { status: 403 })
      }

      if (path === '/ws') {
        const upgraded = srv.upgrade(req, {
          data: { id: randomUUID(), role: 'unauthenticated' },
        })
        if (upgraded) return undefined
        return Response.json({ error: 'WebSocket upgrade failed' }, { status: 400 })
      }

      if (path === '/api/health' && req.method === 'GET') {
        return Response.json({
          ok: true,
          product: 'turnbus',
          version: PKG_VERSION,
          instanceId,
          port: actualPort,
        })
      }

      const contentLength = Number(req.headers.get('content-length') ?? 0)
      if (contentLength > 512 * 1024) {
        return Response.json({ error: 'Payload Too Large (max 512 KiB)' }, { status: 413 })
      }

      if (path === '/' && req.method === 'GET') {
        const uiHtmlPath = join(__dirname, 'ui.html')
        const rawHtml = existsSync(uiHtmlPath) ? readFileSync(uiHtmlPath, 'utf-8') : '<h1>turnbus</h1>'
        return new Response(rawHtml, {
          headers: {
            'Content-Type': 'text/html; charset=utf-8',
            'Cache-Control': 'no-store',
            'Content-Security-Policy': [
              "default-src 'self'",
              "script-src 'self' 'unsafe-inline'",
              "style-src 'self' 'unsafe-inline'",
              "img-src 'self' data:",
              `connect-src 'self' ws://${req.headers.get('host')}`,
              "frame-ancestors 'none'",
              "base-uri 'none'",
              "form-action 'none'",
              "object-src 'none'",
            ].join('; '),
            'X-Frame-Options': 'DENY',
            'X-Content-Type-Options': 'nosniff',
            'Referrer-Policy': 'no-referrer',
          },
        })
      }

      const authRes = authenticateRequest(req, auth, actualPort)
      if (!authRes.ok) {
        return Response.json({ error: authRes.reason ?? 'Unauthorized' }, { status: 401 })
      }

      try {
        const handler = routes[`${req.method} ${path}`]
        if (handler) {
          return await handler(req, url, authRes)
        }
        return Response.json({ error: `Not found: ${path}` }, { status: 404 })
      } catch (err: any) {
        const status = typeof err?.status === 'number' ? err.status : 400
        return Response.json({ error: err?.message ?? String(err) }, { status })
      }
    },

    websocket: {
      maxPayloadLength: 1024 * 1024,
      idleTimeout: 120,
      open(ws) {
        if (unauthSockets.size >= 32) {
          ws.close(1008, 'Too many unauthenticated sockets')
          return
        }
        unauthSockets.add(ws)
        ws.data.authTimer = setTimeout(() => {
          if (ws.data.role === 'unauthenticated') {
            try {
              ws.close(1008, 'Authentication timeout')
            } catch {}
          }
        }, 5000)
      },
      message(ws, raw) {
        let msg: any
        try {
          msg = JSON.parse(typeof raw === 'string' ? raw : Buffer.from(raw).toString('utf-8'))
        } catch {
          ws.close(1008, 'Malformed JSON')
          return
        }

        if (msg.type === 'auth_ui') {
          if (!safeTokenEquals(msg.token, auth.uiToken)) {
            ws.close(1008, 'Invalid UI token')
            return
          }
          if (ws.data.authTimer) clearTimeout(ws.data.authTimer)
          unauthSockets.delete(ws)
          ws.data.role = 'ui'
          uiSockets.add(ws)
          ws.send(JSON.stringify({ type: 'auth_ok', role: 'ui' }))
          return
        }

        if (msg.type === 'auth_adapter') {
          if (!safeTokenEquals(msg.token, auth.agentToken)) {
            ws.close(1008, 'Invalid agent token')
            return
          }
          let agentId = String(msg.agentId ?? '').trim().toLowerCase()
          const isBound = agentId ? hasActiveBoundSession(agentId) : false
          if (msg.sessionToken && typeof msg.sessionToken === 'string') {
            const bound = verifySessionToken(msg.sessionToken)
            if (!bound || (agentId && agentId !== bound.agentId)) {
              ws.close(1008, 'Invalid adapter sessionToken')
              return
            }
            agentId = bound.agentId
          } else if (isBound || (agentId && handleHasSessionToken(agentId))) {
            ws.close(1008, `Session token required for agent '${agentId}'`)
            return
          }
          if (!agentId || agentId === 'user') {
            ws.close(1008, 'Invalid adapter agentId')
            return
          }
          if (ws.data.authTimer) clearTimeout(ws.data.authTimer)
          unauthSockets.delete(ws)
          let wsChannelCapable = Boolean(msg.channelCapable)
          const currentSess = db.getCurrentSession(agentId)
          if (currentSess?.pid) {
            const liveCmdline = readProcCmdline(currentSess.pid, options.procRoot)
            if (liveCmdline !== null) {
              wsChannelCapable = hasClaudeChannelServerFlag(liveCmdline, 'turnbus')
            }
          }
          // Re-authenticating as a different handle must not leave this socket registered under the old one.
          if (ws.data.role === 'adapter' && ws.data.agentId && ws.data.agentId !== agentId) {
            const oldSet = adapterSockets.get(ws.data.agentId)
            oldSet?.delete(ws)
            if (oldSet && oldSet.size === 0) adapterSockets.delete(ws.data.agentId)
          }
          const priorSockets = Array.from(adapterSockets.get(agentId) ?? [])
          const hadAdapter = priorSockets.length > 0
          const hadChannelCapableAdapter = priorSockets.some(s => s.data?.channelCapable)
          ws.data.role = 'adapter'
          ws.data.agentId = agentId
          ws.data.sessionId = msg.sessionId ? String(msg.sessionId) : undefined
          ws.data.connectionEpoch = msg.connectionEpoch ? String(msg.connectionEpoch) : undefined
          ws.data.channelCapable = wsChannelCapable

          let sockSet = adapterSockets.get(agentId)
          if (!sockSet) {
            sockSet = new Set()
            adapterSockets.set(agentId, sockSet)
          }
          sockSet.add(ws)
          ws.send(JSON.stringify({ type: 'auth_ok', role: 'adapter', agentId }))
          notifyUiStateChanged()
          // The MCP server re-sends auth_adapter after every heartbeat; only the first adapter, or one that newly
          // makes the agent channel-capable, is news.
          if (!hadAdapter || (wsChannelCapable && !hadChannelCapableAdapter)) dispatcher.wakeHeldForRecipient(agentId)
          return
        }

        if (ws.data.role === 'adapter' && msg.type === 'claude_channel_ack' && typeof msg.requestId === 'string') {
          const pending = pendingWsPushAcks.get(msg.requestId)
          if (pending && pending.ws === ws) {
            clearTimeout(pending.timer)
            pendingWsPushAcks.delete(msg.requestId)
            pending.resolve({
              sent: true,
              ackedByAdapter: Boolean(msg.ok),
              error: msg.error ? String(msg.error) : undefined,
            })
          }
          return
        }
      },
      close(ws) {
        if (ws.data.authTimer) clearTimeout(ws.data.authTimer)
        unauthSockets.delete(ws)
        if (ws.data.role === 'ui') {
          uiSockets.delete(ws)
        } else if (ws.data.role === 'adapter' && ws.data.agentId) {
          const sockSet = adapterSockets.get(ws.data.agentId)
          if (sockSet) {
            sockSet.delete(ws)
            if (sockSet.size === 0) adapterSockets.delete(ws.data.agentId)
            notifyUiStateChanged()
          }
        }
      },
    },
  })

  return {
    port: server.port!,
    instanceId,
    db,
    roster,
    dispatcher,
    auth,
    async stop() {
      stopping = true
      if (reconcileTimer) clearInterval(reconcileTimer)
      for (const ws of unauthSockets) {
        if (ws.data?.authTimer) clearTimeout(ws.data.authTimer)
      }
      unauthSockets.clear()
      for (const [, p] of pendingWsPushAcks) {
        clearTimeout(p.timer)
        // The frame was already written to the adapter socket, so the recipient may have received it. Report it as
        // sent-but-unconfirmed (becomes 'unknown') rather than unsent, which would requeue and double-deliver.
        p.resolve({ sent: true, ackedByAdapter: false, error: 'Daemon shut down before the adapter acknowledged the notification' })
      }
      pendingWsPushAcks.clear()
      if (inFlightReconcile) {
        await inFlightReconcile.catch(() => {})
      }
      await dispatcher.shutdown()
      server.stop(true)
      db.close()
    },
  }
}

if (import.meta.main) {
  const stateDir = ensureStateDir(getDefaultStateDir())
  const lockPath = join(stateDir, 'daemon.lock')
  if (existsSync(lockPath)) {
    try {
      // "<pid>:<starttime>" — the start time tells a live daemon apart from an unrelated process that reused the pid.
      const [rawPid, recordedStart] = readFileSync(lockPath, 'utf-8').trim().split(':')
      const oldPid = Number(rawPid)
      if (oldPid > 1 && oldPid !== process.pid) {
        process.kill(oldPid, 0)
        const liveStart = readProcStat(oldPid)?.starttime ?? null
        if (!recordedStart || !liveStart || liveStart === recordedStart) {
          console.error(`[turnbus] daemon already running (pid=${oldPid})`)
          process.exit(0)
        }
      }
    } catch {}
    try {
      unlinkSync(lockPath)
    } catch {}
  }
  writeFileSync(lockPath, `${process.pid}:${readProcStat(process.pid)?.starttime ?? ''}\n`, { mode: 0o600 })

  const daemon = startTurnBusDaemon()
  console.error(`[turnbus] daemon listening on http://127.0.0.1:${daemon.port} (instance=${daemon.instanceId})`)

  const cleanup = async () => {
    try {
      unlinkSync(lockPath)
    } catch {}
    await daemon.stop()
    process.exit(0)
  }
  process.on('SIGINT', cleanup)
  process.on('SIGTERM', cleanup)
}
