import { AgentSessionRecord, AttemptOutcome, ClaimedDelivery, TurnBusDB } from './db.ts'
import { ProfileStore } from './profile.ts'
import { canonicalizePath, RosterManager } from './roster.ts'
import { AgyCommandRunner, deliverToAgyConversation } from './adapters/agy.ts'
import { ClaudeAdapterSender, deliverToClaudeChannel, type PushMessage } from './adapters/claude.ts'
import {
  closeCodexControlConnections,
  CodexRpcCaller,
  deliverToCodexThread,
  DiscoveredCodexThread,
  discoverLoadedCodexThreads,
} from './adapters/codex.ts'

export interface PushDispatcherDeps {
  db: TurnBusDB
  roster: RosterManager
  sendViaClaudeAdapterWs: ClaudeAdapterSender
  codexRpc?: CodexRpcCaller
  agyRunner?: AgyCommandRunner
  maxWakesPerMinute?: number
  maxAgentReplyDepth?: number
  hasLiveConnection?: (agentId: string) => boolean
  onDeliveryStateChange?: (deliveryId: number, messageId: string, recipientId: string, status: string) => void
  onHoldTransition?: (deliveryId: number, recipientId: string, reason: string) => void
}

const HOLD_STAGES = new Set([
  'claude_channel_unavailable',
  'missing_agy_credentials',
  'thread_not_loaded',
  'thread_not_loaded_after_steer',
  'blocked_on_approval_or_input',
])
const HOLD_RETRY_DELAYS_MS = [15_000, 30_000, 60_000, 120_000, 300_000]
const HOLD_TRANSITION_REASONS = new Set([
  'codex_unbound',
  'claude_channel_unavailable',
  'missing_agy_credentials',
  'agy_session_inactive',
  'agy_credential_session_mismatch',
])
const HOLD_FALLBACK_MS = 30 * 60_000
const AGY_LS_UNREACHABLE = /\b(dial tcp|Unavailable|ECONNREFUSED|connection refused)\b|\b(?:LS|language server)\b.{0,60}\bunreachable\b|\bunreachable\b.{0,60}\b(?:LS|language server)\b/i

export class PushDispatcher {
  private readonly deps: PushDispatcherDeps
  private readonly profile: ProfileStore
  private readonly activeRecipientLocks = new Set<string>()
  private readonly pendingHeldWakes = new Set<string>()
  private readonly recipientWakeHistory = new Map<string, number[]>()
  private readonly inFlightTasks = new Set<Promise<unknown>>()
  private inFlightCodexReconcile: Promise<void> | null = null
  private acceptingNewWork = true
  public paused = false

  constructor(deps: PushDispatcherDeps) {
    this.deps = deps
    this.profile = new ProfileStore(deps.db.db)
  }

  async shutdown(): Promise<void> {
    this.acceptingNewWork = false
    if (this.inFlightTasks.size > 0) {
      await Promise.allSettled(Array.from(this.inFlightTasks))
    }
    if (!this.deps.codexRpc) {
      closeCodexControlConnections()
    }
  }

  private trackTask<T>(promise: Promise<T>): Promise<T> {
    this.inFlightTasks.add(promise)
    return promise.finally(() => {
      this.inFlightTasks.delete(promise)
    })
  }

  private exceedsAgentReplyChainDepth(messageId: string): boolean {
    const maxDepth = this.deps.maxAgentReplyDepth ?? 10
    let currentId: string | null = messageId
    let depth = 0
    const seen = new Set<string>()
    while (currentId && !seen.has(currentId)) {
      seen.add(currentId)
      const row = this.deps.db.db
        .query(`SELECT sender_id, reply_to_id FROM messages WHERE id = ? LIMIT 1`)
        .get(currentId) as { sender_id: string; reply_to_id: string | null } | null
      if (!row || row.sender_id === 'user') return false
      depth++
      if (depth > maxDepth) return true
      currentId = row.reply_to_id
    }
    return false
  }

  private hasWakeBudget(recipientId: string): boolean {
    const maxWakes = this.deps.maxWakesPerMinute ?? 15
    const cutoff = Date.now() - 60_000
    const prev = (this.recipientWakeHistory.get(recipientId) ?? []).filter(ts => ts > cutoff)
    this.recipientWakeHistory.set(recipientId, prev)
    return prev.length < maxWakes
  }

  private recordWake(recipientId: string): void {
    const now = Date.now()
    const cutoff = now - 60_000
    const prev = (this.recipientWakeHistory.get(recipientId) ?? []).filter(ts => ts > cutoff)
    prev.push(now)
    this.recipientWakeHistory.set(recipientId, prev)
  }

  private isCodexThreadActivelyOwnedByOther(threadId: string, selfAgentId?: string | null): boolean {
    const owners = this.deps.db.db
      .query(`SELECT * FROM agent_sessions WHERE native_session_id = ? AND is_current = 1`)
      .all(threadId) as Array<import('./db.ts').AgentSessionRecord>
    const selfLower = selfAgentId?.toLowerCase() ?? null
    for (const owner of owners) {
      if (selfLower && owner.agent_id === selfLower) continue
      // A named handle keeps its thread after its MCP process exits: the app-server still runs the thread and push
      // still reaches it. Only a generated stand-in gives its thread up.
      if (!this.deps.db.isGeneratedHandle(owner.agent_id) || this.deps.roster.isSessionActive(owner)) return true
    }
    return false
  }

  private findUnclaimedCodexThreadForWorkspace(
    threads: DiscoveredCodexThread[],
    workspaceCwd: string,
    selfAgentId?: string | null
  ): DiscoveredCodexThread | null {
    const canonWs = canonicalizePath(workspaceCwd)
    if (!canonWs) return null

    const exactMatches = threads.filter(t => {
      const canonThreadCwd = canonicalizePath(t.cwd)
      if (!canonThreadCwd || canonThreadCwd !== canonWs) return false
      return !this.isCodexThreadActivelyOwnedByOther(t.threadId, selfAgentId)
    })

    // Strict 1:1 elimination on the exact workspace: never guess when multiple unclaimed threads match
    return exactMatches.length === 1 ? exactMatches[0] : null
  }

  private isLiveUnboundCodexAgent(agentId: string): boolean {
    const sess = this.deps.db.getCurrentSession(agentId)
    if (sess && this.deps.roster.isSessionActive(sess)) return sess.native_session_id.startsWith('pid:')
    return this.deps.hasLiveConnection?.(agentId) === true
  }

  async claimUnboundCodexThread(
    workspaceCwd: string | null | undefined,
    selfAgentId?: string | null
  ): Promise<DiscoveredCodexThread | null> {
    if (!this.acceptingNewWork || !workspaceCwd) return null
    const canonWs = canonicalizePath(workspaceCwd)
    if (!canonWs) return null

    // Count other currently unbound codex agents sharing this exact workspace
    const otherUnboundInWs = this.deps.db
      .listAgents()
      .filter(a => {
        if (a.tool !== 'codex' || !a.workspace) return false
        if (selfAgentId && a.id === selfAgentId.toLowerCase()) return false
        const aWs = canonicalizePath(a.workspace)
        if (!aWs || aWs !== canonWs) return false
        return this.isLiveUnboundCodexAgent(a.id)
      })
    if (otherUnboundInWs.length > 0) return null

    let threads: DiscoveredCodexThread[] = []
    try {
      threads = await discoverLoadedCodexThreads({ rpc: this.deps.codexRpc })
    } catch {
      return null
    }
    if (!this.acceptingNewWork) return null
    return this.findUnclaimedCodexThreadForWorkspace(threads, canonWs, selfAgentId)
  }

  async reconcileCodexBindings(): Promise<void> {
    if (!this.acceptingNewWork) return
    if (this.inFlightCodexReconcile) return this.inFlightCodexReconcile
    let pending!: Promise<void>
    pending = this.trackTask(this.reconcileCodexBindingsImpl()).finally(() => {
      if (this.inFlightCodexReconcile === pending) this.inFlightCodexReconcile = null
    })
    this.inFlightCodexReconcile = pending
    return pending
  }

  private async reconcileCodexBindingsImpl(): Promise<void> {
    let threads = []
    try {
      threads = await discoverLoadedCodexThreads({ rpc: this.deps.codexRpc })
    } catch {
      return
    }
    if (!this.acceptingNewWork) return
    // Never probe MCP server status or reload MCP config from background discovery: in Codex each status probe
    // cold-starts every configured MCP server for that thread, which spawns short-lived turnbus processes.

    const codexAgents = this.deps.db.listAgents().filter(a => a.tool === 'codex')
    for (const agent of codexAgents) {
      if (!this.acceptingNewWork) return
      try {
        const currentSess = this.deps.db.getCurrentSession(agent.id)
        if (currentSess) {
          const matchedLoaded = threads.find(t => t.threadId === currentSess.native_session_id)
          if (matchedLoaded) {
            this.deps.db.bindAgentSession({
              agentId: agent.id,
              endpointKey: matchedLoaded.endpointKey,
              nativeSessionId: matchedLoaded.threadId,
              workspace: matchedLoaded.cwd || agent.workspace,
              nativeStatus: matchedLoaded.statusType,
              capabilities: {
                push: 'codex_control',
                activeFlags: matchedLoaded.activeFlags,
              },
            })
            continue
          }
        }

        if (agent.workspace && this.isLiveUnboundCodexAgent(agent.id)) {
          const canonWs = canonicalizePath(agent.workspace)
          if (!canonWs) continue
          const unboundInSameWs = codexAgents.filter(other => {
            if (!other.workspace) return false
            const oWs = canonicalizePath(other.workspace)
            if (!oWs || oWs !== canonWs) return false
            return this.isLiveUnboundCodexAgent(other.id)
          })
          if (unboundInSameWs.length !== 1) continue

          const matched = this.findUnclaimedCodexThreadForWorkspace(threads, canonWs, agent.id)
          if (matched) {
            const cur = this.deps.db.getCurrentSession(agent.id)
            const binding = this.deps.db.bindAgentSession({
              agentId: agent.id,
              endpointKey: matched.endpointKey,
              nativeSessionId: matched.threadId,
              workspace: matched.cwd || agent.workspace,
              pid: cur?.pid,
              processStartedAt: cur?.process_started_at,
              nativeStatus: matched.statusType,
              capabilities: {
                push: 'codex_control',
                activeFlags: matched.activeFlags,
              },
              allowRebind: Boolean(cur && cur.native_session_id.startsWith('pid:')),
              sessionTokenHash: cur?.session_token_hash,
              connectionEpoch: cur?.connection_epoch,
            })
            if (binding.ok) this.wakeHeldForRecipient(agent.id)
          }
        }
      } catch {}
    }
  }

  wakeHeldForRecipient(recipientId?: string): void {
    if (!this.acceptingNewWork) return
    const target = recipientId?.toLowerCase()
    for (const active of this.activeRecipientLocks) {
      if (target === undefined || target === active) this.pendingHeldWakes.add(active)
    }
    this.deps.db.wakeHeldDeliveries(target)
    void this.dispatchPending(target)
  }

  async dispatchPending(recipientId?: string): Promise<number> {
    if (!this.acceptingNewWork || this.paused) return 0
    return this.trackTask(this.dispatchPendingImpl(recipientId))
  }

  private async dispatchPendingImpl(recipientId?: string): Promise<number> {
    if (!this.acceptingNewWork || this.paused) return 0
    const targets = recipientId
      ? [recipientId.toLowerCase()]
      : this.deps.db
          .listAgents()
          .filter(a => a.tool !== 'user')
          .map(a => a.id)

    let processedCount = 0
    await Promise.all(
      targets.map(async target => {
        if (!this.acceptingNewWork || this.paused || this.activeRecipientLocks.has(target)) return
        this.activeRecipientLocks.add(target)
        try {
          for (let step = 0; step < 5; step++) {
            if (!this.acceptingNewWork || this.paused) break
            const claimed = this.deps.db.claimDeliveriesForDispatch({
              recipientId: target,
              limit: 1,
              route: 'native_push',
            })
            if (claimed.length === 0) break
            await this.dispatchOne(claimed[0])
            processedCount++
            if (this.pendingHeldWakes.delete(target)) this.deps.db.wakeHeldDeliveries(target)
          }
        } finally {
          this.activeRecipientLocks.delete(target)
        }
      })
    )
    return processedCount
  }

  private holdInInbox(
    item: ClaimedDelivery,
    stage: string,
    error?: string,
    disableWake = false
  ): void {
    const delay = HOLD_TRANSITION_REASONS.has(stage)
      ? HOLD_FALLBACK_MS
      : HOLD_RETRY_DELAYS_MS[Math.min(item.delivery.hold_count, HOLD_RETRY_DELAYS_MS.length - 1)]
    const updated = this.deps.db.completeDeliveryAttempt({
      deliveryId: item.delivery.id,
      claimToken: item.claimToken,
      outcome: 'definitely_not_accepted',
      stage,
      error: error ?? null,
      retryDelayMs: stage === 'session_superseded_before_send' ? 0 : delay,
      holdInInbox: true,
      disableWake,
    })
    if (updated?.status === 'queued' && updated.hold_reason === stage && item.delivery.hold_reason !== stage) {
      this.deps.onHoldTransition?.(item.delivery.id, item.delivery.recipient_id, stage)
      this.deps.onDeliveryStateChange?.(item.delivery.id, item.message.id, item.delivery.recipient_id, updated.status)
    }
  }

  private finishAttempt(
    item: ClaimedDelivery,
    recipientId: string,
    res: {
      outcome: Exclude<AttemptOutcome, 'in_progress'>
      stage: string
      receipt?: Record<string, unknown>
      error?: string
    }
  ): void {
    if (res.outcome === 'definitely_not_accepted' && HOLD_STAGES.has(res.stage)) {
      this.holdInInbox(item, res.stage, res.error)
      return
    }
    if (res.outcome === 'accepted' || res.outcome === 'unknown') {
      this.recordWake(recipientId)
    }
    const updated = this.deps.db.completeDeliveryAttempt({
      deliveryId: item.delivery.id,
      claimToken: item.claimToken,
      outcome: res.outcome,
      stage: res.stage,
      nativeReceipt: res.receipt,
      error: res.error ?? null,
      retryDelayMs: res.outcome === 'definitely_not_accepted' ? 15_000 : null,
    })
    this.deps.onDeliveryStateChange?.(
      item.delivery.id,
      item.message.id,
      recipientId,
      updated?.status ?? (res.outcome === 'accepted' ? 'pushed' : res.outcome === 'unknown' ? 'unknown' : 'queued')
    )
  }

  private async dispatchOne(item: ClaimedDelivery): Promise<void> {
    if (this.paused) {
      this.holdInInbox(item, 'dispatcher_paused', 'Push dispatcher is paused; message held in inbox')
      return
    }

    const agent = this.deps.db.getAgent(item.delivery.recipient_id)
    if (!agent || agent.tool === 'user') {
      this.holdInInbox(item, 'no_push_for_user', undefined, true)
      return
    }

    if (this.exceedsAgentReplyChainDepth(item.message.id)) {
      this.holdInInbox(
        item,
        'agent_chain_depth_exceeded',
        `Agent-only reply chain depth exceeded max (${this.deps.maxAgentReplyDepth ?? 10}); held in inbox`,
        true
      )
      return
    }

    if (!this.hasWakeBudget(agent.id)) {
      this.holdInInbox(
        item,
        'wake_rate_limited',
        `Wake rate limit exceeded for '${agent.id}' (>${this.deps.maxWakesPerMinute ?? 15} wakes/min); held in inbox`
      )
      return
    }

    const senderRole = item.message.channel_id
      ? (this.profile.getMessageRoles([item.message.id]).get(item.message.id) ?? null)
      : null
    const pushMessage: PushMessage = senderRole ? { ...item.message, sender_role: senderRole } : item.message

    if (agent.tool === 'claude') {
      this.deps.db.checkpointAttemptStage({ claimToken: item.claimToken, stage: 'claude_sending' })
      const res = await deliverToClaudeChannel({
        recipientId: agent.id,
        message: pushMessage,
        sendViaAdapterWs: this.deps.sendViaClaudeAdapterWs,
      })
      this.finishAttempt(item, agent.id, res)
      return
    }

    if (agent.tool === 'codex') {
      const latestSession = this.deps.db.getCurrentSession(agent.id)
      if (
        item.session &&
        (!latestSession ||
          latestSession.id !== item.session.id ||
          latestSession.native_session_id !== item.session.native_session_id ||
          latestSession.generation !== item.session.generation)
      ) {
        this.holdInInbox(
          item,
          'session_superseded_before_send',
          `Codex agent '${agent.id}' rebound to a newer session before send started`
        )
        return
      }

      let session = latestSession ?? item.session
      if (!session) {
        await this.reconcileCodexBindings()
        session = this.deps.db.getCurrentSession(agent.id)
      }
      if (!session || !session.native_session_id || session.native_session_id.startsWith('pid:')) {
        this.holdInInbox(
          item,
          'codex_unbound',
          `Codex agent '${agent.id}' has no bound loaded thread; message held in durable inbox`
        )
        return
      }

      const res = await deliverToCodexThread({
        threadId: session.native_session_id,
        message: pushMessage,
        nativeClientMessageId: item.nativeClientMessageId,
        rpc: this.deps.codexRpc,
        onStageCheckpoint: (stage, receipt) => {
          this.deps.db.checkpointAttemptStage({
            claimToken: item.claimToken,
            stage,
            nativeReceipt: receipt,
          })
        },
      })
      this.finishAttempt(item, agent.id, res)
      return
    }

    if (agent.tool === 'agy') {
      const latestSession: AgentSessionRecord | null = this.deps.db.getLatestCurrentSession(agent.id)
      const currentSession = this.deps.db.getCurrentSession(agent.id)
      const creds = this.deps.roster.getPrivateAgyCredentials(agent.id)
      if (
        latestSession?.pid &&
        latestSession.process_started_at &&
        !this.deps.roster.isProcessAlive(latestSession.pid, latestSession.process_started_at)
      ) {
        if (creds && this.deps.roster.getPrivateAgyCredentials(agent.id) === creds) {
          this.deps.roster.clearPrivateAgyCredentials(agent.id)
        }
        this.holdInInbox(
          item,
          'agy_session_inactive',
          `Antigravity process for '${agent.id}' is no longer running; credentials cleared and message held in inbox`
        )
        return
      }
      if (latestSession && (!currentSession || !this.deps.roster.isSessionActive(currentSession))) {
        this.holdInInbox(
          item,
          'agy_session_inactive',
          `Antigravity agent '${agent.id}' has no active bound session; message held in durable inbox`
        )
        return
      }
      if (
        currentSession?.native_session_id &&
        creds?.conversationId &&
        creds.conversationId !== currentSession.native_session_id
      ) {
        this.holdInInbox(
          item,
          'agy_credential_session_mismatch',
          `Antigravity credentials conversationId (${creds.conversationId}) does not match bound session (${currentSession.native_session_id})`
        )
        return
      }
      if (creds) this.deps.db.checkpointAttemptStage({ claimToken: item.claimToken, stage: 'agentapi_sending' })
      const res = await deliverToAgyConversation({
        creds,
        message: pushMessage,
        runner: this.deps.agyRunner,
      })
      if (creds && res.outcome === 'definitely_not_accepted' && AGY_LS_UNREACHABLE.test(res.error ?? '')) {
        if (this.deps.roster.getPrivateAgyCredentials(agent.id) === creds) {
          this.deps.roster.clearPrivateAgyCredentials(agent.id)
        }
        this.holdInInbox(item, 'missing_agy_credentials', res.error)
        return
      }
      this.finishAttempt(item, agent.id, res)
    }
  }
}
