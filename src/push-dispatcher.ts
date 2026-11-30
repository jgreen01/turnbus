import { AttemptOutcome, ClaimedDelivery, TurnBusDB } from './db.ts'
import { canonicalizePath, isSameOrSubpath, RosterManager } from './roster.ts'
import { AgyCommandRunner, deliverToAgyConversation } from './adapters/agy.ts'
import { ClaudeAdapterSender, deliverToClaudeChannel } from './adapters/claude.ts'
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
  onDeliveryStateChange?: (deliveryId: number, messageId: string, recipientId: string, status: string) => void
}

const HOLD_STAGES = new Set([
  'claude_channel_unavailable',
  'missing_agy_credentials',
  'thread_not_loaded',
  'thread_not_loaded_after_steer',
  'blocked_on_approval_or_input',
])

export class PushDispatcher {
  private readonly deps: PushDispatcherDeps
  private readonly activeRecipientLocks = new Set<string>()
  private readonly recipientWakeHistory = new Map<string, number[]>()
  private readonly inFlightTasks = new Set<Promise<unknown>>()
  private lastCodexMcpReloadAt = 0
  private stopped = false
  public paused = false

  constructor(deps: PushDispatcherDeps) {
    this.deps = deps
  }

  async shutdown(): Promise<void> {
    this.stopped = true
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
      if (this.deps.roster.isSessionActive(owner)) return true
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

    const matching = threads.filter(t => {
      const canonThreadCwd = canonicalizePath(t.cwd)
      if (!canonThreadCwd) return false
      const rel = isSameOrSubpath(canonThreadCwd, canonWs).match || isSameOrSubpath(canonWs, canonThreadCwd).match
      if (!rel) return false
      return !this.isCodexThreadActivelyOwnedByOther(t.threadId, selfAgentId)
    })

    if (matching.length === 0) return null
    const exactMatches = matching.filter(t => canonicalizePath(t.cwd) === canonWs)
    const candidates = exactMatches.length > 0 ? exactMatches : matching
    // Strict 1:1 elimination: never guess when multiple unclaimed threads match
    return candidates.length === 1 ? candidates[0] : null
  }

  private hasRealActiveCodexSession(agentId: string): boolean {
    const sess = this.deps.db.getCurrentSession(agentId)
    if (!this.deps.roster.isSessionActive(sess)) return false
    return !sess!.native_session_id.startsWith('pid:')
  }

  async claimUnboundCodexThread(
    workspaceCwd: string | null | undefined,
    selfAgentId?: string | null
  ): Promise<DiscoveredCodexThread | null> {
    if (this.stopped || !workspaceCwd) return null
    const canonWs = canonicalizePath(workspaceCwd)
    if (!canonWs) return null

    // Count other currently unbound codex agents sharing this exact workspace
    const otherUnboundInWs = this.deps.db
      .listAgents()
      .filter(a => {
        if (a.tool !== 'codex' || !a.workspace) return false
        if (selfAgentId && a.id === selfAgentId.toLowerCase()) return false
        const aWs = canonicalizePath(a.workspace)
        if (!aWs || !(isSameOrSubpath(aWs, canonWs).match || isSameOrSubpath(canonWs, aWs).match)) return false
        return !this.hasRealActiveCodexSession(a.id)
      })
    if (otherUnboundInWs.length > 0) return null

    let threads: DiscoveredCodexThread[] = []
    try {
      threads = await discoverLoadedCodexThreads({ rpc: this.deps.codexRpc })
    } catch {
      return null
    }
    if (this.stopped) return null
    return this.findUnclaimedCodexThreadForWorkspace(threads, canonWs, selfAgentId)
  }

  async reconcileCodexBindings(): Promise<void> {
    if (this.stopped) return
    return this.trackTask(this.reconcileCodexBindingsImpl())
  }

  private async reconcileCodexBindingsImpl(): Promise<void> {
    let threads = []
    try {
      threads = await discoverLoadedCodexThreads({ rpc: this.deps.codexRpc })
    } catch {
      return
    }
    if (this.stopped) return

    if (!this.deps.codexRpc && threads.length > 0 && Date.now() - this.lastCodexMcpReloadAt > 60_000) {
      try {
        const { codexControlRpc } = await import('./adapters/codex.ts')
        let needsReload = false
        for (const t of threads) {
          if (this.stopped) return
          const st = await codexControlRpc('mcpServerStatus/list', { threadId: t.threadId }, { timeoutMs: 2500 })
          const servers = Array.isArray(st?.result?.data) ? st.result.data : []
          const busEntry = servers.find((s: any) => s?.name === 'turnbus')
          if (busEntry && busEntry.runtimeStatus === null) {
            needsReload = true
            break
          }
        }
        if (needsReload && !this.stopped) {
          this.lastCodexMcpReloadAt = Date.now()
          await codexControlRpc('config/mcpServer/reload', {}, { timeoutMs: 5000 })
        }
      } catch {}
    }
    if (this.stopped) return

    const codexAgents = this.deps.db.listAgents().filter(a => a.tool === 'codex')
    for (const agent of codexAgents) {
      if (this.stopped) return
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

        if (agent.workspace) {
          const canonWs = canonicalizePath(agent.workspace)
          if (!canonWs) continue
          const unboundInSameWs = codexAgents.filter(other => {
            if (!other.workspace) return false
            const oWs = canonicalizePath(other.workspace)
            if (!oWs || !(isSameOrSubpath(oWs, canonWs).match || isSameOrSubpath(canonWs, oWs).match)) return false
            return !this.hasRealActiveCodexSession(other.id)
          })
          if (unboundInSameWs.length !== 1) continue

          const matched = this.findUnclaimedCodexThreadForWorkspace(threads, canonWs, agent.id)
          if (matched) {
            const cur = this.deps.db.getCurrentSession(agent.id)
            this.deps.db.bindAgentSession({
              agentId: agent.id,
              endpointKey: matched.endpointKey,
              nativeSessionId: matched.threadId,
              workspace: matched.cwd || agent.workspace,
              nativeStatus: matched.statusType,
              capabilities: {
                push: 'codex_control',
                activeFlags: matched.activeFlags,
              },
              allowRebind: Boolean(cur && cur.native_session_id.startsWith('pid:')),
            })
          }
        }
      } catch {}
    }
  }

  async dispatchPending(recipientId?: string): Promise<number> {
    if (this.stopped || this.paused) return 0
    return this.trackTask(this.dispatchPendingImpl(recipientId))
  }

  private async dispatchPendingImpl(recipientId?: string): Promise<number> {
    if (this.stopped || this.paused) return 0
    const targets = recipientId
      ? [recipientId.toLowerCase()]
      : this.deps.db
          .listAgents()
          .filter(a => a.tool !== 'user')
          .map(a => a.id)

    let processedCount = 0
    await Promise.all(
      targets.map(async target => {
        if (this.stopped || this.paused || this.activeRecipientLocks.has(target)) return
        this.activeRecipientLocks.add(target)
        try {
          for (let step = 0; step < 5; step++) {
            if (this.stopped || this.paused) break
            const claimed = this.deps.db.claimDeliveriesForDispatch({
              recipientId: target,
              limit: 1,
              route: 'native_push',
            })
            if (claimed.length === 0) break
            await this.dispatchOne(claimed[0])
            processedCount++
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
    retryDelayMs: number,
    error?: string,
    disableWake = false
  ): void {
    if (this.stopped) return
    this.deps.db.completeDeliveryAttempt({
      deliveryId: item.delivery.id,
      claimToken: item.claimToken,
      outcome: 'definitely_not_accepted',
      stage,
      error: error ?? null,
      retryDelayMs,
      holdInInbox: true,
      disableWake,
    })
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
    if (this.stopped) return
    const isHoldStage = res.outcome === 'definitely_not_accepted' && HOLD_STAGES.has(res.stage)
    if (!isHoldStage) {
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
      holdInInbox: isHoldStage,
    })
    this.deps.onDeliveryStateChange?.(
      item.delivery.id,
      item.message.id,
      recipientId,
      updated?.status ?? (res.outcome === 'accepted' ? 'pushed' : res.outcome === 'unknown' ? 'unknown' : 'queued')
    )
  }

  private async dispatchOne(item: ClaimedDelivery): Promise<void> {
    if (this.stopped) return
    if (this.paused) {
      this.holdInInbox(item, 'dispatcher_paused', 15_000, 'Push dispatcher is paused; message held in inbox')
      return
    }

    const agent = this.deps.db.getAgent(item.delivery.recipient_id)
    if (!agent || agent.tool === 'user') {
      this.holdInInbox(item, 'no_push_for_user', 60_000, undefined, true)
      return
    }

    if (this.exceedsAgentReplyChainDepth(item.message.id)) {
      this.holdInInbox(
        item,
        'agent_chain_depth_exceeded',
        60_000,
        `Agent-only reply chain depth exceeded max (${this.deps.maxAgentReplyDepth ?? 10}); held in inbox`,
        true
      )
      return
    }

    if (!this.hasWakeBudget(agent.id)) {
      this.holdInInbox(
        item,
        'wake_rate_limited',
        30_000,
        `Wake rate limit exceeded for '${agent.id}' (>${this.deps.maxWakesPerMinute ?? 15} wakes/min); held in inbox`
      )
      return
    }

    if (agent.tool === 'claude') {
      const res = await deliverToClaudeChannel({
        recipientId: agent.id,
        message: item.message,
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
          0,
          `Codex agent '${agent.id}' rebound to a newer session before send started`
        )
        return
      }

      let session = latestSession ?? item.session
      if (!session) {
        await this.reconcileCodexBindings()
        if (this.stopped) return
        session = this.deps.db.getCurrentSession(agent.id)
      }
      if (!session || !session.native_session_id || session.native_session_id.startsWith('pid:')) {
        this.holdInInbox(
          item,
          'codex_unbound',
          15_000,
          `Codex agent '${agent.id}' has no bound loaded thread; message held in durable inbox`
        )
        return
      }

      const res = await deliverToCodexThread({
        threadId: session.native_session_id,
        message: item.message,
        nativeClientMessageId: item.nativeClientMessageId,
        rpc: this.deps.codexRpc,
        onStageCheckpoint: (stage, receipt) => {
          if (this.stopped) return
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
      const currentSession = this.deps.db.getCurrentSession(agent.id)
      const creds = this.deps.roster.getPrivateAgyCredentials(agent.id)
      if (
        currentSession?.native_session_id &&
        creds?.conversationId &&
        creds.conversationId !== currentSession.native_session_id
      ) {
        this.holdInInbox(
          item,
          'agy_credential_session_mismatch',
          15_000,
          `Antigravity credentials conversationId (${creds.conversationId}) does not match bound session (${currentSession.native_session_id})`
        )
        return
      }
      const res = await deliverToAgyConversation({
        creds,
        message: item.message,
        runner: this.deps.agyRunner,
      })
      this.finishAttempt(item, agent.id, res)
    }
  }
}
