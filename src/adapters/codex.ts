import { realpathSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'
import WebSocket from 'ws'
import { AttemptOutcome } from '../db.ts'
import { formatPeerEnvelopeText, type PushMessage } from './claude.ts'

export interface CodexRpcOptions {
  socketPath?: string
  timeoutMs?: number
}

export interface DiscoveredCodexThread {
  threadId: string
  cwd: string
  statusType: string
  activeFlags: string[]
  name: string | null
  endpointKey: string
}

export interface CodexDispatchResult {
  outcome: Exclude<AttemptOutcome, 'in_progress'>
  stage: string
  receipt?: Record<string, unknown>
  error?: string
}

export function getDefaultCodexSocketPath(): string {
  return process.env.CODEX_CONTROL_SOCK ?? join(homedir(), '.codex', 'app-server-control', 'app-server-control.sock')
}

interface PendingCodexRpc {
  ws: WebSocket
  method: string
  requestSent: boolean
  resolve: (val: { result: any; requestSent: boolean }) => void
  reject: (err: Error & { requestSent?: boolean; rpcErrorCode?: number }) => void
  timer: Timer
}

class PooledCodexWsConnection {
  private readonly socketPath: string
  private ws: WebSocket | null = null
  private readyPromise: Promise<WebSocket> | null = null
  private idleTimer: Timer | null = null
  private readonly pending = new Map<string, PendingCodexRpc>()

  constructor(socketPath: string) {
    this.socketPath = socketPath
  }

  private clearIdleTimer(): void {
    if (this.idleTimer) {
      clearTimeout(this.idleTimer)
      this.idleTimer = null
    }
  }

  private scheduleIdleClose(): void {
    this.clearIdleTimer()
    const ws = this.ws
    if (this.pending.size > 0 || ws?.readyState !== WebSocket.OPEN || this.readyPromise) return
    ;(ws as any)._socket?.unref?.()
    this.idleTimer = setTimeout(() => {
      if (this.ws === ws && this.pending.size === 0) {
        this.close()
      }
    }, 5000)
    this.idleTimer.unref?.()
  }

  private failPending(ws: WebSocket, reason: string): void {
    for (const [id, p] of this.pending.entries()) {
      if (p.ws !== ws) continue
      clearTimeout(p.timer)
      this.pending.delete(id)
      const err = new Error(reason) as Error & { requestSent?: boolean }
      err.requestSent = p.requestSent
      p.reject(err)
    }
  }

  close(): void {
    this.clearIdleTimer()
    const ws = this.ws
    this.ws = null
    this.readyPromise = null
    if (ws) {
      this.failPending(ws, 'Codex WebSocket control connection closed')
      try {
        ws.close()
      } catch {}
    }
  }

  private async ensureReady(timeoutMs: number): Promise<WebSocket> {
    if (this.readyPromise) return this.readyPromise
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.clearIdleTimer()
      ;(this.ws as any)._socket?.ref?.()
      return this.ws
    }
    this.clearIdleTimer()
    const ws = new WebSocket(`ws+unix://${this.socketPath}:/`)
    this.ws = ws
    this.readyPromise = new Promise<WebSocket>((resolve, reject) => {
      let settled = false
      const initId = `turnbus-init-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`

      const failInit = (err: Error & { requestSent?: boolean }) => {
        if (settled) return
        settled = true
        clearTimeout(initTimer)
        if (this.ws === ws) {
          this.readyPromise = null
          this.ws = null
        }
        try {
          ws.terminate()
        } catch {}
        reject(err)
      }

      const initTimer = setTimeout(() => {
        const err = new Error(`Codex WS initialize timed out after ${timeoutMs}ms`) as Error & {
          requestSent?: boolean
        }
        err.requestSent = false
        failInit(err)
      }, timeoutMs)

      ws.on('open', () => {
        ws.send(
          JSON.stringify({
            jsonrpc: '2.0',
            id: initId,
            method: 'initialize',
            params: {
              clientInfo: { name: 'turnbus', version: '1.0.0' },
              capabilities: { experimentalApi: true },
            },
          }),
          err => {
            if (err) {
              const e = Object.assign(new Error(`Codex WS initialize send failed: ${err.message}`), {
                requestSent: false,
              })
              failInit(e)
            }
          }
        )
      })

      ws.on('message', raw => {
        let msg: any
        try {
          msg = JSON.parse(typeof raw === 'string' ? raw : raw.toString('utf-8'))
        } catch {
          return
        }
        if (this.ws !== ws || !msg || typeof msg !== 'object') return

        if (!settled && msg.id === initId) {
          if (msg.error) {
            const e = Object.assign(
              new Error(`Codex initialize failed: ${msg.error.message ?? JSON.stringify(msg.error)}`),
              { requestSent: false, rpcErrorCode: msg.error.code }
            )
            failInit(e)
            return
          }
          settled = true
          clearTimeout(initTimer)
          this.ws = ws
          this.readyPromise = null
          try {
            ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'initialized', params: {} }))
          } catch {}
          resolve(ws)
          return
        }

        const p = typeof msg.id === 'string' ? this.pending.get(msg.id) : undefined
        if (p && p.ws === ws) {
          this.pending.delete(msg.id)
          clearTimeout(p.timer)
          if (msg.error) {
            const err = new Error(`Codex ${p.method}: ${msg.error.message ?? JSON.stringify(msg.error)}`) as Error & {
              requestSent?: boolean
              rpcErrorCode?: number
            }
            err.requestSent = true
            err.rpcErrorCode = msg.error.code
            p.reject(err)
          } else {
            p.resolve({ result: msg.result, requestSent: true })
          }
          this.scheduleIdleClose()
        }
      })

      ws.on('unexpected-response', (_req, res) => {
        const e = Object.assign(
          new Error(`Codex control socket rejected WebSocket upgrade (HTTP ${res.statusCode})`),
          { requestSent: false }
        )
        failInit(e)
      })

      ws.on('error', (err: any) => {
        if (!settled) {
          const wrapped = Object.assign(new Error(err?.message ?? String(err)), { requestSent: false })
          failInit(wrapped)
          return
        }
        if (this.ws === ws) this.ws = null
        this.failPending(ws, `Codex control WebSocket error: ${err?.message ?? String(err)}`)
      })

      ws.on('close', () => {
        if (!settled) {
          const e = Object.assign(new Error('Codex control socket closed during WebSocket handshake'), {
            requestSent: false,
          })
          failInit(e)
          return
        }
        if (this.ws === ws) {
          this.ws = null
          this.clearIdleTimer()
        }
        this.failPending(ws, 'Codex control socket closed before responding')
      })
    })

    return this.readyPromise
  }

  async call(method: string, params: unknown, timeoutMs: number): Promise<{ result: any; requestSent: boolean }> {
    const ws = await this.ensureReady(timeoutMs)
    if (ws.readyState !== WebSocket.OPEN || this.ws !== ws) {
      throw Object.assign(new Error('Codex control socket closed before send'), { requestSent: false })
    }
    const reqId = `turnbus-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
    const payload = JSON.stringify({ jsonrpc: '2.0', id: reqId, method, params })

    return new Promise((resolve, reject) => {
      const entry: PendingCodexRpc = {
        method,
        ws,
        requestSent: false,
        resolve,
        reject,
        timer: setTimeout(() => {
          if (!this.pending.has(reqId)) return
          this.pending.delete(reqId)
          const err = new Error(`Codex RPC '${method}' timed out after ${timeoutMs}ms`) as Error & {
            requestSent?: boolean
          }
          err.requestSent = entry.requestSent
          reject(err)
          this.scheduleIdleClose()
        }, timeoutMs),
      }
      this.pending.set(reqId, entry)

      try {
        ws.send(payload, err => {
          if (!err || !this.pending.delete(reqId)) return
          clearTimeout(entry.timer)
          reject(Object.assign(new Error(`Codex RPC '${method}' send failed: ${err.message}`), { requestSent: true }))
          this.scheduleIdleClose()
        })
        // Once handed to the socket, a disconnect cannot prove how much the peer received.
        entry.requestSent = true
      } catch (cause) {
        this.pending.delete(reqId)
        clearTimeout(entry.timer)
        reject(Object.assign(new Error(`Codex RPC '${method}' could not be sent`, { cause }), { requestSent: false }))
        this.scheduleIdleClose()
      }
    })
  }
}

const codexWsPool = new Map<string, PooledCodexWsConnection>()

export function closeCodexControlConnections(): void {
  for (const conn of codexWsPool.values()) {
    conn.close()
  }
  codexWsPool.clear()
}

export async function codexControlRpc(
  method: string,
  params: unknown,
  options: CodexRpcOptions = {}
): Promise<{ result: any; requestSent: boolean }> {
  const configuredPath = options.socketPath ?? getDefaultCodexSocketPath()
  const timeoutMs = options.timeoutMs ?? 6000
  let socketPath: string
  try {
    socketPath = realpathSync(configuredPath)
    const info = statSync(socketPath)
    const uid = process.getuid?.()
    if (!info.isSocket() || info.uid !== uid || (info.mode & 0o002) !== 0) {
      throw new Error('Expected a socket owned by this user without world-write access')
    }
    let dir = dirname(socketPath)
    for (;;) {
      const parent = statSync(dir)
      const stickyRootDir = parent.uid === 0 && (parent.mode & 0o1000) !== 0
      if ((parent.uid !== uid && parent.uid !== 0) || ((parent.mode & 0o002) && !stickyRootDir)) {
        throw new Error('Untrusted control socket directory')
      }
      if (dirname(dir) === dir) break
      dir = dirname(dir)
    }
  } catch (cause) {
    throw Object.assign(new Error(`Unavailable or untrusted Codex control socket at ${configuredPath}`, { cause }), { requestSent: false })
  }

  let conn = codexWsPool.get(socketPath)
  if (!conn) {
    conn = new PooledCodexWsConnection(socketPath)
    codexWsPool.set(socketPath, conn)
  }

  return conn.call(method, params, timeoutMs)
}

export type CodexRpcCaller = (
  method: string,
  params: unknown,
  options?: CodexRpcOptions
) => Promise<{ result: any; requestSent: boolean }>

export async function discoverLoadedCodexThreads(
  options: {
    socketPath?: string
    rpc?: CodexRpcCaller
    endpointKey?: string
  } = {}
): Promise<DiscoveredCodexThread[]> {
  const rpc = options.rpc ?? codexControlRpc
  const endpointKey = options.endpointKey ?? `codex:${options.socketPath ?? getDefaultCodexSocketPath()}`
  const loadedIds: string[] = []

  let cursor: string | null = null
  for (let page = 0; page < 10; page++) {
    const { result } = await rpc('thread/loaded/list', cursor ? { cursor } : {}, {
      socketPath: options.socketPath,
      timeoutMs: 4000,
    })
    const ids = Array.isArray(result?.data) ? result.data : []
    for (const id of ids) {
      if (typeof id === 'string') loadedIds.push(id)
    }
    if (!result?.nextCursor) break
    cursor = String(result.nextCursor)
  }

  const threads: DiscoveredCodexThread[] = []
  for (const threadId of loadedIds) {
    try {
      const { result } = await rpc('thread/read', { threadId }, { socketPath: options.socketPath, timeoutMs: 4000 })
      const t = result?.thread
      if (t && typeof t.id === 'string') {
        threads.push({
          threadId: t.id,
          cwd: typeof t.cwd === 'string' ? t.cwd : '',
          statusType: String(t.status?.type ?? 'unknown'),
          activeFlags: Array.isArray(t.status?.activeFlags) ? t.status.activeFlags.map(String) : [],
          name: typeof t.name === 'string' ? t.name : null,
          endpointKey,
        })
      }
    } catch {}
  }
  return threads
}

export function formatCodexEnvelope(message: PushMessage): string {
  return formatPeerEnvelopeText({
    message,
    recipientId: message.recipient_id ?? 'codex',
  })
}

function findInProgressTurnIdFromList(turns: any): string | null {
  const arr = Array.isArray(turns) ? turns : []
  for (let i = arr.length - 1; i >= 0; i--) {
    const turn = arr[i]
    if (turn && (turn.status === 'inProgress' || turn.status?.type === 'inProgress') && typeof turn.id === 'string') {
      return turn.id
    }
  }
  return null
}

function findInProgressTurnId(threadObj: any): string | null {
  return findInProgressTurnIdFromList(threadObj?.turns)
}

function extractQueuedSubmissionId(addResult: any): string | null {
  if (typeof addResult?.queuedSubmission?.id === 'string' && addResult.queuedSubmission.id.length > 0) {
    return addResult.queuedSubmission.id
  }
  if (typeof addResult?.queuedSubmissionId === 'string' && addResult.queuedSubmissionId.length > 0) {
    return addResult.queuedSubmissionId
  }
  return null
}

function isAmbiguousPostSendError(err: any): boolean {
  return Boolean(err?.requestSent) && typeof err?.rpcErrorCode !== 'number'
}

export async function deliverToCodexThread(params: {
  threadId: string
  message: PushMessage
  nativeClientMessageId: string
  rpc?: CodexRpcCaller
  socketPath?: string
  onStageCheckpoint?: (stage: string, receipt?: Record<string, unknown>) => void
}): Promise<CodexDispatchResult> {
  const rpc = params.rpc ?? codexControlRpc
  const envelopeText = formatCodexEnvelope(params.message)
  const inputItems = [{ type: 'text', text: envelopeText }]

  let thread: any
  try {
    const { result } = await rpc('thread/read', { threadId: params.threadId }, { socketPath: params.socketPath })
    thread = result?.thread
  } catch (err: any) {
    return {
      outcome: 'definitely_not_accepted',
      stage: 'thread_read_failed',
      error: err?.message ?? String(err),
    }
  }

  if (!thread || typeof thread.id !== 'string') {
    return {
      outcome: 'definitely_not_accepted',
      stage: 'thread_not_found',
      error: `Codex thread ${params.threadId} not found in loaded threads`,
    }
  }

  const statusType = String(thread.status?.type ?? 'unknown')
  const activeFlags: string[] = Array.isArray(thread.status?.activeFlags) ? thread.status.activeFlags.map(String) : []

  if (statusType === 'notLoaded') {
    return {
      outcome: 'definitely_not_accepted',
      stage: 'thread_not_loaded',
      error: `Codex thread ${params.threadId} is notLoaded`,
    }
  }

  if (activeFlags.includes('waitingOnApproval') || activeFlags.includes('waitingOnUserInput')) {
    return {
      outcome: 'definitely_not_accepted',
      stage: 'blocked_on_approval_or_input',
      error: `Codex thread ${params.threadId} is blocked on ${activeFlags.join(',')}`,
    }
  }

  if (statusType === 'active') {
    let expectedTurnId = findInProgressTurnId(thread)
    if (!expectedTurnId) {
      try {
        const turnsRes = await rpc(
          'thread/turns/list',
          { threadId: params.threadId, limit: 5, sortDirection: 'desc', itemsView: 'notLoaded' },
          { socketPath: params.socketPath }
        )
        expectedTurnId = findInProgressTurnIdFromList(turnsRes.result?.data)
      } catch {}
    }
    if (expectedTurnId) {
      params.onStageCheckpoint?.('steer_sending', { expectedTurnId, clientUserMessageId: params.nativeClientMessageId })
      try {
        const { result: steerRes } = await rpc(
          'turn/steer',
          {
            threadId: params.threadId,
            expectedTurnId,
            clientUserMessageId: params.nativeClientMessageId,
            input: inputItems,
          },
          { socketPath: params.socketPath }
        )
        return {
          outcome: 'accepted',
          stage: 'steer_accepted',
          receipt: {
            route: 'turn/steer',
            threadId: params.threadId,
            expectedTurnId,
            clientUserMessageId: params.nativeClientMessageId,
            turnId: steerRes?.turnId ?? expectedTurnId,
          },
        }
      } catch (err: any) {
        const msg = String(err?.message ?? err)
        const isPreconditionEnded =
          /no active turn|expectedTurnId|turn.*ended|not.*inProgress|precondition/i.test(msg)
        if (!isPreconditionEnded) {
          if (isAmbiguousPostSendError(err)) {
            return { outcome: 'unknown', stage: 'steer_ambiguous', error: msg }
          }
          return { outcome: 'definitely_not_accepted', stage: 'steer_rejected', error: msg }
        }
        try {
          const reread = await rpc('thread/read', { threadId: params.threadId }, { socketPath: params.socketPath })
          thread = reread.result?.thread
          if (!thread || typeof thread.id !== 'string') {
            return {
              outcome: 'definitely_not_accepted',
              stage: 'thread_not_found_after_steer',
              error: `Codex thread ${params.threadId} unavailable after turn/steer precondition check`,
            }
          }
          const rereadStatus = String(thread.status?.type ?? 'unknown')
          const rereadFlags: string[] = Array.isArray(thread.status?.activeFlags)
            ? thread.status.activeFlags.map(String)
            : []
          if (rereadStatus === 'notLoaded') {
            return {
              outcome: 'definitely_not_accepted',
              stage: 'thread_not_loaded_after_steer',
              error: `Codex thread ${params.threadId} became notLoaded`,
            }
          }
          if (rereadFlags.includes('waitingOnApproval') || rereadFlags.includes('waitingOnUserInput')) {
            return {
              outcome: 'definitely_not_accepted',
              stage: 'blocked_on_approval_or_input',
              error: `Codex thread ${params.threadId} is blocked on ${rereadFlags.join(',')}`,
            }
          }
        } catch (rereadErr: any) {
          return {
            outcome: 'definitely_not_accepted',
            stage: 'thread_reread_failed',
            error: rereadErr?.message ?? String(rereadErr),
          }
        }
      }
    }
  }

  params.onStageCheckpoint?.('queue_adding', { clientUserMessageId: params.nativeClientMessageId })
  let queuedSubmissionId: string | null = null
  try {
    const { result: addRes } = await rpc(
      'thread/queue/add',
      {
        threadId: params.threadId,
        clientUserMessageId: params.nativeClientMessageId,
        input: inputItems,
      },
      { socketPath: params.socketPath }
    )
    queuedSubmissionId = extractQueuedSubmissionId(addRes)
    params.onStageCheckpoint?.('queue_accepted', {
      clientUserMessageId: params.nativeClientMessageId,
      queuedSubmissionId,
    })
  } catch (err: any) {
    const msg = String(err?.message ?? err)
    if (isAmbiguousPostSendError(err)) {
      return { outcome: 'unknown', stage: 'queue_add_ambiguous', error: msg }
    }
    return { outcome: 'definitely_not_accepted', stage: 'queue_add_rejected', error: msg }
  }

  if (!queuedSubmissionId) {
    return {
      outcome: 'unknown',
      stage: 'queue_accepted_missing_submission_id',
      receipt: {
        route: 'thread/queue/add',
        threadId: params.threadId,
        clientUserMessageId: params.nativeClientMessageId,
      },
      error: 'thread/queue/add succeeded without a valid queuedSubmission.id; refusing blind thread/queue/start',
    }
  }

  params.onStageCheckpoint?.('queue_starting', {
    clientUserMessageId: params.nativeClientMessageId,
    queuedSubmissionId,
  })
  try {
    const { result: startRes } = await rpc(
      'thread/queue/start',
      {
        threadId: params.threadId,
        queuedSubmissionId,
      },
      { socketPath: params.socketPath }
    )
    return {
      outcome: 'accepted',
      stage: 'queue_started',
      receipt: {
        route: 'thread/queue/add+start',
        threadId: params.threadId,
        clientUserMessageId: params.nativeClientMessageId,
        queuedSubmissionId,
        startedTurnId: startRes?.turn?.id ?? startRes?.turnId ?? null,
      },
    }
  } catch (err: any) {
    const msg = String(err?.message ?? err)
    if (/queue is empty|queued submission not found/i.test(msg)) {
      try {
        // The queue can remove the submission before the new turn exposes its opening message.
        for (const delayMs of [0, 100, 300]) {
          if (delayMs) await Bun.sleep(delayMs)
          const { result } = await rpc(
            'thread/turns/list',
            { threadId: params.threadId, limit: 5, sortDirection: 'desc', itemsView: 'full', deferImages: true },
            { socketPath: params.socketPath, timeoutMs: 750 }
          )
          const turns: unknown = result?.data
          if (!Array.isArray(turns)) break
          const turn = turns.find(turn =>
            typeof turn?.id === 'string' && Array.isArray(turn.items) && turn.items.some(
              (item: { type?: string; clientId?: string } | null) =>
                item?.type === 'userMessage' && item.clientId === params.nativeClientMessageId
            )
          )
          if (turn) {
            return {
              outcome: 'accepted',
              stage: 'queue_auto_started',
              receipt: {
                route: 'thread/queue/add (auto-started)',
                threadId: params.threadId,
                clientUserMessageId: params.nativeClientMessageId,
                queuedSubmissionId,
                startedTurnId: turn.id,
              },
            }
          }
        }
      } catch {
        // A failed read leaves the original submission uncertain.
      }
    }
    return {
      outcome: 'unknown',
      stage: 'queue_accepted_start_unconfirmed',
      receipt: {
        route: 'thread/queue/add',
        threadId: params.threadId,
        clientUserMessageId: params.nativeClientMessageId,
        queuedSubmissionId,
      },
      error: `Item already queued (queuedSubmissionId=${queuedSubmissionId}), but thread/queue/start failed: ${msg}`,
    }
  }
}
