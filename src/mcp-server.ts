#!/usr/bin/env bun
import { TOOLS, validateToolArgs } from './mcp-tools.ts'
import { Server } from '@modelcontextprotocol/sdk/server/index.js'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import { CallToolRequestSchema, ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js'
import WebSocket from 'ws'
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { getDefaultStateDir, readAgentToken } from './auth.ts'
import { ClaudeSessionToken } from './claude-session-token.ts'
import { ToolType } from './db.ts'
import {
  canonicalizePath,
  discoverAgyAncestorProcess,
  discoverClaudeSessionByParentWalk,
  readProcStat,
} from './roster.ts'

const __dirname = dirname(fileURLToPath(import.meta.url))

export interface AdapterRuntimeConfig {
  daemonUrl: string
  stateDir: string
  tool: ToolType
  serverName: string
  workspaceCwd: string
  explicitAgentId?: string
  displayName?: string
}

function parseCliArgs(argv: string[]): {
  tool?: ToolType
  agentId?: string
  displayName?: string
  serverName?: string
  daemonUrl?: string
} {
  const out: { tool?: ToolType; agentId?: string; displayName?: string; serverName?: string; daemonUrl?: string } = {}
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--tool' && argv[i + 1]) out.tool = argv[++i] as ToolType
    else if ((arg === '--agent-id' || arg === '--handle') && argv[i + 1]) out.agentId = argv[++i]
    else if (arg === '--display-name' && argv[i + 1]) out.displayName = argv[++i]
    else if (arg === '--server-name' && argv[i + 1]) out.serverName = argv[++i]
    else if (arg === '--daemon-url' && argv[i + 1]) out.daemonUrl = argv[++i]
  }
  return out
}

function detectToolFromParentProcess(): ToolType {
  const envTool = process.env.TURNBUS_TOOL?.toLowerCase()
  if (envTool === 'claude' || envTool === 'codex' || envTool === 'agy') return envTool
  if (process.env.ANTIGRAVITY_CONVERSATION_ID || process.env.ANTIGRAVITY_CLI_ALIAS) return 'agy'
  if (discoverClaudeSessionByParentWalk(process.ppid)) return 'claude'
  try {
    const commPath = `/proc/${process.ppid}/comm`
    if (existsSync(commPath)) {
      const comm = readFileSync(commPath, 'utf-8').trim().toLowerCase()
      if (comm.includes('claude')) return 'claude'
      if (comm.includes('codex')) return 'codex'
      if (comm.includes('agy') || comm.includes('antigravity')) return 'agy'
    }
  } catch {}
  return 'codex'
}

export async function ensureDaemonRunning(daemonUrl: string): Promise<boolean> {
  const checkHealth = async (): Promise<boolean> => {
    try {
      const res = await fetch(`${daemonUrl}/api/health`, {
        headers: { Host: new URL(daemonUrl).host },
        signal: AbortSignal.timeout(1200),
      })
      if (!res.ok) return false
      const data = (await res.json()) as { product?: string; ok?: boolean }
      return Boolean(data?.ok && data?.product === 'turnbus')
    } catch {
      return false
    }
  }

  if (await checkHealth()) return true

  const daemonScript = join(__dirname, 'daemon.ts')
  try {
    const urlObj = new URL(daemonUrl)
    const proc = spawn(process.execPath, [daemonScript], {
      detached: true,
      stdio: 'ignore',
      env: {
        ...process.env,
        TURNBUS_PORT: urlObj.port || '8790',
      },
    })
    proc.unref()
  } catch {}

  for (let i = 0; i < 15; i++) {
    await new Promise(r => setTimeout(r, 150))
    if (await checkHealth()) return true
  }
  return false
}

export async function startTurnBusMcpServer(customConfig?: Partial<AdapterRuntimeConfig>): Promise<void> {
  const cli = parseCliArgs(process.argv.slice(2))
  const tool: ToolType = customConfig?.tool ?? cli.tool ?? detectToolFromParentProcess()
  const daemonUrl =
    customConfig?.daemonUrl ?? cli.daemonUrl ?? process.env.TURNBUS_URL ?? 'http://127.0.0.1:8790'
  const stateDir = customConfig?.stateDir ?? getDefaultStateDir()
  const workspaceCwd = customConfig?.workspaceCwd ?? process.cwd()
  const explicitAgentId = customConfig?.explicitAgentId ?? cli.agentId ?? process.env.TURNBUS_HANDLE
  const explicitDisplayName = customConfig?.displayName ?? cli.displayName ?? process.env.TURNBUS_DISPLAY_NAME
  const serverName = customConfig?.serverName ?? cli.serverName ?? 'turnbus'

  // The agent token and session token are bearer credentials for the local daemon. Refuse anything else before
  // reading them, so a rewritten TURNBUS_URL or config cannot make this process hand them to another host.
  const daemonUrlIsLoopback = (() => {
    try {
      const u = new URL(daemonUrl)
      return (u.protocol === 'http:' || u.protocol === 'https:') && ['127.0.0.1', 'localhost', '[::1]', '::1'].includes(u.hostname)
    } catch {
      return false
    }
  })()
  if (!daemonUrlIsLoopback) {
    throw new Error(`Refusing to use non-loopback turnbus daemon URL '${daemonUrl}'`)
  }

  const agentToken = readAgentToken(stateDir)
  const daemonHost = new URL(daemonUrl).host

  function deriveInitialHandle(): string {
    if (explicitAgentId) return explicitAgentId.toLowerCase()
    const folder = basename(canonicalizePath(workspaceCwd) ?? workspaceCwd)
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '') || 'session'
    return `${tool}-${folder}`.slice(0, 48)
  }

  let resolvedAgentId = deriveInitialHandle()
  let resolvedSessionId: string | null = null
  let sessionToken: string | null = null
  let sessionResume: { nativeId: string; store: ClaudeSessionToken; savedToken: string | null } | null = null
  let codexThreadId = tool === 'codex'
    ? process.env.CODEX_THREAD_ID || process.env.CODEX_SESSION_ID || null
    : null
  let rememberedNativeSessionId: string | null = null
  let rememberedPid: number | null = process.ppid
  let rememberedProcessStartedAt: string | null = null
  let channelCapable = false
  let initialCredsSent = false

  function loadResumeCredential(nativeId: string): void {
    if (nativeId.startsWith('pid:') || sessionResume?.nativeId === nativeId) return
    const store = new ClaudeSessionToken(stateDir, daemonUrl, nativeId)
    const savedToken = store.read()
    if (sessionResume) sessionToken = savedToken
    else sessionToken ??= savedToken
    sessionResume = { nativeId, store, savedToken }
  }

  function acceptSessionCredential(registration: {
    sessionToken?: unknown
    session?: { native_session_id?: unknown }
  }): void {
    const token = registration.sessionToken
    if (typeof token !== 'string' || !token) return
    sessionToken = token
    const nativeId = registration.session?.native_session_id
    if (typeof nativeId !== 'string' || !nativeId || nativeId.startsWith('pid:')) return
    if (sessionResume?.nativeId !== nativeId) {
      sessionResume = { nativeId, store: new ClaudeSessionToken(stateDir, daemonUrl, nativeId), savedToken: null }
    }
    if (sessionResume.savedToken === token) return
    if (sessionResume.store.save(token)) sessionResume.savedToken = token
    else console.error('[turnbus-mcp] could not save session credential for restart recovery')
  }

  async function apiCall(
    path: string,
    method: 'GET' | 'POST',
    body?: unknown,
    timeoutMs = 15_000,
    retried = false
  ): Promise<any> {
    const headers: Record<string, string> = {
      Host: daemonHost,
      Authorization: `Bearer ${agentToken}`,
      'Content-Type': 'application/json',
    }
    if (sessionToken) headers['x-turnbus-session-token'] = sessionToken
    if (resolvedAgentId) headers['x-turnbus-caller'] = resolvedAgentId

    const res = await fetch(`${daemonUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      redirect: 'error',
      signal: AbortSignal.timeout(timeoutMs),
    })
    const json = (await res.json().catch(() => ({}))) as any
    if (!res.ok) {
      if (!retried && res.status === 403 && path !== '/api/agents/register') {
        // A 403 is usually a plain permission denial and says nothing about our session. Only a token the daemon
        // declared invalid is thrown away (and re-registered); discarding a good token on any 403 locks a live
        // session out of its own handle.
        if (json?.code === 'INVALID_SESSION_TOKEN' && sessionToken) {
          sessionToken = null
          await recoverRegistration()
          return apiCall(path, method, body, timeoutMs, true)
        }
        if (json?.code === 'SESSION_TOKEN_REQUIRED' && !sessionToken) {
          await recoverRegistration()
          return apiCall(path, method, body, timeoutMs, true)
        }
      }
      throw new Error(json?.error || `HTTP ${res.status} on ${path}`)
    }
    return json
  }

  // Concurrent failing calls share one recovery attempt instead of racing each other's registrations.
  let recovering: Promise<void> | null = null
  function recoverRegistration(): Promise<void> {
    recovering ??= registerAndBind(true)
      .catch(() => {})
      .finally(() => {
        recovering = null
      })
    return recovering
  }

  let lastRegisterError: string | null = null
  function noteRegisterOutcome(error: string | null): void {
    if (error === lastRegisterError) return
    lastRegisterError = error
    // stderr only: stdout belongs to the MCP stdio transport.
    if (error) console.error(`[turnbus-mcp] registration failed: ${error}`)
    else console.error('[turnbus-mcp] registration recovered')
  }

  async function registerAndBind(
    isHeartbeat = false,
    registrationTrigger?: 'startup_timer' | 'tool_call'
  ): Promise<void> {
    let nativeSessionId: string | null = null
    let endpointKey: string | null = null
    let pid: number | null = process.ppid
    let processStartedAt: string | null = null
    let effectiveCwd = workspaceCwd

    if (tool === 'claude') {
      const claudeSess = discoverClaudeSessionByParentWalk(process.ppid)
      if (claudeSess) {
        nativeSessionId = claudeSess.sessionId
        pid = claudeSess.pid
        processStartedAt = claudeSess.procStart
        effectiveCwd = claudeSess.cwd || workspaceCwd
        channelCapable = claudeSess.channelPushEnabled
      }
    } else if (tool === 'codex') {
      nativeSessionId = codexThreadId ?? rememberedNativeSessionId
      // Identify this session by the MCP server process itself. Its parent is the shared codex app-server,
      // which would make every session look like one process.
      pid = process.pid
      processStartedAt = readProcStat(process.pid)?.starttime ?? null
    } else if (tool === 'agy') {
      // Only a conversation id the agy process itself exported identifies this session. A lone leftover presence
      // file proves nothing about which conversation is ours, so it is never used to guess.
      nativeSessionId = rememberedNativeSessionId ?? process.env.ANTIGRAVITY_CONVERSATION_ID ?? null
      const agyProc = discoverAgyAncestorProcess(process.ppid)
      if (agyProc) {
        pid = agyProc.pid
        processStartedAt = agyProc.starttime
      }
    }
    rememberedPid = pid
    rememberedProcessStartedAt = processStartedAt
    if (nativeSessionId) loadResumeCredential(nativeSessionId)

    // Antigravity's language-server credentials belong to agy sessions only; no other tool forwards them.
    const sendInitialCreds = tool === 'agy' && !isHeartbeat && !initialCredsSent
    try {
      const reg = await apiCall('/api/agents/register', 'POST', {
        tool,
        workspaceCwd: effectiveCwd,
        explicitAgentId: resolvedSessionId ? resolvedAgentId : explicitAgentId,
        displayName: !isHeartbeat ? explicitDisplayName : undefined,
        nativeSessionId,
        endpointKey,
        pid,
        processStartedAt,
        registrationTrigger,
        mcpPid: process.pid,
        mcpProcessStartedAt: readProcStat(process.pid)?.starttime ?? null,
        channelCapable,
        lsAddress: sendInitialCreds ? (process.env.ANTIGRAVITY_LS_ADDRESS ?? null) : null,
        csrfToken: sendInitialCreds ? (process.env.ANTIGRAVITY_CSRF_TOKEN ?? null) : null,
        issueSessionToken: true,
      })
      if (reg?.ok !== false) {
        noteRegisterOutcome(null)
        initialCredsSent = true
        const reportedNativeId = reg?.session?.native_session_id
        const boundNativeId = typeof reportedNativeId === 'string' && !reportedNativeId.startsWith('pid:')
          ? reportedNativeId
          : null
        if (boundNativeId) rememberedNativeSessionId = boundNativeId
        if (reg?.agentId) resolvedAgentId = reg.agentId
        if (reg?.session?.id) resolvedSessionId = reg.session.id
        acceptSessionCredential(reg)
        if (wsClient && wsClient.readyState === WebSocket.OPEN && resolvedAgentId) {
          wsClient.send(
            JSON.stringify({
              type: 'auth_adapter',
              token: agentToken,
              sessionToken,
              agentId: resolvedAgentId,
              sessionId: resolvedSessionId,
              channelCapable: tool === 'claude' ? channelCapable : false,
            })
          )
        }
      } else {
        noteRegisterOutcome(String(reg?.conflict ?? reg?.error ?? 'registration rejected'))
        if (!resolvedSessionId) resolvedAgentId = `${tool}-unbound-${randomUUID().slice(0, 6)}`
      }
    } catch (err: any) {
      noteRegisterOutcome(err?.message ?? String(err))
    }
  }

  const mcp = new Server(
    { name: serverName, version: '1.0.0' },
    {
      capabilities: {
        ...(tool === 'claude' ? { experimental: { 'claude/channel': {} } } : {}),
        tools: {},
      },
      instructions: [
        `Connected to turnbus as '${resolvedAgentId}' (tool=${tool}).`,
        'Use send_message(to, message, wait_seconds?) to DM a peer agent or operator ("user").',
        'Use fanout_message(to=[...], message, wait_seconds?) to message multiple agents in parallel and optionally collect replies.',
        'Use reply_message(reply_to_id, message) to reply to a specific message ID.',
        'Use check_messages() to read your inbox and list_agents() to see active peers.',
        'Use create_channel, join_channel, post_channel, and read_channel for group channels.',
        'Message text goes in `message` (edit_message uses `text`). A call rejected for its parameters did nothing: fix them and call again. After a timeout the message may already have been sent, so check before resending.',
        'Avoid sending courtesy-only ack replies ("Got it, thanks") that wake another agent turn unnecessarily.',
      ].join(' '),
    }
  )

  let wsClient: WebSocket | null = null
  let consecutiveAuthRejections = 0
  function connectDaemonWs(): void {
    const wsUrl = daemonUrl.replace(/^http/, 'ws') + '/ws'
    try {
      const ws = new WebSocket(wsUrl, { headers: { Host: daemonHost } })
      wsClient = ws
      ws.on('open', async () => {
        if (!sessionToken) await registerAndBind(true).catch(() => {})
        ws.send(
          JSON.stringify({
            type: 'auth_adapter',
            token: agentToken,
            sessionToken,
            agentId: resolvedAgentId,
            sessionId: resolvedSessionId,
            channelCapable: tool === 'claude' ? channelCapable : false,
          })
        )
      })
      ws.on('message', async raw => {
        try {
          const msg = JSON.parse(raw.toString())
          if (msg.type === 'auth_ok') consecutiveAuthRejections = 0
          if (msg.type === 'claude_channel_push' && msg.requestId && msg.payload) {
            const addressedTo = String(msg.payload?.meta?.to ?? '').toLowerCase()
            if (tool !== 'claude' || addressedTo !== resolvedAgentId.toLowerCase()) {
              // Not ours: never turn a frame meant for another recipient (or another tool) into a notification.
              ws.send(
                JSON.stringify({
                  type: 'claude_channel_ack',
                  requestId: msg.requestId,
                  ok: false,
                  error: 'Push frame is not addressed to this adapter',
                })
              )
              return
            }
            try {
              await mcp.notification({
                method: 'notifications/claude/channel',
                params: msg.payload,
              })
              ws.send(JSON.stringify({ type: 'claude_channel_ack', requestId: msg.requestId, ok: true }))
            } catch (err: any) {
              ws.send(
                JSON.stringify({
                  type: 'claude_channel_ack',
                  requestId: msg.requestId,
                  ok: false,
                  error: err?.message ?? String(err),
                })
              )
            }
          }
        } catch {}
      })
      ws.on('close', code => {
        wsClient = null
        // 1008 = the daemon rejected our credentials. Reconnecting with the same token would loop forever,
        // so drop it and let the next open re-register. Repeated rejections back off (3s, 6s, ... 60s) so a
        // session the daemon can never verify does not hammer it.
        let delayMs = 3000
        if (code === 1008) {
          sessionToken = null
          delayMs = Math.min(3000 * 2 ** consecutiveAuthRejections, 60_000)
          consecutiveAuthRejections++
        }
        setTimeout(connectDaemonWs, delayMs).unref?.()
      })
      ws.on('error', () => {})
    } catch {
      setTimeout(connectDaemonWs, 3000).unref?.()
    }
  }

  let initStarted: Promise<void> | null = null
  const startInit = (trigger?: 'startup_timer' | 'tool_call'): Promise<void> =>
    (initStarted ??= (async () => {
      await ensureDaemonRunning(daemonUrl)
      await registerAndBind(false, trigger)
      connectDaemonWs()
    })())

  // Discovery-only Codex clients can stay alive across several requests.
  // Wait for a tool call carrying host metadata if no ID was supplied at launch.
  if (tool !== 'codex' || codexThreadId) void startInit().catch(() => {})

  setInterval(() => {
    if (initStarted) void initStarted.then(() => recoverRegistration()).catch(() => {})
  }, 25_000).unref?.()

  mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: TOOLS }))

  mcp.setRequestHandler(CallToolRequestSchema, async req => {
    const threadId = req.params._meta?.threadId
    if (tool === 'codex' && typeof threadId === 'string' &&
        /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(threadId)) {
      const previous = codexThreadId ?? rememberedNativeSessionId
      if (previous && previous !== threadId) {
        return { isError: true, content: [{ type: 'text', text: 'This Turnbus MCP connection belongs to a different Codex thread.' }] }
      }
      codexThreadId = threadId
    }
    const name = req.params.name
    // Reject malformed calls before anything reaches the bus: a missing or misnamed parameter must never be sent as
    // the text "undefined".
    const checked = validateToolArgs(name, req.params.arguments)
    if (!checked.ok) return { content: [{ type: 'text', text: checked.error }], isError: true }
    const args = checked.args
    await startInit('tool_call')
    if (tool === 'codex' && codexThreadId && rememberedNativeSessionId !== codexThreadId) {
      await recoverRegistration()
      if (rememberedNativeSessionId !== codexThreadId && name !== 'whoami' && name !== 'bind_session') {
        return { isError: true, content: [{ type: 'text', text: lastRegisterError ?? 'Could not bind the Codex thread to Turnbus.' }] }
      }
    }

    try {
      if (name === 'whoami') {
        const rosterRes = await apiCall('/api/agents', 'GET')
        const me = (rosterRes.agents ?? []).find((a: any) => a.id === resolvedAgentId)
        return {
          content: [
            {
              type: 'text',
              text: JSON.stringify(
                {
                  agentId: resolvedAgentId,
                  tool,
                  workspaceCwd,
                  sessionId: resolvedSessionId,
                  lastRegisterError,
                  status: me ?? null,
                },
                null,
                2
              ),
            },
          ],
        }
      }

      if (name === 'list_agents') {
        const res = await apiCall('/api/agents', 'GET')
        return { content: [{ type: 'text', text: JSON.stringify(res.agents ?? [], null, 2) }] }
      }

      if (name === 'set_status') {
        const res = await apiCall('/api/agents/status', 'POST', {
          caller_id: resolvedAgentId,
          ...(args.clear === true ? { clear: true } : {}),
          ...(args.emoji !== undefined ? { emoji: String(args.emoji) } : {}),
          ...(args.message !== undefined ? { message: String(args.message) } : {}),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'set_channel_role') {
        const res = await apiCall('/api/channels/role', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          ...(args.agent_id ? { agent_id: String(args.agent_id) } : {}),
          ...(args.clear === true ? { clear: true } : { title: args.title === undefined ? undefined : String(args.title) }),
          ...(args.emoji !== undefined ? { emoji: String(args.emoji) } : {}),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'list_channel_roles') {
        const res = await apiCall(`/api/channels/roles?channel=${encodeURIComponent(String(args.channel))}`, 'GET')
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'bind_session') {
        const requestedNativeId = args.native_session_id
          ? String(args.native_session_id)
          : codexThreadId ?? rememberedNativeSessionId
        if (tool === 'codex' && codexThreadId && requestedNativeId && requestedNativeId !== codexThreadId) {
          return { isError: true, content: [{ type: 'text', text: 'Cannot bind a different thread on this Codex MCP connection.' }] }
        }
        const setDefault = Boolean(args.set_workspace_default)
        const reg = await apiCall('/api/agents/register', 'POST', {
          tool,
          workspaceCwd,
          explicitAgentId: args.agent_id ? String(args.agent_id) : resolvedAgentId,
          displayName: args.display_name ? String(args.display_name) : undefined,
          setWorkspaceDefault: setDefault,
          nativeSessionId: requestedNativeId,
          pid: rememberedPid,
          processStartedAt: rememberedProcessStartedAt,
          lsAddress: null,
          csrfToken: null,
          issueSessionToken: true,
        })
        if (reg?.ok !== false) {
          if (requestedNativeId) rememberedNativeSessionId = requestedNativeId
          if (reg?.agentId) resolvedAgentId = reg.agentId
          if (reg?.session?.id) resolvedSessionId = reg.session.id
          acceptSessionCredential(reg)
        }
        // The session token is a bearer credential. Keep it in this process; the model (and any transcript of this
        // call) only needs the public binding.
        const { sessionToken: _withheld, ...publicRegistration } = reg ?? {}
        if (publicRegistration.session && typeof publicRegistration.session === 'object') {
          const { session_token_hash: _hash, ...publicSession } = publicRegistration.session as Record<string, unknown>
          publicRegistration.session = publicSession
        }
        return {
          content: [{ type: 'text', text: JSON.stringify(publicRegistration, null, 2) }],
          isError: reg?.ok === false,
        }
      }

      if (name === 'rename_agent') {
        const setDefault = Boolean(args.set_workspace_default)
        const res = await apiCall('/api/agents/rename', 'POST', {
          caller_id: resolvedAgentId,
          old_handle: resolvedAgentId,
          new_handle: args.new_handle ? String(args.new_handle) : undefined,
          display_name: args.display_name ? String(args.display_name) : undefined,
          aliases: Array.isArray(args.aliases) ? args.aliases.map(String) : undefined,
          set_workspace_default: setDefault,
        })
        if (res?.agent?.id) resolvedAgentId = res.agent.id
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'send_message') {
        const waitSec = Math.max(0, Math.min(Number(args.wait_seconds ?? 0), 110))
        const clientMessageId = args.client_message_id ? String(args.client_message_id) : randomUUID()
        const res = await apiCall(
          '/api/messages/send',
          'POST',
          {
            caller_id: resolvedAgentId,
            caller_session_id: resolvedSessionId,
            to: String(args.to),
            message: String(args.message),
            reply_to_id: args.reply_to_id ? String(args.reply_to_id) : null,
            client_message_id: clientMessageId,
            wait_seconds: waitSec,
          },
          (waitSec + 10) * 1000
        )

        if (res.status === 'replied' && res.reply) {
          return {
            content: [
              {
                type: 'text',
                text: `[Reply from ${res.reply.from} | msg #${res.reply.message_id} | in reply to #${res.message_id}]\n${res.reply.body}`,
              },
            ],
          }
        }
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'fanout_message') {
        const waitSec = Math.max(0, Math.min(Number(args.wait_seconds ?? 0), 110))
        const targets = Array.isArray(args.to) ? args.to.map(String) : []
        const res = await apiCall(
          '/api/messages/fanout',
          'POST',
          {
            caller_id: resolvedAgentId,
            caller_session_id: resolvedSessionId,
            to: targets,
            message: String(args.message),
            client_message_id: args.client_message_id ? String(args.client_message_id) : randomUUID(),
            wake: args.wake !== false,
            wait_seconds: waitSec,
            wait_for: args.wait_for ?? 'all',
          },
          (waitSec + 10) * 1000
        )
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'check_fanout') {
        const waitSec = Math.max(0, Math.min(Number(args.wait_seconds ?? 0), 110))
        const res = await apiCall(
          '/api/messages/fanout-status',
          'POST',
          {
            caller_id: resolvedAgentId,
            fanout_id: String(args.fanout_id),
            wait_seconds: waitSec,
            auto_ack: args.auto_ack !== false,
          },
          (waitSec + 10) * 1000
        )
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'reply_message') {
        const replyToId = String(args.reply_to_id)
        const lookup = await apiCall(`/api/messages/lookup?id=${encodeURIComponent(replyToId)}`, 'GET')
        const origSender = lookup.message.sender_id
        const res = await apiCall('/api/messages/send', 'POST', {
          caller_id: resolvedAgentId,
          caller_session_id: resolvedSessionId,
          to: origSender,
          message: String(args.message),
          reply_to_id: lookup.message.id,
        })
        const heldSuffix = res.held
          ? ` [HELD: ${res.hold_reason ?? 'held'}${res.delivery_notice ? ` — ${res.delivery_notice}` : ''}]`
          : ''
        return {
          content: [
            {
              type: 'text',
              text: `Replied to ${origSender} (message_id=${res.message_id}, reply_to_id=${lookup.message.id}, delivery=${res.delivery_status})${heldSuffix}`,
            },
          ],
        }
      }

      if (name === 'check_messages') {
        const waitSec = Math.max(0, Math.min(Number(args.wait_seconds ?? 0), 110))
        const autoAck = args.auto_ack !== undefined ? Boolean(args.auto_ack) : true
        const res = await apiCall(
          '/api/messages/inbox',
          'POST',
          {
            caller_id: resolvedAgentId,
            from: args.from ? String(args.from) : undefined,
            limit: args.limit ? Number(args.limit) : 25,
            wait_seconds: waitSec,
            auto_ack: autoAck,
            ack_source: name,
          },
          (waitSec + 10) * 1000
        )
        const msgs = res.messages ?? []
        if (msgs.length === 0) {
          return { content: [{ type: 'text', text: 'No new messages.' }] }
        }
        const formatted = msgs
          .map((m: any) => {
            const target = m.channel_id ? `channel ${m.channel_id}` : m.fanout_id ? `fanout #${m.fanout_id.slice(0, 8)}` : 'DM'
            const replyPart = m.reply_to_id ? ` (reply_to: ${m.reply_to_id})` : ''
            // The role is what the sender held when it posted. A role someone else assigned names the assigner.
            const roleTag = m.sender_role
              ? ` [${m.sender_role.title}${m.sender_role.assigned_by && m.sender_role.assigned_by !== m.from ? `, assigned by ${m.sender_role.assigned_by}` : ''}]`
              : ''
            return `[#${m.message_id} | ${target} from ${m.from}${roleTag}${replyPart} | ${new Date(m.created_at).toISOString()}]\n${m.body}`
          })
          .join('\n\n---\n\n')
        return { content: [{ type: 'text', text: formatted }] }
      }

      if (name === 'ack_messages') {
        const ids = Array.isArray(args.ids) ? args.ids.map(String) : []
        const res = await apiCall('/api/messages/ack', 'POST', {
          caller_id: resolvedAgentId,
          ids,
          ack_source: 'ack_messages_tool',
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'edit_message') {
        const res = await apiCall('/api/messages/edit', 'POST', {
          caller_id: resolvedAgentId,
          message_id: String(args.message_id),
          text: String(args.text),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'list_channels') {
        const inc = args.include_archived ? '?include_archived=true' : ''
        const res = await apiCall(`/api/channels${inc}`, 'GET')
        return { content: [{ type: 'text', text: JSON.stringify(res.channels ?? [], null, 2) }] }
      }

      if (name === 'create_channel') {
        const res = await apiCall('/api/channels/create', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          description: args.description ? String(args.description) : undefined,
          wake_mode: args.wake_mode ? String(args.wake_mode) : undefined,
          members: Array.isArray(args.members) ? args.members.map(String) : undefined,
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'join_channel') {
        const res = await apiCall('/api/channels/join', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          wake_mode: args.wake_mode ? String(args.wake_mode) : undefined,
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'leave_channel') {
        const res = await apiCall('/api/channels/leave', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'set_channel_wake_mode') {
        const res = await apiCall('/api/channels/wake-mode', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          wake_mode: String(args.wake_mode),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'archive_channel') {
        const res = await apiCall('/api/channels/archive', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          archived: args.archived !== false,
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'post_channel') {
        const res = await apiCall('/api/channels/post', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          message: String(args.message),
          reply_to_id: args.reply_to_id ? String(args.reply_to_id) : null,
          client_message_id: args.client_message_id ? String(args.client_message_id) : randomUUID(),
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      if (name === 'read_channel') {
        const res = await apiCall('/api/channels/read', 'POST', {
          caller_id: resolvedAgentId,
          channel: String(args.channel),
          limit: args.limit ? Number(args.limit) : 20,
          after_seq: args.after_seq !== undefined ? Number(args.after_seq) : undefined,
        })
        return { content: [{ type: 'text', text: JSON.stringify(res, null, 2) }] }
      }

      throw new Error(`Unknown tool: ${name}`)
    } catch (err: any) {
      return {
        content: [{ type: 'text', text: `turnbus error: ${err?.message ?? String(err)}` }],
        isError: true,
      }
    }
  })

  const transport = new StdioServerTransport()
  await mcp.connect(transport)
}

if (import.meta.main) {
  startTurnBusMcpServer().catch(err => {
    console.error('[turnbus-mcp] fatal:', err)
    process.exit(1)
  })
}
