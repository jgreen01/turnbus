#!/usr/bin/env bun
import { basename } from 'node:path'
import { getDefaultStateDir, readAgentToken, readUiToken } from './auth.ts'
import { ClaudeSessionToken } from './claude-session-token.ts'
import { ensureDaemonRunning } from './mcp-server.ts'
import { canonicalizePath, discoverAgyAncestorProcess, discoverClaudeSessionByParentWalk } from './roster.ts'

function parseCliArgs(rawArgs: string[]): { args: string[]; asOperator: boolean } {
  const args: string[] = []
  let asOperator = process.env.TURNBUS_CLI_OPERATOR === '1'
  let afterDoubleDash = false
  for (const arg of rawArgs) {
    if (!afterDoubleDash && arg === '--') {
      afterDoubleDash = true
      continue
    }
    if (!afterDoubleDash && (arg === '--as-operator' || arg === '--operator')) {
      asOperator = true
      continue
    }
    args.push(arg)
  }
  return { args, asOperator }
}

/** Reads `--flag value` pairs. Anything else is refused, so an unquoted message is never silently cut short. */
function parseOptions(rest: string[], flags: string[], usage: string): Map<string, string> {
  const options = new Map<string, string>()
  for (let i = 0; i < rest.length; i += 2) {
    const flag = rest[i]!
    const value = rest[i + 1]
    if (!flags.includes(flag) || value === undefined || flags.includes(value)) {
      const problem = flags.includes(flag) ? `${flag} needs a value` : `unexpected argument '${flag}' (quote text that contains spaces)`
      console.error(`Error: ${problem}. Nothing was sent or changed.\nUsage: ${usage}`)
      process.exit(1)
    }
    options.set(flag, value)
  }
  return options
}

function waitSeconds(value: string | undefined): number {
  const seconds = Number(value ?? 0)
  if (!Number.isFinite(seconds) || seconds < 0) {
    console.error(`Error: --wait must be a number of seconds (got '${value}'). Nothing was sent or changed.`)
    process.exit(1)
  }
  return seconds
}

async function main() {
  const { args, asOperator } = parseCliArgs(process.argv.slice(2))
  const cmd = args[0] ?? 'help'
  const daemonUrl = process.env.TURNBUS_URL ?? 'http://127.0.0.1:8790'
  const stateDir = getDefaultStateDir()

  // Both tokens live next to the daemon; never read or send them to anything that is not a local daemon.
  try {
    const u = new URL(daemonUrl)
    const loopback = ['127.0.0.1', 'localhost', '[::1]', '::1'].includes(u.hostname)
    if (!loopback || (u.protocol !== 'http:' && u.protocol !== 'https:')) throw new Error('not loopback')
  } catch {
    console.error(`Error: TURNBUS_URL must be a loopback http(s) URL (got '${daemonUrl}')`)
    process.exit(1)
  }

  const healthy = await ensureDaemonRunning(daemonUrl)
  if (!healthy) {
    console.error(`Error: turnbus daemon at ${daemonUrl} failed health check (product !== 'turnbus')`)
    process.exit(1)
  }

  const host = new URL(daemonUrl).host

  if (cmd === 'ui' || cmd === 'ui-url') {
    console.log(`${daemonUrl}/#token=${readUiToken(stateDir)}`)
    return
  }

  // Least-privilege default: only read ui.token when the operator explicitly opts in.
  const uiToken = asOperator ? readUiToken(stateDir) : null
  const token = asOperator ? null : readAgentToken(stateDir)

  let ownHandle: string | null = null

  function inferCaller(): string {
    if (process.env.TURNBUS_HANDLE) return process.env.TURNBUS_HANDLE.toLowerCase()
    if (ownHandle) return ownHandle
    const folder = basename(canonicalizePath(process.cwd()) ?? process.cwd())
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '') || 'session'
    if (process.env.ANTIGRAVITY_CONVERSATION_ID) return `agy-${folder}`
    if (discoverClaudeSessionByParentWalk(process.ppid)) return `claude-${folder}`
    if (process.env.CODEX_THREAD_ID || process.env.CODEX_SESSION_ID) return `codex-${folder}`
    return 'user'
  }

  let sessionToken: string | null = process.env.TURNBUS_SESSION_TOKEN?.trim() || null
  let registeredAgentId: string | null = process.env.TURNBUS_HANDLE?.trim().toLowerCase() || null

  async function api(
    path: string,
    method: 'GET' | 'POST',
    body?: unknown,
    caller?: string,
    useUiToken = asOperator,
    timeoutMs = 15_000
  ): Promise<any> {
    const includeSessionToken = Boolean(sessionToken && (!caller || !registeredAgentId || caller === registeredAgentId))
    const res = await fetch(`${daemonUrl}${path}`, {
      method,
      headers: {
        Host: host,
        ...(useUiToken
          ? {
              'x-turnbus-ui-token': uiToken!,
              ...(caller ? { 'x-turnbus-caller': caller } : {}),
            }
          : {
              Authorization: `Bearer ${token!}`,
              ...(includeSessionToken ? { 'x-turnbus-session-token': sessionToken! } : {}),
              ...(caller ? { 'x-turnbus-caller': caller } : {}),
            }),
        'Content-Type': 'application/json',
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
      redirect: 'error',
      signal: AbortSignal.timeout(timeoutMs),
    })
    const data = (await res.json().catch(() => ({}))) as any
    if (!res.ok) {
      const hint =
        res.status === 403 && !useUiToken
          ? ' (run inside the agent session that owns this handle or set TURNBUS_SESSION_TOKEN; operators can pass --as-operator or set TURNBUS_CLI_OPERATOR=1)'
          : ''
      console.error(`Error (${res.status}): ${data?.error || res.statusText}${hint}`)
      process.exit(1)
    }
    return data
  }

  // Inside an agent's own session, act as the handle bound to it, with the credential its MCP server saved.
  const nativeSessionId = asOperator
    ? null
    : process.env.ANTIGRAVITY_CONVERSATION_ID ||
      discoverClaudeSessionByParentWalk(process.ppid)?.sessionId ||
      process.env.CODEX_THREAD_ID ||
      process.env.CODEX_SESSION_ID ||
      null
  if (nativeSessionId) {
    const { agents } = await api('/api/agents', 'GET')
    const own = agents.find((a: { nativeSessionId: string | null }) => a.nativeSessionId === nativeSessionId)
    if (own && (!registeredAgentId || registeredAgentId === own.id)) {
      ownHandle = registeredAgentId = own.id
      sessionToken ??= new ClaudeSessionToken(stateDir, daemonUrl, nativeSessionId).read()
    }
  }

  async function autoRegisterCurrentEnv() {
    if (
      process.env.ANTIGRAVITY_CONVERSATION_ID &&
      process.env.ANTIGRAVITY_LS_ADDRESS &&
      process.env.ANTIGRAVITY_CSRF_TOKEN
    ) {
      const agyProc = discoverAgyAncestorProcess(process.ppid)
      const reg = await api(
        '/api/agents/register',
        'POST',
        {
          tool: 'agy',
          workspaceCwd: process.cwd(),
          explicitAgentId: process.env.TURNBUS_HANDLE ?? undefined,
          displayName: process.env.TURNBUS_DISPLAY_NAME ?? undefined,
          nativeSessionId: process.env.ANTIGRAVITY_CONVERSATION_ID,
          pid: agyProc?.pid ?? null,
          processStartedAt: agyProc?.starttime ?? null,
          lsAddress: process.env.ANTIGRAVITY_LS_ADDRESS,
          csrfToken: process.env.ANTIGRAVITY_CSRF_TOKEN,
          allowRebind: asOperator,
          issueSessionToken: false,
        },
        undefined,
        asOperator
      ).catch(() => null)
      if (reg?.sessionToken) sessionToken = reg.sessionToken
      if (reg?.agentId) registeredAgentId = reg.agentId
      return reg
    }
    if (process.env.CODEX_THREAD_ID || process.env.CODEX_SESSION_ID) {
      const reg = await api(
        '/api/agents/register',
        'POST',
        {
          tool: 'codex',
          workspaceCwd: process.cwd(),
          explicitAgentId: process.env.TURNBUS_HANDLE ?? undefined,
          displayName: process.env.TURNBUS_DISPLAY_NAME ?? undefined,
          nativeSessionId: process.env.CODEX_THREAD_ID || process.env.CODEX_SESSION_ID,
          allowRebind: asOperator,
          issueSessionToken: false,
        },
        undefined,
        asOperator
      ).catch(() => null)
      if (reg?.sessionToken) sessionToken = reg.sessionToken
      if (reg?.agentId) registeredAgentId = reg.agentId
      return reg
    }
    return null
  }

  if (cmd === 'register') {
    const regRes = await autoRegisterCurrentEnv()
    console.log(
      JSON.stringify(
        {
          ok: regRes?.ok ?? true,
          caller: regRes?.agentId ?? inferCaller(),
          conflict: regRes?.conflict ?? null,
        },
        null,
        2
      )
    )
    return
  }

  if (cmd === 'agents' || cmd === 'list-agents') {
    const res = await api('/api/agents', 'GET')
    console.log(JSON.stringify(res.agents, null, 2))
    return
  }

  if (cmd === 'rename') {
    const oldHandle = args[1]
    const newHandle = args[2]
    if (!oldHandle || !newHandle) {
      console.error('Usage: turnbus rename <old_handle> <new_handle> [--display-name <name>] [--default]')
      process.exit(1)
    }
    let displayName: string | undefined
    let setDefault = false
    for (let i = 3; i < args.length; i++) {
      if (args[i] === '--display-name' && args[i + 1]) displayName = args[++i]
      else if (args[i] === '--default') setDefault = true
    }
    const res = await api(
      '/api/agents/rename',
      'POST',
      {
        old_handle: oldHandle,
        new_handle: newHandle,
        display_name: displayName,
        set_workspace_default: setDefault,
      },
      asOperator ? undefined : oldHandle,
      asOperator
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'channels' || cmd === 'list-channels') {
    const res = await api('/api/channels', 'GET')
    console.log(JSON.stringify(res.channels, null, 2))
    return
  }

  if (cmd === 'create-channel') {
    const channel = args[1]
    if (!channel) {
      console.error('Usage: turnbus create-channel <#channel> [--desc <description>] [--members <a,b,c>]')
      process.exit(1)
    }
    const options = parseOptions(args.slice(2), ['--desc', '--members'], 'turnbus create-channel <#channel> [--desc <description>] [--members <a,b,c>]')
    const description = options.get('--desc') ?? ''
    const members = (options.get('--members') ?? '').split(',').map(m => m.trim()).filter(Boolean)
    const res = await api('/api/channels/create', 'POST', { channel, description, members }, undefined, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'join') {
    const channel = args[1]
    const usage = 'turnbus join <#channel> [agent_id] [--wake mention|always|passive]'
    if (!channel) {
      console.error(`Usage: ${usage}`)
      process.exit(1)
    }
    const named = args[2] !== undefined && !args[2].startsWith('--') ? args[2] : undefined
    const wakeMode = parseOptions(args.slice(named ? 3 : 2), ['--wake'], usage).get('--wake') ?? 'mention'
    if (!['mention', 'always', 'passive'].includes(wakeMode)) {
      console.error(`Error: --wake must be mention, always or passive (got '${wakeMode}'). Nothing was changed.`)
      process.exit(1)
    }
    const agentId = named ?? inferCaller()
    const res = await api('/api/channels/join', 'POST', { channel, agent_id: agentId, wake_mode: wakeMode }, agentId, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'leave') {
    const channel = args[1]
    const agentId = args[2] ?? inferCaller()
    if (!channel) {
      console.error('Usage: turnbus leave <#channel> [agent_id]')
      process.exit(1)
    }
    const res = await api('/api/channels/leave', 'POST', { channel, agent_id: agentId }, agentId, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'send') {
    const to = args[1]
    const message = args[2]
    if (!to || !message) {
      console.error('Usage: turnbus send <to> <message> [--from <caller>] [--reply-to <id>] [--wait <sec>]')
      process.exit(1)
    }
    const options = parseOptions(args.slice(3), ['--from', '--reply-to', '--wait'], 'turnbus send <to> "<message>" [--from <caller>] [--reply-to <id>] [--wait <sec>]')
    const from = options.get('--from') ?? inferCaller()
    const replyToId = options.get('--reply-to')
    const waitSec = waitSeconds(options.get('--wait'))
    const res = await api(
      '/api/messages/send',
      'POST',
      {
        caller_id: from,
        to,
        message,
        reply_to_id: replyToId ?? null,
        wait_seconds: waitSec,
      },
      from,
      asOperator,
      (waitSec + 10) * 1000
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'fanout') {
    const toList = (args[1] ?? '').split(',').map(s => s.trim()).filter(Boolean)
    const message = args[2]
    if (toList.length === 0 || !message) {
      console.error('Usage: turnbus fanout <handle1,handle2,...> <message> [--from <caller>] [--wait <sec>] [--wait-for all|any|<n>]')
      process.exit(1)
    }
    const options = parseOptions(args.slice(3), ['--from', '--wait', '--wait-for'], 'turnbus fanout <handle1,handle2,...> "<message>" [--from <caller>] [--wait <sec>] [--wait-for all|any|<n>]')
    const from = options.get('--from') ?? inferCaller()
    const waitSec = waitSeconds(options.get('--wait'))
    const rawWaitFor = options.get('--wait-for') ?? 'all'
    const waitFor = rawWaitFor === 'all' || rawWaitFor === 'any' ? rawWaitFor : Number(rawWaitFor)
    if (typeof waitFor === 'number' && !(Number.isInteger(waitFor) && waitFor > 0)) {
      console.error(`Error: --wait-for must be all, any or a whole number (got '${rawWaitFor}'). Nothing was sent.`)
      process.exit(1)
    }
    const res = await api(
      '/api/messages/fanout',
      'POST',
      {
        caller_id: from,
        to: toList,
        message,
        wait_seconds: waitSec,
        wait_for: waitFor,
      },
      from,
      asOperator,
      (waitSec + 10) * 1000
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'fanout-status') {
    const fanoutId = args[1]
    if (!fanoutId) {
      console.error('Usage: turnbus fanout-status <fanout_id> [--wait <sec>]')
      process.exit(1)
    }
    let waitSec = 0
    for (let i = 2; i < args.length; i++) {
      if (args[i] === '--wait' && args[i + 1]) waitSec = Number(args[++i])
    }
    const res = await api(
      '/api/messages/fanout-status',
      'POST',
      { fanout_id: fanoutId, wait_seconds: waitSec },
      undefined,
      asOperator,
      (waitSec + 10) * 1000
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'inbox' || cmd === 'check') {
    let caller = inferCaller()
    let waitSec = 0
    for (let i = 1; i < args.length; i++) {
      if ((args[i] === '--for' || args[i] === '--from-agent') && args[i + 1]) caller = args[++i]
      else if (args[i] === '--wait' && args[i + 1]) waitSec = Number(args[++i])
    }
    const res = await api(
      '/api/messages/inbox',
      'POST',
      {
        caller_id: caller,
        wait_seconds: waitSec,
        auto_ack: true,
        ack_source: 'turnbus_cli',
      },
      caller,
      asOperator,
      (waitSec + 10) * 1000
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'post') {
    const channel = args[1]
    const message = args[2]
    if (!channel || !message) {
      console.error('Usage: turnbus post <#channel> <message> [--from <caller>]')
      process.exit(1)
    }
    const from = parseOptions(args.slice(3), ['--from'], 'turnbus post <#channel> "<message>" [--from <caller>]').get('--from') ?? inferCaller()
    const res = await api('/api/channels/post', 'POST', { caller_id: from, channel, message }, from, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'read') {
    const channel = args[1]
    if (!channel) {
      console.error('Usage: turnbus read <#channel> [--for <caller>] [--limit <n>]')
      process.exit(1)
    }
    let caller = inferCaller()
    let limit = 20
    for (let i = 2; i < args.length; i++) {
      if (args[i] === '--for' && args[i + 1]) caller = args[++i]
      else if (args[i] === '--limit' && args[i + 1]) limit = Number(args[++i])
    }
    const res = await api('/api/channels/read', 'POST', { caller_id: caller, channel, limit }, caller, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'status' || cmd === 'statuses') {
    const agent = args[1]
    const qs = agent ? `?agent=${encodeURIComponent(agent)}` : ''
    const res = await api(`/api/agents/status${qs}`, 'GET', undefined, undefined, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'set-status') {
    let agentId: string | undefined
    let emoji: string | undefined
    let message: string | undefined
    let clear = false
    for (let i = 1; i < args.length; i++) {
      if ((args[i] === '--for' || args[i] === '--agent') && args[i + 1]) agentId = args[++i]
      else if (args[i] === '--emoji' && args[i + 1] !== undefined) emoji = args[++i]
      else if ((args[i] === '--message' || args[i] === '--msg') && args[i + 1] !== undefined) message = args[++i]
      else if (args[i] === '--clear') clear = true
    }
    if (!clear && emoji === undefined && message === undefined) {
      console.error('Usage: turnbus set-status [--for <agent>] [--emoji <emoji>] [--message <text>] [--clear]')
      process.exit(1)
    }
    const caller = agentId ?? inferCaller()
    const res = await api(
      '/api/agents/status',
      'POST',
      { caller_id: caller, agent_id: agentId, emoji, message, clear },
      caller,
      asOperator
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'roles') {
    const channel = args[1]
    if (!channel) {
      console.error('Usage: turnbus roles <#channel>')
      process.exit(1)
    }
    const res = await api(`/api/channels/roles?channel=${encodeURIComponent(channel)}`, 'GET', undefined, undefined, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'set-role') {
    const channel = args[1]
    const targetAgent = args[2]
    const title = args[3]
    let emoji: string | undefined
    let clear = false
    let from = asOperator ? 'user' : inferCaller()
    for (let i = 3; i < args.length; i++) {
      if (args[i] === '--emoji' && args[i + 1] !== undefined) emoji = args[++i]
      else if (args[i] === '--clear') clear = true
      else if (args[i] === '--from' && args[i + 1]) from = args[++i]
    }
    if (!channel || !targetAgent || (!clear && (!title || title.startsWith('--')))) {
      console.error('Usage: turnbus set-role <#channel> <agent_id> <title> [--emoji <emoji>] [--from <caller>] | turnbus set-role <#channel> <agent_id> --clear')
      process.exit(1)
    }
    const res = await api(
      '/api/channels/role',
      'POST',
      { caller_id: from, channel, agent_id: targetAgent, title: clear ? undefined : title, emoji, clear },
      from,
      asOperator
    )
    console.log(JSON.stringify(res, null, 2))
    return
  }

  if (cmd === 'pause' || cmd === 'unpause') {
    const res = await api('/api/ui/pause', 'POST', { paused: cmd === 'pause' }, undefined, asOperator)
    console.log(JSON.stringify(res, null, 2))
    return
  }

  console.log(`turnbus CLI (defaults to agent.token; pass --as-operator or TURNBUS_CLI_OPERATOR=1 for operator UI privileges)
Commands:
  turnbus ui                                                   Print tokenized Web UI URL
  turnbus register                                             Register an Antigravity or Codex session
  turnbus agents                                               List all registered agents and status
  turnbus status [agent_id]                                    Query agent status(es)
  turnbus set-status [--for <id>] [--emoji <e>] [--msg <text>] Set or --clear an agent status
  turnbus rename <old> <new> [--display-name <name>] [--default] Rename agent handle / set display name
  turnbus channels                                             List group channels and their workspace paths as JSON
  turnbus create-channel <#channel> [--desc <text>]            Create a runtime group channel
  turnbus join <#channel> [agent_id] [--wake <mode>]           Add an agent (mention, always or passive)
  turnbus leave <#channel> [agent_id]                          Remove an agent from a channel
  turnbus roles <#channel>                                     List per-channel roles
  turnbus set-role <#channel> <id> <title> [--emoji <e>]       Assign or --clear a channel role
  turnbus send <to> <message> [--wait <sec>]                   Send a direct message
  turnbus fanout <h1,h2,...> <message> [--wait <sec>]          Fan-out message to multiple agents in parallel
  turnbus fanout-status <fanout_id> [--wait <sec>]             Check fan-out status & replies
  turnbus inbox [--for <id>] [--wait <sec>]                    Read and ack unread messages
  turnbus post <#channel> <message>                            Post to a group channel
  turnbus read <#channel> [--limit <n>]                        Read group channel history
  turnbus --as-operator pause | unpause                        Pause or unpause native push wakeups`)
}

main()
