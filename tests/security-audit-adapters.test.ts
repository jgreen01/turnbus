import { afterEach, beforeEach, describe, expect, spyOn, test } from 'bun:test'
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { createServer as createHttpServer } from 'node:http'
import { createServer } from 'node:net'
import WebSocket, { WebSocketServer } from 'ws'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { runInNewContext } from 'node:vm'
import { defaultAgyCommandRunner, deliverToAgyConversation } from '../src/adapters/agy.ts'
import { closeCodexControlConnections, codexControlRpc, type CodexRpcCaller } from '../src/adapters/codex.ts'
import { TurnBusDB } from '../src/db.ts'
import { ProfileStore } from '../src/profile.ts'
import { PushDispatcher, type PushDispatcherDeps } from '../src/push-dispatcher.ts'
import { RosterManager } from '../src/roster.ts'

let db: TurnBusDB
let stateDir: string
let dispatcher: PushDispatcher | undefined

beforeEach(() => {
  db = new TurnBusDB(':memory:')
  stateDir = mkdtempSync(join(tmpdir(), 'turnbus-audit-'))
})

afterEach(async () => {
  await dispatcher?.shutdown()
  dispatcher = undefined
  db.close()
  rmSync(stateDir, { recursive: true, force: true })
})

function makeDispatcher(overrides: Partial<PushDispatcherDeps> = {}) {
  const roster = new RosterManager(db, stateDir, { isProcessAlive: () => false })
  dispatcher = new PushDispatcher({
    db, roster,
    codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    sendViaClaudeAdapterWs: async () => ({ sent: true, ackedByAdapter: true }),
    ...overrides,
  })
  return { dispatcher, roster }
}

const successfulRun = { exitCode: 0, stdout: '', stderr: '', timedOut: false }
const localCreds = {
  conversationId: 'session-local', lsAddress: '127.0.0.1:16771',
  csrfToken: 'test-fixture', updatedAt: 1,
}

describe('database authorization and history', () => {
  test('token ownership survives lease expiry and ends when the session is superseded', () => {
    db.upsertAgent({ id: 'reader', tool: 'codex' })
    const binding = { agentId: 'reader', endpointKey: 'codex:test', now: 100, leaseMs: 10 }
    db.bindAgentSession({ ...binding, nativeSessionId: 'first', sessionTokenHash: 'first-hash' })
    expect(db.getCurrentSession('reader', 111)).toBeNull()
    expect(db.getLatestCurrentSession('reader')?.native_session_id).toBe('first')
    expect(db.findCurrentSessionByTokenHash('first-hash', 111)?.agent_id).toBe('reader')
    db.bindAgentSession({ ...binding, now: 112, nativeSessionId: 'second', sessionTokenHash: 'next-hash', allowRebind: true })
    expect(db.findCurrentSessionByTokenHash('first-hash', 113)).toBeNull()
    expect(db.findCurrentSessionByTokenHash('next-hash', 123)?.native_session_id).toBe('second')
  })

  test('revision authorship uses explicit operator authority and leaves history intact after reaching the cap', () => {
    db.upsertAgent({ id: 'writer', tool: 'claude' })
    const { id: messageId } = db.sendDirectMessage({ senderId: 'writer', recipientId: 'user', body: 'first' }).message
    const edit = { editorId: 'user', messageId, newBody: 'operator change' }
    expect(() => db.addMessageRevision(edit)).toThrow()
    expect(db.listMessageRevisions(messageId)).toHaveLength(0)
    db.addMessageRevision({ ...edit, allowOperatorOverride: true, now: 123 })
    expect(db.listMessageRevisions(messageId).map(r => [r.editor_id, r.body])).toEqual([
      ['writer', 'first'], ['user', 'operator change'],
    ])
    const visible = () => db.readInbox({ recipientId: 'user', autoAck: false })[0].message
    expect(JSON.parse(visible().metadata!).edited_at).toBe(123)
    for (let editNumber = 2; editNumber <= 50; editNumber++) {
      db.addMessageRevision({ editorId: 'writer', messageId, newBody: String(editNumber) })
    }
    const history = db.listMessageRevisions(messageId)
    expect(history).toHaveLength(51) // Original text plus the 50 accepted edits.
    expect(history.at(0)?.body).toBe('first')
    expect(() => db.addMessageRevision({ ...edit, allowOperatorOverride: true })).toThrow()
    expect(db.listMessageRevisions(messageId)).toEqual(history)
    expect(visible().body).toBe(history.at(-1)!.body)
  })

  test('creating an existing channel preserves its policies and archive state for ordinary callers', () => {
    db.upsertAgent({ id: 'reader', tool: 'codex' })
    db.upsertAgent({ id: 'writer', tool: 'claude' })
    db.createChannel({ id: '#review', description: 'Original', members: [{ agentId: 'reader', wakeMode: 'passive' }] })
    const requested = { id: '#review', description: 'New', members: [{ agentId: 'reader', wakeMode: 'always' as const }, { agentId: 'writer' }] }
    const channel = db.createChannel({ ...requested, allowModifyExisting: false })
    expect(channel.description).toBe('Original')
    expect(channel.memberPolicies).toContainEqual({ agent_id: 'reader', wake_mode: 'passive' })
    expect(channel.members).toContain('writer')
    db.archiveChannel('#review')
    expect(() => db.createChannel({ ...requested, allowModifyExisting: false })).toThrow()
    expect(db.getChannel('#review')?.archived).toBe(true)
    const changed = db.createChannel({ ...requested, allowModifyExisting: true })
    expect(changed).toMatchObject({ description: 'New', archived: false })
    expect(changed.memberPolicies).toContainEqual({ agent_id: 'reader', wake_mode: 'always' })
  })

  test('free text is single-line, handles remain distinct and rejected aliases preserve the prior roster', () => {
    const original = db.upsertAgent({ id: 'author', tool: 'claude', aliases: ['writer'], displayName: 'Review\nTeam\u0007' })
    expect(original.display_name).toMatch(/^Review\s?Team$/)
    expect(db.createChannel({ id: '#notes', description: 'Review\nqueue\u0001' }).description).toMatch(/^Review\s?queue$/)
    db.upsertAgent({ id: 'reader', tool: 'codex', aliases: ['reviewer'] })
    for (const aliases of [['user'], ['reader'], ['reviewer'], Array.from({ length: 17 }, (_, n) => 'alias-' + n)]) {
      expect(() => db.upsertAgent({ id: 'author', tool: 'claude', aliases })).toThrow()
      expect(JSON.parse(db.getAgent('author')!.aliases)).toEqual(['writer'])
    }
  })

  test('all message entry points and native session binding reject overlong IDs before persisting work', () => {
    db.upsertAgent({ id: 'reader', tool: 'codex' })
    const clientMessageId = 'm'.repeat(257)
    const common = { senderId: 'user', body: 'A status update', clientMessageId }
    expect(() => db.sendDirectMessage({ ...common, recipientId: 'reader' })).toThrow()
    expect(() => db.postChannelMessage({ ...common, channelId: '#general' })).toThrow()
    expect(() => db.sendFanoutMessage({ ...common, recipients: ['reader'] })).toThrow()
    expect(() => db.bindAgentSession({ agentId: 'reader', endpointKey: 'test', nativeSessionId: 's'.repeat(257) })).toThrow()
    expect(db.getLatestCurrentSession('reader')).toBeNull()
    expect(db.readInbox({ recipientId: 'reader' })).toHaveLength(0)
    expect(db.db.query('SELECT id FROM fanouts').all()).toHaveLength(0)
    const boundary = 'm'.repeat(256)
    expect(db.sendDirectMessage({ ...common, recipientId: 'reader', clientMessageId: boundary }).message.client_message_id).toBe(boundary)
  })
})

test('maintenance reclaims expired join-only agents and keeps active owners, addressed messages, and channel history', () => {
  const now = Date.now()
  const old = now - 10 * 60_000
  const workspace = join(stateDir, 'project')
  const ids = ['codex-project-111aaa', 'active', 'recent', 'direct', 'quiet-dm', 'writer', 'mentioned', 'default-owner']
  for (const id of ids) db.upsertAgent({ id, tool: 'codex', now: id === 'recent' ? now : old })
  const ghost = ids[0]
  db.upsertAgent({ id: ghost, workspace, tool: 'codex', now: old })
  const joinId = db.syncWorkspaceChannels(ghost, { now: old }).announcements[0]
  expect(joinId).toBeTruthy()
  db.bindAgentSession({ agentId: ghost, endpointKey: 'codex:test', nativeSessionId: 'pid:10:99', now: old, leaseMs: 100 })
  db.bindAgentSession({ agentId: 'active', endpointKey: 'codex:test', nativeSessionId: 'active-session', now, leaseMs: 60_000 })
  db.setWorkspaceRule(workspace, 'codex', 'default-owner', old)
  db.sendDirectMessage({ senderId: 'user', recipientId: 'direct', body: 'DM', now: old })
  db.sendDirectMessage({ senderId: 'user', recipientId: 'quiet-dm', body: 'Quiet DM', wakeRequired: false, now: old })
  const post = db.postChannelMessage({ senderId: 'writer', channelId: '#general', body: 'Update for @mentioned', now: old })
  expect(post.deliveries.find(d => d.recipient_id === ghost)?.wake_required).toBe(0)

  const options = { now, ghostAgentRetentionMs: 5 * 60_000 }
  expect(db.runMaintenance(options).prunedAgents).toBe(1)
  expect(db.getAgent(ghost)).toBeNull()
  expect(db.getChannel('#project')?.members).not.toContain(ghost)
  expect(db.db.query('SELECT id FROM messages WHERE id = ?').get(joinId)).toBeNull()
  expect(db.db.query('SELECT id FROM messages WHERE id = ?').get(post.message.id)).toBeTruthy()
  expect(db.db.query('SELECT id FROM deliveries WHERE recipient_id = ?').all(ghost)).toHaveLength(0)
  for (const id of ids.slice(1)) expect(db.getAgent(id)?.id).toBe(id)
  expect(db.db.query('PRAGMA foreign_key_check').all()).toHaveLength(0)
  expect(db.runMaintenance(options).prunedAgents).toBe(0)
})

test('concurrent discovery shares one read-only scan and matches only the exact workspace', async () => {
  const workspace = join(stateDir, 'project')
  const child = join(workspace, 'package')
  db.upsertAgent({ id: 'root-agent', tool: 'codex', workspace })
  db.upsertAgent({ id: 'child-agent', tool: 'codex', workspace: child })
  const gate = Promise.withResolvers<void>()
  const calls: string[] = []
  const codexRpc: CodexRpcCaller = async method => {
    calls.push(method)
    if (method === 'thread/loaded/list') {
      await gate.promise
      return { result: { data: ['thread-child'] }, requestSent: true }
    }
    if (method === 'thread/read') {
      return { result: { thread: { id: 'thread-child', cwd: child, status: { type: 'idle' } } }, requestSent: true }
    }
    throw new Error('Unexpected discovery operation')
  }
  const bus = makeDispatcher({ codexRpc, hasLiveConnection: () => true }).dispatcher
  const first = bus.reconcileCodexBindings()
  const second = bus.reconcileCodexBindings()
  gate.resolve()
  await Promise.all([first, second])
  expect(calls).toEqual(['thread/loaded/list', 'thread/read'])
  expect(db.getCurrentSession('root-agent')).toBeNull()
  expect(db.getCurrentSession('child-agent')?.native_session_id).toBe('thread-child')
  expect(await bus.claimUnboundCodexThread(workspace, 'root-agent')).toBeNull()
})

test.each(['expired', 'dead'] as const)('Antigravity holds the delivery when the bound session is %s', async condition => {
  const calls: string[][] = []
  const { dispatcher: bus, roster } = makeDispatcher({
    agyRunner: async args => { calls.push(args); return successfulRun },
  })
  db.upsertAgent({ id: 'reader', tool: 'agy' })
  db.bindAgentSession({
    agentId: 'reader', endpointKey: 'agy:test', nativeSessionId: localCreds.conversationId,
    ...(condition === 'expired' ? { now: 1, leaseMs: 1 } : { pid: 1234, processStartedAt: '1' }),
  })
  roster.setPrivateAgyCredentials('reader', localCreds)
  db.sendDirectMessage({ senderId: 'user', recipientId: 'reader', body: 'pending' })
  await bus.dispatchPending('reader')
  expect(calls).toHaveLength(0)
  expect(db.readInbox({ recipientId: 'reader', autoAck: false })[0].delivery).toMatchObject({ status: 'queued', attempt_count: 0 })
  if (condition === 'dead') expect(roster.getPrivateAgyCredentials('reader')).toBeNull()
})

test('Antigravity selects the installed command independently of stored credentials and validates session coordinates', async () => {
  db.upsertAgent({ id: 'reader', tool: 'agy' })
  const message = db.sendDirectMessage({ senderId: 'user', recipientId: 'reader', body: 'Build finished' }).message
  const fakePath = join(stateDir, 'cached-binary')
  const calls: string[][] = []
  const runner = async (args: string[]) => { calls.push(args); return successfulRun }
  const creds = { ...localCreds, agentApiExe: fakePath }
  const ok = await deliverToAgyConversation({ message, creds, runner })
  expect(ok.outcome).toBe('accepted')
  expect(calls).toHaveLength(1)
  expect(calls[0][0]).not.toBe(fakePath)
  expect(calls[0].slice(-2)[0]).toBe(creds.conversationId)
  expect(calls[0].at(-1)).toContain('Build finished')
  for (const invalid of [{ lsAddress: '192.0.2.1:1' }, { lsAddress: '127.0.0.1:65536' }, { conversationId: '-invalid' }]) {
    const result = await deliverToAgyConversation({ message, creds: { ...creds, ...invalid }, runner })
    expect(result.outcome).toBe('definitely_not_accepted')
  }
  expect(calls).toHaveLength(1)
})

test('an operator-selected Antigravity executable must have private write permissions', async () => {
  const stub = join(stateDir, 'agentapi')
  writeFileSync(stub, '#!/bin/sh\nexit 0\n', { mode: 0o700 })
  const previous = process.env.TURNBUS_AGENTAPI_EXE
  process.env.TURNBUS_AGENTAPI_EXE = stub
  try {
    db.upsertAgent({ id: 'reader', tool: 'agy' })
    const message = db.sendDirectMessage({ senderId: 'user', recipientId: 'reader', body: 'Local fixture' }).message
    const params = { message, creds: localCreds }
    expect((await deliverToAgyConversation(params)).outcome).toBe('accepted')
    chmodSync(stub, 0o770)
    expect((await deliverToAgyConversation(params)).outcome).toBe('definitely_not_accepted')
  } finally {
    if (previous === undefined) delete process.env.TURNBUS_AGENTAPI_EXE
    else process.env.TURNBUS_AGENTAPI_EXE = previous
  }
})

test('the private Antigravity runner caps each output while collecting a successful command', async () => {
  const result = await defaultAgyCommandRunner([process.execPath, '-e',
    "process.stdout.write('a'.repeat(24000)); process.stderr.write('b'.repeat(24000))"], {}, 3000)
  expect(result.exitCode).toBe(0)
  expect(result.timedOut).toBe(false)
  expect(result.stdout).toBe('a'.repeat(16_384))
  expect(result.stderr).toBe('b'.repeat(16_384))
})

test('Codex checks permissions on a private test socket before opening a connection', async () => {
  const path = join(stateDir, 'control.sock')
  let connections = 0
  const listener = createServer(socket => { connections++; socket.destroy() })
  await new Promise<void>((resolve, reject) => listener.once('error', reject).listen(path, resolve))
  try {
    chmodSync(path, 0o666)
    await expect(codexControlRpc('thread/loaded/list', {}, { socketPath: path, timeoutMs: 200 })).rejects.toThrow()
    expect(connections).toBe(0)
  } finally {
    await new Promise<void>((resolve, reject) => listener.close(err => err ? reject(err) : resolve()))
  }
})

test('a late close on a replaced Codex socket preserves the new connection’s pending call', async () => {
  const path = join(stateDir, 'private.sock')
  const listener = createHttpServer()
  const server = new WebSocketServer({ server: listener })
  const replacementRequest = Promise.withResolvers<() => void>()
  server.on('connection', ws => ws.on('message', raw => {
    const req = JSON.parse(raw.toString())
    if (!req.id) return
    const respond = () => ws.send(JSON.stringify({ jsonrpc: '2.0', id: req.id, result: { ok: true } }))
    if (req.method === 'thread/read') replacementRequest.resolve(respond)
    else respond()
  }))
  await new Promise<void>((resolve, reject) => listener.once('error', reject).listen(path, resolve))
  const options = { socketPath: path, timeoutMs: 1500 }
  const observed = spyOn(WebSocket.prototype, 'send')
  try {
    await codexControlRpc('thread/loaded/list', {}, options)
    const original = observed.mock.contexts.find(socket => socket instanceof WebSocket && socket.url.includes(path)) as WebSocket
    expect(original).toBeTruthy()
    // Model a delayed close after an earlier transport error has already started reconnection.
    original.emit('error', new Error('Fixture disconnect'))
    const pending = codexControlRpc('thread/read', { threadId: 'fixture' }, options)
    const respond = await replacementRequest.promise
    original.emit('close', 1000, Buffer.alloc(0))
    respond()
    expect((await pending).result).toEqual({ ok: true })
  } finally {
    observed.mockRestore()
    closeCodexControlConnections()
    for (const ws of server.clients) ws.terminate()
    await new Promise<void>(resolve => server.close(() => resolve()))
    await new Promise<void>(resolve => listener.close(() => resolve()))
  }
})

test('native channel push keeps the role at post time, attributes its assigner and leaves emoji to the UI', async () => {
  for (const id of ['writer', 'reader']) db.upsertAgent({ id, tool: 'claude' })
  const profile = new ProfileStore(db.db)
  const assignment = { agentId: 'writer', channelId: '#general', assignedBy: 'user' }
  profile.setRole({ ...assignment, title: 'Build lead', emoji: '🔧' })
  const post = db.postChannelMessage({ senderId: 'writer', channelId: '#general', body: '@reader build passed' })
  profile.snapshotMessageRole(post.message.id, '#general', 'writer')
  profile.setRole({ ...assignment, title: 'Reviewer', emoji: '🔍' })
  const received: string[] = []
  const bus = makeDispatcher({ sendViaClaudeAdapterWs: async (_, payload) => {
    received.push(payload.content)
    expect(payload.meta.from).toBe('writer')
    return { sent: true, ackedByAdapter: true }
  }}).dispatcher
  await bus.dispatchPending('reader')
  expect(received).toHaveLength(1)
  expect(received[0]).toContain('Build lead')
  expect(received[0]).toMatch(/assigned by user/i)
  expect(received[0]).not.toContain('Reviewer')
  expect(received[0]).not.toContain('🔧')
})

test('the Web UI migrates a persistent credential into the current tab and clears the persistent copy', async () => {
  const html = await Bun.file(new URL('../src/ui.html', import.meta.url)).text()
  const script = html.split('<script>')[1].split('const UI_TOKEN')[0]
  const tokenKey = 'turnbus_ui_token'
  const stored = 'synthetic-browser-credential'
  function storage() {
    const items = new Map<string, string>()
    return { getItem: (k: string) => items.get(k) ?? null, setItem: (k: string, v: string) => items.set(k, v), removeItem: (k: string) => items.delete(k) }
  }
  const localStorage = storage()
  const sessionStorage = storage()
  localStorage.setItem(tokenKey, stored)
  const location = { hash: '', pathname: '/', search: '' }
  const globals = { localStorage, sessionStorage, location, window: { location, prompt: () => null }, history: { replaceState() {} }, URLSearchParams }
  const resolveToken = () => runInNewContext(script + '\nresolveUiToken()', globals)
  expect(resolveToken()).toBe(stored)
  expect(localStorage.getItem(tokenKey)).toBeNull()
  expect(sessionStorage.getItem(tokenKey)).toBe(stored)
  location.hash = '#token=new-synthetic-credential'
  expect(resolveToken()).toBe('new-synthetic-credential')
  expect(localStorage.getItem(tokenKey)).toBeNull()
  expect(sessionStorage.getItem(tokenKey)).toBe('new-synthetic-credential')
})

test('several Web UI refreshes during a pending snapshot result in a single follow-up fetch', async () => {
  const html = await Bun.file(new URL('../src/ui.html', import.meta.url)).text()
  const refreshCode = html.slice(html.indexOf('function refreshState()'), html.indexOf('function connectWs()'))
  const firstFetch = Promise.withResolvers<object>()
  const renders: boolean[] = []
  const state = { paused: false }
  let fetched = 0
  const loadState = async (path: string) => {
    expect(path).toBe('/api/ui/state')
    fetched++
    return fetched === 1 ? firstFetch.promise : { paused: true, messages: [{ seq: 2 }] }
  }
  const noop = () => {}
  const refresh = runInNewContext(refreshCode + '\nrefreshState', {
    state, apiFetch: loadState, refreshInFlight: null, refreshQueued: false,
    updatePauseButton: noop, renderViewHeading: noop, renderSidebar: noop, renderTimelineTools: noop,
    renderStream: () => renders.push(state.paused), console,
  }) as () => Promise<void>
  const updates = [refresh(), refresh(), refresh(), refresh()]
  expect(fetched).toBe(1)
  firstFetch.resolve({ paused: false, messages: [{ seq: 1 }] })
  await Promise.all(updates)
  expect(fetched).toBe(2)
  expect(renders).toEqual([false, true])
})

test('maintenance keeps a join announcement used by a later channel reply', () => {
  const old = Date.now() - 600_000
  const id = 'codex-project-bb1111'
  db.upsertAgent({ id, tool: 'codex', workspace: join(stateDir, 'project'), now: old })
  const joinId = db.syncWorkspaceChannels(id, { now: old }).announcements[0]
  expect(joinId).toBeTruthy()
  const post = db.postChannelMessage({ senderId: 'user', channelId: '#project', body: 'Welcome!', replyToId: joinId })
  db.runMaintenance()
  expect(db.readChannelHistory({ callerId: 'user', channelId: '#project' }).map(m => m.id)).toEqual([joinId, post.message.id])
  expect(db.db.query('PRAGMA foreign_key_check').all()).toHaveLength(0)
})
