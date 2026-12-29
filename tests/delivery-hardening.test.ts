import { afterEach, expect, test } from 'bun:test'
import { chmodSync, mkdtempSync, rmSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { TurnBusDB, type DeliveryRecord } from '../src/db.ts'
import { PushDispatcher, type PushDispatcherDeps } from '../src/push-dispatcher.ts'
import { RosterManager } from '../src/roster.ts'

const openDatabases: TurnBusDB[] = []
afterEach(() => {
  for (const db of openDatabases.splice(0)) db.close()
})

function openMemoryDb(): TurnBusDB {
  const db = new TurnBusDB()
  openDatabases.push(db)
  return db
}

function delivery(db: TurnBusDB, id: number): DeliveryRecord {
  return db.db.query<DeliveryRecord, [number]>('SELECT * FROM deliveries WHERE id = ?').get(id)!
}

function attempts(db: TurnBusDB, id: number) {
  return db.db.query<{ stage: string; outcome: string }, [number]>(
    'SELECT stage, outcome FROM delivery_attempts WHERE delivery_id = ? ORDER BY id'
  ).all(id)
}

function send(db: TurnBusDB, recipientId: string, body = 'A message') {
  return db.sendDirectMessage({ senderId: 'user', recipientId, body }).delivery
}

async function withDispatcher(
  options: Omit<Partial<PushDispatcherDeps>, 'db' | 'roster'>,
  run: (db: TurnBusDB, dispatcher: PushDispatcher, roster: RosterManager) => Promise<void>
) {
  const db = new TurnBusDB()
  const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-delivery-'))
  const roster = new RosterManager(db, stateDir)
  const dispatcher = new PushDispatcher({
    db, roster,
    sendViaClaudeAdapterWs: async () => ({ sent: false, ackedByAdapter: false }),
    codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    ...options,
  })
  try {
    await run(db, dispatcher, roster)
  } finally {
    await dispatcher.shutdown()
    db.close()
    rmSync(stateDir, { recursive: true, force: true })
  }
}

test('stable holds retry slowly, notify once per reason and wake on a capability change', async () => {
  let connected = false
  const transitions: string[] = []
  const notifications: string[] = []
  await withDispatcher({
    sendViaClaudeAdapterWs: async () => ({ sent: connected, ackedByAdapter: connected }),
    onHoldTransition: (_id, _recipient, reason) => transitions.push(reason),
    onDeliveryStateChange: (_id, _message, _recipient, status) => notifications.push(status),
  }, async (db, dispatcher) => {
    db.upsertAgent({ id: 'reader', tool: 'claude' })
    const { id } = send(db, 'reader')
    for (let index = 0; index < 6; index++) {
      if (index > 0) expect(db.wakeHeldDeliveries('reader')).toBe(1)
      expect(await dispatcher.dispatchPending('reader')).toBe(1)
      const row = delivery(db, id)
      expect(row.next_retry_at! - row.last_hold_at!).toBe(30 * 60_000)
      expect(row).toMatchObject({
        status: 'queued', hold_reason: 'claude_channel_unavailable', hold_count: index + 1,
        last_hold_at: expect.any(Number), attempt_count: 0, active_claim_token: null,
      })
      expect(await dispatcher.dispatchPending('reader')).toBe(0)
    }
    expect(attempts(db, id)).toEqual([{ stage: 'claude_channel_unavailable', outcome: 'definitely_not_accepted' }])
    expect(transitions).toEqual(['claude_channel_unavailable'])
    expect(notifications).toEqual(['queued'])

    const secondReason = db.claimDeliveriesForDispatch({ recipientId: 'reader', now: delivery(db, id).next_retry_at! })[0]
    db.completeDeliveryAttempt({
      deliveryId: id, claimToken: secondReason.claimToken, outcome: 'definitely_not_accepted',
      stage: 'adapter_restarting', holdInInbox: true, retryDelayMs: 300_000,
    })
    expect(attempts(db, id).map(attempt => attempt.stage)).toEqual(['claude_channel_unavailable', 'adapter_restarting'])
    expect(delivery(db, id)).toMatchObject({ hold_reason: 'adapter_restarting', hold_count: 7, attempt_count: 0 })

    connected = true
    dispatcher.wakeHeldForRecipient('reader')
    await dispatcher.shutdown()
    expect(delivery(db, id)).toMatchObject({
      status: 'pushed', hold_reason: null, hold_count: 0, last_hold_at: null, attempt_count: 1,
    })
    expect(attempts(db, id).map(attempt => attempt.outcome)).toEqual([
      'definitely_not_accepted', 'definitely_not_accepted', 'accepted',
    ])
  })
})

function setAgyCredentials(roster: RosterManager) {
  roster.setPrivateAgyCredentials('reader', {
    conversationId: 'conversation-test', lsAddress: '127.0.0.1:12345', csrfToken: 'test-token', updatedAt: Date.now(),
  })
}

test('delivery issue totals include the full backlog while the issue list stays bounded', () => {
  const db = openMemoryDb()
  db.upsertAgent({ id: 'reader', tool: 'claude' })
  for (let i = 0; i < 52; i++) {
    const { id } = send(db, 'reader')
    db.db.query("UPDATE deliveries SET hold_reason = 'claude_channel_unavailable' WHERE id = ?").run(id)
  }
  for (const status of ['unknown', 'failed', 'pushed']) {
    const { id } = send(db, 'reader')
    db.db.query('UPDATE deliveries SET status = ? WHERE id = ?').run(status, id)
  }
  expect(db.getStuckDeliveries()).toHaveLength(50)
  expect(db.getDeliveryIssueCounts()).toEqual({ held: 52, unknown: 1, failed: 1, pushedUnacked: 1 })
})

test.each(['matched', 'unmatched', 'unreadable'] as const)('Codex missing submission with %s turn history', async evidence => {
  const calls: string[] = []
  let clientId: string
  let historyReads = 0
  await withDispatcher({
    codexRpc: async (method, params) => {
      calls.push(method)
      if (method === 'thread/read') return { requestSent: true, result: { thread: { id: 'native-thread', status: { type: 'idle' } } } }
      if (method === 'thread/queue/add') {
        clientId = (params as { clientUserMessageId: string }).clientUserMessageId
        return { requestSent: true, result: { queuedSubmission: { id: 'queued-item' } } }
      }
      if (method === 'thread/turns/list') {
        historyReads++
        expect(params).toMatchObject({ threadId: 'native-thread', itemsView: 'full', limit: 5 })
        if (evidence === 'unreadable') throw new Error('History unavailable')
        return { requestSent: true, result: { data: [{ id: 'started-turn', items: [
          { type: 'userMessage', clientId: evidence === 'matched' && historyReads === 2 ? clientId : 'an-unrelated-message' },
        ] }] } }
      }
      throw new Error('queued submission not found')
    },
  }, async (db, dispatcher) => {
    db.upsertAgent({ id: 'reader', tool: 'codex' })
    db.bindAgentSession({ agentId: 'reader', endpointKey: 'codex:local', nativeSessionId: 'native-thread' })
    const { id } = send(db, 'reader')
    expect(await dispatcher.dispatchPending('reader')).toBe(1)
    expect(await dispatcher.dispatchPending('reader')).toBe(0)
    expect(calls.slice(0, 3)).toEqual(['thread/read', 'thread/queue/add', 'thread/queue/start'])
    const expectedReads = { matched: 2, unmatched: 3, unreadable: 1 }[evidence]
    expect(calls.slice(3)).toEqual(Array(expectedReads).fill('thread/turns/list'))
    if (evidence === 'matched') {
      expect(delivery(db, id).status).toBe('pushed')
      expect(attempts(db, id)).toEqual([{ stage: 'queue_auto_started', outcome: 'accepted' }])
      const receipt = db.db.query('SELECT native_receipt FROM delivery_attempts WHERE delivery_id = ?').get(id) as { native_receipt: string }
      expect(JSON.parse(receipt.native_receipt)).toMatchObject({ startedTurnId: 'started-turn', queuedSubmissionId: 'queued-item' })
    } else {
      expect(delivery(db, id).status).toBe('unknown')
      expect(attempts(db, id)).toEqual([{ stage: 'queue_accepted_start_unconfirmed', outcome: 'unknown' }])
    }
  })
})

test.each([
  ['agentapi_nonzero_exit', 'agy'],
  ['thread_read_failed', 'codex'],
  ['queue_add_rejected', 'codex'],
  ['blocked_on_approval_or_input', 'codex'],
] as const)('wake budget is not spent on %s', async (stage, tool) => {
  let allow = false
  await withDispatcher({
    maxWakesPerMinute: 1,
    agyRunner: async () => ({ exitCode: allow ? 0 : 1, stdout: '', stderr: 'Command rejected', timedOut: false }),
    codexRpc: async method => {
      if (method === 'thread/read') {
        if (!allow && stage === 'thread_read_failed') throw new Error('Could not read the thread')
        const activeFlags = !allow && stage === 'blocked_on_approval_or_input' ? ['waitingOnApproval'] : []
        return { requestSent: true, result: { thread: { id: 'thread-test', status: { type: 'idle', activeFlags } } } }
      }
      if (method === 'thread/queue/add') {
        if (!allow && stage === 'queue_add_rejected') throw Object.assign(new Error('Queue refused the request'), { rpcErrorCode: -32602 })
        return { requestSent: true, result: { queuedSubmission: { id: 'submission-test' } } }
      }
      if (method === 'thread/queue/start') return { requestSent: true, result: {} }
      throw new Error('Unexpected RPC ' + method)
    },
  }, async (db, dispatcher, roster) => {
    db.upsertAgent({ id: 'reader', tool })
    if (tool === 'agy') setAgyCredentials(roster)
    else db.bindAgentSession({ agentId: 'reader', endpointKey: 'codex:test', nativeSessionId: 'thread-test' })

    const first = send(db, 'reader', 'Refused')
    expect(await dispatcher.dispatchPending('reader')).toBe(1)
    expect(attempts(db, first.id)).toEqual([{ stage, outcome: 'definitely_not_accepted' }])

    allow = true
    const second = send(db, 'reader', 'Accepted')
    expect(await dispatcher.dispatchPending('reader')).toBe(1)
    expect(delivery(db, second.id).status).toBe('pushed')
  })
})

test.each(['accepted', 'unknown'] as const)('%s consumes wake budget', async outcome => {
  await withDispatcher({
    maxWakesPerMinute: 1,
    sendViaClaudeAdapterWs: async () => ({ sent: true, ackedByAdapter: outcome === 'accepted' }),
  }, async (db, dispatcher) => {
    db.upsertAgent({ id: 'reader', tool: 'claude' })
    const first = send(db, 'reader', 'Sent')
    const second = send(db, 'reader', 'Budget exhausted')
    expect(await dispatcher.dispatchPending('reader')).toBe(2)
    expect(attempts(db, first.id)[0].outcome).toBe(outcome)
    expect(delivery(db, second.id)).toMatchObject({ status: 'queued', hold_reason: 'wake_rate_limited', attempt_count: 0 })
  })
})

test.each([
  'rpc error: code = Unavailable desc = dial tcp 127.0.0.1:12345: connect: connection refused',
  'ECONNREFUSED 127.0.0.1:12345',
  'connect: connection refused',
  'language server is unreachable',
])('stale Antigravity credentials are discarded after %s', async stderr => {
  let calls = 0
  await withDispatcher({
    agyRunner: async () => {
      calls++
      return { exitCode: 1, stdout: '', stderr, timedOut: false }
    },
  }, async (db, dispatcher, roster) => {
    db.upsertAgent({ id: 'reader', tool: 'agy' })
    setAgyCredentials(roster)
    const { id } = send(db, 'reader')
    expect(await dispatcher.dispatchPending('reader')).toBe(1)
    expect(roster.getPrivateAgyCredentials('reader')).toBeNull()
    expect(delivery(db, id)).toMatchObject({ status: 'queued', hold_reason: 'missing_agy_credentials', attempt_count: 0 })
    db.wakeHeldDeliveries('reader')
    expect(await dispatcher.dispatchPending('reader')).toBe(1)
    expect(calls).toBe(1)
    expect(attempts(db, id)).toEqual([{ stage: 'missing_agy_credentials', outcome: 'definitely_not_accepted' }])
  })
})

test('shutdown drains a claimed delivery before returning and leaves later messages unclaimed', async () => {
  const started = Promise.withResolvers<void>()
  const finish = Promise.withResolvers<void>()
  await withDispatcher({
    sendViaClaudeAdapterWs: async () => {
      started.resolve()
      await finish.promise
      return { sent: true, ackedByAdapter: true }
    },
  }, async (db, dispatcher) => {
    db.upsertAgent({ id: 'reader', tool: 'claude' })
    const first = send(db, 'reader', 'Already being sent')
    const second = send(db, 'reader', 'Still queued')
    const dispatched = dispatcher.dispatchPending('reader')
    await started.promise
    const stopped = dispatcher.shutdown()
    try {
      expect(await dispatcher.dispatchPending('reader')).toBe(0)
      expect(delivery(db, first.id).status).toBe('pushing')
    } finally {
      finish.resolve()
      await stopped
    }
    expect(await dispatched).toBe(1)
    expect(delivery(db, first.id)).toMatchObject({ status: 'pushed', active_claim_token: null })
    expect(attempts(db, first.id)).toEqual([{ stage: 'claude_channel_emitted', outcome: 'accepted' }])
    expect(delivery(db, second.id)).toMatchObject({ status: 'queued', attempt_count: 0 })
    expect(attempts(db, second.id)).toEqual([])
  })
})

test('startup recovery distinguishes claims and reserved replies from uncertain sends and expires waits', () => {
  const db = openMemoryDb()
  db.upsertAgent({ id: 'sender', tool: 'claude' })
  db.upsertAgent({ id: 'reader', tool: 'codex' })
  const unsent = send(db, 'reader', 'Never sent')
  const sent = send(db, 'reader', 'Maybe received')
  const [unsentClaim, sentClaim] = db.claimDeliveriesForDispatch({ recipientId: 'reader' })
  db.checkpointAttemptStage({ claimToken: sentClaim.claimToken, stage: 'queue_starting' })

  const pending = db.sendDirectMessage({ senderId: 'sender', recipientId: 'reader', body: 'Awaiting reply', waitSeconds: 30 })
  const reserved = db.sendDirectMessage({ senderId: 'sender', recipientId: 'reader', body: 'Reply arrived', waitSeconds: 30 })
  const reply = db.sendDirectMessage({
    senderId: 'reader', recipientId: 'sender', body: 'Reserved for caller', replyToId: reserved.message.id,
  })
  expect(reply.matchedWaitId).toBe(reserved.waitId)

  const now = Date.now()
  expect(db.recoverInterruptedDeliveries(now)).toEqual({ requeued: 2, markedUnknown: 1, expiredWaits: 2 })
  expect(delivery(db, unsent.id)).toMatchObject({ status: 'queued', attempt_count: 0, active_claim_token: null, next_retry_at: now })
  expect(delivery(db, sent.id)).toMatchObject({ status: 'unknown', attempt_count: 1, active_claim_token: null, next_retry_at: null })
  expect(delivery(db, reply.delivery.id)).toMatchObject({ status: 'queued', attempt_count: 0, active_claim_token: null })
  expect(attempts(db, unsentClaim.delivery.id)).toEqual([{ stage: 'claimed', outcome: 'definitely_not_accepted' }])
  expect(attempts(db, sent.id)).toEqual([{ stage: 'queue_starting', outcome: 'unknown' }])
  for (const id of [pending.waitId, reserved.waitId]) {
    expect(db.db.query('SELECT status FROM reply_waits WHERE id = ?').get(id)).toEqual({ status: 'expired' })
  }
  expect(db.recoverInterruptedDeliveries(now)).toEqual({ requeued: 0, markedUnknown: 0, expiredWaits: 0 })
})

test('maintenance caps completed attempts, prunes older rows and preserves active work and history', () => {
  const db = openMemoryDb()
  db.upsertAgent({ id: 'reader', tool: 'codex', now: 100 })
  db.upsertAgent({ id: 'unused', tool: 'claude', now: 100 })
  db.upsertAgent({ id: 'recent', tool: 'claude', now: 10_000 })
  db.upsertAgent({ id: 'author', tool: 'claude', now: 100 })
  db.sendDirectMessage({ senderId: 'author', recipientId: 'user', body: 'Retained history', now: 100 })
  const oldSession = db.bindAgentSession({
    agentId: 'reader', endpointKey: 'codex:test', nativeSessionId: 'old-thread', now: 100,
  }).session!
  const currentSession = db.bindAgentSession({
    agentId: 'reader', endpointKey: 'codex:test', nativeSessionId: 'current-thread', now: 5_000, allowRebind: true,
  }).session!
  const { delivery: { id } } = db.sendDirectMessage({ senderId: 'user', recipientId: 'reader', body: 'Retry', now: 100 })
  for (const [index, now] of [1_000, 9_000, 9_100, 9_200].entries()) {
    const [claim] = db.claimDeliveriesForDispatch({ recipientId: 'reader', now })
    db.completeDeliveryAttempt({
      deliveryId: id, claimToken: claim.claimToken, outcome: 'definitely_not_accepted',
      stage: 'retry_' + index, retryDelayMs: 0, now,
    })
  }
  db.claimDeliveriesForDispatch({ recipientId: 'reader', now: 9_300 })
  expect(db.runMaintenance({
    now: 10_000, attemptRetentionMs: 2_000, maxAttemptsPerDelivery: 2, sessionRetentionMs: 1_000, staleAgentRetentionMs: 1_000,
  })).toEqual({ prunedAttempts: 2, prunedSessions: 1, prunedAgents: 1, droppedDeliveries: 0 })
  expect(attempts(db, id).map(({ stage }) => stage)).toEqual(['retry_2', 'retry_3', 'claimed'])
  expect(db.db.query('SELECT id FROM agent_sessions WHERE id = ?').get(oldSession.id)).toBeNull()
  expect(db.getCurrentSession('reader', 10_000)?.id).toBe(currentSession.id)
  expect(db.getAgent('unused')).toBeNull()
  for (const agentId of ['reader', 'author', 'recent', 'user']) expect(db.getAgent(agentId)).not.toBeNull()
})

test('opening an existing database migrates delivery columns and makes all SQLite files private', () => {
  const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-database-'))
  const path = join(stateDir, 'turnbus.sqlite')
  try {
    let id: number
    const db = new TurnBusDB(path)
    try {
      db.upsertAgent({ id: 'reader', tool: 'claude' })
      id = send(db, 'reader').id
      db.db.exec(`
        ALTER TABLE deliveries DROP COLUMN hold_reason;
        ALTER TABLE deliveries DROP COLUMN hold_count;
        ALTER TABLE deliveries DROP COLUMN last_hold_at;
      `)
      for (const suffix of ['', '-wal', '-shm']) chmodSync(path + suffix, 0o644)
      const migrated = new TurnBusDB(path)
      try {
        expect(delivery(migrated, id)).toMatchObject({ status: 'queued', hold_reason: null, hold_count: 0, last_hold_at: null })
        for (const suffix of ['', '-wal', '-shm']) expect(statSync(path + suffix).mode & 0o777).toBe(0o600)
        expect(migrated.runMaintenance({ checkpointWal: true })).toEqual({ prunedAttempts: 0, prunedSessions: 0, prunedAgents: 0, droppedDeliveries: 0 })
      } finally {
        migrated.close()
      }
    } finally {
      db.close()
    }
    const reopened = new TurnBusDB(path)
    try {
      expect(delivery(reopened, id).hold_count).toBe(0)
    } finally {
      reopened.close()
    }
  } finally {
    rmSync(stateDir, { recursive: true, force: true })
  }
})

test('channel replies ack their parent and mark-read distinguishes actionable from passive deliveries', () => {
  const db = openMemoryDb()
  db.upsertAgent({ id: 'writer', tool: 'claude' })
  db.upsertAgent({ id: 'reader', tool: 'codex' })
  db.createChannel({ id: '#chat', members: [{ agentId: 'writer' }, { agentId: 'reader' }] })
  const parent = db.postChannelMessage({ senderId: 'writer', channelId: '#chat', body: '@reader please reply' })
  db.postChannelMessage({ senderId: 'writer', channelId: '#chat', body: 'General update' })
  db.sendDirectMessage({ senderId: 'writer', recipientId: 'reader', body: 'Inbox-only DM', wakeRequired: false })
  expect(db.getUnreadCounts('reader')).toEqual({ actionable: 2, passive: 1, total: 3, held: 0, unknown: 0 })

  db.postChannelMessage({ senderId: 'reader', channelId: '#chat', body: 'Here is the reply', replyToId: parent.message.id })
  const acknowledged = db.db.query('SELECT status, ack_source FROM deliveries WHERE message_id = ? AND recipient_id = ?')
    .get(parent.message.id, 'reader')
  expect(acknowledged).toEqual({ status: 'acked', ack_source: 'correlated_reply' })
  expect(db.getUnreadCounts('reader')).toEqual({ actionable: 1, passive: 1, total: 2, held: 0, unknown: 0 })

  expect(db.ackAllUnread('reader', { channelId: '#chat' })).toBe(0)
  expect(db.ackAllUnread('reader')).toBe(1)
  expect(db.ackAllUnread('reader', { channelId: '#chat', includePassive: true })).toBe(1)
  expect(db.getUnreadCounts('reader').total).toBe(0)
})

test('the Web UI includes operator and view mark-read controls, older pages and delivery issues', async () => {
  const html = await Bun.file(new URL('../src/ui.html', import.meta.url)).text()
  expect(html).toContain('Mark operator inbox read')
  expect(html).toContain('Mark channel read')
  expect(html).toContain('Mark agent inbox read')
  expect(html).toContain('/api/messages/mark-read')
  expect(html).toContain('Load older messages')
  expect(html).toContain('/api/ui/state?before_seq=')
  expect(html).toContain('Delivery issues')
  expect(html).toContain('data.stuckDeliveries')
  expect(html).toContain('delivery.hold_reason')
  expect(html).toContain('delivery.hold_count')
})
