import { describe, expect, test } from 'bun:test'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { startTurnBusDaemon } from '../src/daemon.ts'

describe('DM sender hold signal (item C)', () => {
  test('surfaces held=true, hold_reason=codex_unbound, and delivery_notice immediately for unbound or provisional Codex recipients', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-send-hold-'))
    const daemon = await startTurnBusDaemon({
      port: 0,
      stateDir,
      reconcileIntervalMs: 0,
      codexRpc: async () => ({ requestSent: true, result: { data: [] } }),
    })

    try {
      const baseUrl = `http://127.0.0.1:${daemon.port}`
      const uiHeaders = {
        'x-turnbus-ui-token': daemon.auth.uiToken,
        'Content-Type': 'application/json',
      }

      // 1. Unbound Codex handle (no session at all).
      daemon.db.upsertAgent({ id: 'codex-unbound-a', tool: 'codex', workspace: '/tmp/ws-a' })
      const resUnbound = await fetch(`${baseUrl}/api/messages/send`, {
        method: 'POST',
        headers: { ...uiHeaders, 'x-turnbus-caller': 'user' },
        body: JSON.stringify({
          caller_id: 'user',
          to: 'codex-unbound-a',
          message: 'Ping unbound codex',
          wait_seconds: 0,
        }),
      })
      const dataUnbound = (await resUnbound.json()) as any
      expect(resUnbound.status).toBe(200)
      expect(dataUnbound.ok).toBe(true)
      expect(dataUnbound.held).toBe(true)
      expect(dataUnbound.hold_reason).toBe('codex_unbound')
      expect(String(dataUnbound.delivery_notice)).toContain('codex_unbound')

      // 2. Provisionally bound Codex handle (pid:... session).
      daemon.db.upsertAgent({ id: 'codex-provisional-b', tool: 'codex', workspace: '/tmp/ws-b' })
      daemon.db.bindAgentSession({
        agentId: 'codex-provisional-b',
        endpointKey: 'codex:pid:99999:123456',
        nativeSessionId: 'pid:99999:123456',
        workspace: '/tmp/ws-b',
        nativeStatus: 'online',
      })
      const resProvisional = await fetch(`${baseUrl}/api/messages/send`, {
        method: 'POST',
        headers: { ...uiHeaders, 'x-turnbus-caller': 'user' },
        body: JSON.stringify({
          caller_id: 'user',
          to: 'codex-provisional-b',
          message: 'Ping provisional codex',
          wait_seconds: 0,
        }),
      })
      const dataProvisional = (await resProvisional.json()) as any
      expect(resProvisional.status).toBe(200)
      expect(dataProvisional.held).toBe(true)
      expect(dataProvisional.hold_reason).toBe('codex_unbound')
      expect(String(dataProvisional.delivery_notice)).toContain('codex-provisional-b')

      // 3. Real-thread-bound Codex handle should NOT report codex_unbound.
      daemon.db.upsertAgent({ id: 'codex-bound-c', tool: 'codex', workspace: '/tmp/ws-c' })
      daemon.db.bindAgentSession({
        agentId: 'codex-bound-c',
        endpointKey: 'codex:01a11111-2222-7333-8444-555555555555',
        nativeSessionId: '01a11111-2222-7333-8444-555555555555',
        workspace: '/tmp/ws-c',
        nativeStatus: 'idle',
      })
      const resBound = await fetch(`${baseUrl}/api/messages/send`, {
        method: 'POST',
        headers: { ...uiHeaders, 'x-turnbus-caller': 'user' },
        body: JSON.stringify({
          caller_id: 'user',
          to: 'codex-bound-c',
          message: 'Ping bound codex',
          wait_seconds: 0,
        }),
      })
      const dataBound = (await resBound.json()) as any
      expect(resBound.status).toBe(200)
      expect(dataBound.held).toBe(false)
      expect(dataBound.hold_reason).toBeNull()
      expect(dataBound.delivery_notice).toBeNull()

      // A retry on a bound recipient should still report an already stored hold.
      const sent = daemon.db.sendDirectMessage({
        senderId: 'user',
        recipientId: 'codex-bound-c',
        body: 'Wait for approval',
        clientMessageId: 'approval-hold',
        wakeRequired: true,
      })
      const claim = daemon.db.claimDeliveriesForDispatch({ recipientId: 'codex-bound-c' })
        .find(item => item.delivery.id === sent.delivery.id)!
      daemon.db.completeDeliveryAttempt({
        deliveryId: claim.delivery.id,
        claimToken: claim.claimToken,
        outcome: 'definitely_not_accepted',
        stage: 'waiting_on_approval',
        holdInInbox: true,
        retryDelayMs: 60_000,
      })
      const retry = await fetch(`${baseUrl}/api/messages/send`, {
        method: 'POST',
        headers: uiHeaders,
        body: JSON.stringify({
          to: 'codex-bound-c',
          message: 'Wait for approval',
          client_message_id: 'approval-hold',
        }),
      })
      expect(retry.status).toBe(200)
      expect(await retry.json()).toMatchObject({
        deduplicated: true,
        delivery_status: 'queued',
        held: true,
        hold_reason: 'waiting_on_approval',
        delivery_notice: expect.stringContaining('waiting_on_approval'),
      })

      // 4. Wake-disabled DM should not flag codex_unbound hold.
      const resNoWake = await fetch(`${baseUrl}/api/messages/send`, {
        method: 'POST',
        headers: { ...uiHeaders, 'x-turnbus-caller': 'user' },
        body: JSON.stringify({
          caller_id: 'user',
          to: 'codex-unbound-a',
          message: 'Passive note',
          wake: false,
          wait_seconds: 0,
        }),
      })
      const dataNoWake = (await resNoWake.json()) as any
      expect(resNoWake.status).toBe(200)
      expect(dataNoWake.held).toBe(false)
      expect(dataNoWake.hold_reason).toBeNull()
    } finally {
      await daemon.stop()
      rmSync(stateDir, { recursive: true, force: true })
    }
  }, 15_000)
})
