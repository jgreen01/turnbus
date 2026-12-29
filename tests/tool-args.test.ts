import { describe, expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { renderToolDocs } from '../scripts/render-tool-docs.ts'
import { startTurnBusDaemon } from '../src/daemon.ts'
import { TurnBusDB } from '../src/db.ts'
import { TOOLS, TOOL_EXAMPLES, validateToolArgs } from '../src/mcp-tools.ts'
import { RosterManager } from '../src/roster.ts'

const rejected = (name: string, args: unknown): string => {
  const result = validateToolArgs(name, args)
  expect(result.ok).toBe(false)
  return result.ok ? '' : result.error
}
const accepted = (name: string, args: unknown): Record<string, any> => {
  const result = validateToolArgs(name, args)
  if (!result.ok) throw new Error(result.error)
  return result.args
}

describe('tool argument checks', () => {
  test('every tool has an example that passes its own check, and the reference is current', () => {
    for (const { name } of TOOLS) accepted(name, TOOL_EXAMPLES[name])
    expect(Object.keys(TOOL_EXAMPLES).sort()).toEqual(TOOLS.map(t => t.name).sort())
    expect(readFileSync(join(__dirname, '..', 'docs', 'tools.md'), 'utf8')).toBe(renderToolDocs())
  })

  test('a misnamed or missing parameter is explained', () => {
    const error = rejected('send_message', { to: 'bob', body: 'hello' })
    expect(error).toContain('nothing was sent')
    expect(error).toContain('unknown parameter "body" (did you mean "message"?)')
    expect(error).toContain('missing required parameter "message"')
    expect(error).toContain('Example: {"to":"codex-backend"')
    expect(rejected('edit_message', { message_id: 'a', message: 'x' })).toContain('did you mean "text"?')
    expect(rejected('join_channel', {})).toContain('missing required parameter "channel"')
  })

  test('placeholders, wrong types and channel recipients are refused', () => {
    for (const message of ['undefined', ' NULL ', '[object Object]', '   ']) rejected('send_message', { to: 'bob', message })
    rejected('reply_message', { reply_to_id: 'undefined', message: 'x' })
    rejected('rename_agent', { new_handle: 'undefined' })
    rejected('send_message', { to: 'bob', message: { text: 'x' } })
    expect(rejected('send_message', { to: '#general', message: 'x' })).toContain('post_channel')
    expect(rejected('fanout_message', { to: 'bob', message: 'x' })).toContain('array of strings')
    rejected('fanout_message', { to: [], message: 'x' })
    rejected('ack_messages', { ids: 'abc' })
    rejected('join_channel', { channel: '#a', wake_mode: 'loud' })
    rejected('set_status', {})
    rejected('rename_agent', {})
  })

  test('edge cases found in review', () => {
    expect(rejected('send_message', { to: 'bob', message: 'hi', constructor: 'x', toString: 'y' })).toContain('unknown parameter "constructor"')
    expect(rejected('send_message', { to: 'bob', message: 'hi', body: null })).toContain('unknown parameter "body"')
    rejected('send_message', { to: 'bob', message: 'hi', reply_to_id: '#' })
    rejected('ack_messages', { ids: ['#'] })
    rejected('set_status', { clear: false })
    rejected('check_messages', { limit: 2.5 })
    rejected('read_channel', { channel: '#a', after_seq: -1 })
    // Real names and free text are left alone; the daemon decides whether a name exists.
    accepted('send_message', { to: '@null', message: 'hi' })
    accepted('post_channel', { channel: '#undefined', message: 'hi' })
    accepted('set_status', { message: 'Null' })
    accepted('create_channel', { channel: '#backend', description: 'Undefined' })
    accepted('send_message', { to: 'bob', message: '#undefined' })
  })

  test('the CLI refuses an unquoted message instead of sending its first word', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-cli-args-'))
    const daemon = startTurnBusDaemon({ port: 0, stateDir, reconcileIntervalMs: 0 })
    daemon.db.upsertAgent({ id: 'bob', tool: 'codex' })
    const run = async (...args: string[]) => {
      const proc = Bun.spawn([process.execPath, join(__dirname, '..', 'src', 'cli.ts'), '--as-operator', ...args], {
        env: { ...process.env, HOME: stateDir, TURNBUS_STATE_DIR: stateDir, TURNBUS_URL: `http://127.0.0.1:${daemon.port}` },
        stdout: 'pipe',
        stderr: 'pipe',
      })
      const stderr = await new Response(proc.stderr).text()
      return { code: await proc.exited, stderr }
    }
    try {
      const unquoted = await run('send', 'bob', 'hello', 'world', '--from', 'user')
      expect(unquoted.code).toBe(1)
      expect(unquoted.stderr).toContain("unexpected argument 'world'")
      expect((await run('post', '#general', 'hi', 'there', '--from', 'user')).code).toBe(1)
      expect((await run('fanout', 'bob', 'hi', '--wait-for', 'most', '--from', 'user')).code).toBe(1)

      const badQuorum = await fetch(`http://127.0.0.1:${daemon.port}/api/messages/fanout`, {
        method: 'POST',
        headers: { 'x-turnbus-ui-token': daemon.auth.uiToken, 'Content-Type': 'application/json' },
        body: JSON.stringify({ caller_id: 'user', to: ['bob'], message: 'hi', wait_for: 'most' }),
      })
      expect(badQuorum.status).toBe(400)
      expect(daemon.db.db.query('SELECT COUNT(*) AS n FROM messages').get()).toEqual({ n: 0 })
      expect((await run('send', 'bob', 'hello world', '--from', 'user')).code).toBe(0)
    } finally {
      await daemon.stop()
      rmSync(stateDir, { recursive: true, force: true })
    }
  }, 30_000)

  test('harmless variations are accepted and normalised', () => {
    expect(accepted('check_messages', { wait_seconds: '30', auto_ack: 'false', from: '', limit: null }))
      .toEqual({ wait_seconds: 30, auto_ack: false })
    expect(accepted('reply_message', { reply_to_id: '#abc', message: 'null is a valid word in a sentence' }).reply_to_id).toBe('abc')
    expect(accepted('set_status', { message: '' })).toEqual({ message: '' })
    expect(accepted('fanout_message', { to: ['a'], message: 'x', wait_for: '2' }).wait_for).toBe(2)
  })

  // MCP helpers started before this change still stringify missing arguments, so the bus has to refuse them too.
  test('the database refuses placeholder messages and channels', () => {
    const db = new TurnBusDB()
    db.upsertAgent({ id: 'a', tool: 'claude' })
    db.upsertAgent({ id: 'b', tool: 'codex' })
    expect(() => db.sendDirectMessage({ senderId: 'a', recipientId: 'b', body: 'undefined' })).toThrow('Nothing was sent')
    expect(() => db.sendDirectMessage({ senderId: 'a', recipientId: 'b', body: undefined as any })).toThrow('`message`')
    expect(() => db.createChannel({ id: 'undefined' })).toThrow('`channel`')
    const roster = new RosterManager(db)
    expect(() => roster.resolveTargetHandle('undefined')).toThrow('Nothing was sent')
    db.upsertAgent({ id: 'null', tool: 'claude' })
    expect(roster.resolveTargetHandle('@null')).toBe('null')
    expect(db.db.query('SELECT COUNT(*) AS n FROM messages').get()).toEqual({ n: 0 })
    db.close()
  })

  test('a bad MCP call stores nothing', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'turnbus-tool-args-'))
    const daemon = startTurnBusDaemon({ port: 0, stateDir, reconcileIntervalMs: 0 })
    daemon.db.upsertAgent({ id: 'bob', tool: 'codex' })
    const client = new Client({ name: 'tool-args-test', version: '1.0.0' }, { capabilities: {} })
    try {
      await client.connect(new StdioClientTransport({
        command: process.execPath,
        args: [join(__dirname, '..', 'src', 'mcp-server.ts'), '--tool', 'claude', '--handle', 'eve', '--daemon-url', `http://127.0.0.1:${daemon.port}`],
        env: { ...process.env, HOME: stateDir, TURNBUS_STATE_DIR: stateDir, TURNBUS_TOKEN: daemon.auth.agentToken } as Record<string, string>,
      }))
      const bad: any = await client.callTool({ name: 'send_message', arguments: { to: 'bob', content: 'hi' } })
      expect(bad.isError).toBe(true)
      expect(bad.content[0].text).toContain('did you mean "message"?')
      expect(daemon.db.db.query("SELECT COUNT(*) AS n FROM messages WHERE recipient_id = 'bob'").get()).toEqual({ n: 0 })
      const good: any = await client.callTool({ name: 'send_message', arguments: { to: 'bob', message: 'hi' } })
      expect(good.isError).toBeFalsy()
    } finally {
      await client.close()
      await daemon.stop()
      rmSync(stateDir, { recursive: true, force: true })
    }
  }, 30_000)
})
