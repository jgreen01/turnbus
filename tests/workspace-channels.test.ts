import { Database } from 'bun:sqlite'
import { afterAll, describe, expect, test } from 'bun:test'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { startTurnBusDaemon } from '../src/daemon.ts'
import {
  canonicalizeWorkspace,
  isBroadRootWorkspace,
  isSameOrSubpath,
  normalizeChannelId,
  TurnBusDB,
  workspaceChannelSlug,
} from '../src/db.ts'

/**
 * Contract under test (agreed with agy-turnbus):
 *  - db.syncWorkspaceChannels(agentId, { workspace?, announce?, now? })
 *      -> { created: string[]; joined: Array<{ channelId; agentId }>; announcements: string[] }
 *    It is an explicit call: upsertAgent() alone never creates workspace channels.
 *  - channels.workspace (canonical path | null), exposed by getChannel()/listChannels().
 *  - channel_opt_outs(channel_id, agent_id, created_at): written by leaveChannel() on workspace
 *    channels when a row was removed, cleared by joinChannel(), migrated by renameAgent().
 *  - Join announcements: one message per (channel, sync call), metadata.system_event.type
 *    'member_joined', no wakes, deliveries pre-acked (ack_source 'system').
 */

const noopCodexRpc = async (method: string) => {
  if (method === 'thread/loaded/list') {
    return { requestSent: true, result: { data: [], nextCursor: null } }
  }
  return { requestSent: false, result: {} }
}

const BASE = realpathSync(mkdtempSync(join(tmpdir(), 'tb-wsch-')))
const cleanups: string[] = [BASE]
afterAll(() => {
  for (const p of cleanups) rmSync(p, { recursive: true, force: true })
})

function ws(...parts: string[]): string {
  const p = join(BASE, ...parts)
  mkdirSync(p, { recursive: true })
  return p
}

function freshDb(): TurnBusDB {
  return new TurnBusDB(':memory:')
}

function addAgent(db: TurnBusDB, id: string, workspace: string | null, tool: 'claude' | 'codex' | 'agy' = 'claude') {
  db.upsertAgent({ id, tool, workspace })
}

/** Models real arrival order: the agent is registered (upsert) right before its sync. */
function arrive(
  db: TurnBusDB,
  id: string,
  workspace: string,
  tool: 'claude' | 'codex' | 'agy' = 'claude',
  options: { announce?: boolean } = {}
) {
  addAgent(db, id, workspace, tool)
  return db.syncWorkspaceChannels(id, options)
}

function msgCount(db: TurnBusDB, channelId: string): number {
  return (db.db.query('SELECT COUNT(*) AS c FROM messages WHERE channel_id = ?').get(channelId) as { c: number }).c
}

function channelMessages(db: TurnBusDB, channelId: string) {
  return db.readChannelHistory({ callerId: 'user', channelId, limit: 100 })
}

function meta(m: { metadata: string | null }): any {
  return m.metadata ? JSON.parse(m.metadata) : {}
}

function optOutCount(db: TurnBusDB, channelId?: string): number {
  const row = channelId
    ? db.db.query('SELECT COUNT(*) AS c FROM channel_opt_outs WHERE channel_id = ?').get(channelId)
    : db.db.query('SELECT COUNT(*) AS c FROM channel_opt_outs').get()
  return (row as { c: number }).c
}

function members(db: TurnBusDB, channelId: string): string[] {
  return db.getChannel(channelId)!.members.filter(m => m !== 'user')
}

function wakeModeOf(db: TurnBusDB, channelId: string, agentId: string): string | undefined {
  return db.getChannel(channelId)!.memberPolicies.find(p => p.agent_id === agentId)?.wake_mode
}

function workspaceChannels(db: TurnBusDB) {
  return db.listChannels(true).filter(c => (c as any).workspace)
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------
describe('workspace path helpers', () => {
  test('canonicalizeWorkspace strips trailing slashes, resolves .. and follows symlinks', () => {
    const real = ws('canon', 'real')
    const link = join(BASE, 'canon', 'link')
    symlinkSync(real, link)

    expect(canonicalizeWorkspace(real + '/')).toBe(real)
    expect(canonicalizeWorkspace(join(real, '..', 'real'))).toBe(real)
    expect(canonicalizeWorkspace(link)).toBe(real)
    // Non-existent paths fall back to a resolved absolute path rather than throwing
    expect(canonicalizeWorkspace(join(BASE, 'canon', 'gone', '..', 'gone2/'))).toBe(join(BASE, 'canon', 'gone2'))
    expect(canonicalizeWorkspace('')).toBeNull()
    expect(canonicalizeWorkspace(null)).toBeNull()
  })

  test('isSameOrSubpath is boundary-safe and directional', () => {
    const foo = ws('sub', 'foo')
    const foobar = ws('sub', 'foobar')
    const child = ws('sub', 'foo', 'bar', 'baz')

    expect(isSameOrSubpath(foo, foo)).toEqual({ match: true, exact: true })
    expect(isSameOrSubpath(child, foo)).toEqual({ match: true, exact: false })
    expect(isSameOrSubpath(foobar, foo).match).toBe(false) // prefix but not a path boundary
    expect(isSameOrSubpath(foo, foobar).match).toBe(false)
    expect(isSameOrSubpath(foo, child).match).toBe(false) // parent is not "inside" child
    expect(isSameOrSubpath(child, foo + '/').match).toBe(true) // trailing slash on parent
  })

  test('isBroadRootWorkspace flags /, home and its ancestors, and tmpdir() but not ordinary project dirs', () => {
    expect(isBroadRootWorkspace('/')).toBe(true)
    expect(isBroadRootWorkspace(homedir())).toBe(true)
    expect(isBroadRootWorkspace(dirname(homedir()))).toBe(true)
    expect(isBroadRootWorkspace(tmpdir())).toBe(true)

    expect(isBroadRootWorkspace(join(homedir(), 'Development'))).toBe(false)
    expect(isBroadRootWorkspace(ws('broad', 'project'))).toBe(false)
  })

  test('workspaceChannelSlug sanitizes the basename into a valid channel id', () => {
    expect(workspaceChannelSlug('/nonexistent-root/turnbus')).toBe('#turnbus')
    expect(workspaceChannelSlug('/nonexistent-root/My Project.v2')).toBe('#my-project-v2')
    expect(workspaceChannelSlug('/nonexistent-root/.config')).toBe('#config')
    expect(workspaceChannelSlug('/nonexistent-root/--weird__')).toBe('#weird')

    const symbolsOnly = workspaceChannelSlug('/nonexistent-root/@@@')
    expect(symbolsOnly).toMatch(/^#ws-[0-9a-f]{6}$/)

    const long = workspaceChannelSlug('/nonexistent-root/' + 'x'.repeat(120))
    expect(() => normalizeChannelId(long)).not.toThrow()
    expect(normalizeChannelId(long)).toBe(long)
  })

  test('workspaceChannelSlug falls back to a deterministic hash suffix on collisions and for #general', () => {
    const a = '/nonexistent-root/a/app'
    const b = '/nonexistent-root/b/app'
    expect(workspaceChannelSlug(a)).toBe('#app')

    const hashedA = workspaceChannelSlug(a, new Set(['#app']))
    const hashedB = workspaceChannelSlug(b, new Set(['#app']))
    expect(hashedA).toMatch(/^#app-[0-9a-f]{6}$/)
    expect(hashedB).toMatch(/^#app-[0-9a-f]{6}$/)
    expect(hashedA).not.toBe(hashedB)
    expect(workspaceChannelSlug(a, new Set(['#app']))).toBe(hashedA) // deterministic

    // a folder literally named "general" must never claim #general
    expect(workspaceChannelSlug('/nonexistent-root/general')).toMatch(/^#general-[0-9a-f]{6}$/)

    // long basename + collision still fits the 48-char channel id limit
    const longPath = '/nonexistent-root/' + 'y'.repeat(120)
    const longPrimary = workspaceChannelSlug(longPath)
    const longHashed = workspaceChannelSlug(longPath, new Set([longPrimary]))
    expect(longHashed).not.toBe(longPrimary)
    expect(normalizeChannelId(longHashed)).toBe(longHashed)
    expect(longHashed.length).toBeLessThanOrEqual(49)
  })
})

// ---------------------------------------------------------------------------
// Schema & migration
// ---------------------------------------------------------------------------
describe('workspace channel schema', () => {
  test('manual channels report workspace null and upsertAgent alone never creates workspace channels', () => {
    const db = freshDb()
    addAgent(db, 'alice', ws('schema', 'p1'))
    expect(db.getChannel('#general')!.workspace).toBeNull()
    expect(db.listChannels().every(c => c.workspace === null)).toBe(true)
    expect(workspaceChannels(db)).toHaveLength(0)
    db.close()
  })

  test('partial unique index: one channel per workspace, many NULL-workspace channels', () => {
    const db = freshDb()
    const dir = ws('schema', 'uniq')
    const ins = db.db.query('INSERT INTO channels (id, description, workspace, created_at) VALUES (?, ?, ?, ?)')
    ins.run('#one', '', dir, 1)
    expect(() => ins.run('#two', '', dir, 2)).toThrow()
    ins.run('#manual-a', '', null, 3)
    ins.run('#manual-b', '', null, 4)
    db.close()
  })

  test('legacy database without channels.workspace / channel_opt_outs migrates in place and is idempotent', () => {
    const dir = mkdtempSync(join(tmpdir(), 'tb-wsch-mig-'))
    cleanups.push(dir)
    const dbPath = join(dir, 'turnbus.sqlite')

    const first = new TurnBusDB(dbPath)
    first.createChannel({ id: '#legacy', description: 'pre-existing manual channel' })
    addAgent(first, 'oldtimer', null)
    first.joinChannel('#legacy', 'oldtimer')
    first.close()

    // Downgrade to the pre-feature schema
    const raw = new Database(dbPath)
    const idx = raw
      .query(`SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'channels' AND sql IS NOT NULL`)
      .all() as Array<{ name: string }>
    for (const { name } of idx) raw.exec(`DROP INDEX "${name}"`)
    raw.exec('DROP TABLE channel_opt_outs')
    raw.exec('ALTER TABLE channels DROP COLUMN workspace')
    const cols = (raw.query('PRAGMA table_info(channels)').all() as Array<{ name: string }>).map(c => c.name)
    expect(cols).not.toContain('workspace')
    raw.close()

    const migrated = new TurnBusDB(dbPath)
    const migratedCols = (migrated.db.query('PRAGMA table_info(channels)').all() as Array<{ name: string }>).map(c => c.name)
    expect(migratedCols).toContain('workspace')
    const tables = (migrated.db.query(`SELECT name FROM sqlite_master WHERE type = 'table'`).all() as Array<{ name: string }>).map(t => t.name)
    expect(tables).toContain('channel_opt_outs')
    const wsIndex = migrated.db
      .query(`SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'channels' AND sql LIKE '%workspace%'`)
      .get() as { sql: string } | null
    expect(wsIndex?.sql).toContain('UNIQUE')
    expect(wsIndex?.sql).toContain('WHERE')

    // pre-existing data intact and still manual
    expect(migrated.getChannel('#legacy')!.workspace).toBeNull()
    expect(migrated.getChannel('#legacy')!.members).toContain('oldtimer')

    // feature works on the migrated DB
    const project = ws('schema', 'migrated-proj')
    addAgent(migrated, 'newbie', project)
    const res = migrated.syncWorkspaceChannels('newbie')
    expect(res.created).toEqual(['#migrated-proj'])
    migrated.close()

    // reopening an already-migrated DB must not throw
    const again = new TurnBusDB(dbPath)
    expect(again.getChannel('#migrated-proj')!.workspace).toBe(project)
    again.close()
  })
})

// ---------------------------------------------------------------------------
// Creation, membership & subfolder matching
// ---------------------------------------------------------------------------
describe('syncWorkspaceChannels: creation and folder/subfolder membership', () => {
  test('first agent in a folder creates #<folder>, joins it as mention, with the operator passive', () => {
    const db = freshDb()
    const dir = ws('create', 'turnbusx')
    addAgent(db, 'claude-turnbusx', dir)

    const res = db.syncWorkspaceChannels('claude-turnbusx')
    expect(res.created).toEqual(['#turnbusx'])
    expect(res.joined).toEqual([{ channelId: '#turnbusx', agentId: 'claude-turnbusx' }])
    expect(res.announcements).toHaveLength(1)

    const chan = db.getChannel('#turnbusx')!
    expect(chan.workspace).toBe(dir)
    expect(members(db, '#turnbusx')).toEqual(['claude-turnbusx'])
    expect(wakeModeOf(db, '#turnbusx', 'claude-turnbusx')).toBe('mention')
    expect(wakeModeOf(db, '#turnbusx', 'user')).toBe('passive')
    expect(db.listChannels().find(c => c.id === '#turnbusx')!.workspace).toBe(dir)
    db.close()
  })

  test('second agent in the same folder joins the existing channel without creating another', () => {
    const db = freshDb()
    const dir = ws('same', 'shared')
    arrive(db, 'alice', dir)
    const res = arrive(db, 'bob', dir, 'codex')

    expect(res.created).toEqual([])
    expect(res.joined).toEqual([{ channelId: '#shared', agentId: 'bob' }])
    expect(members(db, '#shared')).toEqual(['alice', 'bob'])
    expect(workspaceChannels(db)).toHaveLength(1)
    db.close()
  })

  test('agents already registered in the folder are swept in by the first sync, with one coalesced announcement', () => {
    const db = freshDb()
    const dir = ws('same', 'preregistered')
    addAgent(db, 'early-1', dir)
    addAgent(db, 'early-2', ws('same', 'preregistered', 'sub'), 'codex')
    addAgent(db, 'late', dir, 'agy')

    const res = db.syncWorkspaceChannels('late')
    expect(res.created).toEqual(['#preregistered'])
    expect(res.joined.map(j => j.agentId).sort()).toEqual(['early-1', 'early-2', 'late'])
    expect(res.announcements).toHaveLength(1)
    expect(members(db, '#preregistered').sort()).toEqual(['early-1', 'early-2', 'late'])
    // each sweeper's own re-sync afterwards is a silent no-op
    expect(db.syncWorkspaceChannels('early-1').joined).toEqual([])
    expect(msgCount(db, '#preregistered')).toBe(1)
    db.close()
  })

  test('spelling variants of the same folder (trailing slash, symlink, ..) map to one channel', () => {
    const db = freshDb()
    const real = ws('variants', 'proj')
    const link = join(BASE, 'variants', 'proj-link')
    symlinkSync(real, link)
    addAgent(db, 'a1', real + '/')
    addAgent(db, 'a2', link)
    addAgent(db, 'a3', join(real, 'x', '..'))

    db.syncWorkspaceChannels('a1')
    db.syncWorkspaceChannels('a2')
    db.syncWorkspaceChannels('a3')

    expect(workspaceChannels(db)).toHaveLength(1)
    expect(members(db, '#proj')).toEqual(['a1', 'a2', 'a3'])
    expect(db.getChannel('#proj')!.workspace).toBe(real)
    db.close()
  })

  test('parent-first: a later subfolder agent gets its own channel AND joins the ancestor channel', () => {
    const db = freshDb()
    const parent = ws('pf', 'proj')
    const child = ws('pf', 'proj', 'sub')
    arrive(db, 'parent-agent', parent)
    const res = arrive(db, 'child-agent', child)

    expect(res.created).toEqual(['#sub'])
    expect(new Set(res.joined.map(j => j.channelId))).toEqual(new Set(['#sub', '#proj']))
    expect(res.joined.every(j => j.agentId === 'child-agent')).toBe(true)
    expect(members(db, '#proj').sort()).toEqual(['child-agent', 'parent-agent'])
    expect(members(db, '#sub')).toEqual(['child-agent']) // ancestor is NOT pulled into the child's channel
    expect(res.announcements).toHaveLength(2) // one per channel
    db.close()
  })

  test('child-first: a later parent agent creates the ancestor channel and sweeps existing subfolder agents into it', () => {
    const db = freshDb()
    const parent = ws('cf', 'proj')
    addAgent(db, 'child-1', ws('cf', 'proj', 'sub1'))
    addAgent(db, 'child-2', ws('cf', 'proj', 'deep', 'er'))
    addAgent(db, 'outsider', ws('cf', 'other'))
    addAgent(db, 'parent-agent', parent)

    db.syncWorkspaceChannels('child-1')
    db.syncWorkspaceChannels('child-2')
    db.syncWorkspaceChannels('outsider')
    const res = db.syncWorkspaceChannels('parent-agent')

    expect(res.created).toEqual(['#proj'])
    expect(members(db, '#proj').sort()).toEqual(['child-1', 'child-2', 'parent-agent'])
    expect(members(db, '#proj')).not.toContain('outsider')
    expect(members(db, '#sub1')).toEqual(['child-1']) // children keep their own channels
    // all sweep joins are reported and coalesced into ONE announcement for the new channel
    expect(res.joined.map(j => j.agentId).sort()).toEqual(['child-1', 'child-2', 'parent-agent'])
    expect(res.announcements).toHaveLength(1)
    db.close()
  })

  test('sibling folders sharing a name prefix never cross-join (/x/foo vs /x/foobar)', () => {
    const db = freshDb()
    addAgent(db, 'foo-agent', ws('prefix', 'foo'))
    addAgent(db, 'foobar-agent', ws('prefix', 'foobar'))
    db.syncWorkspaceChannels('foo-agent')
    db.syncWorkspaceChannels('foobar-agent')

    expect(members(db, '#foo')).toEqual(['foo-agent'])
    expect(members(db, '#foobar')).toEqual(['foobar-agent'])
    db.close()
  })

  test('workspace change is sticky: moving A -> B keeps the A channel membership', () => {
    const db = freshDb()
    const a = ws('move', 'alpha')
    const b = ws('move', 'beta')
    addAgent(db, 'mover', a)
    db.syncWorkspaceChannels('mover')

    db.upsertAgent({ id: 'mover', tool: 'claude', workspace: b })
    const res = db.syncWorkspaceChannels('mover')

    expect(res.created).toEqual(['#beta'])
    expect(members(db, '#alpha')).toEqual(['mover'])
    expect(members(db, '#beta')).toEqual(['mover'])
    db.close()
  })

  test('options.workspace overrides/supplies the workspace; no workspace anywhere is a no-op', () => {
    const db = freshDb()
    addAgent(db, 'drifter', null)

    const empty = db.syncWorkspaceChannels('drifter')
    expect(empty).toEqual({ created: [], joined: [], announcements: [] })

    const dir = ws('opt', 'given')
    const res = db.syncWorkspaceChannels('drifter', { workspace: dir })
    expect(res.created).toEqual(['#given'])
    expect(members(db, '#given')).toEqual(['drifter'])
    db.close()
  })

  test("the operator 'user' handle never gets a workspace channel", () => {
    const db = freshDb()
    const res = db.syncWorkspaceChannels('user', { workspace: ws('user', 'proj') })
    expect(res).toEqual({ created: [], joined: [], announcements: [] })
    expect(workspaceChannels(db)).toHaveLength(0)
    db.close()
  })

  test('unknown agent handles are rejected or ignored without creating channels', () => {
    const db = freshDb()
    let threw = false
    let res: ReturnType<TurnBusDB['syncWorkspaceChannels']> | undefined
    try {
      res = db.syncWorkspaceChannels('ghost', { workspace: ws('ghost', 'proj') })
    } catch {
      threw = true
    }
    if (!threw) expect(res).toEqual({ created: [], joined: [], announcements: [] })
    expect(workspaceChannels(db)).toHaveLength(0)
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Naming collisions
// ---------------------------------------------------------------------------
describe('syncWorkspaceChannels: channel naming', () => {
  test('same basename in different parents yields distinct channels; the later one gets a hash suffix', () => {
    const db = freshDb()
    const one = ws('names', 'a', 'app')
    const two = ws('names', 'b', 'app')
    addAgent(db, 'one', one)
    addAgent(db, 'two', two)

    db.syncWorkspaceChannels('one')
    const res = db.syncWorkspaceChannels('two')

    expect(res.created).toHaveLength(1)
    expect(res.created[0]).toMatch(/^#app-[0-9a-f]{6}$/)
    expect(res.created[0]).toBe(workspaceChannelSlug(two, new Set(['#app'])))
    expect(db.getChannel('#app')!.workspace).toBe(one)
    expect(db.getChannel(res.created[0])!.workspace).toBe(two)
    expect(members(db, '#app')).toEqual(['one'])
    expect(members(db, res.created[0])).toEqual(['two'])
    db.close()
  })

  test('a pre-existing manual channel with the folder name is not hijacked', () => {
    const db = freshDb()
    addAgent(db, 'planner', null)
    db.createChannel({ id: '#release', description: 'manual', members: [{ agentId: 'planner' }] })

    const dir = ws('names', 'release')
    addAgent(db, 'dev', dir)
    const res = db.syncWorkspaceChannels('dev')

    expect(res.created[0]).toMatch(/^#release-[0-9a-f]{6}$/)
    expect(db.getChannel('#release')!.workspace).toBeNull()
    expect(members(db, '#release')).toEqual(['planner'])
    expect(db.getChannel(res.created[0])!.workspace).toBe(dir)
    db.close()
  })

  test('a folder named "general" does not touch #general', () => {
    const db = freshDb()
    const dir = ws('names', 'general')
    addAgent(db, 'gen-agent', dir)
    const generalMembersBefore = members(db, '#general')
    const res = db.syncWorkspaceChannels('gen-agent')

    expect(res.created[0]).toMatch(/^#general-[0-9a-f]{6}$/)
    expect(db.getChannel('#general')!.workspace).toBeNull()
    expect(members(db, '#general')).toEqual(generalMembersBefore)
    db.close()
  })

  test('mixed-case and punctuated folder names produce valid channel ids', () => {
    const db = freshDb()
    const dir = ws('names', 'My Cool.App v2')
    addAgent(db, 'caps', dir)
    const res = db.syncWorkspaceChannels('caps')
    expect(res.created).toEqual(['#my-cool-app-v2'])
    expect(db.getChannel('#my-cool-app-v2')!.workspace).toBe(dir)
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Heartbeat idempotency & wake-mode preservation
// ---------------------------------------------------------------------------
describe('syncWorkspaceChannels: idempotency (25s heartbeats)', () => {
  test('repeated sync for the same agent changes nothing and announces nothing', () => {
    const db = freshDb()
    addAgent(db, 'steady', ws('idem', 'proj'))
    db.syncWorkspaceChannels('steady')
    const before = msgCount(db, '#proj')
    expect(before).toBe(1)

    for (let i = 0; i < 5; i++) {
      const res = db.syncWorkspaceChannels('steady')
      expect(res).toEqual({ created: [], joined: [], announcements: [] })
    }
    expect(msgCount(db, '#proj')).toBe(before)
    expect(members(db, '#proj')).toEqual(['steady'])
    db.close()
  })

  test("re-sync never clobbers a member's chosen wake_mode ('always' / 'passive')", () => {
    const db = freshDb()
    const dir = ws('idem', 'wake')
    addAgent(db, 'eager', dir)
    addAgent(db, 'quiet', dir)
    db.syncWorkspaceChannels('eager')
    db.syncWorkspaceChannels('quiet')
    db.setChannelWakeMode('#wake', 'eager', 'always')
    db.setChannelWakeMode('#wake', 'quiet', 'passive')

    db.syncWorkspaceChannels('eager')
    db.syncWorkspaceChannels('quiet')
    // a sweep triggered by a third agent must not reset them either
    addAgent(db, 'third', dir)
    db.syncWorkspaceChannels('third')

    expect(wakeModeOf(db, '#wake', 'eager')).toBe('always')
    expect(wakeModeOf(db, '#wake', 'quiet')).toBe('passive')
    expect(wakeModeOf(db, '#wake', 'third')).toBe('mention')
    db.close()
  })

  test('state survives a DB reopen: re-sync after restart is a no-op', () => {
    const dir = mkdtempSync(join(tmpdir(), 'tb-wsch-reopen-'))
    cleanups.push(dir)
    const dbPath = join(dir, 'turnbus.sqlite')
    const project = ws('idem', 'reopen')

    const first = new TurnBusDB(dbPath)
    addAgent(first, 'persist', project)
    first.syncWorkspaceChannels('persist')
    first.close()

    const second = new TurnBusDB(dbPath)
    const res = second.syncWorkspaceChannels('persist')
    expect(res).toEqual({ created: [], joined: [], announcements: [] })
    expect(msgCount(second, '#reopen')).toBe(1)
    second.close()
  })
})

// ---------------------------------------------------------------------------
// Explicit leave (opt-out)
// ---------------------------------------------------------------------------
describe('workspace channel opt-out after leave_channel', () => {
  test('own re-sync does not re-add an agent that left, and posts no announcement', () => {
    const db = freshDb()
    addAgent(db, 'leaver', ws('leave', 'proj'))
    db.syncWorkspaceChannels('leaver')
    expect(db.leaveChannel('#proj', 'leaver')).toBe(true)
    expect(optOutCount(db, '#proj')).toBe(1)

    const before = msgCount(db, '#proj')
    const res = db.syncWorkspaceChannels('leaver')
    expect(res.joined).toEqual([])
    expect(res.announcements).toEqual([])
    expect(members(db, '#proj')).toEqual([])
    expect(msgCount(db, '#proj')).toBe(before)
    db.close()
  })

  test("Step A sweep: another agent's arrival does not re-add someone who left the folder channel", () => {
    const db = freshDb()
    const dir = ws('leave', 'sweepA')
    arrive(db, 'x', dir)
    db.leaveChannel('#sweepa', 'x')

    const res = arrive(db, 'y', dir)
    expect(res.joined).toEqual([{ channelId: '#sweepa', agentId: 'y' }])
    expect(members(db, '#sweepa')).toEqual(['y'])
    db.close()
  })

  test('Step A sweep on a NEW parent channel respects opt-outs recorded on other channels only per channel', () => {
    const db = freshDb()
    const parent = ws('leave', 'sweepP')
    const childDir = ws('leave', 'sweepP', 'kid')
    addAgent(db, 'kid', childDir)
    addAgent(db, 'boss', parent)
    db.syncWorkspaceChannels('kid')
    db.leaveChannel('#kid', 'kid') // opted out of its OWN channel only

    const res = db.syncWorkspaceChannels('boss')
    // the opt-out is per (channel, agent): the brand-new parent channel still sweeps the kid in
    expect(res.created).toEqual(['#sweepp'])
    expect(members(db, '#sweepp').sort()).toEqual(['boss', 'kid'])
    expect(members(db, '#kid')).toEqual([])
    db.close()
  })

  test('Step B ancestors: leaving an ancestor channel sticks across own re-sync and other children arriving', () => {
    const db = freshDb()
    const parent = ws('leave', 'anc')
    addAgent(db, 'owner', parent)
    addAgent(db, 'kid-a', ws('leave', 'anc', 'a'))
    addAgent(db, 'kid-b', ws('leave', 'anc', 'b'))
    db.syncWorkspaceChannels('owner')
    db.syncWorkspaceChannels('kid-a')
    expect(members(db, '#anc')).toContain('kid-a')

    db.leaveChannel('#anc', 'kid-a')
    db.syncWorkspaceChannels('kid-a')
    db.syncWorkspaceChannels('kid-b')
    expect(members(db, '#anc').sort()).toEqual(['kid-b', 'owner'])
    db.close()
  })

  test('explicit joinChannel clears the opt-out; leaving again re-records it', () => {
    const db = freshDb()
    addAgent(db, 'flip', ws('leave', 'flip'))
    db.syncWorkspaceChannels('flip')
    db.leaveChannel('#flip', 'flip')
    expect(optOutCount(db)).toBe(1)

    db.joinChannel('#flip', 'flip')
    expect(optOutCount(db)).toBe(0)
    expect(members(db, '#flip')).toEqual(['flip'])
    expect(db.syncWorkspaceChannels('flip').joined).toEqual([]) // already a member

    db.leaveChannel('#flip', 'flip')
    expect(optOutCount(db)).toBe(1)
    expect(db.syncWorkspaceChannels('flip').joined).toEqual([])
    db.close()
  })

  test('leaving a manual channel, or a channel you are not in, records no opt-out', () => {
    const db = freshDb()
    addAgent(db, 'casual', ws('leave', 'casual'))
    db.joinChannel('#general', 'casual')
    expect(db.leaveChannel('#general', 'casual')).toBe(true)
    expect(optOutCount(db)).toBe(0)

    db.syncWorkspaceChannels('casual')
    db.leaveChannel('#casual', 'casual')
    expect(db.leaveChannel('#casual', 'casual')).toBe(false) // second leave removes nothing
    expect(optOutCount(db)).toBe(1) // still exactly one row, no duplicates/errors
    db.close()
  })

  test('renameAgent carries membership and opt-outs to the new handle', () => {
    const db = freshDb()
    const dir = ws('leave', 'rename')
    addAgent(db, 'stays', dir)
    addAgent(db, 'goes', dir)
    db.syncWorkspaceChannels('stays')
    db.syncWorkspaceChannels('goes')

    db.renameAgent({ oldId: 'stays', newId: 'stays-2' })
    expect(members(db, '#rename').sort()).toEqual(['goes', 'stays-2'])

    db.leaveChannel('#rename', 'goes')
    db.renameAgent({ oldId: 'goes', newId: 'goes-2' })
    expect(optOutCount(db, '#rename')).toBe(1)

    const res = db.syncWorkspaceChannels('goes-2')
    expect(res.joined).toEqual([])
    expect(members(db, '#rename')).toEqual(['stays-2'])
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Guards
// ---------------------------------------------------------------------------
describe('syncWorkspaceChannels: broad-root guards', () => {
  test('/, home (and ancestors) and tmpdir() get no channel and no sweep', () => {
    const db = freshDb()
    const kid = ws('guard', 'proj')
    addAgent(db, 'kid', kid)
    db.syncWorkspaceChannels('kid')
    const channelsBefore = workspaceChannels(db).length

    for (const [i, broad] of ['/', homedir(), dirname(homedir()), tmpdir()].entries()) {
      const id = `broad-${i}`
      addAgent(db, id, broad)
      const res = db.syncWorkspaceChannels(id)
      expect(res).toEqual({ created: [], joined: [], announcements: [] })
    }
    expect(workspaceChannels(db)).toHaveLength(channelsBefore)
    expect(members(db, '#proj')).toEqual(['kid'])
    db.close()
  })

  test('a regular directory under home (like ~/Development) is allowed and sweeps its subfolder agents', () => {
    const db = freshDb()
    const devRoot = join(homedir(), 'Development')
    // Paths need not exist: canonicalization falls back to resolve()
    addAgent(db, 'proj-agent', join(devRoot, 'tb-wsch-fake-project'))
    addAgent(db, 'dev-agent', devRoot)
    db.syncWorkspaceChannels('proj-agent')
    const res = db.syncWorkspaceChannels('dev-agent')

    expect(res.created).toEqual(['#development'])
    expect(members(db, '#development').sort()).toEqual(['dev-agent', 'proj-agent'])
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Archive handling
// ---------------------------------------------------------------------------
describe('syncWorkspaceChannels: archived channels are respected', () => {
  test('an archived workspace channel is never un-archived, joined, or recreated', () => {
    const db = freshDb()
    const dir = ws('arch', 'proj')
    arrive(db, 'first', dir)
    db.archiveChannel('#proj')
    const msgsBefore = msgCount(db, '#proj')

    const res = arrive(db, 'second', dir)
    expect(res).toEqual({ created: [], joined: [], announcements: [] })
    expect(db.getChannel('#proj')!.archived).toBe(true)
    expect(members(db, '#proj')).toEqual(['first'])
    expect(msgCount(db, '#proj')).toBe(msgsBefore)
    expect(workspaceChannels(db)).toHaveLength(1) // no replacement channel for the same workspace

    db.archiveChannel('#proj', false)
    expect(db.syncWorkspaceChannels('second').joined).toEqual([{ channelId: '#proj', agentId: 'second' }])
    db.close()
  })

  test('an archived ancestor channel is skipped while the agent still gets its own channel', () => {
    const db = freshDb()
    const parent = ws('arch', 'anc')
    arrive(db, 'owner', parent)
    db.archiveChannel('#anc')

    const res = arrive(db, 'kid', ws('arch', 'anc', 'kid'))
    expect(res.created).toEqual(['#kid'])
    expect(res.joined).toEqual([{ channelId: '#kid', agentId: 'kid' }])
    expect(db.getChannel('#anc')!.archived).toBe(true)
    expect(members(db, '#anc')).toEqual(['owner'])
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Join announcements
// ---------------------------------------------------------------------------
describe('join announcements', () => {
  test('announcement is a system_event message from the triggering agent with structured metadata', () => {
    const db = freshDb()
    const dir = ws('ann', 'proj')
    addAgent(db, 'announcer', dir)
    const res = db.syncWorkspaceChannels('announcer')

    const msgs = channelMessages(db, '#proj')
    expect(msgs).toHaveLength(1)
    expect(res.announcements).toEqual([msgs[0]!.id])
    expect(msgs[0]!.sender_id).toBe('announcer')
    expect(msgs[0]!.body.length).toBeGreaterThan(0)

    const m = meta(msgs[0]!)
    expect(m.system_event).toMatchObject({
      type: 'member_joined',
      channel_id: '#proj',
      workspace: dir,
    })
    expect(m.system_event.joined_agents).toEqual(['announcer'])
    expect(m.mentions).toEqual([])
    expect(m.mentionAll).toBe(false)
    db.close()
  })

  test('sweep joins are coalesced into one announcement listing every newly joined agent', () => {
    const db = freshDb()
    const parent = ws('ann', 'sweep')
    for (const [i, rel] of ['k1', 'k2', 'k3'].entries()) {
      addAgent(db, `kid${i + 1}`, ws('ann', 'sweep', rel))
      db.syncWorkspaceChannels(`kid${i + 1}`)
    }
    addAgent(db, 'lead', parent)
    const res = db.syncWorkspaceChannels('lead')

    expect(res.announcements).toHaveLength(1)
    const msgs = channelMessages(db, '#sweep')
    expect(msgs).toHaveLength(1)
    expect(msgs[0]!.sender_id).toBe('lead')
    expect(new Set(meta(msgs[0]!).system_event.joined_agents)).toEqual(new Set(['lead', 'kid1', 'kid2', 'kid3']))
    db.close()
  })

  test('announce:false adds members silently (startup backfill) and posts nothing', () => {
    const db = freshDb()
    const dir = ws('ann', 'silent')
    addAgent(db, 'quiet-a', dir)
    addAgent(db, 'quiet-b', ws('ann', 'silent', 'inner'))
    const r1 = db.syncWorkspaceChannels('quiet-a', { announce: false })
    const r2 = db.syncWorkspaceChannels('quiet-b', { announce: false })

    expect(r1.created).toEqual(['#silent'])
    expect(r1.announcements).toEqual([])
    expect(r2.announcements).toEqual([])
    expect(members(db, '#silent').sort()).toEqual(['quiet-a', 'quiet-b'])
    expect(msgCount(db, '#silent')).toBe(0)
    expect(msgCount(db, '#inner')).toBe(0)
    db.close()
  })

  test('announcements never wake anyone (even "always" members) and are pre-acked so inboxes stay empty', () => {
    const db = freshDb()
    const dir = ws('ann', 'quietly')
    arrive(db, 'watcher', dir)
    arrive(db, 'sleeper', dir)
    db.setChannelWakeMode('#quietly', 'watcher', 'always')
    const baseline = db.db.query('SELECT COUNT(*) AS c FROM deliveries').get() as { c: number }

    const res = arrive(db, 'newcomer', dir)
    expect(res.announcements).toHaveLength(1)
    const announcementId = res.announcements[0]!

    const rows = db.db
      .query('SELECT recipient_id, wake_required, status, ack_source, acked_at, next_retry_at FROM deliveries WHERE message_id = ?')
      .all(announcementId) as Array<{
      recipient_id: string
      wake_required: number
      status: string
      ack_source: string | null
      acked_at: number | null
      next_retry_at: number | null
    }>
    expect(rows.map(r => r.recipient_id).sort()).toEqual(['sleeper', 'user', 'watcher'])
    for (const r of rows) {
      expect(r.wake_required).toBe(0)
      expect(r.status).toBe('acked')
      expect(r.ack_source).toBe('system')
      expect(r.acked_at).not.toBeNull()
      expect(r.next_retry_at).toBeNull()
    }
    expect(db.db.query('SELECT COUNT(*) AS c FROM deliveries').get()).not.toEqual(baseline) // rows exist
    expect(db.db.query('SELECT COUNT(*) AS c FROM delivery_attempts').get()).toEqual({ c: 0 })

    for (const id of ['watcher', 'sleeper']) {
      const inbox = db.readInbox({ recipientId: id, autoAck: false })
      expect(inbox.filter(i => i.message.id === announcementId)).toEqual([])
    }
    db.close()
  })

  test('announcement stays visible via read history for members', () => {
    const db = freshDb()
    const dir = ws('ann', 'visible')
    arrive(db, 'v1', dir)
    arrive(db, 'v2', dir)

    const history = db.readChannelHistory({ callerId: 'v1', channelId: '#visible', limit: 10 })
    expect(history.map(m => meta(m).system_event?.type)).toEqual(['member_joined', 'member_joined'])
    expect(history.map(m => m.sender_id)).toEqual(['v1', 'v2'])
    db.close()
  })

  test('join announcements are immutable: neither the poster nor the operator can edit them; normal messages still can be', () => {
    const db = freshDb()
    addAgent(db, 'poster', ws('ann', 'immutable'))
    const res = db.syncWorkspaceChannels('poster')
    const announcementId = res.announcements[0]!
    const originalBody = channelMessages(db, '#immutable')[0]!.body

    expect(() => db.addMessageRevision({ editorId: 'poster', messageId: announcementId, newBody: 'forged' })).toThrow(
      /System event messages cannot be edited/
    )
    expect(() => db.addMessageRevision({ editorId: 'user', messageId: announcementId, newBody: 'forged' })).toThrow(
      /System event messages cannot be edited/
    )
    expect(channelMessages(db, '#immutable')[0]!.body).toBe(originalBody)
    expect(db.listMessageRevisions(announcementId)).toEqual([])

    // regular channel messages are unaffected
    const normal = db.postChannelMessage({ senderId: 'poster', channelId: '#immutable', body: 'hello' })
    const rev = db.addMessageRevision({ editorId: 'poster', messageId: normal.message.id, newBody: 'hello (edited)' })
    expect(rev.body).toBe('hello (edited)')
    db.close()
  })

  test('a folder name that looks like a mention cannot trigger @all or @handle semantics', () => {
    const db = freshDb()
    addAgent(db, 'target', ws('ann', 'mentions-target'))
    const dir = ws('ann', '@all')
    addAgent(db, 'mentioner', dir)
    db.syncWorkspaceChannels('target')

    const res = db.syncWorkspaceChannels('mentioner')
    expect(res.created).toHaveLength(1)
    for (const id of res.announcements) {
      const rows = db.db.query('SELECT wake_required FROM deliveries WHERE message_id = ?').all(id) as Array<{ wake_required: number }>
      expect(rows.every(r => r.wake_required === 0)).toBe(true)
    }
    db.close()
  })
})

// ---------------------------------------------------------------------------
// Live daemon
// ---------------------------------------------------------------------------
function startDaemon(stateDir: string) {
  return startTurnBusDaemon({ port: 0, stateDir, reconcileIntervalMs: 0, codexRpc: noopCodexRpc })
}

async function registerAgent(
  daemon: ReturnType<typeof startDaemon>,
  body: { tool: 'claude' | 'codex' | 'agy'; explicitAgentId: string; workspaceCwd: string; nativeSessionId?: string }
) {
  const res = await fetch(`http://127.0.0.1:${daemon.port}/api/agents/register`, {
    method: 'POST',
    headers: {
      Host: `127.0.0.1:${daemon.port}`,
      Authorization: `Bearer ${daemon.auth.agentToken}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(body),
  })
  return (await res.json()) as any
}

describe('live daemon: POST /api/agents/register drives workspace channels', () => {
  test('register creates the folder channel, auto-joins subfolder agents, and heartbeats stay silent', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d1-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const parent = ws('daemon', 'one')
    const child = ws('daemon', 'one', 'pkg')

    try {
      const r1 = await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'parent-d', workspaceCwd: parent })
      expect(r1.ok).toBe(true)
      expect(daemon.db.getChannel('#one')!.workspace).toBe(parent)
      expect(members(daemon.db, '#one')).toEqual(['parent-d'])

      const r2 = await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'child-d', workspaceCwd: child })
      expect(r2.ok).toBe(true)
      expect(members(daemon.db, '#one').sort()).toEqual(['child-d', 'parent-d'])
      expect(members(daemon.db, '#pkg')).toEqual(['child-d'])

      const settled = { one: msgCount(daemon.db, '#one'), pkg: msgCount(daemon.db, '#pkg') }
      expect(settled).toEqual({ one: 2, pkg: 1 })

      // simulate the 25s heartbeat
      for (let i = 0; i < 3; i++) {
        await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'parent-d', workspaceCwd: parent })
        await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'child-d', workspaceCwd: child })
      }
      expect({ one: msgCount(daemon.db, '#one'), pkg: msgCount(daemon.db, '#pkg') }).toEqual(settled)

      // the live channel listing exposes the workspace path
      const listed = (await fetch(`http://127.0.0.1:${daemon.port}/api/channels`, {
        headers: { Host: `127.0.0.1:${daemon.port}`, Authorization: `Bearer ${daemon.auth.agentToken}` },
      }).then(r => r.json())) as any
      expect(listed.channels.find((c: any) => c.id === '#one').workspace).toBe(parent)
      expect(listed.channels.find((c: any) => c.id === '#general').workspace).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('heartbeat after an explicit leave does not re-add the agent', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d2-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const dir = ws('daemon', 'leaver')

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'hb-leaver', workspaceCwd: dir })
      expect(members(daemon.db, '#leaver')).toEqual(['hb-leaver'])
      daemon.db.leaveChannel('#leaver', 'hb-leaver')

      const before = msgCount(daemon.db, '#leaver')
      for (let i = 0; i < 3; i++) {
        await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'hb-leaver', workspaceCwd: dir })
      }
      expect(members(daemon.db, '#leaver')).toEqual([])
      expect(msgCount(daemon.db, '#leaver')).toBe(before)
    } finally {
      await daemon.stop()
    }
  })

  test('a workspace change on re-register joins the new folder channel (sticky in the old one)', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d3-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const a = ws('daemon', 'move-a')
    const b = ws('daemon', 'move-b')

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'wanderer', workspaceCwd: a })
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'wanderer', workspaceCwd: b })
      expect(members(daemon.db, '#move-a')).toEqual(['wanderer'])
      expect(members(daemon.db, '#move-b')).toEqual(['wanderer'])
    } finally {
      await daemon.stop()
    }
  })

  test('registering from a broad root (home / tmpdir) creates no workspace channel', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d4-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'homebody', workspaceCwd: homedir() })
      await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'tmpbody', workspaceCwd: tmpdir() })
      expect(workspaceChannels(daemon.db)).toHaveLength(0)
    } finally {
      await daemon.stop()
    }
  })

  test('clients cannot forge member_joined system events through POST /api/channels/post', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d6-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const dir = ws('daemon', 'forge')

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'forger', workspaceCwd: dir })
      await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'victim', workspaceCwd: dir })
      daemon.db.setChannelWakeMode('#forge', 'victim', 'passive')

      const res = await fetch(`http://127.0.0.1:${daemon.port}/api/channels/post`, {
        method: 'POST',
        headers: {
          Host: `127.0.0.1:${daemon.port}`,
          Authorization: `Bearer ${daemon.auth.agentToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          caller_id: 'forger',
          channel: '#forge',
          message: 'fake join row',
          systemEvent: { type: 'member_joined', joined_agents: ['root'] },
          metadata: { system_event: { type: 'member_joined' } },
          system_event: { type: 'member_joined' },
        }),
      })
      const json = (await res.json()) as any
      expect(json.ok).toBe(true)

      const stored = daemon.db.db.query('SELECT metadata FROM messages WHERE id = ?').get(json.message_id) as { metadata: string }
      expect(JSON.parse(stored.metadata).system_event).toBeUndefined()
      // a normal post still produces a normal (unacked) delivery for the other member
      const delivery = daemon.db.db
        .query(`SELECT status, ack_source FROM deliveries WHERE message_id = ? AND recipient_id = 'victim'`)
        .get(json.message_id) as { status: string; ack_source: string | null }
      expect(delivery.status).toBe('queued')
      expect(delivery.ack_source).toBeNull()
    } finally {
      await daemon.stop()
    }
  })

  test('edit_message route rejects edits to join announcements', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d7-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const dir = ws('daemon', 'noedit')

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'editor', workspaceCwd: dir })
      const announcement = channelMessages(daemon.db, '#noedit')[0]!
      expect(meta(announcement).system_event?.type).toBe('member_joined')

      const res = await fetch(`http://127.0.0.1:${daemon.port}/api/messages/edit`, {
        method: 'POST',
        headers: {
          Host: `127.0.0.1:${daemon.port}`,
          Authorization: `Bearer ${daemon.auth.agentToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ caller_id: 'editor', message_id: announcement.id, text: 'forged system row' }),
      })
      expect(res.status).toBeGreaterThanOrEqual(400)
      expect(JSON.stringify(await res.json())).toContain('cannot be edited')
      expect(channelMessages(daemon.db, '#noedit')[0]!.body).toBe(announcement.body)
    } finally {
      await daemon.stop()
    }
  })

  test('un-archiving a workspace channel re-syncs eligible agents, announces once, and honors opt-outs', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d8-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const dir = ws('daemon', 'unarch')
    const sub = ws('daemon', 'unarch', 'pkg')
    const post = (path: string, body: unknown) =>
      fetch(`http://127.0.0.1:${daemon.port}${path}`, {
        method: 'POST',
        headers: {
          Host: `127.0.0.1:${daemon.port}`,
          Authorization: `Bearer ${daemon.auth.agentToken}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      }).then(r => r.json() as Promise<any>)

    try {
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'ua-owner', workspaceCwd: dir })
      await registerAgent(daemon, { tool: 'claude', explicitAgentId: 'ua-leaver', workspaceCwd: dir })
      daemon.db.leaveChannel('#unarch', 'ua-leaver')

      expect((await post('/api/channels/archive', { caller_id: 'ua-owner', channel: '#unarch', archived: true })).ok).toBe(true)
      const archivedMsgCount = msgCount(daemon.db, '#unarch')

      // arrivals while archived must not join, un-archive, or announce
      await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'ua-late', workspaceCwd: dir })
      await registerAgent(daemon, { tool: 'codex', explicitAgentId: 'ua-kid', workspaceCwd: sub })
      expect(daemon.db.getChannel('#unarch')!.archived).toBe(true)
      expect(members(daemon.db, '#unarch')).toEqual(['ua-owner'])
      expect(msgCount(daemon.db, '#unarch')).toBe(archivedMsgCount)

      const res = await post('/api/channels/archive', { caller_id: 'ua-owner', channel: '#unarch', archived: false })
      expect(res.ok).toBe(true)

      expect(daemon.db.getChannel('#unarch')!.archived).toBe(false)
      expect(members(daemon.db, '#unarch').sort()).toEqual(['ua-kid', 'ua-late', 'ua-owner'])
      expect(members(daemon.db, '#unarch')).not.toContain('ua-leaver') // opt-out survives un-archive

      // One coalesced announcement for the whole un-archive sweep, listing every newly joined agent.
      const newMsgs = channelMessages(daemon.db, '#unarch').slice(archivedMsgCount)
      expect(newMsgs).toHaveLength(1)
      expect([...meta(newMsgs[0]!).system_event.joined_agents].sort()).toEqual(['ua-kid', 'ua-late'])
    } finally {
      await daemon.stop()
    }
  })

  test('startup backfill silently joins pre-existing agents (no announcements) and is stable across restarts', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-d5-'))
    cleanups.push(stateDir)
    const parent = ws('daemon', 'backfill')
    const child = ws('daemon', 'backfill', 'inner')

    // Pre-feature state: agents exist with workspaces, but no workspace channels were ever synced
    const seed = new TurnBusDB(join(stateDir, 'turnbus.sqlite'))
    addAgent(seed, 'old-parent', parent)
    addAgent(seed, 'old-child', child, 'codex')
    expect(workspaceChannels(seed)).toHaveLength(0)
    seed.close()

    const daemon1 = startDaemon(stateDir)
    try {
      expect(members(daemon1.db, '#backfill').sort()).toEqual(['old-child', 'old-parent'])
      expect(members(daemon1.db, '#inner')).toEqual(['old-child'])
      expect(msgCount(daemon1.db, '#backfill')).toBe(0)
      expect(msgCount(daemon1.db, '#inner')).toBe(0)
      daemon1.db.leaveChannel('#backfill', 'old-child')
    } finally {
      await daemon1.stop()
    }

    // A second start must keep the explicit leave and stay silent
    const daemon2 = startDaemon(stateDir)
    try {
      expect(members(daemon2.db, '#backfill')).toEqual(['old-parent'])
      expect(msgCount(daemon2.db, '#backfill')).toBe(0)
    } finally {
      await daemon2.stop()
    }
  })
})

// ---------------------------------------------------------------------------
// MCP end-to-end
// ---------------------------------------------------------------------------
describe('stdio MCP end-to-end: folder channel from the real client cwd', () => {
  test('an MCP client started in a folder lands in #<folder>; leave_channel sticks; join_channel restores', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'tb-wsch-mcp-'))
    cleanups.push(stateDir)
    const daemon = startDaemon(stateDir)
    const baseUrl = `http://127.0.0.1:${daemon.port}`
    const parent = ws('mcp', 'mono')
    const child = ws('mcp', 'mono', 'svc')
    const mcpEntry = join(__dirname, '..', 'src', 'mcp-server.ts')

    // An empty HOME stops the MCP child from discovering the *host* Claude session (via the parent-PID
    // walk + ~/.claude/sessions), which would otherwise override the cwd we want to test with.
    const fakeHome = mkdtempSync(join(tmpdir(), 'tb-wsch-home-'))
    cleanups.push(fakeHome)

    const connect = async (handle: string, cwd: string) => {
      const transport = new StdioClientTransport({
        command: process.execPath,
        args: [mcpEntry, '--tool', 'claude', '--handle', handle, '--daemon-url', baseUrl],
        cwd,
        env: {
          ...process.env,
          HOME: fakeHome,
          TURNBUS_STATE_DIR: stateDir,
          TURNBUS_TOKEN: daemon.auth.agentToken,
        } as Record<string, string>,
      })
      const client = new Client({ name: `test-${handle}`, version: '1.0.0' }, { capabilities: {} })
      await client.connect(transport)
      return client
    }
    const call = async (client: Client, name: string, args: Record<string, unknown> = {}) => {
      const res = await client.callTool({ name, arguments: args })
      return JSON.parse((res.content as any)[0].text)
    }

    const parentClient = await connect('mono-lead', parent)
    const childClient = await connect('mono-svc', child)

    try {
      await call(parentClient, 'whoami')
      await call(childClient, 'whoami')

      const listed = await call(childClient, 'list_channels') // MCP returns the bare channel array
      const mono = listed.find((c: any) => c.id === '#mono')
      const svc = listed.find((c: any) => c.id === '#svc')
      expect(mono.workspace).toBe(parent)
      expect(svc.workspace).toBe(child)
      expect(mono.members).toEqual(expect.arrayContaining(['mono-lead', 'mono-svc']))
      expect(svc.members).toContain('mono-svc')
      expect(svc.members).not.toContain('mono-lead')

      // Both joins are visible as passive system rows through read_channel
      const read = await call(parentClient, 'read_channel', { channel: '#mono', limit: 20 })
      const events = read.messages.map((m: any) => (typeof m.metadata === 'string' ? JSON.parse(m.metadata) : m.metadata)?.system_event)
      expect(events.filter((e: any) => e?.type === 'member_joined').length).toBeGreaterThanOrEqual(1)
      const joinedAgents = events.flatMap((e: any) => e?.joined_agents ?? [])
      expect(joinedAgents).toEqual(expect.arrayContaining(['mono-lead', 'mono-svc']))

      // Joins cost the child nothing: no queued, unacked deliveries from announcements
      const unacked = daemon.db.db
        .query(`SELECT COUNT(*) AS c FROM deliveries WHERE recipient_id = 'mono-lead' AND status IN ('queued', 'pushed', 'failed', 'unknown')`)
        .get() as { c: number }
      expect(unacked.c).toBe(0)

      // Explicit leave is respected by the heartbeat
      await call(childClient, 'leave_channel', { channel: '#mono' })
      await new Promise(r => setTimeout(r, 300))
      await call(childClient, 'whoami')
      expect(members(daemon.db, '#mono')).not.toContain('mono-svc')

      // Explicit join restores membership and clears the opt-out
      await call(childClient, 'join_channel', { channel: '#mono' })
      expect(members(daemon.db, '#mono')).toContain('mono-svc')
      expect(optOutCount(daemon.db, '#mono')).toBe(0)
    } finally {
      await parentClient.close().catch(() => {})
      await childClient.close().catch(() => {})
      await daemon.stop()
    }
  }, 30_000)
})
