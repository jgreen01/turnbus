import { Database } from 'bun:sqlite'
import { createHash, randomUUID } from 'node:crypto'
import { chmodSync, existsSync, realpathSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { basename, dirname, relative, resolve } from 'node:path'
import { ensureStateDir } from './auth.ts'
import { normalizeDisplayName } from './profile.ts'

export type ToolType = 'claude' | 'codex' | 'agy' | 'user'
export type WakeMode = 'mention' | 'always' | 'passive'
export type DeliveryStatus = 'queued' | 'pushing' | 'pushed' | 'acked' | 'failed' | 'unknown'
export type AttemptOutcome = 'in_progress' | 'accepted' | 'definitely_not_accepted' | 'unknown'

export interface AgentRecord {
  id: string
  display_name: string
  tool: ToolType
  workspace: string | null
  aliases: string // JSON array
  created_at: number
  updated_at: number
}

export interface AgentSessionRecord {
  id: string
  agent_id: string
  endpoint_key: string
  native_session_id: string
  generation: number
  is_current: number
  workspace: string | null
  pid: number | null
  process_started_at: string | null
  native_status: string
  capabilities: string
  push_config: string
  connection_epoch: string | null
  session_token_hash: string | null
  last_seen_at: number
  lease_expires_at: number
}

export interface MessageRecord {
  seq: number
  id: string
  sender_id: string
  sender_session_id: string | null
  client_message_id: string | null
  recipient_id: string | null
  channel_id: string | null
  fanout_id: string | null
  body: string
  reply_to_id: string | null
  metadata: string | null
  created_at: number
}

export interface DeliveryRecord {
  id: number
  message_id: string
  recipient_id: string
  wake_required: number
  status: DeliveryStatus
  active_claim_token: string | null
  attempt_count: number
  last_attempt_at: number | null
  next_retry_at: number | null
  pushed_at: number | null
  acked_at: number | null
  ack_source: string | null
  last_error: string | null
  hold_reason: string | null
  hold_count: number
  last_hold_at: number | null
}

export interface ClaimedDelivery {
  delivery: DeliveryRecord
  message: MessageRecord
  claimToken: string
  nativeClientMessageId: string
  session: AgentSessionRecord | null
}

export const MAX_MESSAGE_BYTES = 256 * 1024
export const DEFAULT_SESSION_LEASE_MS = 60_000
export const MAX_PUSH_ATTEMPTS = 5
const DAY_MS = 24 * 60 * 60 * 1000
/** How long a generated handle may go without a live session before it is treated as retired. */
export const RETIRE_GRACE_MS = 10 * 60_000
const UNREAD_DELIVERY_STATUSES = "('queued', 'pushed', 'failed', 'unknown')"
const PASSIVE_DELIVERY = `d.wake_required = 0 AND m.channel_id IS NOT NULL
  AND d.hold_reason IS NULL AND d.status = 'queued'`

export function canonicalizePath(inputPath: string | null | undefined): string | null {
  if (!inputPath) return null
  const trimmed = inputPath.trim()
  if (!trimmed) return null
  try {
    if (existsSync(trimmed)) {
      return realpathSync(trimmed)
    }
  } catch {}
  const resolved = resolve(trimmed)
  return resolved.length > 1 ? resolved.replace(/\/+$/, '') : resolved
}

export const canonicalizeWorkspace = canonicalizePath

export function isSameOrSubpath(childPath: string, parentWorkspace: string): { match: boolean; exact: boolean } {
  const canonChild = canonicalizePath(childPath)
  const canonParent = canonicalizePath(parentWorkspace)
  if (!canonChild || !canonParent) return { match: false, exact: false }
  if (canonChild === canonParent) return { match: true, exact: true }
  const prefix = canonParent === '/' ? '/' : canonParent + '/'
  if (canonChild.startsWith(prefix)) return { match: true, exact: false }
  return { match: false, exact: false }
}

export function isBroadRootWorkspace(inputPath: string): boolean {
  const canonPath = canonicalizePath(inputPath)
  if (!canonPath || canonPath === '/') return true
  const canonHome = canonicalizePath(homedir())
  if (canonHome && isSameOrSubpath(canonHome, canonPath).match) return true
  const canonTmp = canonicalizePath(tmpdir())
  if (canonTmp && canonPath === canonTmp) return true
  return false
}

export function workspaceChannelSlug(workspacePath: string, takenIds?: Set<string>): string {
  const canon = canonicalizePath(workspacePath) ?? workspacePath
  const shortHash = createHash('sha256').update(canon).digest('hex').slice(0, 6)
  const rawBase = basename(canon)
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^[-_]+|[-_]+$/g, '')

  const hasValidStart = rawBase.length > 0 && /^[a-z0-9]/.test(rawBase)
  const baseSlug = hasValidStart ? rawBase.slice(0, 48).replace(/[-_]+$/g, '') : `ws-${shortHash}`
  const primary = `#${baseSlug}`

  const isTaken = (candidate: string): boolean => {
    if (candidate === '#general') return true
    return Boolean(takenIds?.has(candidate))
  }

  if (!isTaken(primary)) return primary

  const hashBase = (hasValidStart ? rawBase : 'ws').slice(0, 41).replace(/[-_]+$/g, '') || 'ws'
  const hashed = `#${hashBase}-${shortHash}`
  if (!isTaken(hashed)) return hashed

  for (let i = 2; i < 1000; i++) {
    const suffix = `-${shortHash}-${i}`
    const prefix = (hasValidStart ? rawBase : 'ws').slice(0, Math.max(1, 48 - suffix.length)).replace(/[-_]+$/g, '') || 'ws'
    const candidate = `#${prefix}${suffix}`
    if (!isTaken(candidate)) return candidate
  }
  return `#ws-${randomUUID().slice(0, 8)}`
}

/** What an unset variable turns into when it is stringified. Reserved: not accepted as a whole message or a new name. */
export function isPlaceholderText(value: string): boolean {
  return ['undefined', 'null', '[object object]'].includes(value.trim().toLowerCase())
}

export function normalizeChannelId(raw: string): string {
  if (typeof raw !== 'string') {
    throw new Error('No channel given: pass the channel name in `channel`, such as "#backend"')
  }
  const clean = raw.trim().toLowerCase().replace(/^#+/, '')
  if (!clean || !/^[a-z0-9][a-z0-9_-]{0,47}$/.test(clean)) {
    throw new Error(`Invalid channel name: '${raw}' (use alphanumeric, '-', '_')`)
  }
  return `#${clean}`
}

export function normalizeHandle(raw: string): string {
  const clean = raw.trim().toLowerCase().replace(/^@+/, '')
  if (!clean || !/^[a-z0-9][a-z0-9_:-]{0,47}$/.test(clean)) {
    throw new Error(`Invalid agent handle: '${raw}'`)
  }
  return clean
}

function singleLineLabel(value: string, maxLength: number): string {
  return value.replace(/[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]+/gu, ' ').trim().slice(0, maxLength).replace(/[\uD800-\uDBFF]$/, '').trimEnd()
}

function displayNameForWrite(input: string | undefined, existing: string | undefined, fallback: string): string {
  if (input !== undefined && input !== '') return normalizeDisplayName(input)
  if (!existing) return fallback
  // Preserve valid Unicode names across heartbeats and bound older names that predate input validation.
  try { return normalizeDisplayName(existing) } catch { return singleLineLabel(existing, 80) || fallback }
}

function validateIdentifierLength(value: string | null | undefined, name: string): void {
  if (value != null && (typeof value !== 'string' || value.length > 256)) {
    throw new Error(`${name} must be a string of at most 256 characters`)
  }
}

export function parseChannelMentions(body: string, validMemberHandles: Set<string>): {
  mentions: string[]
  mentionAll: boolean
} {
  const stripped = body
    .replace(/```[\s\S]*?```/g, ' ')
    .replace(/`[^`\n]+`/g, ' ')
    .replace(/^\s*>.*$/gm, ' ')

  const found = new Set<string>()
  let mentionAll = false
  const regex = /(?:^|[^a-zA-Z0-9_/-])@([a-zA-Z0-9_-]+)\b/g
  let match: RegExpExecArray | null
  while ((match = regex.exec(stripped)) !== null) {
    const token = match[1].toLowerCase()
    if (token === 'all' || token === 'channel') {
      mentionAll = true
    } else if (validMemberHandles.has(token)) {
      found.add(token)
    }
  }
  return { mentions: Array.from(found).sort(), mentionAll }
}

export class TurnBusDB {
  public readonly db: Database

  constructor(dbPath = ':memory:', options: { seedDefaultChannel?: boolean } = {}) {
    if (dbPath !== ':memory:') {
      ensureStateDir(dirname(dbPath))
    }
    this.db = new Database(dbPath, { create: true })
    this.initSchema(options.seedDefaultChannel !== false)
    if (dbPath !== ':memory:') {
      for (const path of [dbPath, `${dbPath}-wal`, `${dbPath}-shm`]) {
        try { chmodSync(path, 0o600) } catch {}
      }
    }
  }

  private initSchema(seedDefaultChannel: boolean): void {
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA busy_timeout = 5000;
      PRAGMA synchronous = NORMAL;
      PRAGMA foreign_keys = ON;

      CREATE TABLE IF NOT EXISTS agents (
        id TEXT PRIMARY KEY,
        display_name TEXT NOT NULL,
        tool TEXT NOT NULL CHECK(tool IN ('claude', 'codex', 'agy', 'user')),
        workspace TEXT,
        aliases TEXT NOT NULL DEFAULT '[]',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS workspace_rules (
        workspace TEXT NOT NULL,
        tool TEXT NOT NULL CHECK(tool IN ('claude', 'codex', 'agy')),
        handle TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (workspace, tool)
      );

      CREATE TABLE IF NOT EXISTS agent_sessions (
        id TEXT PRIMARY KEY,
        agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
        endpoint_key TEXT NOT NULL,
        native_session_id TEXT NOT NULL,
        generation INTEGER NOT NULL DEFAULT 1,
        is_current INTEGER NOT NULL DEFAULT 1,
        workspace TEXT,
        pid INTEGER,
        process_started_at TEXT,
        native_status TEXT NOT NULL DEFAULT 'idle',
        capabilities TEXT NOT NULL DEFAULT '{}',
        push_config TEXT NOT NULL DEFAULT '{}',
        connection_epoch TEXT,
        session_token_hash TEXT,
        last_seen_at INTEGER NOT NULL,
        lease_expires_at INTEGER NOT NULL,
        UNIQUE(endpoint_key, native_session_id)
      );

      CREATE INDEX IF NOT EXISTS idx_sessions_current
        ON agent_sessions(agent_id, is_current, lease_expires_at);

      CREATE TABLE IF NOT EXISTS channels (
        id TEXT PRIMARY KEY,
        description TEXT NOT NULL DEFAULT '',
        workspace TEXT,
        archived_at INTEGER,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS channel_members (
        channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
        agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
        wake_mode TEXT NOT NULL DEFAULT 'mention' CHECK(wake_mode IN ('mention', 'always', 'passive')),
        PRIMARY KEY (channel_id, agent_id)
      );

      CREATE TABLE IF NOT EXISTS channel_opt_outs (
        channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
        agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (channel_id, agent_id)
      );

      CREATE TABLE IF NOT EXISTS fanouts (
        id TEXT PRIMARY KEY,
        sender_id TEXT NOT NULL REFERENCES agents(id),
        client_message_id TEXT,
        body TEXT NOT NULL,
        wake_required INTEGER NOT NULL DEFAULT 1,
        recipient_count INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        UNIQUE(sender_id, client_message_id)
      );

      CREATE TABLE IF NOT EXISTS messages (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        id TEXT NOT NULL UNIQUE,
        sender_id TEXT NOT NULL REFERENCES agents(id),
        sender_session_id TEXT,
        client_message_id TEXT,
        recipient_id TEXT REFERENCES agents(id),
        channel_id TEXT REFERENCES channels(id),
        fanout_id TEXT REFERENCES fanouts(id),
        body TEXT NOT NULL,
        reply_to_id TEXT REFERENCES messages(id),
        metadata TEXT,
        created_at INTEGER NOT NULL,
        CHECK (
          (recipient_id IS NOT NULL AND channel_id IS NULL) OR
          (recipient_id IS NULL AND channel_id IS NOT NULL)
        ),
        UNIQUE(sender_id, client_message_id)
      );

      CREATE INDEX IF NOT EXISTS idx_messages_reply_to ON messages(reply_to_id, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_channel_seq ON messages(channel_id, seq);
      CREATE INDEX IF NOT EXISTS idx_messages_fanout ON messages(fanout_id, seq);

      CREATE TABLE IF NOT EXISTS message_revisions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        editor_id TEXT NOT NULL REFERENCES agents(id),
        body TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS deliveries (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        recipient_id TEXT NOT NULL REFERENCES agents(id),
        wake_required INTEGER NOT NULL DEFAULT 1,
        status TEXT NOT NULL DEFAULT 'queued' CHECK(status IN ('queued', 'pushing', 'pushed', 'acked', 'failed', 'unknown')),
        active_claim_token TEXT,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        last_attempt_at INTEGER,
        next_retry_at INTEGER,
        pushed_at INTEGER,
        acked_at INTEGER,
        ack_source TEXT,
        last_error TEXT,
        hold_reason TEXT,
        hold_count INTEGER NOT NULL DEFAULT 0,
        last_hold_at INTEGER,
        UNIQUE(message_id, recipient_id)
      );

      CREATE INDEX IF NOT EXISTS idx_deliveries_inbox
        ON deliveries(recipient_id, status, id);

      CREATE TABLE IF NOT EXISTS delivery_attempts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        delivery_id INTEGER NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
        claim_token TEXT NOT NULL UNIQUE,
        route TEXT NOT NULL,
        target_session_id TEXT,
        target_generation INTEGER,
        native_client_message_id TEXT NOT NULL,
        stage TEXT NOT NULL DEFAULT 'claimed',
        outcome TEXT NOT NULL DEFAULT 'in_progress' CHECK(outcome IN ('in_progress', 'accepted', 'definitely_not_accepted', 'unknown')),
        native_receipt TEXT,
        error TEXT,
        started_at INTEGER NOT NULL,
        ended_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS reply_waits (
        id TEXT PRIMARY KEY,
        request_message_id TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        fanout_id TEXT REFERENCES fanouts(id) ON DELETE CASCADE,
        caller_agent_id TEXT NOT NULL REFERENCES agents(id),
        expected_replier_id TEXT NOT NULL REFERENCES agents(id),
        status TEXT NOT NULL DEFAULT 'waiting' CHECK(status IN ('waiting', 'reserved', 'returning', 'completed', 'expired', 'cancelled', 'unknown')),
        reply_id TEXT REFERENCES messages(id),
        expires_at INTEGER NOT NULL,
        created_at INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_reply_waits_active
        ON reply_waits(request_message_id, expected_replier_id, status, expires_at);
      CREATE INDEX IF NOT EXISTS idx_reply_waits_fanout
        ON reply_waits(fanout_id, status);
    `)

    try {
      this.db.exec(`ALTER TABLE agent_sessions ADD COLUMN session_token_hash TEXT`)
    } catch {}
    try {
      this.db.exec(`ALTER TABLE channels ADD COLUMN workspace TEXT`)
    } catch {}
    this.db.transaction(() => {
      const columns = this.db.query<{ name: string }, []>('PRAGMA table_info(deliveries)').all()
      const names = new Set(columns.map(column => column.name))
      if (!names.has('hold_reason')) this.db.exec('ALTER TABLE deliveries ADD COLUMN hold_reason TEXT')
      if (!names.has('hold_count')) this.db.exec('ALTER TABLE deliveries ADD COLUMN hold_count INTEGER NOT NULL DEFAULT 0')
      if (!names.has('last_hold_at')) this.db.exec('ALTER TABLE deliveries ADD COLUMN last_hold_at INTEGER')
    }).immediate()
    this.db.exec(`
      CREATE UNIQUE INDEX IF NOT EXISTS idx_channels_workspace
        ON channels(workspace) WHERE workspace IS NOT NULL
    `)

    // Always ensure the human 'user' operator handle exists
    const now = Date.now()
    this.upsertAgent({ id: 'user', displayName: 'Operator', tool: 'user', now })
    if (seedDefaultChannel) {
      this.createChannel({
        id: '#general',
        description: 'General multi-agent coordination channel',
        members: [{ agentId: 'user', wakeMode: 'passive' }],
        now,
      })
    }
  }

  close(): void {
    this.db.close()
  }

  private checkedAliases(ownerId: string, targetId: string, raw: string[], keepOldId = false): string {
    if (!Array.isArray(raw) || raw.length > 16) throw new Error('At most 16 aliases are allowed')
    const aliases = new Set(raw.map(normalizeHandle))
    if (aliases.has('user')) throw new Error("Reserved 'user' cannot be an alias")
    aliases.delete(targetId)
    if (keepOldId) aliases.add(ownerId)
    if (aliases.size > 16) throw new Error('At most 16 aliases are allowed, including the previous handle')

    const claims = JSON.stringify([targetId, ...aliases])
    const collision = this.db.query(`
      SELECT id FROM agents AS a WHERE a.id != ? AND (
        a.id IN (SELECT value FROM json_each(?)) OR EXISTS (
          SELECT 1 FROM json_each(CASE WHEN json_valid(a.aliases) THEN a.aliases ELSE '[]' END) existing
          WHERE existing.value IN (SELECT value FROM json_each(?))
        )
      ) LIMIT 1
    `).get(ownerId, claims, claims)
    if (collision) throw new Error('Handle or alias already belongs to another agent')
    return JSON.stringify([...aliases])
  }

  upsertAgent(params: {
    id: string
    displayName?: string
    tool: ToolType
    workspace?: string | null
    aliases?: string[]
    autoJoinGeneral?: boolean
    now?: number
  }): AgentRecord {
    const now = params.now ?? Date.now()
    const id = normalizeHandle(params.id)
    return this.db.transaction(() => {
      const existing = this.getAgent(id)
      const displayName = displayNameForWrite(params.displayName, existing?.display_name, id.charAt(0).toUpperCase() + id.slice(1))
      const aliasesJson = existing && params.aliases === undefined
        ? existing.aliases
        : this.checkedAliases(id, id, params.aliases ?? [])

      this.db.query(`
        INSERT INTO agents (id, display_name, tool, workspace, aliases, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          display_name = excluded.display_name,
          workspace = COALESCE(excluded.workspace, agents.workspace),
          aliases = excluded.aliases,
          updated_at = excluded.updated_at
      `).run(id, displayName, params.tool, params.workspace ?? null, aliasesJson, now, now)

      if (!existing && params.autoJoinGeneral !== false && params.tool !== 'user') {
        const gen = this.db.query(`SELECT id FROM channels WHERE id = '#general' AND archived_at IS NULL`).get()
        if (gen) {
          this.db.query(`
            INSERT OR IGNORE INTO channel_members (channel_id, agent_id, wake_mode)
            VALUES ('#general', ?, 'mention')
          `).run(id)
        }
      }

      return this.getAgent(id)!
    }).immediate()
  }

  getAgent(id: string): AgentRecord | null {
    return this.db.query('SELECT * FROM agents WHERE id = ?').get(id.trim().toLowerCase()) as AgentRecord | null
  }

  listAgents(): AgentRecord[] {
    return this.db.query('SELECT * FROM agents ORDER BY id ASC').all() as AgentRecord[]
  }

  setWorkspaceRule(workspace: string, tool: Exclude<ToolType, 'user'>, handle: string, now = Date.now()): void {
    this.db.query(`
      INSERT INTO workspace_rules (workspace, tool, handle, updated_at)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(workspace, tool) DO UPDATE SET handle = excluded.handle, updated_at = excluded.updated_at
    `).run(workspace, tool, normalizeHandle(handle), now)
  }

  listWorkspaceRules(): Array<{ workspace: string; tool: Exclude<ToolType, 'user'>; handle: string }> {
    return this.db.query('SELECT workspace, tool, handle FROM workspace_rules ORDER BY workspace ASC').all() as any
  }

  renameAgent(params: {
    oldId: string
    newId?: string
    displayName?: string
    aliases?: string[]
    setWorkspaceDefault?: boolean
    now?: number
  }): AgentRecord {
    const now = params.now ?? Date.now()
    const oldId = normalizeHandle(params.oldId)
    if (oldId === 'user') throw new Error("Cannot rename reserved 'user' handle")

    const targetId = params.newId ? normalizeHandle(params.newId) : oldId
    if (targetId === 'user') throw new Error("Cannot rename to reserved 'user' handle")

    const tx = this.db.transaction(() => {
      const existing = this.getAgent(oldId)
      if (!existing) throw new Error(`Unknown agent handle: '${oldId}'`)
      const nextDisplayName = displayNameForWrite(params.displayName, existing.display_name, targetId)
      const nextAliases = this.checkedAliases(oldId, targetId, params.aliases ?? JSON.parse(existing.aliases), oldId !== targetId)

      if (targetId !== oldId) {
        this.db.query(`
          INSERT INTO agents (id, display_name, tool, workspace, aliases, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)
        `).run(targetId, nextDisplayName, existing.tool, existing.workspace, nextAliases, existing.created_at, now)

        this.db.query(`UPDATE agent_sessions SET agent_id = ? WHERE agent_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE OR IGNORE channel_members SET agent_id = ? WHERE agent_id = ?`).run(targetId, oldId)
        this.db.query(`DELETE FROM channel_members WHERE agent_id = ?`).run(oldId)
        this.db.query(`UPDATE OR IGNORE channel_opt_outs SET agent_id = ? WHERE agent_id = ?`).run(targetId, oldId)
        this.db.query(`DELETE FROM channel_opt_outs WHERE agent_id = ?`).run(oldId)
        this.db.query(`UPDATE messages SET sender_id = ? WHERE sender_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE messages SET recipient_id = ? WHERE recipient_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE message_revisions SET editor_id = ? WHERE editor_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE fanouts SET sender_id = ? WHERE sender_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE deliveries SET recipient_id = ? WHERE recipient_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE reply_waits SET caller_agent_id = ? WHERE caller_agent_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE reply_waits SET expected_replier_id = ? WHERE expected_replier_id = ?`).run(targetId, oldId)
        this.db.query(`UPDATE workspace_rules SET handle = ? WHERE handle = ?`).run(targetId, oldId)
        this.db.query(`DELETE FROM agents WHERE id = ?`).run(oldId)
      } else {
        this.db.query(`
          UPDATE agents SET display_name = ?, aliases = ?, updated_at = ? WHERE id = ?
        `).run(nextDisplayName, nextAliases, now, oldId)
      }

      const updated = this.getAgent(targetId)!
      if (params.setWorkspaceDefault && updated.workspace && updated.tool !== 'user') {
        this.setWorkspaceRule(updated.workspace, updated.tool, targetId, now)
      }
      return updated
    })
    return tx.immediate()
  }

  // ===========================================================================
  // Runtime Channel Management
  // ===========================================================================
  createChannel(params: {
    id: string
    description?: string
    members?: Array<{ agentId: string; wakeMode?: WakeMode }>
    reconcileMembers?: boolean
    allowModifyExisting?: boolean
    now?: number
  }) {
    const chanId = normalizeChannelId(params.id)
    if (isPlaceholderText(chanId.slice(1)) && !this.db.query('SELECT 1 FROM channels WHERE id = ?').get(chanId)) {
      throw new Error(`Invalid channel name '${chanId}': pass the real name in \`channel\`, such as "#backend"`)
    }
    const now = params.now ?? Date.now()
    const canModify = params.allowModifyExisting !== false
    const description = singleLineLabel(params.description ?? '', 500)
    const tx = this.db.transaction(() => {
      if (!canModify && this.db.query('SELECT 1 FROM channels WHERE id = ? AND archived_at IS NOT NULL').get(chanId)) {
        throw new Error(`Channel '${chanId}' is archived`)
      }
      this.db.query(`
        INSERT INTO channels (id, description, archived_at, created_at)
        VALUES (?, ?, NULL, ?)
        ON CONFLICT(id) DO UPDATE SET
          description = COALESCE(NULLIF(excluded.description, ''), channels.description),
          archived_at = NULL
        WHERE ? OR channels.description = ''
      `).run(chanId, description, now, Number(canModify))

      if (canModify && params.reconcileMembers) {
        this.db.query(`DELETE FROM channel_members WHERE channel_id = ?`).run(chanId)
      }

      // Ensure operator 'user' is passively in every channel so Web UI can read/post
      this.db.query(`
        INSERT OR IGNORE INTO channel_members (channel_id, agent_id, wake_mode)
        VALUES (?, 'user', 'passive')
      `).run(chanId)

      for (const m of params.members ?? []) {
        const agent = this.getAgent(m.agentId)
        if (!agent) continue
        const effectiveMode: WakeMode =
          agent.id === 'user' ? 'passive' : (m.wakeMode ?? 'mention')
        this.db.query(`
          INSERT INTO channel_members (channel_id, agent_id, wake_mode)
          VALUES (?, ?, ?)
          ON CONFLICT(channel_id, agent_id) DO UPDATE SET wake_mode = excluded.wake_mode WHERE ?
        `).run(chanId, agent.id, effectiveMode, Number(canModify))
      }

      return this.getChannel(chanId)!
    })
    return tx.immediate()
  }

  joinChannel(channelId: string, agentId: string, wakeMode?: WakeMode): { channel_id: string; agent_id: string; wake_mode: WakeMode } {
    const chanId = normalizeChannelId(channelId)
    const handle = normalizeHandle(agentId)
    const tx = this.db.transaction(() => {
      const agent = this.getAgent(handle)
      if (!agent) throw new Error(`Unknown agent handle: '${handle}'`)
      let chan = this.db.query(`SELECT * FROM channels WHERE id = ?`).get(chanId) as any
      if (!chan) {
        this.createChannel({ id: chanId })
      } else if (chan.archived_at !== null) {
        throw new Error(`Channel '${chanId}' is archived`)
      }
      const mode: WakeMode = wakeMode ?? (handle === 'user' ? 'passive' : 'mention')
      this.db.query(`DELETE FROM channel_opt_outs WHERE channel_id = ? AND agent_id = ?`).run(chanId, handle)
      this.db.query(`
        INSERT INTO channel_members (channel_id, agent_id, wake_mode)
        VALUES (?, ?, ?)
        ON CONFLICT(channel_id, agent_id) DO UPDATE SET wake_mode = excluded.wake_mode
      `).run(chanId, handle, mode)
      return { channel_id: chanId, agent_id: handle, wake_mode: mode }
    })
    return tx()
  }

  leaveChannel(channelId: string, agentId: string, now = Date.now()): boolean {
    const chanId = normalizeChannelId(channelId)
    const handle = normalizeHandle(agentId)
    const tx = this.db.transaction(() => {
      const res = this.db
        .query(`DELETE FROM channel_members WHERE channel_id = ? AND agent_id = ?`)
        .run(chanId, handle)
      if (res.changes > 0 && handle !== 'user') {
        const chan = this.db
          .query(`SELECT workspace FROM channels WHERE id = ?`)
          .get(chanId) as { workspace: string | null } | null
        if (chan?.workspace) {
          this.db.query(`
            INSERT INTO channel_opt_outs (channel_id, agent_id, created_at)
            VALUES (?, ?, ?)
            ON CONFLICT(channel_id, agent_id) DO UPDATE SET created_at = excluded.created_at
          `).run(chanId, handle, now)
        }
      }
      return res.changes > 0
    })
    return tx()
  }

  setChannelWakeMode(channelId: string, agentId: string, wakeMode: WakeMode): void {
    const chanId = normalizeChannelId(channelId)
    const handle = normalizeHandle(agentId)
    const res = this.db.query(`
      UPDATE channel_members SET wake_mode = ? WHERE channel_id = ? AND agent_id = ?
    `).run(wakeMode, chanId, handle)
    if (res.changes === 0) {
      throw new Error(`Agent '${handle}' is not a member of '${chanId}'`)
    }
  }

  archiveChannel(channelId: string, archived = true, now = Date.now()): void {
    const chanId = normalizeChannelId(channelId)
    const res = this.db.query(`
      UPDATE channels SET archived_at = ? WHERE id = ?
    `).run(archived ? now : null, chanId)
    if (res.changes === 0) throw new Error(`Unknown channel: '${chanId}'`)
  }

  getChannel(channelId: string) {
    const chanId = normalizeChannelId(channelId)
    const c = this.db.query(`SELECT * FROM channels WHERE id = ?`).get(chanId) as {
      id: string
      description: string
      workspace: string | null
      archived_at: number | null
      created_at: number
    } | null
    if (!c) return null
    const members = this.db
      .query(`SELECT agent_id, wake_mode FROM channel_members WHERE channel_id = ? ORDER BY agent_id ASC`)
      .all(c.id) as Array<{ agent_id: string; wake_mode: WakeMode }>
    return {
      id: c.id,
      description: c.description,
      workspace: c.workspace ?? null,
      archived: c.archived_at !== null,
      archived_at: c.archived_at,
      members: members.map(m => m.agent_id),
      memberPolicies: members,
    }
  }

  /**
   * A handle the bus made up for an extra session: an existing handle plus six hex digits, e.g. `rowan-0408f7`.
   * The suffix alone is not enough, since a folder name such as `challenge-201332` can end the same way.
   */
  isGeneratedHandle(agentId: string): boolean {
    const base = /^(.+)-[0-9a-f]{6}$/.exec(agentId)?.[1]
    return base !== undefined && this.getAgent(base) !== null
  }

  /**
   * Generated handles whose session has ended. Accounts, memberships and history are kept, so a returning session
   * needs nothing undone, but meanwhile they stay out of member lists, the roster and new channel fan-out.
   * Named handles, aliases, workspace defaults and 'always' members are never retired.
   */
  retiredHandles(now = Date.now()): Set<string> {
    const cutoff = now - RETIRE_GRACE_MS
    const rows = this.db.query<{ id: string }, [number, number]>(`
      SELECT a.id FROM agents a
      WHERE a.tool != 'user' AND a.aliases = '[]' AND a.updated_at < ?
        AND a.id GLOB '*-[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]'
        AND EXISTS (SELECT 1 FROM agents base WHERE base.id = substr(a.id, 1, length(a.id) - 7))
        AND NOT EXISTS (SELECT 1 FROM workspace_rules r WHERE r.handle = a.id)
        AND NOT EXISTS (SELECT 1 FROM channel_members cm WHERE cm.agent_id = a.id AND cm.wake_mode = 'always')
        AND NOT EXISTS (
          SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id AND s.is_current = 1 AND s.lease_expires_at > ?
        )
    `).all(cutoff, cutoff)
    return new Set(rows.map(row => row.id))
  }

  listChannels(includeArchived = false) {
    const rows = (
      includeArchived
        ? this.db.query(`SELECT id FROM channels ORDER BY id ASC`).all()
        : this.db.query(`SELECT id FROM channels WHERE archived_at IS NULL ORDER BY id ASC`).all()
    ) as Array<{ id: string }>
    const retired = this.retiredHandles()
    return rows.map(r => {
      const channel = this.getChannel(r.id)!
      return {
        ...channel,
        members: channel.members.filter(id => !retired.has(id)),
        memberPolicies: channel.memberPolicies.filter(m => !retired.has(m.agent_id)),
      }
    })
  }

  getWorkspaceChannel(workspacePath: string) {
    const canon = canonicalizePath(workspacePath)
    if (!canon) return null
    const row = this.db.query(`SELECT id FROM channels WHERE workspace = ?`).get(canon) as { id: string } | null
    return row ? this.getChannel(row.id) : null
  }

  syncWorkspaceChannels(
    agentId: string,
    options: { workspace?: string | null; announce?: boolean; now?: number; excludeExpiredSessions?: boolean } = {}
  ): {
    created: string[]
    joined: Array<{ channelId: string; agentId: string }>
    announcements: string[]
  } {
    const now = options.now ?? Date.now()
    const announce = options.announce !== false
    const handle = normalizeHandle(agentId)

    const tx = this.db.transaction(() => {
      const triggerAgent = this.getAgent(handle)
      if (!triggerAgent || triggerAgent.tool === 'user') {
        return { created: [], joined: [], announcements: [] }
      }

      const rawWs = options.workspace !== undefined ? options.workspace : triggerAgent.workspace
      const canonWs = canonicalizePath(rawWs)
      if (!canonWs || isBroadRootWorkspace(canonWs)) {
        return { created: [], joined: [], announcements: [] }
      }

      const created: string[] = []
      const joined: Array<{ channelId: string; agentId: string }> = []
      const announcements: string[] = []
      const joinsByChannel = new Map<string, { workspace: string; agents: string[] }>()

      const isOptedOut = (channelId: string, targetAgentId: string): boolean => {
        return Boolean(
          this.db
            .query(`SELECT 1 FROM channel_opt_outs WHERE channel_id = ? AND agent_id = ?`)
            .get(channelId, targetAgentId)
        )
      }

      const tryAutoJoin = (channelId: string, channelWorkspace: string, targetAgentId: string): boolean => {
        if (targetAgentId === 'user' || isOptedOut(channelId, targetAgentId)) return false
        const res = this.db
          .query(`INSERT OR IGNORE INTO channel_members (channel_id, agent_id, wake_mode) VALUES (?, ?, 'mention')`)
          .run(channelId, targetAgentId)
        if (res.changes === 1) {
          joined.push({ channelId, agentId: targetAgentId })
          let entry = joinsByChannel.get(channelId)
          if (!entry) {
            entry = { workspace: channelWorkspace, agents: [] }
            joinsByChannel.set(channelId, entry)
          }
          entry.agents.push(targetAgentId)
          return true
        }
        return false
      }

      // Step A: Ensure workspace channel for canonWs (respecting archived_at) & sweep all agents in canonWs or subfolders
      let ownChan = this.db
        .query(`SELECT id, workspace, archived_at FROM channels WHERE workspace = ?`)
        .get(canonWs) as { id: string; workspace: string; archived_at: number | null } | null

      if (!ownChan) {
        const takenRows = this.db.query(`SELECT id FROM channels`).all() as Array<{ id: string }>
        const takenIds = new Set(takenRows.map(r => r.id))
        const chanId = workspaceChannelSlug(canonWs, takenIds)
        this.db.query(`
          INSERT INTO channels (id, description, workspace, archived_at, created_at)
          VALUES (?, ?, ?, NULL, ?)
        `).run(chanId, singleLineLabel(`Workspace channel for ${canonWs}`, 500), canonWs, now)
        this.db.query(`
          INSERT OR IGNORE INTO channel_members (channel_id, agent_id, wake_mode)
          VALUES (?, 'user', 'passive')
        `).run(chanId)
        ownChan = { id: chanId, workspace: canonWs, archived_at: null }
        created.push(chanId)
      }

      if (ownChan.archived_at === null) {
        tryAutoJoin(ownChan.id, ownChan.workspace, handle)

        const allAgents = this.db
          .query(`
            SELECT a.id, a.workspace FROM agents a
            WHERE a.tool != 'user' AND a.workspace IS NOT NULL
              AND (? = 0 OR NOT EXISTS (
                SELECT 1 FROM agent_sessions s
                WHERE s.agent_id = a.id AND s.is_current = 1 AND s.lease_expires_at <= ?
              ))
            ORDER BY a.id ASC
          `)
          .all(Number(options.excludeExpiredSessions === true), now) as Array<{ id: string; workspace: string }>
        const retired = this.retiredHandles(now)
        for (const a of allAgents) {
          if (a.id === handle || retired.has(a.id)) continue
          if (isSameOrSubpath(a.workspace, ownChan.workspace).match) {
            tryAutoJoin(ownChan.id, ownChan.workspace, a.id)
          }
        }
      }

      // Step B: Auto-join triggering agent into any existing active ancestor workspace channels
      const activeWorkspaceChannels = this.db
        .query(`SELECT id, workspace FROM channels WHERE workspace IS NOT NULL AND archived_at IS NULL AND workspace != ? ORDER BY id ASC`)
        .all(canonWs) as Array<{ id: string; workspace: string }>

      for (const anc of activeWorkspaceChannels) {
        if (isSameOrSubpath(canonWs, anc.workspace).match) {
          tryAutoJoin(anc.id, anc.workspace, handle)
        }
      }

      // Step C: Post one coalesced 0-token system announcement per channel that gained members
      if (announce) {
        for (const [channelId, info] of joinsByChannel.entries()) {
          if (info.agents.length === 0) continue
          const isTriggerMember = Boolean(
            this.db
              .query(`SELECT 1 FROM channel_members WHERE channel_id = ? AND agent_id = ?`)
              .get(channelId, handle)
          )
          const posterId = isTriggerMember ? handle : info.agents[0]
          let body: string
          if (info.agents.length === 1) {
            const joinedAgent = this.getAgent(info.agents[0])
            const joinedWs = canonicalizePath(joinedAgent?.workspace ?? canonWs) ?? canonWs
            const rel = relative(info.workspace, joinedWs)
            const locSuffix = rel && rel !== '' && !rel.startsWith('..') ? ` (subfolder: ${singleLineLabel(rel, 500)})` : ''
            body = joinedAgent
              ? `${displayNameForWrite(undefined, joinedAgent.display_name, joinedAgent.id)} (${joinedAgent.id}, ${joinedAgent.tool}) joined ${channelId}${locSuffix}`
              : `${info.agents[0]} joined ${channelId}${locSuffix}`
          } else {
            body = `Joined ${channelId}: ${info.agents.join(', ')}`
          }

          const posted = this.postChannelMessage({
            senderId: posterId,
            channelId,
            body,
            systemEvent: {
              type: 'member_joined',
              channel_id: channelId,
              joined_agents: info.agents,
              workspace: info.workspace,
            },
            now,
          })
          announcements.push(posted.message.id)
        }
      }

      return { created, joined, announcements }
    })

    return tx()
  }

  // ===========================================================================
  // Session Binding & Leases
  // ===========================================================================
  bindAgentSession(params: {
    agentId: string
    endpointKey: string
    nativeSessionId: string
    workspace?: string | null
    pid?: number | null
    processStartedAt?: string | null
    nativeStatus?: string
    capabilities?: Record<string, unknown>
    pushConfig?: Record<string, unknown>
    connectionEpoch?: string | null
    sessionTokenHash?: string | null
    allowRebind?: boolean
    leaseMs?: number
    now?: number
  }): {
    ok: boolean
    conflict?: string
    session?: AgentSessionRecord
    rebound?: boolean
  } {
    const now = params.now ?? Date.now()
    validateIdentifierLength(params.nativeSessionId, 'nativeSessionId')
    const leaseExpiresAt = now + (params.leaseMs ?? DEFAULT_SESSION_LEASE_MS)
    const agentId = normalizeHandle(params.agentId)
    let capabilitiesJson = JSON.stringify(params.capabilities ?? {})
    const pushConfigJson = JSON.stringify(params.pushConfig ?? {})

    const tx = this.db.transaction(() => {
      const agent = this.getAgent(agentId)
      if (!agent) throw new Error(`Unknown agent handle: ${agentId}`)
      if (agent.tool === 'user') throw new Error(`Reserved 'user' handle cannot bind a native agent session`)

      const existingByNative = this.db.query(`
        SELECT * FROM agent_sessions WHERE endpoint_key = ? AND native_session_id = ?
      `).get(params.endpointKey, params.nativeSessionId) as AgentSessionRecord | null

      if (existingByNative && existingByNative.agent_id !== agentId) {
        if (!params.allowRebind) {
          return {
            ok: false,
            conflict: `Native session ${params.nativeSessionId} is already bound to agent '${existingByNative.agent_id}'`,
          }
        }
        this.db.query('DELETE FROM agent_sessions WHERE id = ?').run(existingByNative.id)
      }

      const currentForHandle = this.db.query(`
        SELECT * FROM agent_sessions WHERE agent_id = ? AND is_current = 1
      `).get(agentId) as AgentSessionRecord | null

      // Background renewals (reconcile, hooks) know nothing about which MCP child holds the session token. They
      // must not erase that record, or an in-place reconnect could never prove the old holder is gone. Read it from
      // the row being replaced, which under endpoint aliasing is not always the exact endpoint/native match.
      const priorRow = currentForHandle?.native_session_id === params.nativeSessionId ? currentForHandle : existingByNative
      if (priorRow && priorRow.agent_id === agentId && !(params.capabilities && 'mcp' in params.capabilities)) {
        try {
          const prevMcp = (JSON.parse(priorRow.capabilities || '{}') as { mcp?: unknown }).mcp
          if (prevMcp && typeof prevMcp === 'object') capabilitiesJson = JSON.stringify({ ...(params.capabilities ?? {}), mcp: prevMcp })
        } catch {
          // an unreadable capabilities blob just means there is nothing to preserve
        }
      }

      if (currentForHandle && currentForHandle.native_session_id === params.nativeSessionId) {
        const nextEndpointKey =
          params.endpointKey.endsWith(':local') && !currentForHandle.endpoint_key.endsWith(':local')
            ? currentForHandle.endpoint_key
            : params.endpointKey
        this.db.query(`
          UPDATE agent_sessions
          SET endpoint_key = ?,
              workspace = COALESCE(?, workspace),
              pid = COALESCE(?, pid),
              process_started_at = COALESCE(?, process_started_at),
              native_status = COALESCE(?, native_status),
              capabilities = ?,
              push_config = ?,
              connection_epoch = COALESCE(?, connection_epoch),
              session_token_hash = COALESCE(?, session_token_hash),
              last_seen_at = ?,
              lease_expires_at = ?
          WHERE id = ?
        `).run(
          nextEndpointKey,
          params.workspace ?? null,
          params.pid ?? null,
          params.processStartedAt ?? null,
          params.nativeStatus ?? null,
          capabilitiesJson,
          pushConfigJson,
          params.connectionEpoch ?? null,
          params.sessionTokenHash ?? null,
          now,
          leaseExpiresAt,
          currentForHandle.id
        )
        const updated = this.db.query('SELECT * FROM agent_sessions WHERE id = ?').get(currentForHandle.id) as AgentSessionRecord
        return { ok: true, session: updated, rebound: false }
      }

      if (currentForHandle && currentForHandle.lease_expires_at > now && !params.allowRebind) {
        return {
          ok: false,
          conflict: `Handle '${agentId}' is currently bound to active session '${currentForHandle.native_session_id}' (lease expires in ${currentForHandle.lease_expires_at - now}ms)`,
        }
      }

      if (currentForHandle) {
        this.db.query('UPDATE agent_sessions SET is_current = 0 WHERE id = ?').run(currentForHandle.id)
      }

      if (existingByNative && existingByNative.agent_id === agentId) {
        const maxGenRow = this.db.query('SELECT COALESCE(MAX(generation), 0) as max_gen FROM agent_sessions WHERE agent_id = ?').get(agentId) as { max_gen: number }
        const nextGen = maxGenRow.max_gen + 1
        this.db.query(`
          UPDATE agent_sessions
          SET is_current = 1,
              generation = ?,
              workspace = COALESCE(?, workspace),
              pid = ?,
              process_started_at = ?,
              native_status = ?,
              capabilities = ?,
              push_config = ?,
              connection_epoch = ?,
              session_token_hash = COALESCE(?, session_token_hash),
              last_seen_at = ?,
              lease_expires_at = ?
          WHERE id = ?
        `).run(
          nextGen,
          params.workspace ?? null,
          params.pid ?? null,
          params.processStartedAt ?? null,
          params.nativeStatus ?? 'online',
          capabilitiesJson,
          pushConfigJson,
          params.connectionEpoch ?? null,
          params.sessionTokenHash ?? null,
          now,
          leaseExpiresAt,
          existingByNative.id
        )
        const reactivated = this.db.query('SELECT * FROM agent_sessions WHERE id = ?').get(existingByNative.id) as AgentSessionRecord
        return { ok: true, session: reactivated, rebound: Boolean(currentForHandle) }
      }

      const maxGenRow = this.db.query('SELECT COALESCE(MAX(generation), 0) as max_gen FROM agent_sessions WHERE agent_id = ?').get(agentId) as { max_gen: number }
      const nextGen = maxGenRow.max_gen + 1
      const sessionId = randomUUID()

      this.db.query(`
        INSERT INTO agent_sessions (
          id, agent_id, endpoint_key, native_session_id, generation, is_current,
          workspace, pid, process_started_at, native_status, capabilities, push_config,
          connection_epoch, session_token_hash, last_seen_at, lease_expires_at
        ) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).run(
        sessionId,
        agentId,
        params.endpointKey,
        params.nativeSessionId,
        nextGen,
        params.workspace ?? null,
        params.pid ?? null,
        params.processStartedAt ?? null,
        params.nativeStatus ?? 'online',
        capabilitiesJson,
        pushConfigJson,
        params.connectionEpoch ?? null,
        params.sessionTokenHash ?? null,
        now,
        leaseExpiresAt
      )

      const created = this.db.query('SELECT * FROM agent_sessions WHERE id = ?').get(sessionId) as AgentSessionRecord
      return { ok: true, session: created, rebound: Boolean(currentForHandle) }
    })

    return tx()
  }

  setSessionTokenHash(agentId: string, tokenHash: string | null, now = Date.now()): boolean {
    return this.db
      .query(`
        UPDATE agent_sessions SET session_token_hash = ?
        WHERE agent_id = ? AND is_current = 1 AND lease_expires_at > ?
      `)
      .run(tokenHash, agentId.toLowerCase(), now).changes > 0
  }

  findCurrentSessionByTokenHash(tokenHash: string, _now?: number): AgentSessionRecord | null {
    return this.db.query<AgentSessionRecord, [string]>(`
      SELECT * FROM agent_sessions WHERE session_token_hash = ? AND is_current = 1 LIMIT 1
    `).get(tokenHash)
  }

  getLatestCurrentSession(agentId: string): AgentSessionRecord | null {
    return this.db.query<AgentSessionRecord, [string]>(`
      SELECT * FROM agent_sessions WHERE agent_id = ? AND is_current = 1 LIMIT 1
    `).get(agentId.toLowerCase())
  }

  getCurrentSession(agentId: string, now = Date.now()): AgentSessionRecord | null {
    const row = this.getLatestCurrentSession(agentId)
    return row && row.lease_expires_at > now ? row : null
  }

  findCurrentSessionByPid(
    tool: Exclude<ToolType, 'user'>,
    pid: number,
    processStartedAt: string,
    now = Date.now(),
    workspace?: string | null
  ): AgentSessionRecord | null {
    const rows = this.db
      .query(`
        SELECT s.*
        FROM agent_sessions s
        JOIN agents a ON a.id = s.agent_id
        WHERE a.tool = ?
          AND s.pid = ?
          AND s.process_started_at = ?
          AND s.is_current = 1
          AND s.lease_expires_at > ?
        ORDER BY s.last_seen_at DESC, s.id ASC
      `)
      .all(tool, pid, String(processStartedAt), now) as AgentSessionRecord[]
    if (workspace === undefined) return rows[0] ?? null
    const canonWorkspace = canonicalizePath(workspace)
    return rows.find(row => canonicalizePath(row.workspace) === canonWorkspace) ?? null
  }

  getAgentProcessClaim(
    agentId: string,
    now = Date.now()
  ): {
    agentId: string
    nativeSessionId: string
    pid: number | null
    processStartedAt: string | null
    isProvisional: boolean
    leaseExpiresAt: number
  } | null {
    const sess = this.getCurrentSession(agentId, now)
    if (!sess) return null
    return {
      agentId: sess.agent_id,
      nativeSessionId: sess.native_session_id,
      pid: sess.pid,
      processStartedAt: sess.process_started_at,
      isProvisional: sess.native_session_id.startsWith('pid:'),
      leaseExpiresAt: sess.lease_expires_at,
    }
  }

  expireStaleLeases(now = Date.now()): number {
    const res = this.db.query(`
      UPDATE agent_sessions
      SET native_status = 'expired'
      WHERE is_current = 1 AND lease_expires_at <= ? AND native_status != 'expired'
    `).run(now)
    return res.changes
  }

  // ===========================================================================
  // Direct Messages, Fan-Out Messages & Correlated Waits
  // ===========================================================================
  private validateMessageBody(body: string, field: 'message' | 'text' = 'message'): void {
    if (typeof body !== 'string' || body.trim().length === 0) {
      throw new Error(`Message body must not be empty: pass it in \`${field}\`. Nothing was sent`)
    }
    if (isPlaceholderText(body)) {
      throw new Error(
        `Nothing was sent: the message is the literal text "${body.trim()}", which usually means the text was passed under the wrong parameter name. Pass it in \`${field}\``
      )
    }
    if (Buffer.byteLength(body, 'utf-8') > MAX_MESSAGE_BYTES) {
      throw new Error(`Message body exceeds maximum size of ${MAX_MESSAGE_BYTES} bytes`)
    }
  }

  sendDirectMessage(params: {
    senderId: string
    senderSessionId?: string | null
    recipientId: string
    body: string
    clientMessageId?: string | null
    replyToId?: string | null
    metadata?: Record<string, unknown> | null
    wakeRequired?: boolean
    waitSeconds?: number
    now?: number
  }): {
    message: MessageRecord
    delivery: DeliveryRecord
    deduplicated: boolean
    waitId: string | null
    matchedWaitId: string | null
    matchedFanoutId: string | null
    parentFanoutId: string | null
  } {
    const now = params.now ?? Date.now()
    const senderId = normalizeHandle(params.senderId)
    const recipientId = normalizeHandle(params.recipientId)
    validateIdentifierLength(params.clientMessageId, 'clientMessageId')
    this.validateMessageBody(params.body)

    const tx = this.db.transaction(() => {
      if (!this.getAgent(senderId)) throw new Error(`Unknown sender handle: ${senderId}`)
      if (!this.getAgent(recipientId)) throw new Error(`Unknown recipient handle: ${recipientId}`)

      if (params.clientMessageId) {
        const existingMsg = this.db.query(`
          SELECT * FROM messages WHERE sender_id = ? AND client_message_id = ?
        `).get(senderId, params.clientMessageId) as MessageRecord | null
        if (existingMsg) {
          if (existingMsg.recipient_id !== recipientId || existingMsg.body !== params.body) {
            throw new Error(`Idempotency conflict: client_message_id '${params.clientMessageId}' reused with different target or body`)
          }
          const existingDelivery = this.db.query(`
            SELECT * FROM deliveries WHERE message_id = ? AND recipient_id = ?
          `).get(existingMsg.id, recipientId) as DeliveryRecord
          const existingWait = this.db.query(`
            SELECT id FROM reply_waits WHERE request_message_id = ? AND caller_agent_id = ? LIMIT 1
          `).get(existingMsg.id, senderId) as { id: string } | null
          return {
            message: existingMsg,
            delivery: existingDelivery,
            deduplicated: true,
            waitId: existingWait?.id ?? null,
            matchedWaitId: null,
            matchedFanoutId: null,
            parentFanoutId: null,
          }
        }
      }

      const resolvedReplyTo = params.replyToId ?? null
      let parentFanoutId: string | null = null
      if (resolvedReplyTo) {
        const parent = this.db
          .query('SELECT id, fanout_id FROM messages WHERE id = ?')
          .get(resolvedReplyTo) as { id: string; fanout_id: string | null } | null
        if (!parent) throw new Error(`Unknown reply_to_id: ${params.replyToId}`)
        parentFanoutId = parent.fanout_id ?? null
      }

      const messageId = randomUUID()
      const metadataJson = params.metadata ? JSON.stringify(params.metadata) : null

      let matchedWaitId: string | null = null
      let matchedFanoutId: string | null = null
      if (resolvedReplyTo) {
        const activeWait = this.db.query(`
          SELECT * FROM reply_waits
          WHERE request_message_id = ?
            AND expected_replier_id = ?
            AND caller_agent_id = ?
            AND status = 'waiting'
            AND expires_at > ?
          ORDER BY created_at ASC
          LIMIT 1
        `).get(resolvedReplyTo, senderId, recipientId, now) as {
          id: string
          fanout_id: string | null
        } | null

        if (activeWait) {
          matchedWaitId = activeWait.id
          matchedFanoutId = activeWait.fanout_id
        }
      }

      this.db.query(`
        INSERT INTO messages (
          id, sender_id, sender_session_id, client_message_id,
          recipient_id, channel_id, fanout_id, body, reply_to_id, metadata, created_at
        ) VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?)
      `).run(
        messageId,
        senderId,
        params.senderSessionId ?? null,
        params.clientMessageId ?? null,
        recipientId,
        params.body,
        resolvedReplyTo,
        metadataJson,
        now
      )

      const initialStatus: DeliveryStatus = matchedWaitId ? 'pushing' : 'queued'
      const initialClaim = matchedWaitId ? `wait_reserve:${matchedWaitId}` : null
      const wakeReq = params.wakeRequired === false || recipientId === 'user' ? 0 : 1

      this.db.query(`
        INSERT INTO deliveries (
          message_id, recipient_id, wake_required, status, active_claim_token, next_retry_at
        ) VALUES (?, ?, ?, ?, ?, ?)
      `).run(messageId, recipientId, wakeReq, initialStatus, initialClaim, now)

      if (matchedWaitId) {
        this.db.query(`
          UPDATE reply_waits SET status = 'reserved', reply_id = ? WHERE id = ?
        `).run(messageId, matchedWaitId)
      }

      if (resolvedReplyTo) {
        this.ackMessages(senderId, [resolvedReplyTo], 'correlated_reply', now)
      }

      let waitId: string | null = null
      if (params.waitSeconds && params.waitSeconds > 0) {
        waitId = randomUUID()
        const boundedWaitSec = Math.min(params.waitSeconds, 120)
        this.db.query(`
          INSERT INTO reply_waits (
            id, request_message_id, fanout_id, caller_agent_id, expected_replier_id, status, expires_at, created_at
          ) VALUES (?, ?, NULL, ?, ?, 'waiting', ?, ?)
        `).run(waitId, messageId, senderId, recipientId, now + boundedWaitSec * 1000, now)
      }

      const message = this.db.query('SELECT * FROM messages WHERE id = ?').get(messageId) as MessageRecord
      const delivery = this.db.query('SELECT * FROM deliveries WHERE message_id = ? AND recipient_id = ?').get(messageId, recipientId) as DeliveryRecord

      return {
        message,
        delivery,
        deduplicated: false,
        waitId,
        matchedWaitId,
        matchedFanoutId,
        parentFanoutId,
      }
    })

    return tx()
  }

  /**
   * Sends a coordinated fan-out message to multiple recipient handles atomically.
   */
  sendFanoutMessage(params: {
    senderId: string
    senderSessionId?: string | null
    recipients: string[]
    body: string
    clientMessageId?: string | null
    wakeRequired?: boolean
    waitSeconds?: number
    now?: number
  }): {
    fanoutId: string
    deduplicated: boolean
    messages: MessageRecord[]
    deliveries: DeliveryRecord[]
    waitIds: string[]
  } {
    const now = params.now ?? Date.now()
    const senderId = normalizeHandle(params.senderId)
    validateIdentifierLength(params.clientMessageId, 'clientMessageId')
    this.validateMessageBody(params.body)

    const uniqueRecipients = Array.from(
      new Set((params.recipients ?? []).map(r => normalizeHandle(r)).filter(r => r !== senderId))
    )
    if (uniqueRecipients.length === 0) {
      throw new Error('Fan-out requires at least one distinct recipient handle')
    }

    const tx = this.db.transaction(() => {
      if (!this.getAgent(senderId)) throw new Error(`Unknown sender handle: ${senderId}`)
      for (const r of uniqueRecipients) {
        if (!this.getAgent(r)) throw new Error(`Unknown recipient handle in fan-out: '${r}'`)
      }

      if (params.clientMessageId) {
        const existingFanout = this.db.query(`
          SELECT * FROM fanouts WHERE sender_id = ? AND client_message_id = ?
        `).get(senderId, params.clientMessageId) as { id: string; body: string; recipient_count: number } | null
        if (existingFanout) {
          if (existingFanout.body !== params.body || existingFanout.recipient_count !== uniqueRecipients.length) {
            throw new Error(`Idempotency conflict: fanout client_message_id '${params.clientMessageId}' reused with different parameters`)
          }
          const msgs = this.db.query(`SELECT * FROM messages WHERE fanout_id = ? ORDER BY seq ASC`).all(existingFanout.id) as MessageRecord[]
          const delivs = msgs.map(
            m => this.db.query(`SELECT * FROM deliveries WHERE message_id = ?`).get(m.id) as DeliveryRecord
          )
          const waits = (
            this.db.query(`SELECT id FROM reply_waits WHERE fanout_id = ?`).all(existingFanout.id) as Array<{ id: string }>
          ).map(w => w.id)
          return {
            fanoutId: existingFanout.id,
            deduplicated: true,
            messages: msgs,
            deliveries: delivs,
            waitIds: waits,
          }
        }
      }

      const fanoutId = randomUUID()
      const wakeFlag = params.wakeRequired === false ? 0 : 1
      this.db.query(`
        INSERT INTO fanouts (id, sender_id, client_message_id, body, wake_required, recipient_count, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
      `).run(fanoutId, senderId, params.clientMessageId ?? null, params.body, wakeFlag, uniqueRecipients.length, now)

      const messages: MessageRecord[] = []
      const deliveries: DeliveryRecord[] = []
      const waitIds: string[] = []
      const boundedWaitSec = params.waitSeconds && params.waitSeconds > 0 ? Math.min(params.waitSeconds, 120) : 0

      for (const recipientId of uniqueRecipients) {
        const msgId = randomUUID()
        let perMsgClientId = params.clientMessageId ? `${params.clientMessageId}:${recipientId}` : null
        if (perMsgClientId && perMsgClientId.length > 256) {
          perMsgClientId = `fanout:${createHash('sha256').update(perMsgClientId).digest('hex')}`
        }
        this.db.query(`
          INSERT INTO messages (
            id, sender_id, sender_session_id, client_message_id,
            recipient_id, channel_id, fanout_id, body, reply_to_id, metadata, created_at
          ) VALUES (?, ?, ?, ?, ?, NULL, ?, ?, NULL, ?, ?)
        `).run(
          msgId,
          senderId,
          params.senderSessionId ?? null,
          perMsgClientId,
          recipientId,
          fanoutId,
          params.body,
          JSON.stringify({ fanoutId, recipients: uniqueRecipients }),
          now
        )

        const recWake = wakeFlag === 1 && recipientId !== 'user' ? 1 : 0
        this.db.query(`
          INSERT INTO deliveries (
            message_id, recipient_id, wake_required, status, active_claim_token, next_retry_at
          ) VALUES (?, ?, ?, 'queued', NULL, ?)
        `).run(msgId, recipientId, recWake, now)

        if (boundedWaitSec > 0) {
          const waitId = randomUUID()
          this.db.query(`
            INSERT INTO reply_waits (
              id, request_message_id, fanout_id, caller_agent_id, expected_replier_id, status, expires_at, created_at
            ) VALUES (?, ?, ?, ?, ?, 'waiting', ?, ?)
          `).run(waitId, msgId, fanoutId, senderId, recipientId, now + boundedWaitSec * 1000, now)
          waitIds.push(waitId)
        }

        messages.push(this.db.query(`SELECT * FROM messages WHERE id = ?`).get(msgId) as MessageRecord)
        deliveries.push(
          this.db.query(`SELECT * FROM deliveries WHERE message_id = ? AND recipient_id = ?`).get(msgId, recipientId) as DeliveryRecord
        )
      }

      return {
        fanoutId,
        deduplicated: false,
        messages,
        deliveries,
        waitIds,
      }
    })

    return tx()
  }

  getFanoutStatus(params: { fanoutId: string; callerId?: string; autoAck?: boolean; now?: number }) {
    const now = params.now ?? Date.now()
    const tx = this.db.transaction(() => {
      const fanout = this.db.query(`SELECT * FROM fanouts WHERE id = ?`).get(params.fanoutId) as {
        id: string
        sender_id: string
        body: string
        wake_required: number
        recipient_count: number
        created_at: number
      } | null
      if (!fanout) throw new Error(`Unknown fanout_id: '${params.fanoutId}'`)

      const childMsgs = this.db.query(`SELECT * FROM messages WHERE fanout_id = ? ORDER BY seq ASC`).all(fanout.id) as MessageRecord[]
      const deliveries: Array<{
        recipient_id: string
        message_id: string
        status: DeliveryStatus
        last_error: string | null
        replied: boolean
      }> = []
      const replies: Record<
        string,
        { message_id: string; from: string; reply_to_id: string; body: string; created_at: number }
      > = {}
      const pendingRecipients: string[] = []

      for (const m of childMsgs) {
        const recId = m.recipient_id!
        const deliv = this.db.query(`SELECT * FROM deliveries WHERE message_id = ? AND recipient_id = ?`).get(m.id, recId) as DeliveryRecord
        const replyRow = this.db.query(`
          SELECT * FROM messages WHERE reply_to_id = ? AND sender_id = ? ORDER BY seq ASC LIMIT 1
        `).get(m.id, recId) as MessageRecord | null

        if (replyRow) {
          replies[recId] = {
            message_id: replyRow.id,
            from: replyRow.sender_id,
            reply_to_id: m.id,
            body: replyRow.body,
            created_at: replyRow.created_at,
          }
          if (params.autoAck && params.callerId && params.callerId.toLowerCase() === fanout.sender_id) {
            this.db.query(`
              UPDATE deliveries
              SET status = 'acked',
                  active_claim_token = NULL,
                  acked_at = COALESCE(acked_at, ?),
                  ack_source = COALESCE(ack_source, 'fanout_collect'),
                  hold_reason = NULL,
                  hold_count = 0,
                  last_hold_at = NULL
              WHERE message_id = ? AND recipient_id = ? AND status IN ('queued', 'pushing', 'pushed', 'failed', 'unknown')
            `).run(now, replyRow.id, fanout.sender_id)
            this.db.query(`
              UPDATE reply_waits SET status = 'completed'
              WHERE request_message_id = ? AND status IN ('waiting', 'reserved', 'returning')
            `).run(m.id)
          }
        } else {
          pendingRecipients.push(recId)
        }

        deliveries.push({
          recipient_id: recId,
          message_id: m.id,
          status: deliv.status,
          last_error: deliv.last_error,
          replied: Boolean(replyRow),
        })
      }

      const repliedCount = Object.keys(replies).length
      const status =
        repliedCount === childMsgs.length
          ? 'complete'
          : repliedCount > 0
            ? 'partial'
            : 'pending'

      return {
        ok: true,
        fanout_id: fanout.id,
        from: fanout.sender_id,
        body: fanout.body,
        created_at: fanout.created_at,
        status,
        replied_count: repliedCount,
        total_recipients: childMsgs.length,
        deliveries,
        replies,
        pending_recipients: pendingRecipients,
      }
    })
    return tx()
  }

  claimReservedWaitReply(waitId: string, now = Date.now()): MessageRecord | null {
    const tx = this.db.transaction(() => {
      const wait = this.db.query('SELECT * FROM reply_waits WHERE id = ?').get(waitId) as {
        id: string
        status: string
        reply_id: string | null
      } | null
      if (!wait || wait.status !== 'reserved' || !wait.reply_id) return null

      this.db.query(`UPDATE reply_waits SET status = 'returning' WHERE id = ?`).run(waitId)
      return this.db.query('SELECT * FROM messages WHERE id = ?').get(wait.reply_id) as MessageRecord
    })
    return tx()
  }

  completeWaitReplyHandoff(waitId: string, now = Date.now()): void {
    const tx = this.db.transaction(() => {
      const wait = this.db.query('SELECT * FROM reply_waits WHERE id = ?').get(waitId) as {
        id: string
        caller_agent_id: string
        reply_id: string | null
      } | null
      if (!wait || !wait.reply_id) return

      this.db.query(`UPDATE reply_waits SET status = 'completed' WHERE id = ?`).run(waitId)
      this.db.query(`
        UPDATE deliveries
        SET status = 'acked',
            active_claim_token = NULL,
            acked_at = ?,
            ack_source = 'inline_wait_return',
            hold_reason = NULL,
            hold_count = 0,
            last_hold_at = NULL
        WHERE message_id = ? AND recipient_id = ?
      `).run(now, wait.reply_id, wait.caller_agent_id)
    })
    tx()
  }

  cancelOrExpireWait(waitId: string, reason: 'expired' | 'cancelled' | 'unknown', now = Date.now()): void {
    const tx = this.db.transaction(() => {
      const wait = this.db.query('SELECT * FROM reply_waits WHERE id = ?').get(waitId) as {
        id: string
        caller_agent_id: string
        status: string
        reply_id: string | null
      } | null
      if (!wait || wait.status === 'completed') return

      if (wait.status === 'returning' && wait.reply_id) {
        this.db.query(`UPDATE reply_waits SET status = 'unknown' WHERE id = ?`).run(waitId)
        this.db.query(`
          UPDATE deliveries
          SET status = 'unknown',
              active_claim_token = NULL,
              last_error = 'Caller disconnected while inline wait reply was returning'
          WHERE message_id = ? AND recipient_id = ?
        `).run(wait.reply_id, wait.caller_agent_id)
        return
      }

      if (wait.status === 'reserved' && wait.reply_id) {
        this.db.query(`UPDATE reply_waits SET status = ? WHERE id = ?`).run(reason, waitId)
        this.db.query(`
          UPDATE deliveries
          SET status = 'queued',
              active_claim_token = NULL,
              next_retry_at = ?
          WHERE message_id = ? AND recipient_id = ? AND active_claim_token = ?
        `).run(now, wait.reply_id, wait.caller_agent_id, `wait_reserve:${waitId}`)
        return
      }

      this.db.query(`UPDATE reply_waits SET status = ? WHERE id = ?`).run(reason, waitId)
    })
    tx()
  }

  // ===========================================================================
  // Push Dispatcher Claim & Attempt State Machine
  // ===========================================================================
  claimDeliveriesForDispatch(params: {
    recipientId?: string
    limit?: number
    route?: string
    now?: number
  } = {}): ClaimedDelivery[] {
    const now = params.now ?? Date.now()
    const limit = params.limit ?? 5
    const route = params.route ?? 'native_push'

    const tx = this.db.transaction(() => {
      const recipientClause = params.recipientId ? 'AND d.recipient_id = ?' : ''
      const queryArgs = params.recipientId ? [now, params.recipientId.toLowerCase(), limit] : [now, limit]

      const rows = this.db.query(`
        SELECT d.*
        FROM deliveries d
        WHERE d.wake_required = 1
          AND d.status = 'queued'
          AND d.active_claim_token IS NULL
          AND (d.next_retry_at IS NULL OR d.next_retry_at <= ?)
          ${recipientClause}
        ORDER BY d.id ASC
        LIMIT ?
      `).all(...queryArgs) as DeliveryRecord[]

      const claimed: ClaimedDelivery[] = []
      for (const d of rows) {
        const claimToken = randomUUID()
        const attemptNum = d.attempt_count + 1
        const nativeClientMessageId = `${d.id}:${attemptNum}`
        const session = this.getCurrentSession(d.recipient_id, now)

        const upd = this.db.query(`
          UPDATE deliveries
          SET status = 'pushing',
              active_claim_token = ?,
              attempt_count = ?,
              last_attempt_at = ?
          WHERE id = ? AND status = 'queued' AND active_claim_token IS NULL
        `).run(claimToken, attemptNum, now, d.id)
        if (upd.changes !== 1) continue

        this.db.query(`
          INSERT INTO delivery_attempts (
            delivery_id, claim_token, route, target_session_id, target_generation,
            native_client_message_id, stage, outcome, started_at
          ) VALUES (?, ?, ?, ?, ?, ?, 'claimed', 'in_progress', ?)
        `).run(d.id, claimToken, route, session?.id ?? null, session?.generation ?? null, nativeClientMessageId, now)

        const msg = this.db.query('SELECT * FROM messages WHERE id = ?').get(d.message_id) as MessageRecord
        const updatedDeliv = this.db.query('SELECT * FROM deliveries WHERE id = ?').get(d.id) as DeliveryRecord
        claimed.push({
          delivery: updatedDeliv,
          message: msg,
          claimToken,
          nativeClientMessageId,
          session,
        })
      }
      return claimed
    })

    return tx()
  }

  checkpointAttemptStage(params: {
    claimToken: string
    stage: string
    nativeReceipt?: Record<string, unknown> | null
  }): void {
    this.db.query(`
      UPDATE delivery_attempts
      SET stage = ?,
          native_receipt = COALESCE(?, native_receipt)
      WHERE claim_token = ? AND outcome = 'in_progress'
    `).run(params.stage, params.nativeReceipt ? JSON.stringify(params.nativeReceipt) : null, params.claimToken)
  }

  completeDeliveryAttempt(params: {
    deliveryId: number
    claimToken: string
    outcome: Exclude<AttemptOutcome, 'in_progress'>
    stage?: string
    nativeReceipt?: Record<string, unknown> | null
    error?: string | null
    retryDelayMs?: number | null
    holdInInbox?: boolean
    disableWake?: boolean
    now?: number
  }): DeliveryRecord | null {
    const now = params.now ?? Date.now()
    const tx = this.db.transaction(() => {
      const d = this.db.query('SELECT * FROM deliveries WHERE id = ?').get(params.deliveryId) as DeliveryRecord | null
      if (!d) return null
      const ownsClaim = d.active_claim_token === params.claimToken
      const holdReason =
        params.holdInInbox && params.outcome === 'definitely_not_accepted' ? params.stage ?? 'held' : null

      if (ownsClaim && holdReason !== null && holdReason === d.hold_reason) {
        this.db.query(`
          DELETE FROM delivery_attempts WHERE delivery_id = ? AND claim_token = ? AND outcome = 'in_progress'
        `).run(d.id, params.claimToken)
      } else {
        this.db.query(`
          UPDATE delivery_attempts
          SET outcome = ?,
              stage = COALESCE(?, stage),
              native_receipt = COALESCE(?, native_receipt),
              error = ?,
              ended_at = ?
          WHERE delivery_id = ? AND claim_token = ? AND outcome = 'in_progress'
        `).run(
          params.outcome,
          holdReason ?? params.stage ?? null,
          params.nativeReceipt ? JSON.stringify(params.nativeReceipt) : null,
          params.error ?? null,
          now,
          d.id,
          params.claimToken
        )
      }
      if (!ownsClaim) return d

      if (params.outcome === 'accepted') {
        this.db.query(`
          UPDATE deliveries
          SET status = 'pushed',
              active_claim_token = NULL,
              pushed_at = ?,
              last_error = NULL,
              hold_reason = NULL,
              hold_count = 0,
              last_hold_at = NULL
          WHERE id = ? AND active_claim_token = ?
        `).run(now, params.deliveryId, params.claimToken)
      } else if (params.outcome === 'unknown') {
        this.db.query(`
          UPDATE deliveries
          SET status = 'unknown',
              active_claim_token = NULL,
              last_error = ?,
              hold_reason = NULL,
              hold_count = 0,
              last_hold_at = NULL
          WHERE id = ? AND active_claim_token = ?
        `).run(params.error ?? 'Ambiguous transport outcome after request sent', params.deliveryId, params.claimToken)
      } else if (holdReason !== null) {
        const revertedCount = Math.max(0, d.attempt_count - 1)
        const nextWake = params.disableWake ? 0 : d.wake_required
        const retryAt = params.disableWake ? null : now + (params.retryDelayMs ?? 15_000)
        this.db.query(`
          UPDATE deliveries
          SET status = 'queued',
              wake_required = ?,
              attempt_count = ?,
              active_claim_token = NULL,
              next_retry_at = ?,
              last_error = ?,
              hold_reason = ?,
              hold_count = hold_count + 1,
              last_hold_at = ?
          WHERE id = ? AND active_claim_token = ?
        `).run(nextWake, revertedCount, retryAt, params.error ?? null, holdReason, now, params.deliveryId, params.claimToken)
      } else {
        const exhausted = d.attempt_count >= MAX_PUSH_ATTEMPTS && (params.retryDelayMs ?? 5000) > 0
        const nextStatus: DeliveryStatus = exhausted ? 'failed' : 'queued'
        const retryAt = exhausted ? null : now + (params.retryDelayMs ?? Math.min(30_000, 1000 * 2 ** d.attempt_count))
        this.db.query(`
          UPDATE deliveries
          SET status = ?,
              active_claim_token = NULL,
              next_retry_at = ?,
              last_error = ?,
              hold_reason = NULL,
              hold_count = 0,
              last_hold_at = NULL
          WHERE id = ? AND active_claim_token = ?
        `).run(nextStatus, retryAt, params.error ?? null, params.deliveryId, params.claimToken)
      }

      return this.db.query('SELECT * FROM deliveries WHERE id = ?').get(params.deliveryId) as DeliveryRecord
    })
    return tx()
  }

  wakeHeldDeliveries(recipientId?: string, now = Date.now()): number {
    const recipient = recipientId?.toLowerCase() ?? null
    return this.db.query(`
      UPDATE deliveries SET next_retry_at = ?
      WHERE status = 'queued' AND hold_reason IS NOT NULL
        AND (? IS NULL OR recipient_id = ?)
        AND next_retry_at > ?
    `).run(now, recipient, recipient, now).changes
  }

  recoverInterruptedDeliveries(now = Date.now()): { requeued: number; markedUnknown: number; expiredWaits: number } {
    return this.db.transaction(() => {
      const requeued = this.db.query(`
        UPDATE deliveries AS d
        SET status = 'queued',
            attempt_count = CASE WHEN active_claim_token LIKE 'wait_reserve:%' THEN attempt_count
                                 ELSE max(0, attempt_count - 1) END,
            active_claim_token = NULL,
            next_retry_at = ?
        WHERE status = 'pushing' AND (
          EXISTS (
            SELECT 1 FROM delivery_attempts a
            WHERE a.delivery_id = d.id AND a.claim_token = d.active_claim_token
              AND a.stage = 'claimed' AND a.outcome = 'in_progress'
          ) OR EXISTS (
            SELECT 1 FROM reply_waits w
            WHERE d.active_claim_token = 'wait_reserve:' || w.id AND w.status = 'reserved'
              AND w.reply_id = d.message_id AND w.caller_agent_id = d.recipient_id
          )
        )
      `).run(now).changes
      const markedUnknown = this.db.query(`
        UPDATE deliveries
        SET status = 'unknown', active_claim_token = NULL, next_retry_at = NULL,
            last_error = 'Daemon stopped before delivery was confirmed',
            hold_reason = NULL, hold_count = 0, last_hold_at = NULL
        WHERE status = 'pushing'
      `).run().changes
      this.db.query(`
        UPDATE delivery_attempts
        SET outcome = CASE WHEN stage = 'claimed' THEN 'definitely_not_accepted' ELSE 'unknown' END,
            ended_at = ?, error = 'Daemon stopped before delivery was confirmed'
        WHERE outcome = 'in_progress'
      `).run(now)
      const expiredWaits = this.db.query(`
        UPDATE reply_waits SET status = 'expired' WHERE status IN ('waiting', 'reserved', 'returning')
      `).run().changes
      return { requeued, markedUnknown, expiredWaits }
    }).immediate()
  }

  private pruneInactiveAgents(now: number, staleBefore: number, ghostBefore: number): number {
    const profileTables = new Set(this.db.query<{ name: string }, []>(`
      SELECT name FROM sqlite_schema WHERE type = 'table' AND name IN ('agent_status', 'channel_roles', 'message_roles')
    `).all().map(row => row.name))
    const profileChecks = [
      profileTables.has('agent_status') && 'NOT EXISTS (SELECT 1 FROM agent_status WHERE agent_id = a.id OR updated_by = a.id)',
      profileTables.has('channel_roles') && 'NOT EXISTS (SELECT 1 FROM channel_roles WHERE agent_id = a.id OR assigned_by = a.id)',
      profileTables.has('message_roles') && 'NOT EXISTS (SELECT 1 FROM message_roles WHERE assigned_by = a.id)',
    ].filter(Boolean)
    const durableReferences = `
      NOT EXISTS (SELECT 1 FROM workspace_rules r WHERE r.handle = a.id)
      AND NOT EXISTS (SELECT 1 FROM fanouts f WHERE f.sender_id = a.id)
      AND NOT EXISTS (SELECT 1 FROM reply_waits w WHERE w.caller_agent_id = a.id OR w.expected_replier_id = a.id)
      AND NOT EXISTS (SELECT 1 FROM message_revisions r WHERE r.editor_id = a.id)
      AND NOT EXISTS (SELECT 1 FROM channel_opt_outs o WHERE o.agent_id = a.id)
      ${profileChecks.map(check => `AND ${check}`).join(' ')}
    `
    const noDeliberateMembership = `NOT EXISTS (
      SELECT 1 FROM channel_members cm JOIN channels c ON c.id = cm.channel_id
      WHERE cm.agent_id = a.id AND (cm.wake_mode != 'mention' OR (c.workspace IS NULL AND c.id != '#general'))
    )`
    // A generated handle that was only ever bound to a process can never reconnect, so automatic memberships are
    // moot. 'always' is only ever set on purpose, so it still keeps the handle.
    const deadProvisional = `(NOT EXISTS (SELECT 1 FROM channel_members cm WHERE cm.agent_id = a.id AND cm.wake_mode = 'always')
      AND a.id GLOB '*-[0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]'
      AND EXISTS (SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id AND s.native_session_id GLOB 'pid:*')
      AND NOT EXISTS (SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id AND s.native_session_id NOT GLOB 'pid:*'))`
    const staleCount = this.db.query(`
      DELETE FROM agents AS a WHERE a.tool != 'user' AND a.updated_at < ? AND a.aliases = '[]'
        AND NOT EXISTS (SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id)
        AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.sender_id = a.id OR m.recipient_id = a.id)
        AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.recipient_id = a.id)
        AND ${durableReferences} AND ${noDeliberateMembership}
      RETURNING id
    `).all(staleBefore).length

    // Only generated workspace registrations or provisional process claims get the short retention period.
    const joinType = "CASE WHEN json_valid(m.metadata) THEN json_extract(m.metadata, '$.system_event.type') END"
    const candidates = this.db.query<{ id: string }, [number, number]>(`
      SELECT a.id FROM agents a WHERE a.tool != 'user' AND a.updated_at < ? AND a.aliases = '[]'
        AND NOT EXISTS (SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id AND s.is_current = 1 AND s.lease_expires_at > ?)
        AND (EXISTS (SELECT 1 FROM agent_sessions s WHERE s.agent_id = a.id AND s.native_session_id GLOB 'pid:*')
          OR (a.id LIKE a.tool || '-%' AND EXISTS (
            SELECT 1 FROM messages m JOIN channels c ON c.id = m.channel_id
            WHERE m.sender_id = a.id AND c.workspace IS NOT NULL AND ${joinType} = 'member_joined'
          )))
        AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.recipient_id = a.id)
        AND NOT EXISTS (
          SELECT 1 FROM messages m WHERE m.sender_id = a.id AND (m.channel_id IS NULL OR ${joinType} IS NOT 'member_joined')
        )
        AND NOT EXISTS (
          SELECT 1 FROM deliveries d JOIN messages m ON m.id = d.message_id
          WHERE d.recipient_id = a.id AND (d.wake_required = 1 OR m.channel_id IS NULL)
        )
        AND ${durableReferences} AND (${deadProvisional} OR ${noDeliberateMembership})
    `).all(ghostBefore, now)
    const ghosts = new Set(candidates.map(row => row.id))
    if (!ghosts.size) return staleCount

    // A shared announcement stays immutable when it records any retained agent or has dependent history.
    const joins = this.db.query<{ id: string; sender_id: string; members: string; referenced: number }, [string]>(`
      WITH candidates(id) AS MATERIALIZED (SELECT value FROM json_each(?))
      SELECT m.id, m.sender_id, json_extract(m.metadata, '$.system_event.joined_agents') AS members,
        (EXISTS (SELECT 1 FROM messages child WHERE child.reply_to_id = m.id)
          OR EXISTS (SELECT 1 FROM reply_waits w WHERE w.request_message_id = m.id OR w.reply_id = m.id)
          OR EXISTS (SELECT 1 FROM message_revisions r WHERE r.message_id = m.id)
          OR EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = m.id AND d.wake_required = 1)
          ${profileTables.has('message_roles') ? 'OR EXISTS (SELECT 1 FROM message_roles r WHERE r.message_id = m.id)' : ''}
        ) AS referenced FROM messages m
      WHERE m.channel_id IS NOT NULL AND ${joinType} = 'member_joined'
        AND (m.sender_id IN candidates OR EXISTS (
          SELECT 1 FROM json_each(CASE WHEN json_valid(m.metadata) THEN m.metadata END, '$.system_event.joined_agents') j
          WHERE j.value IN candidates
        ))
    `).all(JSON.stringify([...ghosts])).map(row => {
      let members: unknown
      try { members = JSON.parse(row.members) } catch {}
      const subjects: string[] = Array.isArray(members) && members.every(id => typeof id === 'string') ? members : []
      return { ...row, subjects }
    })
    // If a joint announcement must be retained, its author must also survive. This can protect other joint events.
    let previousSize: number
    do {
      previousSize = ghosts.size
      for (const row of joins) {
        if (row.referenced || !row.subjects.length || row.subjects.some(id => !ghosts.has(id))) ghosts.delete(row.sender_id)
      }
    } while (ghosts.size !== previousSize)
    if (!ghosts.size) return staleCount

    const discard = joins.filter(row => !row.referenced && row.subjects.length && row.subjects.every(id => ghosts.has(id)))
    this.db.query('DELETE FROM messages WHERE id IN (SELECT value FROM json_each(?))').run(JSON.stringify(discard.map(row => row.id)))
    const ids = JSON.stringify([...ghosts])
    this.db.query('DELETE FROM deliveries WHERE recipient_id IN (SELECT value FROM json_each(?))').run(ids)
    const removed = this.db.query('DELETE FROM agents WHERE id IN (SELECT value FROM json_each(?)) RETURNING id').all(ids)
    return staleCount + removed.length
  }

  runMaintenance(options: {
    now?: number
    attemptRetentionMs?: number
    maxAttemptsPerDelivery?: number
    sessionRetentionMs?: number
    staleAgentRetentionMs?: number
    ghostAgentRetentionMs?: number
    checkpointWal?: boolean
  } = {}): { prunedAttempts: number; prunedSessions: number; prunedAgents: number; droppedDeliveries: number } {
    const now = options.now ?? Date.now()
    const result = this.db.transaction(() => {
      let prunedAttempts = this.db.query(`
        DELETE FROM delivery_attempts
        WHERE outcome != 'in_progress' AND COALESCE(ended_at, started_at) < ?
      `).run(now - (options.attemptRetentionMs ?? 7 * DAY_MS)).changes
      prunedAttempts += this.db.query(`
        DELETE FROM delivery_attempts WHERE id IN (
          SELECT id FROM (
            SELECT id, ROW_NUMBER() OVER (
              PARTITION BY delivery_id ORDER BY COALESCE(ended_at, started_at) DESC, id DESC
            ) AS position
            FROM delivery_attempts WHERE outcome != 'in_progress'
          ) WHERE position > ?
        )
      `).run(Math.max(0, options.maxAttemptsPerDelivery ?? 20)).changes
      const prunedSessions = this.db.query(`
        DELETE FROM agent_sessions WHERE is_current = 0 AND last_seen_at < ?
      `).run(now - (options.sessionRetentionMs ?? 7 * DAY_MS)).changes
      // Nothing is listening on a retired handle, so its passive channel copies are only clutter (the messages stay in
      // channel history). A handle that only ever had a process id cannot return, so every undelivered copy goes.
      const droppedDeliveries = this.db.query(`
        DELETE FROM deliveries
        WHERE recipient_id IN (SELECT value FROM json_each(?)) AND status != 'acked' AND active_claim_token IS NULL
          AND ((wake_required = 0 AND EXISTS (
                SELECT 1 FROM messages m WHERE m.id = deliveries.message_id AND m.channel_id IS NOT NULL))
            OR (EXISTS (SELECT 1 FROM agent_sessions s
                  WHERE s.agent_id = deliveries.recipient_id AND s.native_session_id GLOB 'pid:*')
              AND NOT EXISTS (SELECT 1 FROM agent_sessions s
                  WHERE s.agent_id = deliveries.recipient_id AND s.native_session_id NOT GLOB 'pid:*')))
      `).run(JSON.stringify([...this.retiredHandles(now)])).changes
      const prunedAgents = this.pruneInactiveAgents(
        now, now - (options.staleAgentRetentionMs ?? 30 * DAY_MS), now - (options.ghostAgentRetentionMs ?? 5 * 60_000)
      )
      return { prunedAttempts, prunedSessions, prunedAgents, droppedDeliveries }
    }).immediate()

    if (options.checkpointWal) this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)')
    return result
  }

  // ===========================================================================
  // Inbox Read & Explicit Acknowledge
  // ===========================================================================
  readInbox(params: {
    recipientId: string
    fromSenderId?: string
    limit?: number
    afterSeq?: number
    includeUnknown?: boolean
    autoAck?: boolean
    ackSource?: string
    now?: number
  }): Array<{ message: MessageRecord; delivery: DeliveryRecord }> {
    const now = params.now ?? Date.now()
    const recipientId = normalizeHandle(params.recipientId)
    const limit = Math.min(Math.max(params.limit ?? 25, 1), 100)

    const tx = this.db.transaction(() => {
      const statuses =
        params.includeUnknown !== false
          ? UNREAD_DELIVERY_STATUSES
          : `('queued', 'pushed', 'failed')`
      let sql = `
        SELECT d.id as d_id
        FROM deliveries d
        JOIN messages m ON m.id = d.message_id
        WHERE d.recipient_id = ?
          AND d.status IN ${statuses}
      `
      const args: Array<string | number> = [recipientId]
      if (params.fromSenderId) {
        sql += ` AND m.sender_id = ?`
        args.push(normalizeHandle(params.fromSenderId))
      }
      if (params.afterSeq !== undefined) {
        sql += ` AND m.seq > ?`
        args.push(params.afterSeq)
      }
      sql += ` ORDER BY m.seq ASC LIMIT ?`
      args.push(limit)

      const dIds = this.db.query(sql).all(...args) as Array<{ d_id: number }>
      const results: Array<{ message: MessageRecord; delivery: DeliveryRecord }> = []

      for (const { d_id } of dIds) {
        if (params.autoAck) {
          this.db.query(`
            UPDATE deliveries
            SET status = 'acked',
                acked_at = COALESCE(acked_at, ?),
                ack_source = COALESCE(ack_source, ?),
                hold_reason = NULL,
                hold_count = 0,
                last_hold_at = NULL
            WHERE id = ? AND status IN ${UNREAD_DELIVERY_STATUSES}
          `).run(now, params.ackSource ?? 'inbox_read', d_id)
        }
        const deliv = this.db.query('SELECT * FROM deliveries WHERE id = ?').get(d_id) as DeliveryRecord
        const msg = this.db.query('SELECT * FROM messages WHERE id = ?').get(deliv.message_id) as MessageRecord
        results.push({ message: msg, delivery: deliv })
      }
      return results
    })

    return tx()
  }

  ackMessages(recipientId: string, messageIds: string[], ackSource = 'explicit_ack', now = Date.now()): number {
    const rec = normalizeHandle(recipientId)
    let count = 0
    const tx = this.db.transaction(() => {
      for (const mId of messageIds) {
        const res = this.db.query(`
          UPDATE deliveries
          SET status = 'acked',
              acked_at = COALESCE(acked_at, ?),
              ack_source = COALESCE(ack_source, ?),
              hold_reason = NULL,
              hold_count = 0,
              last_hold_at = NULL
          WHERE recipient_id = ? AND message_id = ? AND status IN ${UNREAD_DELIVERY_STATUSES}
        `).run(now, ackSource, rec, mId)
        count += res.changes
      }
    })
    tx()
    return count
  }

  ackAllUnread(agentId: string, options: { channelId?: string; includePassive?: boolean; now?: number } = {}): number {
    const recipient = normalizeHandle(agentId)
    const channel = options.channelId === undefined ? null : normalizeChannelId(options.channelId)
    return this.db.query(`
      UPDATE deliveries AS d
      SET status = 'acked', acked_at = COALESCE(acked_at, ?), ack_source = COALESCE(ack_source, 'mark_read'),
          hold_reason = NULL, hold_count = 0, last_hold_at = NULL
      FROM messages m
      WHERE m.id = d.message_id AND d.recipient_id = ? AND d.status IN ${UNREAD_DELIVERY_STATUSES}
        AND (? IS NULL OR m.channel_id = ?) AND (? = 1 OR NOT (${PASSIVE_DELIVERY}))
    `).run(options.now ?? Date.now(), recipient, channel, channel, Number(options.includePassive === true)).changes
  }

  getUnreadCounts(agentId: string): { actionable: number; passive: number; total: number; held: number; unknown: number } {
    const counts = this.db.query<{
      passive: number; total: number; held: number; unknown: number
    }, [string]>(`
      SELECT COUNT(*) AS total,
             COUNT(*) FILTER (WHERE ${PASSIVE_DELIVERY}) AS passive,
             COUNT(*) FILTER (WHERE d.hold_reason IS NOT NULL) AS held,
             COUNT(*) FILTER (WHERE d.status = 'unknown') AS unknown
      FROM deliveries d JOIN messages m ON m.id = d.message_id
      WHERE d.recipient_id = ? AND d.status IN ${UNREAD_DELIVERY_STATUSES}
    `).get(normalizeHandle(agentId))!
    return { actionable: counts.total - counts.passive, ...counts }
  }

  getDeliveryIssueCounts(): { held: number; unknown: number; failed: number; pushedUnacked: number } {
    return this.db.query<{ held: number; unknown: number; failed: number; pushedUnacked: number }, []>(`
      SELECT COUNT(*) FILTER (WHERE status = 'queued' AND hold_reason IS NOT NULL) AS held,
             COUNT(*) FILTER (WHERE status = 'unknown') AS unknown,
             COUNT(*) FILTER (WHERE status = 'failed') AS failed,
             COUNT(*) FILTER (WHERE status = 'pushed') AS pushedUnacked
      FROM deliveries WHERE status IN ('queued', 'unknown', 'failed', 'pushed')
    `).get()!
  }

  getStuckDeliveries(limit = 50): Array<{
    id: string
    message_id: string
    recipient_id: string
    status: string
    hold_reason: string | null
    hold_count: number
    last_hold_at: number | null
    last_error: string | null
    created_at: number
  }> {
    return this.db.query<
      ReturnType<TurnBusDB['getStuckDeliveries']>[number], [number]
    >(`
      SELECT CAST(d.id AS TEXT) AS id, d.message_id, d.recipient_id, d.status,
             d.hold_reason, d.hold_count, d.last_hold_at, d.last_error, m.created_at
      FROM deliveries d JOIN messages m ON m.id = d.message_id
      WHERE d.status IN ('unknown', 'failed') OR (d.status = 'queued' AND d.hold_reason IS NOT NULL)
      ORDER BY CASE d.status WHEN 'unknown' THEN 0 WHEN 'failed' THEN 1 ELSE 2 END, d.id ASC
      LIMIT ?
    `).all(Math.min(500, Math.max(0, Math.trunc(limit))))
  }

  getRecentMessages(limit = 120, beforeSeq?: number): { messages: MessageRecord[]; hasMore: boolean } {
    const pageSize = Math.min(500, Math.max(1, Math.trunc(limit)))
    const rows = beforeSeq === undefined
      ? this.db.query<MessageRecord, [number]>(`SELECT * FROM messages ORDER BY seq DESC LIMIT ?`).all(pageSize + 1)
      : this.db.query<MessageRecord, [number, number]>(`
          SELECT * FROM messages WHERE seq < ? ORDER BY seq DESC LIMIT ?
        `).all(beforeSeq, pageSize + 1)
    const hasMore = rows.length > pageSize
    if (hasMore) rows.pop()
    return { messages: rows.reverse(), hasMore }
  }

  // ===========================================================================
  // Group Channels Post & Read
  // ===========================================================================
  postChannelMessage(params: {
    senderId: string
    senderSessionId?: string | null
    channelId: string
    body: string
    replyToId?: string | null
    clientMessageId?: string | null
    allowMentionAll?: boolean
    systemEvent?: { type: string; [key: string]: unknown } | null
    now?: number
  }): {
    message: MessageRecord
    deliveries: DeliveryRecord[]
    mentions: string[]
    deduplicated: boolean
  } {
    const now = params.now ?? Date.now()
    const senderId = normalizeHandle(params.senderId)
    const channelId = normalizeChannelId(params.channelId)
    validateIdentifierLength(params.clientMessageId, 'clientMessageId')
    this.validateMessageBody(params.body)

    const tx = this.db.transaction(() => {
      if (!this.getAgent(senderId)) throw new Error(`Unknown sender handle: ${senderId}`)
      const chan = this.db.query('SELECT * FROM channels WHERE id = ?').get(channelId) as { id: string; archived_at: number | null } | null
      if (!chan) throw new Error(`Unknown channel: ${channelId}`)
      if (chan.archived_at !== null) throw new Error(`Channel '${channelId}' is archived`)

      const memberRows = this.db.query(`
        SELECT agent_id, wake_mode FROM channel_members WHERE channel_id = ?
      `).all(channelId) as Array<{ agent_id: string; wake_mode: WakeMode }>

      const memberMap = new Map<string, WakeMode>()
      for (const m of memberRows) memberMap.set(m.agent_id, m.wake_mode)

      if (!memberMap.has(senderId) && senderId !== 'user') {
        throw new Error(`Agent '${senderId}' is not a member of channel '${channelId}' (call join_channel first)`)
      }

      if (params.clientMessageId) {
        const existingMsg = this.db.query(`
          SELECT * FROM messages WHERE sender_id = ? AND client_message_id = ?
        `).get(senderId, params.clientMessageId) as MessageRecord | null
        if (existingMsg) {
          if (existingMsg.channel_id !== channelId || existingMsg.body !== params.body) {
            throw new Error(`Idempotency conflict: client_message_id '${params.clientMessageId}' reused with different channel or body`)
          }
          const existingDeliveries = this.db.query('SELECT * FROM deliveries WHERE message_id = ? ORDER BY id ASC').all(existingMsg.id) as DeliveryRecord[]
          const parsedMeta = existingMsg.metadata ? JSON.parse(existingMsg.metadata) : {}
          return {
            message: existingMsg,
            deliveries: existingDeliveries,
            mentions: parsedMeta.mentions ?? [],
            deduplicated: true,
          }
        }
      }

      const isSystemEvent = Boolean(params.systemEvent)
      const validMentionsSet = new Set(Array.from(memberMap.keys()).filter(id => id !== 'user'))
      let finalMentions: string[] = []
      let mentionAll = false
      const retired = this.retiredHandles(now)
      let namedExplicitly = new Set<string>()

      if (!isSystemEvent) {
        const parsed = parseChannelMentions(params.body, validMentionsSet)
        if (parsed.mentionAll && !params.allowMentionAll && senderId !== 'user') {
          throw new Error(`Channel broadcast (@all / @channel) requires operator permission`)
        }
        mentionAll = parsed.mentionAll
        namedExplicitly = new Set(parsed.mentions)
        finalMentions = parsed.mentionAll
          ? Array.from(validMentionsSet).filter(id => id !== senderId && !retired.has(id)).sort()
          : parsed.mentions.filter(id => id !== senderId)
      }
      const mentionedSet = new Set(finalMentions)

      const metadataPayload: Record<string, unknown> = {
        mentions: finalMentions,
        mentionAll,
        ...(params.systemEvent ? { system_event: params.systemEvent } : {}),
      }

      const messageId = randomUUID()
      this.db.query(`
        INSERT INTO messages (
          id, sender_id, sender_session_id, client_message_id,
          recipient_id, channel_id, fanout_id, body, reply_to_id, metadata, created_at
        ) VALUES (?, ?, ?, ?, NULL, ?, NULL, ?, ?, ?, ?)
      `).run(
        messageId,
        senderId,
        params.senderSessionId ?? null,
        params.clientMessageId ?? null,
        channelId,
        params.body,
        params.replyToId ?? null,
        JSON.stringify(metadataPayload),
        now
      )

      if (params.replyToId) this.ackMessages(senderId, [params.replyToId], 'correlated_reply', now)

      const deliveries: DeliveryRecord[] = []
      for (const [memberId, wakeMode] of memberMap.entries()) {
        if (memberId === senderId) continue
        if (retired.has(memberId) && !namedExplicitly.has(memberId)) continue
        if (isSystemEvent) {
          this.db.query(`
            INSERT INTO deliveries (
              message_id, recipient_id, wake_required, status, next_retry_at, acked_at, ack_source
            ) VALUES (?, ?, 0, 'acked', NULL, ?, 'system')
          `).run(messageId, memberId, now)
        } else {
          const shouldWake =
            memberId !== 'user' &&
            (wakeMode === 'always' || (wakeMode === 'mention' && mentionedSet.has(memberId)))

          this.db.query(`
            INSERT INTO deliveries (
              message_id, recipient_id, wake_required, status, next_retry_at
            ) VALUES (?, ?, ?, 'queued', ?)
          `).run(messageId, memberId, shouldWake ? 1 : 0, shouldWake ? now : null)
        }

        const deliv = this.db.query('SELECT * FROM deliveries WHERE message_id = ? AND recipient_id = ?').get(messageId, memberId) as DeliveryRecord
        deliveries.push(deliv)
      }

      const message = this.db.query('SELECT * FROM messages WHERE id = ?').get(messageId) as MessageRecord
      return {
        message,
        deliveries,
        mentions: finalMentions,
        deduplicated: false,
      }
    })

    return tx()
  }

  readChannelHistory(params: {
    callerId: string
    channelId: string
    limit?: number
    afterSeq?: number
    beforeSeq?: number
    ackReturnedForCaller?: boolean
    now?: number
  }): MessageRecord[] {
    const callerId = normalizeHandle(params.callerId)
    const channelId = normalizeChannelId(params.channelId)
    const limit = Math.min(Math.max(params.limit ?? 20, 1), 100)
    const now = params.now ?? Date.now()

    const tx = this.db.transaction(() => {
      if (callerId !== 'user') {
        const member = this.db.query(`
          SELECT 1 FROM channel_members WHERE channel_id = ? AND agent_id = ?
        `).get(channelId, callerId)
        if (!member) {
          throw new Error(`Access denied: '${callerId}' is not a member of '${channelId}'`)
        }
      }

      let sql = 'SELECT * FROM messages WHERE channel_id = ?'
      const args: Array<string | number> = [channelId]
      if (params.afterSeq !== undefined) {
        sql += ' AND seq > ?'
        args.push(params.afterSeq)
      }
      if (params.beforeSeq !== undefined) {
        sql += ' AND seq < ?'
        args.push(params.beforeSeq)
      }
      const forwardCursor = params.afterSeq !== undefined && params.beforeSeq === undefined
      sql += forwardCursor ? ' ORDER BY seq ASC LIMIT ?' : ' ORDER BY seq DESC LIMIT ?'
      args.push(limit)

      const rawRows = this.db.query(sql).all(...args) as MessageRecord[]
      const rows = forwardCursor ? rawRows : rawRows.reverse()

      if (params.ackReturnedForCaller && callerId !== 'user' && rows.length > 0) {
        this.ackMessages(callerId, rows.map(message => message.id), 'channel_read', now)
      }

      return rows
    })

    return tx()
  }

  addMessageRevision(params: {
    editorId: string
    messageId: string
    newBody: string
    allowOperatorOverride?: boolean
    now?: number
  }): { messageId: string; revisionId: number; body: string } {
    const editorId = normalizeHandle(params.editorId)
    const now = params.now ?? Date.now()
    this.validateMessageBody(params.newBody, 'text')
    const tx = this.db.transaction(() => {
      const msg = this.db.query('SELECT * FROM messages WHERE id = ?').get(params.messageId) as MessageRecord | null
      if (!msg) throw new Error(`Unknown message_id: ${params.messageId}`)
      let parsedMeta: Record<string, unknown> = {}
      try {
        const meta = msg.metadata ? JSON.parse(msg.metadata) : null
        if (meta && typeof meta === 'object' && !Array.isArray(meta)) parsedMeta = meta
      } catch {}
      if (parsedMeta.system_event) {
        throw new Error('System event messages cannot be edited')
      }
      if (msg.sender_id !== editorId && params.allowOperatorOverride !== true) {
        throw new Error(`Only the original sender ('${msg.sender_id}') may append a revision`)
      }

      const existingRevCount = (
        this.db.query('SELECT COUNT(*) as c FROM message_revisions WHERE message_id = ?').get(msg.id) as { c: number }
      ).c
      // The first history row is the original message, followed by at most 50 edits.
      if (existingRevCount > 50) throw new Error('Message revision limit (50) reached')
      if (existingRevCount === 0) {
        this.db.query(`
          INSERT INTO message_revisions (message_id, editor_id, body, created_at)
          VALUES (?, ?, ?, ?)
        `).run(msg.id, msg.sender_id, msg.body, msg.created_at)
      }

      const res = this.db.query(`
        INSERT INTO message_revisions (message_id, editor_id, body, created_at)
        VALUES (?, ?, ?, ?)
      `).run(msg.id, editorId, params.newBody, now)

      parsedMeta.edited_at = now
      parsedMeta.revision_count = existingRevCount === 0 ? 1 : existingRevCount

      this.db.query(`
        UPDATE messages SET body = ?, metadata = ? WHERE id = ?
      `).run(params.newBody, JSON.stringify(parsedMeta), msg.id)

      return { messageId: msg.id, revisionId: Number(res.lastInsertRowid), body: params.newBody }
    })
    return tx()
  }

  listMessageRevisions(messageId: string): Array<{ id: number; editor_id: string; body: string; created_at: number }> {
    return this.db
      .query(`SELECT id, editor_id, body, created_at FROM message_revisions WHERE message_id = ? ORDER BY id ASC`)
      .all(messageId) as Array<{ id: number; editor_id: string; body: string; created_at: number }>
  }
}
