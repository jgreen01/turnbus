import type { Database } from 'bun:sqlite'

/**
 * Agent statuses (global, self-declared) and per-channel roles.
 *
 * Both are free text that other agents read, so every input is validated and sanitized here and
 * nowhere else. Tables are owned by this module (CREATE TABLE IF NOT EXISTS) and reference the core
 * tables with ON DELETE CASCADE so agent / channel / message garbage collection cleans them up.
 */

export const MAX_STATUS_MESSAGE_LENGTH = 100
export const MAX_ROLE_TITLE_LENGTH = 32
export const MAX_EMOJI_GRAPHEMES = 3
export const MAX_DISPLAY_NAME_LENGTH = 80
const MAX_EMOJI_UTF16_LENGTH = 48

/** Titles an agent may not claim for itself or hand to another agent; only the operator UI may use them. */
const RESERVED_ROLE_WORDS = new Set(['operator', 'system', 'turnbus', 'human'])
const RESERVED_ROLE_TITLES = new Set(['user'])

export class ProfileError extends Error {
  constructor(
    message: string,
    public readonly status: number = 400
  ) {
    super(message)
    this.name = 'ProfileError'
  }
}

export interface AgentStatus {
  agent_id: string
  emoji: string | null
  message: string | null
  updated_at: number
  updated_by: string
}

export interface ChannelRole {
  channel_id: string
  agent_id: string
  title: string
  emoji: string | null
  assigned_by: string
  updated_at: number
}

export interface MessageRole {
  title: string
  emoji: string | null
  assigned_by: string
}

const segmenter = new Intl.Segmenter('en', { granularity: 'grapheme' })

const EMOJI_GRAPHEME =
  /^(?:\p{Extended_Pictographic}|\p{Regional_Indicator}{2}|[0-9#*]\uFE0F?\u20E3)(?:\uFE0F|\p{Emoji_Modifier}|\u200D\p{Extended_Pictographic}|[\u{E0020}-\u{E007F}])*$/u

/** Everything invisible or directional, except ZWJ which emoji sequences need. */
const UNSAFE_TEXT = /[\p{Cc}\p{Cs}\p{Co}\p{Cn}]|(?!\u200D)\p{Cf}/gu

function cleanText(raw: string): string {
  return raw
    .replace(/[\r\n\t\v\f\u2028\u2029]+/g, ' ')
    .replace(UNSAFE_TEXT, '')
    .replace(/\s+/g, ' ')
    .trim()
}

function codePointLength(s: string): number {
  let n = 0
  for (const _ of s) n++
  return n
}

function clampCodePoints(s: string, max: number): string {
  return Array.from(s).slice(0, max).join('')
}

/** Returns the canonical emoji string, or null when the input means "no emoji". Throws ProfileError on anything else. */
export function normalizeEmoji(input: unknown): string | null {
  if (input === null || input === undefined) return null
  if (typeof input !== 'string') throw new ProfileError('emoji must be a string')
  const s = input.trim()
  if (s === '') return null
  if (s.length > MAX_EMOJI_UTF16_LENGTH) throw new ProfileError(`emoji must be 1-${MAX_EMOJI_GRAPHEMES} emoji characters`)
  const graphemes = Array.from(segmenter.segment(s), seg => seg.segment)
  if (graphemes.length < 1 || graphemes.length > MAX_EMOJI_GRAPHEMES) {
    throw new ProfileError(`emoji must be 1-${MAX_EMOJI_GRAPHEMES} emoji characters`)
  }
  for (const g of graphemes) {
    if (!EMOJI_GRAPHEME.test(g)) throw new ProfileError(`emoji must contain only emoji characters (got ${JSON.stringify(g)})`)
  }
  return graphemes.join('')
}

/** Returns the sanitized status message or null when empty. Over-long input is rejected, not silently cut. */
export function normalizeStatusMessage(input: unknown): string | null {
  if (input === null || input === undefined) return null
  if (typeof input !== 'string') throw new ProfileError('message must be a string')
  const s = cleanText(input)
  if (s === '') return null
  if (codePointLength(s) > MAX_STATUS_MESSAGE_LENGTH) {
    throw new ProfileError(`status message must be at most ${MAX_STATUS_MESSAGE_LENGTH} characters`)
  }
  return s
}

/** Display names are shown to peers and echoed into channel announcements, so they get the same cleaning as other free text. */
export function normalizeDisplayName(input: unknown): string {
  if (typeof input !== 'string') throw new ProfileError('display_name must be a string')
  const s = cleanText(input)
  if (s === '') throw new ProfileError('display_name must not be empty')
  if (codePointLength(s) > MAX_DISPLAY_NAME_LENGTH) {
    throw new ProfileError(`display_name must be at most ${MAX_DISPLAY_NAME_LENGTH} characters`)
  }
  return s
}

const TITLE_SHAPE = /^[\p{L}\p{N}][\p{L}\p{N} _.+&'/-]*$/u

export function normalizeRoleTitle(input: unknown): string {
  if (typeof input !== 'string') throw new ProfileError('title is required')
  const s = cleanText(input)
  if (s === '') throw new ProfileError('title is required')
  if (codePointLength(s) > MAX_ROLE_TITLE_LENGTH) {
    throw new ProfileError(`role title must be at most ${MAX_ROLE_TITLE_LENGTH} characters`)
  }
  if (!TITLE_SHAPE.test(s)) {
    throw new ProfileError("role title may contain only letters, numbers, spaces and _ . + & ' / -")
  }
  return s
}

/**
 * Speed bump, not a security boundary: stops the obvious "Operator" / "System" / "User" labels.
 * The real defence is that a role someone else assigned is always shown together with who assigned it.
 */
export function isReservedRoleTitle(title: string): boolean {
  const words = title
    .toLowerCase()
    .split(/[^\p{L}\p{N}]+/u)
    .filter(Boolean)
  if (words.length === 1 && RESERVED_ROLE_TITLES.has(words[0]!)) return true
  return words.some(w => RESERVED_ROLE_WORDS.has(w))
}

export interface AgentProfileSnapshot {
  status: AgentStatus | null
  roles: ChannelRole[]
}

export class ProfileStore {
  constructor(private readonly db: Database) {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS agent_status (
        agent_id TEXT PRIMARY KEY REFERENCES agents(id) ON DELETE CASCADE,
        emoji TEXT,
        message TEXT,
        updated_at INTEGER NOT NULL,
        updated_by TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS channel_roles (
        channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
        agent_id TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
        title TEXT NOT NULL,
        emoji TEXT,
        assigned_by TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (channel_id, agent_id)
      );

      -- The role a sender held when a message was posted. Reassigning a role never relabels history.
      CREATE TABLE IF NOT EXISTS message_roles (
        message_id TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
        title TEXT NOT NULL,
        emoji TEXT,
        assigned_by TEXT NOT NULL
      );
    `)
  }

  // ---- status -------------------------------------------------------------------------------

  /**
   * Fields left undefined keep their current value; null or '' clears that field. When both end up
   * empty the row is removed. At least one of emoji/message must be supplied.
   */
  setStatus(params: {
    agentId: string
    emoji?: unknown
    message?: unknown
    updatedBy: string
    now?: number
  }): AgentStatus | null {
    if (params.emoji === undefined && params.message === undefined) {
      throw new ProfileError('Provide an emoji and/or a message (or clear the status)')
    }
    const current = this.getStatus(params.agentId)
    const emoji = params.emoji === undefined ? (current?.emoji ?? null) : normalizeEmoji(params.emoji)
    const message = params.message === undefined ? (current?.message ?? null) : normalizeStatusMessage(params.message)
    if (emoji === null && message === null) {
      this.clearStatus(params.agentId)
      return null
    }
    const now = params.now ?? Date.now()
    this.db
      .query(
        `INSERT INTO agent_status (agent_id, emoji, message, updated_at, updated_by) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(agent_id) DO UPDATE SET emoji = excluded.emoji, message = excluded.message,
           updated_at = excluded.updated_at, updated_by = excluded.updated_by`
      )
      .run(params.agentId, emoji, message, now, params.updatedBy)
    return this.getStatus(params.agentId)
  }

  clearStatus(agentId: string): boolean {
    return this.db.query('DELETE FROM agent_status WHERE agent_id = ?').run(agentId).changes > 0
  }

  getStatus(agentId: string): AgentStatus | null {
    return (this.db.query('SELECT * FROM agent_status WHERE agent_id = ?').get(agentId) as AgentStatus | null) ?? null
  }

  listStatuses(): Map<string, AgentStatus> {
    const rows = this.db.query('SELECT * FROM agent_status').all() as AgentStatus[]
    return new Map(rows.map(r => [r.agent_id, r]))
  }

  // ---- channel roles ------------------------------------------------------------------------

  /** Membership and who-may-assign checks belong to the caller; this validates and stores. */
  setRole(params: {
    channelId: string
    agentId: string
    title: unknown
    emoji?: unknown
    assignedBy: string
    allowReserved?: boolean
    now?: number
  }): ChannelRole {
    const title = normalizeRoleTitle(params.title)
    const emoji = normalizeEmoji(params.emoji)
    if (!params.allowReserved && isReservedRoleTitle(title)) {
      throw new ProfileError(`The role title '${title}' is reserved for the operator`, 403)
    }
    const now = params.now ?? Date.now()
    this.db
      .query(
        `INSERT INTO channel_roles (channel_id, agent_id, title, emoji, assigned_by, updated_at) VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(channel_id, agent_id) DO UPDATE SET title = excluded.title, emoji = excluded.emoji,
           assigned_by = excluded.assigned_by, updated_at = excluded.updated_at`
      )
      .run(params.channelId, params.agentId, title, emoji, params.assignedBy, now)
    return this.getRole(params.channelId, params.agentId)!
  }

  clearRole(channelId: string, agentId: string): boolean {
    return this.db.query('DELETE FROM channel_roles WHERE channel_id = ? AND agent_id = ?').run(channelId, agentId).changes > 0
  }

  getRole(channelId: string, agentId: string): ChannelRole | null {
    return (
      (this.db.query('SELECT * FROM channel_roles WHERE channel_id = ? AND agent_id = ?').get(channelId, agentId) as ChannelRole | null) ??
      null
    )
  }

  listAllRoles(): ChannelRole[] {
    return this.db.query('SELECT * FROM channel_roles ORDER BY channel_id ASC, agent_id ASC').all() as ChannelRole[]
  }

  listRoles(channelId: string): ChannelRole[] {
    return this.db.query('SELECT * FROM channel_roles WHERE channel_id = ? ORDER BY agent_id ASC').all(channelId) as ChannelRole[]
  }

  // ---- handle renames -------------------------------------------------------------------------

  /**
   * A handle rename inserts a new agent row and deletes the old one, which cascades away this agent's status and
   * roles. Take a snapshot before the rename and restore it after (same synchronous tick, so nothing interleaves).
   */
  snapshotAgent(agentId: string): AgentProfileSnapshot {
    return {
      status: this.getStatus(agentId),
      roles: this.db.query('SELECT * FROM channel_roles WHERE agent_id = ?').all(agentId) as ChannelRole[],
    }
  }

  /** Re-create the snapshot under the new handle and rewrite every "who set this" reference to the old handle. */
  restoreAgent(snapshot: AgentProfileSnapshot, oldId: string, newId: string): void {
    const swap = (v: string) => (v === oldId ? newId : v)
    this.db.transaction(() => {
      if (snapshot.status) {
        const st = snapshot.status
        this.db
          .query('INSERT OR REPLACE INTO agent_status (agent_id, emoji, message, updated_at, updated_by) VALUES (?, ?, ?, ?, ?)')
          .run(newId, st.emoji, st.message, st.updated_at, swap(st.updated_by))
      }
      for (const r of snapshot.roles) {
        this.db
          .query(
            'INSERT OR REPLACE INTO channel_roles (channel_id, agent_id, title, emoji, assigned_by, updated_at) VALUES (?, ?, ?, ?, ?, ?)'
          )
          .run(r.channel_id, newId, r.title, r.emoji, swap(r.assigned_by), r.updated_at)
      }
      this.db.query('UPDATE agent_status SET updated_by = ? WHERE updated_by = ?').run(newId, oldId)
      this.db.query('UPDATE channel_roles SET assigned_by = ? WHERE assigned_by = ?').run(newId, oldId)
      this.db.query('UPDATE message_roles SET assigned_by = ? WHERE assigned_by = ?').run(newId, oldId)
    })()
  }

  // ---- per-message snapshot -----------------------------------------------------------------

  /** Record the sender's current role against a message. No role -> nothing stored. */
  snapshotMessageRole(messageId: string, channelId: string, senderId: string): MessageRole | null {
    const role = this.getRole(channelId, senderId)
    if (!role) return null
    this.db
      .query('INSERT OR REPLACE INTO message_roles (message_id, title, emoji, assigned_by) VALUES (?, ?, ?, ?)')
      .run(messageId, role.title, role.emoji, role.assigned_by)
    return { title: role.title, emoji: role.emoji, assigned_by: role.assigned_by }
  }

  getMessageRoles(messageIds: string[]): Map<string, MessageRole> {
    const out = new Map<string, MessageRole>()
    const CHUNK = 400
    for (let i = 0; i < messageIds.length; i += CHUNK) {
      const ids = messageIds.slice(i, i + CHUNK)
      if (ids.length === 0) continue
      const rows = this.db
        .query(`SELECT message_id, title, emoji, assigned_by FROM message_roles WHERE message_id IN (${ids.map(() => '?').join(',')})`)
        .all(...ids) as Array<MessageRole & { message_id: string }>
      for (const r of rows) out.set(r.message_id, { title: r.title, emoji: r.emoji, assigned_by: r.assigned_by })
    }
    return out
  }

  /** Adds `sender_role` (the role at post time, or null) to each message-like object that has an `id` or `message_id`. */
  withSenderRoles<T extends { id?: string; message_id?: string }>(messages: T[]): Array<T & { sender_role: MessageRole | null }> {
    const roles = this.getMessageRoles(messages.map(m => (m.id ?? m.message_id) as string).filter(Boolean))
    return messages.map(m => ({ ...m, sender_role: roles.get((m.id ?? m.message_id) as string) ?? null }))
  }
}
