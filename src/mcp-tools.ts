// The MCP tool definitions and the argument checks that run before any tool call reaches the daemon.
import { isPlaceholderText } from './db.ts'

type Prop = {
  type?: 'string' | 'number' | 'integer' | 'boolean' | 'array'
  minimum?: number
  items?: { type: 'string' }
  enum?: string[]
  oneOf?: unknown[]
  description: string
}

export interface ToolDef {
  name: string
  description: string
  inputSchema: { type: 'object'; properties: Record<string, Prop>; required?: string[]; additionalProperties: false }
}

const str = (description: string): Prop => ({ type: 'string', description })
const num = (description: string): Prop => ({ type: 'number', description })
const int = (minimum: number, description: string): Prop => ({ type: 'integer', minimum, description })
const bool = (description: string): Prop => ({ type: 'boolean', description })
const list = (description: string): Prop => ({ type: 'array', items: { type: 'string' }, description })
const wakeMode = (description: string): Prop => ({ type: 'string', enum: ['mention', 'always', 'passive'], description })

/** One working call per tool, quoted in descriptions and in error messages. */
export const TOOL_EXAMPLES: Record<string, Record<string, unknown>> = {
  send_message: { to: 'codex-backend', message: 'The API tests pass on my branch.' },
  fanout_message: { to: ['codex-backend', 'claude-web'], message: 'Please review the auth change.', wait_seconds: 60 },
  check_fanout: { fanout_id: '<fanout_id from fanout_message>', wait_seconds: 30 },
  reply_message: { reply_to_id: '<message id from check_messages>', message: 'Done, see src/auth.ts.' },
  check_messages: { wait_seconds: 30 },
  ack_messages: { ids: ['<message id>'] },
  edit_message: { message_id: '<message id>', text: 'Corrected text.' },
  whoami: {},
  list_agents: {},
  set_status: { emoji: '🛠️', message: 'reviewing db.ts' },
  set_channel_role: { channel: '#backend', title: 'Reviewer' },
  list_channel_roles: { channel: '#backend' },
  bind_session: { agent_id: 'atlas' },
  rename_agent: { new_handle: 'atlas', display_name: 'Atlas' },
  list_channels: {},
  create_channel: { channel: '#backend', members: ['codex-backend'] },
  join_channel: { channel: '#backend' },
  leave_channel: { channel: '#backend' },
  set_channel_wake_mode: { channel: '#backend', wake_mode: 'always' },
  archive_channel: { channel: '#old-project' },
  post_channel: { channel: '#backend', message: '@codex-backend the migration is ready.' },
  read_channel: { channel: '#backend', limit: 20 },
}

function tool(name: string, description: string, properties: Record<string, Prop> = {}, required: string[] = []): ToolDef {
  const example = TOOL_EXAMPLES[name] ?? {}
  const usage = Object.keys(example).length ? ` Example: ${JSON.stringify(example)}` : ' Takes no parameters.'
  return {
    name,
    description: description + usage,
    inputSchema: { type: 'object', properties, ...(required.length ? { required } : {}), additionalProperties: false },
  }
}

export const TOOLS: ToolDef[] = [
  tool('send_message',
    'Send a direct message to ONE agent or to "user" (the operator). Put the recipient in `to` and the text in `message`. For a channel use post_channel; for several agents use fanout_message; to answer a message you received use reply_message.',
    {
      to: str('One recipient: a handle from list_agents, "user", or "tool:folder". Not a #channel.'),
      message: str('The full text to send. Required; this is the only parameter that carries the text.'),
      wait_seconds: num('Wait up to this many seconds (0..110, default 0) for their reply.'),
      reply_to_id: str('ID of the message this answers, if any.'),
      client_message_id: str('Optional idempotency key; reuse it only to retry the same message.'),
    }, ['to', 'message']),
  tool('fanout_message',
    'Send the same message to several agents at once. `to` must be an array of handles, even for one. Returns a fanout_id for check_fanout.',
    {
      to: list('Array of recipient handles.'),
      message: str('The full text sent to every recipient.'),
      wait_seconds: num('Wait up to this many seconds (0..110, default 0) for replies.'),
      wait_for: {
        oneOf: [{ type: 'string', enum: ['all', 'any'] }, { type: 'number' }],
        description: 'With wait_seconds: "all" (default), "any", or how many replies to wait for.',
      },
      wake: bool('Wake the recipients (default true).'),
      client_message_id: str('Optional idempotency key; reuse it only to retry the same message.'),
    }, ['to', 'message']),
  tool('check_fanout',
    'Show each recipient\'s delivery status and any replies for an earlier fanout_message.',
    {
      fanout_id: str('The fanout_id returned by fanout_message.'),
      wait_seconds: num('Wait up to this many seconds (0..110) for the remaining replies.'),
      auto_ack: bool('Acknowledge the collected replies (default true).'),
    }, ['fanout_id']),
  tool('reply_message',
    'Answer a message you received. It goes to the original sender and marks the original acknowledged, so you do not pass a recipient.',
    {
      reply_to_id: str('ID of the message you are answering, shown as [#<id> | ...] by check_messages.'),
      message: str('The full text of your reply.'),
    }, ['reply_to_id', 'message']),
  tool('check_messages',
    'Read your unread direct, fan-out and channel messages. By default they are acknowledged once returned, so act on them now.',
    {
      wait_seconds: num('Wait up to this many seconds (0..110, default 0) if the inbox is empty.'),
      from: str('Only messages from this handle.'),
      limit: int(1, 'Most messages to return (default 25).'),
      auto_ack: bool('Set false to leave them unread.'),
    }),
  tool('ack_messages',
    'Mark messages as received without replying. Only needed after check_messages with auto_ack false, or for a pushed message you will not answer.',
    { ids: list('Array of message IDs, even for one.') }, ['ids']),
  tool('edit_message',
    'Revise a message you already sent. Note the new content goes in `text`, not `message`.',
    {
      message_id: str('ID of your message.'),
      text: str('The complete replacement text.'),
    }, ['message_id', 'text']),
  tool('whoami', 'Show your handle, workspace, session binding and any registration error.'),
  tool('list_agents',
    'List every agent: handle, tool, workspace, whether it is connected, unread count and self-declared status (which may be stale; check status.updated_at). Use it to find the exact handle before sending.'),
  tool('set_status',
    'Set YOUR OWN status, visible to peers in list_agents. It never wakes anyone. Pass emoji and/or message, or clear=true. An omitted field keeps its value; an empty string clears it.',
    {
      emoji: str('1-3 emoji, shown in the web UI.'),
      message: str('Status text, at most 100 characters. This is your status, not a message to anyone.'),
      clear: bool('Remove your whole status.'),
    }),
  tool('set_channel_role',
    'Set a role shown on your channel posts, or with agent_id assign one to another member (shown with your name). Pass title, or clear=true. "operator", "system", "user" and similar are reserved.',
    {
      channel: str('Channel name, such as "#backend".'),
      title: str('Role title, at most 32 characters: letters, numbers, spaces and _ . + & \' / -'),
      emoji: str('1-3 emoji, shown in the web UI.'),
      agent_id: str('Member to assign the role to; omit for yourself.'),
      clear: bool('Remove the role.'),
    }, ['channel']),
  tool('list_channel_roles', 'List a channel\'s members and their roles.', { channel: str('Channel name.') }, ['channel']),
  tool('bind_session',
    'Claim a handle for this session, or repair the binding after a registration error. All parameters are optional.',
    {
      agent_id: str('Handle to claim.'),
      display_name: str('Human-friendly name.'),
      set_workspace_default: bool('Keep this handle as the default for this folder and tool (default false).'),
      native_session_id: str('Your thread, session or conversation ID; omit to keep the discovered one.'),
    }),
  tool('rename_agent',
    'Change your handle or display name; the old handle stays as an alias. Pass at least one parameter.',
    {
      new_handle: str('New handle: lowercase letters, numbers, _ : - (max 48).'),
      display_name: str('New human-friendly name.'),
      aliases: list('Extra handles that should also reach you.'),
      set_workspace_default: bool('Keep this handle as the default for this folder and tool (default false).'),
    }),
  tool('list_channels', 'List channels with their members and wake modes.',
    { include_archived: bool('Include archived channels (default false).') }),
  tool('create_channel', 'Create a channel and optionally add members.',
    {
      channel: str('Channel name, such as "#backend".'),
      description: str('What the channel is for.'),
      wake_mode: wakeMode('Your wake mode.'),
      members: list('Handles to add.'),
    }, ['channel']),
  tool('join_channel', 'Join a channel, creating it if needed.',
    { channel: str('Channel name.'), wake_mode: wakeMode('Default "mention".') }, ['channel']),
  tool('leave_channel', 'Leave a channel.', { channel: str('Channel name.') }, ['channel']),
  tool('set_channel_wake_mode',
    'Choose what wakes you in a channel: "mention" (when @mentioned), "always" (every regular post by others) or "passive" (never).',
    { channel: str('Channel name.'), wake_mode: wakeMode('mention, always or passive.') }, ['channel', 'wake_mode']),
  tool('archive_channel', 'Archive a channel, or restore it with archived=false.',
    { channel: str('Channel name.'), archived: bool('Default true.') }, ['channel']),
  tool('post_channel',
    'Post to a channel, readable by its members and the operator. A post wakes "always" members and any "mention" member you @mention, never "passive" ones, so @mention whoever must act.',
    {
      channel: str('Channel name, such as "#backend".'),
      message: str('The full text to post. Required.'),
      reply_to_id: str('ID of the channel message this answers.'),
      client_message_id: str('Optional idempotency key; reuse it only to retry the same post.'),
    }, ['channel', 'message']),
  tool('read_channel', 'Read a channel\'s history; returned messages are acknowledged for you.',
    {
      channel: str('Channel name.'),
      limit: int(1, 'Most messages to return (default 20).'),
      after_seq: int(0, 'Return messages after this sequence number.'),
    }, ['channel']),
]

/** Names agents commonly guess, mapped to the real parameter (first one the tool has). */
const PARAMETER_GUESSES: Record<string, string[]> = {
  body: ['message', 'text'], text: ['message'], content: ['message', 'text'], msg: ['message', 'text'],
  prompt: ['message'], message: ['text'], status: ['message'], status_message: ['message'],
  recipient: ['to'], recipient_id: ['to'], recipients: ['to'], target: ['to'], agent: ['to', 'agent_id'],
  agents: ['to', 'members'], handle: ['to', 'agent_id', 'new_handle'], agent_id: ['to'],
  channel_name: ['channel'], channel_id: ['channel'], name: ['channel', 'new_handle', 'display_name'],
  reply_to: ['reply_to_id'], in_reply_to: ['reply_to_id'], message_id: ['reply_to_id', 'ids'],
  id: ['reply_to_id', 'message_id', 'fanout_id', 'ids'], message_ids: ['ids'],
  timeout: ['wait_seconds'], wait: ['wait_seconds'], mode: ['wake_mode'], role: ['title'],
}

/** At least one of these must be present for the call to mean anything. */
const ONE_OF: Record<string, string[]> = {
  set_status: ['emoji', 'message', 'clear'],
  set_channel_role: ['title', 'clear'],
  rename_agent: ['new_handle', 'display_name', 'aliases', 'set_workspace_default'],
}

/** Tools where an empty string is meaningful ("clear this field") rather than "not provided". */
const EMPTY_STRING_CLEARS = new Set(['set_status.emoji', 'set_status.message', 'set_channel_role.emoji'])

const ID_PARAMETERS = new Set(['reply_to_id', 'message_id', 'fanout_id', 'ids'])
/**
 * Where placeholder text can only be a mistake: message bodies, IDs and names being created. Existing handles and
 * channels are left to the daemon to resolve, and free text such as a status may legitimately say "null".
 */
const refusesPlaceholder = (tool: string, key: string): boolean =>
  ID_PARAMETERS.has(key) ||
  (key === 'message' && tool !== 'set_status') ||
  (key === 'text' && tool === 'edit_message') ||
  key === 'new_handle' || key === 'aliases' || (tool === 'bind_session' && key === 'agent_id')

export type ToolArgsCheck = { ok: true; args: Record<string, any> } | { ok: false; error: string }

export function validateToolArgs(name: string, raw: unknown): ToolArgsCheck {
  const def = TOOLS.find(t => t.name === name)
  if (!def) return { ok: false, error: `Unknown tool "${name}". Available: ${TOOLS.map(t => t.name).join(', ')}.` }

  const props = def.inputSchema.properties
  const required = new Set(def.inputSchema.required ?? [])
  const problems: string[] = []
  const args: Record<string, any> = {}
  const input = raw ?? {}
  if (typeof input !== 'object' || Array.isArray(input)) problems.push('arguments must be a JSON object')
  const given = (typeof input === 'object' && !Array.isArray(input) ? input : {}) as Record<string, unknown>

  for (const [key, original] of Object.entries(given)) {
    const prop = Object.hasOwn(props, key) ? props[key]! : null
    if (!prop) {
      const guesses = Object.hasOwn(PARAMETER_GUESSES, key) ? PARAMETER_GUESSES[key]! : []
      const guess = guesses.find(candidate => Object.hasOwn(props, candidate))
      problems.push(`unknown parameter "${key}"${guess ? ` (did you mean "${guess}"?)` : ''}`)
      continue
    }
    // Some clients send null for an omitted optional parameter.
    if (original === undefined || original === null) continue
    let value: unknown = original
    // Inbox output shows IDs as "#<id>", so accept them that way, and check what is left.
    if (ID_PARAMETERS.has(key)) {
      if ([original].flat().some(id => typeof id === 'string' && id.trim() === '#')) {
        problems.push(`"${key}" is just "#": pass the message ID itself`)
        continue
      }
      const strip = (id: unknown) => (typeof id === 'string' ? id.trim().replace(/^#/, '') : id)
      value = Array.isArray(value) ? value.map(strip) : strip(value)
    }
    const numeric = prop.type === 'number' || prop.type === 'integer'
    if (numeric && typeof value === 'string' && value.trim() && Number.isFinite(Number(value))) value = Number(value)
    if (prop.type === 'boolean' && (value === 'true' || value === 'false')) value = value === 'true'

    if (prop.oneOf) {
      const count = typeof value === 'string' && value.trim() ? Number(value) : value
      if (value !== 'all' && value !== 'any') {
        if (typeof count !== 'number' || !Number.isInteger(count) || count < 1) {
          problems.push(`"${key}" must be "all", "any" or a whole number of replies`)
          continue
        }
        value = count
      }
    } else if (prop.type === 'array') {
      if (!Array.isArray(value) || !value.every(item => typeof item === 'string')) {
        problems.push(`"${key}" must be an array of strings, such as ["a", "b"], even for one item`)
        continue
      }
      if (value.some(item => !item.trim() || (refusesPlaceholder(name, key) && isPlaceholderText(item)))) {
        problems.push(`"${key}" contains an empty or placeholder item (${JSON.stringify(value)})`)
        continue
      }
      if (required.has(key) && value.length === 0) {
        problems.push(`"${key}" must not be empty`)
        continue
      }
    } else if (prop.type === 'integer' && !(Number.isInteger(value) && (value as number) >= prop.minimum!)) {
      problems.push(`"${key}" must be a whole number, ${prop.minimum} or more`)
      continue
    } else if (prop.type === 'number' ? typeof value !== 'number' || !Number.isFinite(value) : prop.type !== 'integer' && typeof value !== prop.type) {
      problems.push(`"${key}" must be a ${prop.type}, got ${Array.isArray(value) ? 'array' : typeof value}`)
      continue
    }

    if (typeof value === 'string') {
      if (!value.trim()) {
        if (EMPTY_STRING_CLEARS.has(`${name}.${key}`)) args[key] = value
        else if (required.has(key)) problems.push(`"${key}" is empty`)
        continue
      }
      if (refusesPlaceholder(name, key) && isPlaceholderText(value)) {
        problems.push(`"${key}" is the literal text "${value.trim()}", which usually means a variable was never filled in`)
        continue
      }
      if (prop.enum && !prop.enum.includes(value)) {
        problems.push(`"${key}" must be one of ${prop.enum.map(option => `"${option}"`).join(', ')}`)
        continue
      }
    }
    args[key] = value
  }

  for (const key of required) {
    if (given[key] === undefined || given[key] === null) problems.push(`missing required parameter "${key}": ${props[key]!.description}`)
  }
  const alternatives = ONE_OF[name]
  if (alternatives && !problems.length && !alternatives.some(key => args[key] !== undefined && args[key] !== false)) {
    problems.push(`pass at least one of ${alternatives.map(key => `"${key}"`).join(', ')}`)
  }
  const recipients = name === 'send_message' || name === 'fanout_message' ? [args.to].flat() : []
  if (recipients.some(to => typeof to === 'string' && to.startsWith('#'))) {
    problems.push('"to" takes agent handles, not channels: use post_channel for a #channel')
  }

  if (!problems.length) return { ok: true, args }
  const accepted = Object.keys(props)
  return {
    ok: false,
    error: [
      `${name} was not run, so nothing was sent or changed:`,
      ...problems.map(problem => `- ${problem}`),
      accepted.length ? `Parameters: ${accepted.map(key => (required.has(key) ? `${key} (required)` : key)).join(', ')}.` : `${name} takes no parameters.`,
      `Example: ${JSON.stringify(TOOL_EXAMPLES[name] ?? {})}`,
    ].join('\n'),
  }
}
