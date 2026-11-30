import { accessSync, constants, lstatSync, realpathSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, dirname, isAbsolute, join } from 'node:path'
import type { ReadableStreamDefaultReader } from 'node:stream/web'
import { redactSecrets } from '../auth.ts'
import { AttemptOutcome } from '../db.ts'
import { PrivateAgyCredentials } from '../roster.ts'
import { formatPeerEnvelopeText, type PushMessage } from './claude.ts'

export interface AgyDispatchResult {
  outcome: Exclude<AttemptOutcome, 'in_progress'>
  stage: string
  receipt?: Record<string, unknown>
  error?: string
}

export type AgyCommandRunner = (
  args: string[],
  env: Record<string, string>,
  timeoutMs: number
) => Promise<{ exitCode: number; stdout: string; stderr: string; timedOut: boolean }>

const MAX_AGY_MESSAGE_CHARS = 32_000
const MAX_CAPTURE_BYTES = 16_384

export function formatAgyEnvelope(message: PushMessage): { title: string; content: string } {
  const targetLabel = message.channel_id
    ? `channel ${message.channel_id}`
    : message.fanout_id
      ? `fanout -> ${message.recipient_id}`
      : `DM -> ${message.recipient_id}`
  const title = `turnbus ${targetLabel} from ${message.sender_id} (#${message.id})`
  const content = formatPeerEnvelopeText({
    message,
    recipientId: message.recipient_id ?? 'agy',
    maxBodyChars: MAX_AGY_MESSAGE_CHARS,
  })
  return { title, content }
}

export function isLoopbackHostPort(address: string): boolean {
  const match = /^(?:127\.0\.0\.1|localhost|\[::1\]):(\d{1,5})$/i.exec(address)
  return Boolean(match && match[0] === address && Number(match[1]) >= 1 && Number(match[1]) <= 65535)
}

function resolveCommand(): string[] {
  const override = process.env.TURNBUS_AGENTAPI_EXE
  const candidates = override ? [override] : [
    join(homedir(), '.local', 'bin', 'agy'),
    join(homedir(), '.gemini', 'antigravity-cli', 'bin', 'agentapi'),
    '/usr/local/bin/agy',
    '/usr/bin/agy',
  ]
  const uid = process.getuid?.()
  for (const candidate of candidates) {
    if (!isAbsolute(candidate)) continue
    try {
      const candidateOwner = lstatSync(candidate).uid
      if (candidateOwner !== uid && candidateOwner !== 0) continue
      const path = realpathSync(candidate)
      const info = statSync(path)
      if (!info.isFile() || (info.uid !== uid && info.uid !== 0) || (info.mode & 0o022)) continue
      accessSync(path, constants.X_OK)
      for (const start of new Set([dirname(candidate), dirname(path)])) {
        let dir = start
        for (;;) {
          const parent = statSync(dir)
          const stickyRootDir = parent.uid === 0 && (parent.mode & 0o1000) !== 0
          if ((parent.uid !== uid && parent.uid !== 0) || ((parent.mode & 0o002) && !stickyRootDir)) {
            throw new Error('Untrusted executable directory')
          }
          if (dirname(dir) === dir) break
          dir = dirname(dir)
        }
      }
      return basename(candidate) === 'agy' ? [path, 'agentapi'] : [path]
    } catch {
      continue
    }
  }
  throw new Error('No trusted Antigravity executable is available')
}

async function captureOutput(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<string> {
  const saved = new Uint8Array(MAX_CAPTURE_BYTES)
  let size = 0
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) break
      const count = Math.min(value.length, saved.length - size)
      saved.set(value.subarray(0, count), size)
      size += count
    }
  } finally {
    reader.releaseLock()
  }
  return new TextDecoder().decode(saved.subarray(0, size))
}

export const defaultAgyCommandRunner: AgyCommandRunner = async (args, env, timeoutMs) => {
  const proc = Bun.spawn(args, {
    env: {
      PATH: process.env.PATH ?? '/usr/local/bin:/usr/bin:/bin',
      HOME: process.env.HOME ?? homedir(),
      ...env,
    },
    stdin: 'ignore',
    stdout: 'pipe',
    stderr: 'pipe',
  })

  const stdout = proc.stdout.getReader()
  const stderr = proc.stderr.getReader()
  let timedOut = false
  let killTimer: Timer | undefined
  let deadline!: Timer
  const timeout = new Promise<{ stdout: string; stderr: string; exitCode: number; timedOut: boolean }>(resolve => {
    deadline = setTimeout(() => {
      timedOut = true
      if (proc.exitCode === null) proc.kill('SIGTERM')
      killTimer = setTimeout(() => {
        if (proc.exitCode === null) proc.kill('SIGKILL')
        void stdout.cancel().catch(() => {})
        void stderr.cancel().catch(() => {})
        resolve({ stdout: '', stderr: '', exitCode: -1, timedOut: true })
      }, 500)
    }, timeoutMs)
  })

  try {
    const completed = Promise.all([captureOutput(stdout), captureOutput(stderr), proc.exited])
      .then(([stdout, stderr, exitCode]) => ({ stdout, stderr, exitCode, timedOut }))
    return await Promise.race([completed, timeout])
  } finally {
    clearTimeout(deadline)
    clearTimeout(killTimer)
  }
}

export async function deliverToAgyConversation(params: {
  creds: PrivateAgyCredentials | null
  message: PushMessage
  runner?: AgyCommandRunner
  timeoutMs?: number
}): Promise<AgyDispatchResult> {
  const creds = params.creds
  if (typeof creds?.csrfToken !== 'string' || !creds.csrfToken || typeof creds.conversationId !== 'string' ||
      !creds.conversationId || creds.conversationId.length > 256 || typeof creds.lsAddress !== 'string' ||
      creds.conversationId.startsWith('-') || /[\s\p{C}]/u.test(creds.conversationId) ||
      !isLoopbackHostPort(creds.lsAddress)) {
    return {
      outcome: 'definitely_not_accepted',
      stage: 'missing_agy_credentials',
      error: 'A verified Antigravity conversation and loopback endpoint are required for delivery',
    }
  }

  const runner = params.runner ?? defaultAgyCommandRunner
  const timeoutMs = params.timeoutMs ?? 8000
  const { title, content } = formatAgyEnvelope(params.message)

  try {
    const command = runner === defaultAgyCommandRunner ? resolveCommand() : ['agy', 'agentapi']
    const res = await runner(
      [...command, 'send-message', '--title', title, creds.conversationId, content],
      {
        ANTIGRAVITY_LS_ADDRESS: creds.lsAddress,
        ANTIGRAVITY_CSRF_TOKEN: creds.csrfToken,
        ANTIGRAVITY_CONVERSATION_ID: creds.conversationId,
      },
      timeoutMs
    )

    if (res.timedOut) {
      return {
        outcome: 'unknown',
        stage: 'agentapi_timeout',
        error: redactSecrets(`agentapi send-message timed out after ${timeoutMs}ms`, [creds.csrfToken]),
      }
    }

    if (res.exitCode !== 0) {
      const combined = redactSecrets(`${res.stderr || res.stdout || `exit code ${res.exitCode}`}`.trim(), [
        creds.csrfToken,
      ])
      return {
        outcome: 'definitely_not_accepted',
        stage: 'agentapi_nonzero_exit',
        error: combined,
      }
    }

    return {
      outcome: 'accepted',
      stage: 'agentapi_sent',
      receipt: {
        route: 'agentapi/send-message',
        conversationId: creds.conversationId,
      },
    }
  } catch (err: any) {
    const cleanErr = redactSecrets(String(err?.message ?? err), [creds.csrfToken])
    return {
      outcome: 'definitely_not_accepted',
      stage: 'agentapi_spawn_error',
      error: cleanErr,
    }
  }
}
