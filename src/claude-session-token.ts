import { createHash, randomUUID } from 'node:crypto'
import { closeSync, constants, fstatSync, lstatSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

const tokenPattern = /^[a-f0-9]{48}$/

function isPrivateDirectory(path: string): boolean {
  const stat = lstatSync(path)
  return stat.isDirectory() && stat.uid === process.getuid?.() && (stat.mode & 0o077) === 0
}

export class ClaudeSessionToken {
  private readonly directory: string
  private readonly path: string

  constructor(private readonly stateDir: string, daemonUrl: string, nativeSessionId: string) {
    this.directory = join(stateDir, 'claude-session-tokens')
    const daemon = new URL(daemonUrl)
    // Loopback host aliases reach the same daemon. Include the port to keep separate instances apart.
    const key = createHash('sha256')
      .update(JSON.stringify([daemon.protocol, daemon.port, nativeSessionId]))
      .digest('hex')
    this.path = join(this.directory, key)
  }

  read(): string | null {
    try {
      if (!isPrivateDirectory(this.stateDir) || !isPrivateDirectory(this.directory)) return null
      const file = openSync(this.path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK)
      try {
        const stat = fstatSync(file)
        if (!stat.isFile() || stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0 || stat.size !== 48) {
          return null
        }
        const token = readFileSync(file, 'utf8')
        return tokenPattern.test(token) ? token : null
      } finally {
        closeSync(file)
      }
    } catch {
      return null
    }
  }

  save(token: string): boolean {
    if (!tokenPattern.test(token)) return false
    const staging = join(this.directory, randomUUID())
    try {
      mkdirSync(this.stateDir, { mode: 0o700, recursive: true })
      if (!isPrivateDirectory(this.stateDir)) return false
      mkdirSync(this.directory, { mode: 0o700, recursive: true })
      if (!isPrivateDirectory(this.directory)) return false
      writeFileSync(staging, token, { flag: 'wx', mode: 0o600 })
      try {
        renameSync(staging, this.path)
      } finally {
        rmSync(staging, { force: true })
      }
      return true
    } catch {
      return false
    }
  }
}
