import type { Database } from 'bun:sqlite'
import type { AgentSessionRecord } from './db.ts'

const MAX_REGISTRATION_EVENTS = 512

type RegistrationTrigger = 'startup_timer' | 'tool_call' | 'unknown'

interface CodexRegistrationEvent {
  agentId: string
  trigger: RegistrationTrigger
  registeredAt: number
}

export class RegistrationDiagnostics {
  constructor(private readonly db: Database) {
    db.exec(`
      CREATE TABLE IF NOT EXISTS codex_registration_events (
        seq INTEGER PRIMARY KEY,
        session_id TEXT NOT NULL UNIQUE,
        agent_id TEXT NOT NULL,
        trigger TEXT NOT NULL CHECK(trigger IN ('startup_timer', 'tool_call', 'unknown')),
        registered_at INTEGER NOT NULL
      );
    `)
  }

  recordProvisionalCodexSession(session: AgentSessionRecord, reportedTrigger: unknown): void {
    if (!session.native_session_id.startsWith('pid:') || !session.pid || !session.process_started_at) return
    const trigger = reportedTrigger === 'startup_timer' || reportedTrigger === 'tool_call'
      ? reportedTrigger
      : 'unknown'

    this.db.transaction(() => {
      const result = this.db.query(`
        INSERT INTO codex_registration_events (session_id, agent_id, trigger, registered_at)
        SELECT ?, id, ?, ? FROM agents WHERE id = ? AND tool = 'codex'
        ON CONFLICT(session_id) DO NOTHING
      `).run(session.id, trigger, session.last_seen_at, session.agent_id)
      if (result.changes === 0) return
      this.db.query(`
        DELETE FROM codex_registration_events
        WHERE seq <= (SELECT seq FROM codex_registration_events ORDER BY seq DESC LIMIT 1 OFFSET ?)
      `).run(MAX_REGISTRATION_EVENTS)
    })()
  }

  listProvisionalCodexRegistrations(): CodexRegistrationEvent[] {
    return this.db.query<CodexRegistrationEvent, []>(`
      SELECT agent_id AS agentId, trigger, registered_at AS registeredAt
      FROM codex_registration_events ORDER BY seq DESC
    `).all()
  }
}
