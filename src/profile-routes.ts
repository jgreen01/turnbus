import type { AuthResult } from './auth.ts'
import { normalizeChannelId, type TurnBusDB } from './db.ts'
import { ProfileError, type ProfileStore } from './profile.ts'

type RouteHandler = (req: Request, url: URL, authRes: AuthResult) => Promise<Response> | Response

export interface ProfileRouteContext {
  db: TurnBusDB
  profile: ProfileStore
  readJsonBody: <T = any>(req: Request) => Promise<T>
  resolveCallerIdentity: (
    req: Request,
    bodyCallerId?: string,
    role?: string
  ) => { ok: boolean; callerId: string; error?: string; code?: string }
  notifyUiStateChanged: () => void
}

function describeRole(title: string, emoji: string | null): string {
  return emoji ? `${emoji} ${title}` : title
}

/**
 * Status + channel-role routes. Authorization model:
 *  - status: an agent may change only its own; the operator UI may change anyone's.
 *  - role:   channel members may set their own role and assign roles to other members; the operator UI may do both
 *            without being a member. Reserved titles and roles on the 'user' handle are operator-only.
 *  A role assigned by someone else is announced in the channel and always carries `assigned_by`.
 */
export function createProfileRoutes(ctx: ProfileRouteContext): Record<string, RouteHandler> {
  const { db, profile, readJsonBody, resolveCallerIdentity, notifyUiStateChanged } = ctx

  const deny = (callerCheck: { error?: string; code?: string }) =>
    Response.json({ error: callerCheck.error ?? 'Invalid caller identity', code: callerCheck.code }, { status: 403 })

  return {
    'POST /api/agents/status': async (req, _url, authRes) => {
      const body = await readJsonBody<{ caller_id?: string; agent_id?: string; emoji?: unknown; message?: unknown; clear?: boolean }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) return deny(callerCheck)
      const callerId = callerCheck.callerId
      const requested = typeof body.agent_id === 'string' && body.agent_id.trim() ? body.agent_id.trim().toLowerCase() : callerId
      if (requested !== callerId && authRes.role !== 'ui') {
        return Response.json({ error: 'Agents may only change their own status' }, { status: 403 })
      }
      if (!db.getAgent(requested)) return Response.json({ error: `Unknown agent '${requested}'` }, { status: 404 })

      if (body.clear === true) {
        const removed = profile.clearStatus(requested)
        notifyUiStateChanged()
        return Response.json({ ok: true, agent_id: requested, status: null, cleared: removed })
      }
      const status = profile.setStatus({
        agentId: requested,
        emoji: body.emoji,
        message: body.message,
        updatedBy: callerId,
      })
      notifyUiStateChanged()
      return Response.json({ ok: true, agent_id: requested, status })
    },

    'GET /api/agents/status': (_req, url) => {
      const agent = url.searchParams.get('agent')?.trim().toLowerCase()
      const all = profile.listStatuses()
      if (agent) {
        if (!db.getAgent(agent)) return Response.json({ error: `Unknown agent '${agent}'` }, { status: 404 })
        return Response.json({ ok: true, statuses: [{ agent_id: agent, status: all.get(agent) ?? null }] })
      }
      return Response.json({ ok: true, statuses: Array.from(all.values()).map(s => ({ agent_id: s.agent_id, status: s })) })
    },

    'POST /api/channels/role': async (req, _url, authRes) => {
      const body = await readJsonBody<{
        caller_id?: string
        channel: string
        agent_id?: string
        title?: unknown
        emoji?: unknown
        clear?: boolean
      }>(req)
      const callerCheck = resolveCallerIdentity(req, body.caller_id, authRes.role)
      if (!callerCheck.ok) return deny(callerCheck)
      const callerId = callerCheck.callerId
      const isOperator = authRes.role === 'ui'

      if (typeof body.channel !== 'string' || !body.channel.trim()) throw new ProfileError('channel is required')
      const channel = db.getChannel(normalizeChannelId(body.channel))
      if (!channel) return Response.json({ error: `Channel '${body.channel}' not found` }, { status: 404 })
      if (channel.archived) return Response.json({ error: `Channel '${channel.id}' is archived` }, { status: 409 })

      const target = typeof body.agent_id === 'string' && body.agent_id.trim() ? body.agent_id.trim().toLowerCase() : callerId
      if (!isOperator && !channel.members.includes(callerId)) {
        return Response.json({ error: `'${callerId}' is not a member of ${channel.id}` }, { status: 403 })
      }
      if (!channel.members.includes(target)) {
        return Response.json({ error: `'${target}' is not a member of ${channel.id}` }, { status: 400 })
      }
      if (!isOperator && target === 'user') {
        return Response.json({ error: "Only the operator UI may set a role on 'user'" }, { status: 403 })
      }

      const assignedByOther = target !== callerId
      let announcement: string
      let eventPayload: Record<string, unknown>

      if (body.clear === true) {
        const removed = profile.clearRole(channel.id, target)
        if (!removed) return Response.json({ ok: true, channel: channel.id, agent_id: target, role: null, cleared: false })
        announcement = `${callerId} cleared ${target}'s role in ${channel.id}`
        eventPayload = { type: 'role_changed', channel_id: channel.id, agent_id: target, title: null, emoji: null, assigned_by: callerId }
      } else {
        const role = profile.setRole({
          channelId: channel.id,
          agentId: target,
          title: body.title,
          emoji: body.emoji,
          assignedBy: callerId,
          allowReserved: isOperator,
        })
        announcement = `${callerId} set ${target}'s role in ${channel.id} to ${describeRole(role.title, role.emoji)}`
        eventPayload = {
          type: 'role_changed',
          channel_id: channel.id,
          agent_id: target,
          title: role.title,
          emoji: role.emoji,
          assigned_by: callerId,
        }
      }

      // Self-assignment is quiet. A role someone else assigns (or clears) is announced to the channel as a
      // passive system event so the change is visible to every member, including the one it applies to.
      let announced = false
      if (assignedByOther) {
        try {
          db.postChannelMessage({
            senderId: callerId,
            channelId: channel.id,
            body: announcement,
            systemEvent: eventPayload as { type: string },
          })
          announced = true
        } catch (err) {
          console.error(`[turnbus] could not announce role change in ${channel.id}:`, err)
        }
      }
      notifyUiStateChanged()
      return Response.json({
        ok: true,
        channel: channel.id,
        agent_id: target,
        role: body.clear === true ? null : profile.getRole(channel.id, target),
        ...(body.clear === true ? { cleared: true } : {}),
        announced,
      })
    },

    'GET /api/channels/roles': (_req, url) => {
      const raw = url.searchParams.get('channel')
      if (!raw) return Response.json({ error: 'channel query parameter is required' }, { status: 400 })
      const channel = db.getChannel(normalizeChannelId(raw))
      if (!channel) return Response.json({ error: `Channel '${raw}' not found` }, { status: 404 })
      return Response.json({ ok: true, channel: channel.id, members: channel.members, roles: profile.listRoles(channel.id) })
    },
  }
}
