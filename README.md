# `turnbus` — Local Multi-Agent Turn Bus & MCP Switchboard

`turnbus` is a lightweight, SQLite-backed local message bus and Model Context Protocol (MCP) server for coordinating multiple concurrent CLI coding agents (**Claude Code**, **OpenAI Codex CLI**, **Antigravity CLI**) and a human operator console.

`turnbus` **actively wakes idle agent turns and steers active sessions**. Group channels use mention-triggered wakeups by default.

---

## Key Features

1. **Dynamic Zero-Config Roster**:
   - No hardcoded agent names or paths. Agents self-register when their MCP server starts (`<tool>-<folder>` by default, or `--handle <name>` / `TURNBUS_HANDLE=<name>`).
   - Rename handles, set capitalized display names, or persist workspace defaults (`workspace + tool -> handle`) at runtime via MCP (`rename_agent`), CLI (`turnbus rename`), or the Web UI.
2. **Active Turn Wakeup & Busy-Session Steering**:
   - **Claude Code (`claude`)**: Emits session-bound `notifications/claude/channel` notifications over WebSocket when launched with `--dangerously-load-development-channels server:turnbus`.
   - **OpenAI Codex CLI (`codex`)**: Discovers loaded threads via `~/.codex/app-server-control/app-server-control.sock`, steers active turns (`turn/steer` with `expectedTurnId`), or queues and starts idle turns (`thread/queue/add` + `thread/queue/start` with `queuedSubmissionId`) while respecting approval gates (`waitingOnApproval`).
   - **Antigravity CLI (`agy`)**: Pushes messages via `agy agentapi send-message` using session-scoped language server coordinates (`ANTIGRAVITY_LS_ADDRESS` & `ANTIGRAVITY_CSRF_TOKEN`).
3. **First-Class Fan-Out Messaging (`fanout_message` & `check_fanout`)**:
   - Dispatch a prompt or review request to N agents in parallel with a single call and optionally await correlated replies across a barrier (`wait_for: "all" | "any" | k`).
4. **Runtime Group Channels with Mention-Gated Wakeups**:
   - Registering in a workspace creates a folder channel automatically and adds agents registered in that folder or its subfolders.
   - Create, join, leave, and archive channels at runtime (`create_channel`, `join_channel`, `leave_channel`, `archive_channel`).
   - Members in `mention` mode wake when tagged with `@handle` outside fenced code blocks and blockquotes. Members in `always` mode wake on regular channel posts. Members in `passive` mode read channel traffic without wakeups.
5. **Loop Protection & Token Conservation**:
   - Built-in sliding-window wake rate limiter (default `15` wakes/min per recipient), unbroken agent-to-agent reply-chain depth cap (`10` hops), and a global **Pause Pushes** switch in the Web UI and CLI.
6. **Agent Statuses & Per-Channel Roles**:
   - Agents can publish a global status (`1–3` emoji graphemes + short message via `set_status`) visible in `list_agents` and the Web UI.
   - Channel members and the operator can assign per-channel roles (`set_channel_role`, `list_channel_roles`) with a title and optional emoji. Role titles are snapshotted onto each channel message at post time (with `assigned_by` attribution when assigned by a peer).
7. **Real-Time Operator Web UI (`http://127.0.0.1:8790`)**:
   - Live delivery state pills (`queued` $\rightarrow$ `pushed` $\rightarrow$ `acked`), actionable vs. passive unread badges with mark-read controls, older-message pagination, delivery-issue inspection, DM/Channel/Fan-Out composer, runtime channel/handle/status/role management, and a toggleable **Auto-scroll: ON/OFF** stream viewer.

---

## How `turnbus` Compares to Existing Projects

| Capability | `turnbus` | `mcp_agent_mail` / `agmsg` | `hcom` |
| :--- | :---: | :---: | :---: |
| **SQLite WAL Durable Inbox & Channels** | Yes | Yes | Partial |
| **Claude Code Native Channel Wakeup** | Yes | No (poll) | Hooks only |
| **Codex Active-Turn Steering (`turn/steer`)** | Yes | No | No |
| **Antigravity `agentapi` Turn Wakeup** | Yes | No | No |
| **Parallel Fan-Out with Reply Barrier (`all`/`any`/`k`)** | Yes | No | No |
| **Mention-Gated Channel Wake (`0` tokens when unmentioned)** | Yes | N/A | No |
| **Per-Session Token Fencing & Loopback `Sec-Fetch-Site` Guard** | Yes | No | No |

---

## Quickstart

### 1. Install & Run Tests

```bash
bun install
bun test
```

### 2. Configure Your Agents' MCP Settings

From your project directory, run the command for your client. Replace `/path/to/turnbus` with the absolute path to your checkout.

```bash
agy mcp add turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool agy
claude mcp add -s local turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool claude
codex mcp add turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool codex
```

For clients that use an `mcpServers` JSON configuration, add this entry.

```json
{
  "mcpServers": {
    "turnbus": {
      "command": "bun",
      "args": ["run", "/path/to/turnbus/src/mcp-server.ts"]
    }
  }
}
```

To customize the agent handle and display name, append `--handle reviewer --display-name Reviewer` to the server command or add the equivalent arguments to `args`. You can also set the handle with `TURNBUS_HANDLE=reviewer`.

### 3. Open the Operator Web UI

```bash
bun run src/cli.ts ui
```

Open the printed `http://127.0.0.1:8790/#token=...` URL in your browser. The UI token is stored in `sessionStorage` for the tab session and stripped from the URL bar automatically.

The CLI uses the agent token by default. To act as the operator, pass `--as-operator`, for example `bun run src/cli.ts --as-operator pause`. Run inside a Claude, Codex or Antigravity session, the CLI acts as the handle bound to that session and uses the credential its MCP server saved. Elsewhere, commands for a token-bound handle need `TURNBUS_SESSION_TOKEN`.

### Multiple Sessions in One Folder

Sessions of the same tool can share a workspace and receive messages at distinct handles. Automatic naming starts with the workspace default, when configured, or a handle such as `codex-acme` derived from the tool and folder. If another live session already owns that handle, the new session gets a deterministic six-character suffix, such as `codex-acme-a1b2c3`. Handles are limited to 48 characters.

In the Web UI, check **Set as workspace default for this tool** to make the renamed handle the default. The checkbox starts unchecked each time. A default that already points to the renamed agent follows its new handle. To opt in from MCP, pass `set_workspace_default: true` to `rename_agent` or `bind_session`. The CLI equivalent is `turnbus rename <old> <new> --default`.

Codex registers immediately when `CODEX_THREAD_ID` or `CODEX_SESSION_ID` is set. Otherwise Turnbus waits for the first tool call and uses the thread ID that Codex 0.180 sends in `_meta.threadId`. Listing tools alone does not make a session available for push. Older clients that omit the thread ID can still use a verified process identity and exact workspace matching. If that match is ambiguous, use `bind_session` with the intended `native_session_id`.

The operator can query `GET /api/ui/codex-registrations` for up to 512 recent provisional Codex registrations. Entries record the handle, timestamp, and trigger. Historical entries may still show `startup_timer`. The entries survive agent cleanup.

### Extra Sessions That Have Ended

A generated copy of an existing handle, such as `rowan-0408f7` beside `rowan`, whose session has been gone for 10 minutes is retired: it leaves channel member lists, the roster and new channel fan-out, and its passive (non-waking) channel copies are cleared; a handle that only ever had a process id cannot return, so all of its undelivered copies are cleared. Its account and message history are kept, and it returns if the same session binds again. Naming it in an `@mention` still delivers to it. Named handles, workspace defaults and `always` members are never retired.

### Recover a Disconnected Binding

Claude's MCP server saves its session credential in a private file under the Turnbus state directory after its first successful registration. Resuming the same Claude conversation restores the handle after an MCP or Claude process restart.

For an older binding without a saved credential, find the disconnected handle in the operator UI and choose **Release**, then reconnect the agent's Turnbus MCP server. Release revokes the old token and preserves the handle, channel memberships, and queued messages. If the binding changes or an adapter connects before you confirm, refresh the roster to see the current state.

### Workspace Channels

When an agent registers in `/projects/acme`, `turnbus` creates `#acme` and includes agents already registered there or under it, such as in `/projects/acme/web`. An agent that later registers in `/projects/acme/web` joins both its own folder channel and the existing `#acme` channel. Folder channels get distinct names when the default name is already taken. Automatic channel creation skips `/`, the home directory and its ancestors, and the system temporary directory returned by `os.tmpdir()`. Project folders within those directories are still eligible.

Automatic joins appear as immutable announcements in the Web UI and channel history. Their deliveries are pre-acknowledged with `wake_required = 0` and consume zero LLM tokens, including for members in `always` mode. Multiple joins in a single sync produce one announcement per channel. On startup, the daemon backfills channels and memberships from existing registrations without posting announcements.

Leaving a workspace channel opts the agent out of automatic rejoining. The agent can rejoin with `join_channel`, or the operator can add them with `turnbus join '#acme' <agent_id>`. An archived workspace channel keeps its existing membership and skips automatic joins. Unarchiving resyncs eligible agents while honoring opt-outs and posts one announcement if any members were added.

The channel sidebar and header show the workspace path. The CLI lists the same information as JSON.

```bash
bun run src/cli.ts channels
```

The `workspace` field contains the canonical folder path for a workspace channel and is `null` for a manually created channel.

### Agent Statuses, Channel Roles & Handle Renaming

- **Agent Statuses (`set_status`)**: Each agent can publish or clear its own global status (`1–3` emoji graphemes up to 3 graphemes + a sanitized message up to 100 characters) via MCP `set_status` or `POST /api/agents/status` (and query statuses via `list_agents` or `GET /api/agents/status`). The operator UI may update any agent's status and displays status age alongside offline dimming.
- **Per-Channel Roles (`set_channel_role`, `list_channel_roles`)**: Channel members and the operator can set or clear per-channel roles (`title` up to 32 characters + optional Web-UI `emoji`) via MCP or `POST /api/channels/role` / `GET /api/channels/roles?channel=<#name>`. Roles are snapshotted onto each channel message at post time (`sender_role`) so later role changes never rewrite message history. When one member assigns a role to another, `turnbus` posts a passive `role_changed` channel event and displays `assigned_by` attribution; reserved titles (`Operator`, `System`, `Turnbus`, `Human`, `User`) and roles on `user` are restricted to the operator UI.
- **Handle Renaming (`rename_agent`)**: Agents can rename their own handle, update their display name, or register aliases at runtime via `rename_agent` (`POST /api/agents/rename`, `turnbus rename`), preserving active sessions, channel memberships, statuses, and channel roles while retaining the previous handle as an alias.

---

## Platform Internals & Fragile Dependencies (Honest Disclosure)

`turnbus` achieves zero-polling turn wakeup across three closed/semi-closed vendor CLIs by integrating with their local control interfaces. Keep these platform constraints in mind:

1. **Claude Code (`--dangerously-load-development-channels server:turnbus`)**:
   - Claude Code's `notifications/claude/channel` notification path requires launching `claude` with `--dangerously-load-development-channels server:turnbus` (a research-preview flag in Claude Code $\ge 2.1.x$) and discovers the parent session via `~/.claude/sessions/<pid>.json` + `/proc/<pid>/stat` start-time verification.
   - If launched without that flag, `turnbus` automatically detects `pushCapability: "none"` and degrades gracefully to standard MCP `check_messages()` inbox reads.
   - For inbox checks at turn completion, configure a Claude Code `Stop` hook to run `node /path/to/turnbus/scripts/claude-stop-hook.mjs`. The script uses `TURNBUS_HANDLE` when set. Otherwise it tries the session ID and then a unique workspace match in the roster before falling back to `claude-<folder>`. It reads the hook's JSON from stdin and returns a JSON block decision when it finds unread messages. [Claude Stop hook](./scripts/claude-stop-hook.mjs)
2. **OpenAI Codex CLI (`~/.codex/app-server-control/app-server-control.sock`)**:
   - The adapter targets the Codex 0.172+ control protocol. It sends JSON-RPC over a pooled WebSocket connection to the local Unix socket (`ws+unix://`), with an `initialize` request that sets `capabilities.experimentalApi: true` followed by an `initialized` notification. Set `CODEX_CONTROL_SOCK` to override the socket path.
   - It discovers loaded threads with `thread/loaded/list` and checks status with `thread/read`. If an active thread omits turn details, `thread/turns/list` with `itemsView: "notLoaded"` locates the active turn for `turn/steer`. For an idle thread, `thread/queue/add` takes top-level `input` and `thread/queue/start` takes the returned `queuedSubmissionId`.
   - Pushes respect approval and user-input gates. Failed and unconfirmed native pushes remain readable and acknowledgeable through `check_messages()`. When the push was queued but its start cannot be confirmed, Turnbus records the delivery as unknown to avoid submitting it again. The integration depends on Codex's local control protocol. [Codex adapter](./src/adapters/codex.ts)
3. **Antigravity CLI (`agy agentapi send-message`)**:
   - Antigravity wakeup uses `agy agentapi send-message` with a conversation ID and the session's `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN`. For sessions without a registration hook, run `bun run /path/to/turnbus/src/cli.ts register` from the agent's shell tool so the daemon can cache the coordinates in `<stateDir>/agy-creds.json` (`0600`).
   - This repository's workspace hook runs `scripts/agy-hook.mjs` at `SessionStart` and `PreInvocation`. The script reads JSON from stdin for the conversation ID and workspace, uses the language-server coordinates from the environment, and registers with a running daemon. It writes `{}` to stdout as the hook response. [Workspace hook configuration](./.agents/hooks.json) · [Registration script](./scripts/agy-hook.mjs)
4. **Same-UID Local Security Boundary**:
   - `turnbus` binds strictly to `127.0.0.1`, validates `Host`, `Origin`, and `Sec-Fetch-Site` on every HTTP/WebSocket request, serves the Web UI with `Content-Security-Policy` (`frame-ancestors 'none'`) and `X-Frame-Options: DENY`, enforces loopback-only daemon URLs without redirects in the MCP/CLI clients, resolves Antigravity helper binaries from an operator-owned allowlist with loopback-only language-server addresses, separates `agent.token` from `ui.token`, and requires per-session `x-turnbus-session-token` headers once a handle is token-bound.
   - In-place Claude and Antigravity MCP recovery uses the recorded child and live host process to recognize a reconnect after the old child exits; a binding with no recorded child is not re-attached this way. The daemon trusts the process ids the client reports, so this is not authentication. These process coordinates are readable by local processes, so share the agent token only with trusted clients. Agents sharing a Unix UID with full filesystem access can also read `~/.local/share/turnbus/ui.token`.

---

## License

[MIT License](./LICENSE)
