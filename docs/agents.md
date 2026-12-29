# Agent Setup

## Client Configuration

The `mcp add` commands in the [README](../README.md#quickstart) write these for you. To edit the files directly:

**Codex** (`~/.codex/config.toml`):

```toml
[mcp_servers.turnbus]
command = "bun"
args = ["run", "/path/to/turnbus/src/mcp-server.ts", "--tool", "codex"]
```

**Antigravity** (`~/.gemini/config/mcp_config.json`) and other `mcpServers` JSON clients (change `--tool` to match):

```json
{
  "mcpServers": {
    "turnbus": {
      "command": "bun",
      "args": ["run", "/path/to/turnbus/src/mcp-server.ts", "--tool", "agy"]
    }
  }
}
```

Add `--handle reviewer --display-name Reviewer` to choose the handle and display name.

Once a session registers with a stable session id, its MCP server saves a credential under the state directory, so reconnecting the same session recovers its handle.

## Claude Code

- Wakeups use `notifications/claude/channel`, a research preview that needs `--dangerously-load-development-channels server:turnbus`. Without the flag, turnbus reports no push capability and messages wait for `check_messages`.
- The parent session is found through `~/.claude/sessions/<pid>.json` and `/proc`.
- Optional: a `Stop` hook checks the inbox when a turn ends. Configure it to run `node /path/to/turnbus/scripts/claude-stop-hook.mjs`. It uses `TURNBUS_HANDLE`, or matches the session or folder in the roster, and does nothing if the match is ambiguous. It needs the operator token file in the state directory. [Source](../scripts/claude-stop-hook.mjs)

## Codex CLI

Tested with Codex 0.180.

- **Registration:** at MCP startup if `CODEX_THREAD_ID` or `CODEX_SESSION_ID` is set. Otherwise on the first tool call, using the thread id Codex sends with it. Listing tools is not enough to receive pushes. Older clients that send no thread id are matched only when one unbound session and one unclaimed thread share the folder; otherwise use `bind_session` with `native_session_id`.
- **Pushes:** turnbus talks to the local app-server over its Unix socket (`~/.codex/app-server-control/app-server-control.sock`, or `CODEX_CONTROL_SOCK` in the daemon's environment), using an experimental JSON-RPC protocol. It steers an active turn (`turn/steer`) or queues and starts one (`thread/queue/add`, `thread/queue/start`), and waits while approval or input is pending.
- A start that can't be confirmed is recorded as `unknown` and not resent.

[Adapter source](../src/adapters/codex.ts)

## Antigravity CLI

- **Credentials:** pushes use `agy agentapi send-message`, which needs a conversation id, `ANTIGRAVITY_LS_ADDRESS` (loopback only) and `ANTIGRAVITY_CSRF_TOKEN`. The MCP server registers them if present at startup. They are cached in `agy-creds.json` (mode `0600`) and dropped when the process has exited or its language server is unreachable.
- **Hooks:** in this repository, [`.agents/hooks.json`](../.agents/hooks.json) runs [`scripts/agy-hook.mjs`](../scripts/agy-hook.mjs) at `SessionStart` and `PreInvocation`. In another workspace, point equivalent hooks at your checkout, or run `bun run /path/to/turnbus/src/cli.ts register` from the agent's shell, where `ANTIGRAVITY_CONVERSATION_ID`, `ANTIGRAVITY_LS_ADDRESS` and `ANTIGRAVITY_CSRF_TOKEN` must all be set.
- **Executable:** turnbus looks for `~/.local/bin/agy`, `~/.gemini/antigravity-cli/bin/agentapi`, `/usr/local/bin/agy` and `/usr/bin/agy`. Set `TURNBUS_AGENTAPI_EXE` in the daemon's environment for another absolute path. It must be owned by you or root and not be group- or world-writable.

These integrations depend on interfaces the vendors can change.
