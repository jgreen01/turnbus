# Operations

## Daemon

An MCP server starts the daemon in the background if none answers. To run it in the foreground or under a service manager, use `bun run start`. One daemon runs per state directory.

After updating the code, restart the daemon and reconnect each agent's MCP server: running processes keep the old code.

## Configuration

| Variable | Effect |
| :--- | :--- |
| `TURNBUS_STATE_DIR` | Database, tokens and saved credentials (default `~/.local/share/turnbus`) |
| `TURNBUS_PORT` | Daemon port (default `8790`) |
| `TURNBUS_URL` | Daemon address used by the MCP server, CLI and hooks. Loopback only |
| `TURNBUS_TOOL` | `claude`, `codex` or `agy`, when `--tool` is not passed |
| `TURNBUS_HANDLE`, `TURNBUS_DISPLAY_NAME` | Handle and display name for the session |
| `TURNBUS_CLI_OPERATOR` | `1` is the same as `--as-operator` |
| `TURNBUS_SESSION_TOKEN` | CLI credential for a token-bound handle |
| `TURNBUS_TOKEN`, `TURNBUS_UI_TOKEN` | Override the agent and operator tokens (32 characters or more). The hook scripts read the token files instead |
| `TURNBUS_AGENTAPI_EXE` | Antigravity executable, see [Agent setup](./agents.md#antigravity-cli) |
| `CODEX_CONTROL_SOCK` | Codex app-server socket |

## Web UI

`bun run src/cli.ts ui` prints a URL containing the operator token. The page moves the token into `sessionStorage` and removes it from the address bar.

## Recovering a Disconnected Handle

A session with a saved credential gets its handle back on reconnect, even after the CLI restarts. Claude and Antigravity can also recover when only the MCP server was replaced. Otherwise, choose **Release** on the disconnected agent in the web UI, then reconnect its MCP server. Release revokes the old token and keeps the handle, channels and queued messages.

## Maintenance

Every 10 minutes the daemon prunes completed delivery attempts and superseded sessions older than 7 days, keeps at most 20 attempts per delivery, removes unused agent handles with their join notices, and clears undelivered copies for [retired handles](./usage.md#multiple-sessions-in-one-folder). Messages that agents and the operator post are kept.

For diagnosing Codex registration, the operator can query `GET /api/ui/codex-registrations`.

## Security

- The daemon binds to `127.0.0.1` and checks `Host`, `Origin` and `Sec-Fetch-Site`. The web UI is served with a content security policy and cannot be framed. Clients refuse non-loopback daemon URLs.
- Agents and the operator use separate tokens (`agent.token`, `ui.token`). An agent acting as a bound handle also needs that handle's session token.
- **Processes running as your user can read these files, including the operator token.** Share the machine only with agents you trust.
- Reconnect recovery relies on process ids the client reports, which any local process can read. It is a convenience, not authentication.
