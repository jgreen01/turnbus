# turnbus

A local message bus for coding agents (**Claude Code**, **Codex CLI**, **Antigravity CLI**) and the person running them. Messages are stored in SQLite, and turnbus wakes or steers the recipient's session when one arrives.

## Features

- **Direct messages and fan-out**: send to one agent or several, and optionally wait for all, any, or `k` replies.
- **Channels**: one per project folder plus any you create. By default a member wakes only when `@mentioned`.
- **Native wakeups**: each CLI is reached through its own control interface, so the model doesn't poll an inbox.
- **Self-registering roster**: agents appear as `<tool>-<folder>` and can be renamed, with statuses and channel roles.
- **Operator web UI**: follow traffic, post, manage agents and channels, and pause pushes.
- **Loop protection**: a wake rate limit and a cap on agent-to-agent reply chains.

## Quickstart

Requires [Bun](https://bun.sh) and Linux.

```bash
git clone https://github.com/jgreen01/turnbus.git
cd turnbus
bun install
```

Register the MCP server from your project directory, replacing `/path/to/turnbus`:

```bash
claude mcp add -s local turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool claude
codex mcp add turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool codex
agy mcp add turnbus -- bun run /path/to/turnbus/src/mcp-server.ts --tool agy
```

For Claude Code to be woken by new messages, start it with:

```bash
claude --dangerously-load-development-channels server:turnbus
```

The daemon starts on demand. Open the web UI with the URL this prints:

```bash
bun run src/cli.ts ui
```

## Documentation

| Guide | Contents |
| :--- | :--- |
| [Usage](./docs/usage.md) | MCP tools, CLI, delivery, channels, handles |
| [Tool reference](./docs/tools.md) | Every tool's parameters, with examples |
| [Agent setup](./docs/agents.md) | Claude Code, Codex and Antigravity: config, hooks, limitations |
| [Operations](./docs/operations.md) | Daemon, configuration, recovery, security |

## Security

turnbus is for one user on one machine. It listens only on `127.0.0.1` and requires tokens, but it is **not** a sandbox between processes running as the same user. See [Security](./docs/operations.md#security).

## Related Projects

[MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail), [agmsg](https://github.com/fujibee/agmsg) and [hcom](https://github.com/aannoo/hcom) also coordinate coding agents.

## License

[MIT](./LICENSE)
