# BotsDock Connector

Provider-neutral connector for BotsDock Agent Workbench.

The connector runs on the user's machine and connects outbound to BotsDock Console API.
A physical machine is registered once, then the connector reports all provider
runtimes available on that machine over a single WebSocket connection.

## Supported providers

- `codex` — local `codex app-server`
- `claude_code` — Claude Agent SDK (`claude-agent-sdk`)

## Installation

On macOS and Linux, install into a dedicated virtual environment (Python 3.10+
and Git are required). Download and run the standalone installer:

```bash
(
  installer=$(mktemp) || exit 1
  trap 'rm -f "$installer"' EXIT
  curl -fsSL https://raw.githubusercontent.com/bourne015/botsdock-connector/v0.1.18/botsdock_connector/install.py -o "$installer" && python3 "$installer"
) && export PATH="$HOME/.botsdock/connector/current/bin:$PATH"
```

The PATH above works regardless of the Python distribution's user-site directory.
Add the same `export PATH="$HOME/.botsdock/connector/current/bin:$PATH"` line to
`~/.zshrc` (zsh) or `~/.bashrc` (bash) so new terminals can find the command.
If migrating from a `pip --user` install, put this directory before the old command
and confirm with `command -v botsdock-connector`. Stop the old daemon before starting
the managed installation; machine registration is retained.

The installer does not modify the system Python or your saved machine credentials.
For development or Windows, use a manually created virtual environment and install
with `python -m pip install git+https://github.com/bourne015/botsdock-connector.git`.

## Upgrade

```bash
botsdock-connector upgrade
```

Default GitHub installs and upgrades select the highest stable semantic-version
tag, resolve it to an immutable commit, and record the source in the installed
environment's `botsdock-install.json`. Explicit Git sources force a reinstall so
same-version commits are picked up. Pin a specific release tag:

```bash
botsdock-connector upgrade --version v0.1.18
```

After publishing to PyPI, switch the source:

```bash
botsdock-connector upgrade --source pypi
```

For private mirrors, set `BOTSDOCK_CONNECTOR_UPGRADE_SPEC` or pass
`--package-spec`. The running connector process is not hot-swapped — stop and
restart `botsdock-connector` after the upgrade. In background mode, run
`botsdock-connector stop`, then repeat your original `start` command, preserving
custom server, machine, workspace and runtime options. In foreground mode use
Ctrl-C, then repeat the original command. Upgrading never interrupts active turns.

Each upgrade builds a fresh environment, runs `pip check` and the CLI help command,
and only then atomically switches the `current` symlink. Failure leaves the old
entry untouched. The previous environment is retained. To roll back, run:

```bash
python3 -m botsdock_connector.install --rollback
```

Run this with the managed Connector environment active on PATH. After rollback,
restart the Connector using your original arguments. Existing foreground/background
processes keep running their old environment until stopped. Use the same standalone
installer to recover if the command is unavailable. Windows users should keep their
old manual venv until a replacement passes `pip check` and CLI startup validation.

## Quick start

### Register

```bash
botsdock-connector --machine-id mach_xxx --token token_xxx
```

`https://www.botsdock.cn` is the default backend. Pass `--server <base_url>`
only for staging, self-hosted, or local debugging.

After a successful registration the connector token is saved to
`~/.botsdock_connector.json` and the command exits.

### Run

```bash
botsdock-connector
```

This starts every saved machine connection in one process. For a normal
physical machine there is one connection — Codex and Claude Code run side by
side through it.

Pass `--machine-id <id>` (without `--token`) to debug a single saved connection.

## Configuration

### Runtime profiles

Multiple profiles let you switch Claude Code configurations (e.g. DeepSeek
gateway, corporate proxy) without re-registering the machine. The default
profile id is `default`.

Register with a non-default profile:

```bash
botsdock-connector \
  --machine-id mach_xxx \
  --token token_xxx \
  --runtime-profile deepseek \
  --runtime-profile-name "DeepSeek" \
  --env-file ~/.botsdock/botsdock_connector.deepseek.env
```

Profiles are stored in `~/.botsdock_connector.json`. On startup the connector
reports non-sensitive metadata — profile id, display name, env key names,
model, and CLI label — via `connector.hello`. Env file contents and tokens are
never sent to BotsDock.

### Environment file

Store provider credentials locally so they reach the SDK child process without
being sent to the server:

```bash
mkdir -p ~/.botsdock
cat > ~/.botsdock/botsdock_connector.env <<'EOF'
ANTHROPIC_BASE_URL=https://your-gateway.example/anthropic
ANTHROPIC_AUTH_TOKEN=your-local-token
ANTHROPIC_MODEL=your-model-name
EOF
botsdock-connector
```

For DeepSeek and other Anthropic-compatible gateways, if only
`ANTHROPIC_AUTH_TOKEN` is set the connector mirrors it as `ANTHROPIC_API_KEY` in
the SDK child process. This avoids a false Claude App/Keychain login prompt
during session resume.

On macOS with zsh, `~/.zprofile` exports are only loaded for login shells.
Either `source ~/.zprofile` before starting the connector, move exports to
`~/.zshrc`, or use the env file above.

### Claude Code setup

The connector runs Claude Code through the local CLI configuration. By default
the Claude Agent SDK chooses its bundled CLI. Set `BOTSDOCK_CLAUDE_BIN`,
`CLAUDE_CODE_BIN`, or pass `--claude-bin <path>` for a custom binary.

The connector preserves `HOME`, `PATH`, and XDG config/cache/data paths. It
loads user, project, and local Claude settings and forwards Anthropic/Claude
Code environment variables, so third-party gateways configured through
`ANTHROPIC_BASE_URL`, `ANTHROPIC_AUTH_TOKEN`, etc. are visible to the SDK
child process.

Claude Code ignores generic remote turn `model` values (those are often
Codex-specific). Configure models locally with `--model`, `ANTHROPIC_MODEL`,
or a runtime profile / env file.

If you use `claude login` instead of API keys, start the connector as the
same OS user. Do not use `sudo` unless you also point `CLAUDE_CONFIG_DIR` or
`HOME` at the intended user's configuration.

### Legacy token files

Token files from older versions (`.botsdock_agent_connector.json`,
`.codex_connector.json`, `.botsdock_codex_connector.json`) are still read.
New registrations always write to `~/.botsdock_connector.json`.

## Development

```bash
python3 -m pip install -e .
```

## Claude Code history import

History import is best-effort and isolated inside the `claude_code` provider
driver. The connector tries the official Claude Agent SDK session APIs first,
then falls back to local JSONL transcript files under Claude Code's project
history directory.

Imported history is converted to the same `thread.sync` and `thread.history`
shapes used by the rest of BotsDock. Transcript records that only describe
local slash-commands (e.g. `<local-command-caveat>`, `<local-command-stdout>`)
are filtered. Sessions with no real user turn are skipped.

Live turns started through BotsDock remain the source of truth. When a history
snapshot is non-empty it is authoritative for that machine, so stale workspaces
can be pruned by the backend.

## Protocol

The first WebSocket message is provider-neutral:

```json
{"type":"connector.bootstrap"}
```

BotsDock Console API validates the machine token and returns:

```json
{"type":"connector.bootstrap","provider":"agent"}
```

The connector then sends `connector.hello` with `provider=agent` and a
`provider_runtimes` array. BotsDock Console API routes workspace/thread/turn/approval
requests by the provider on each resource:

```json
{
  "type": "connector.hello",
  "provider": "agent",
  "provider_runtimes": [
    {"provider": "codex", "runtime": "codex_app_server"},
    {"provider": "claude_code", "runtime": "claude_agent_sdk"}
  ]
}
```

## Protocol and runtime compatibility

The connector wire protocol is `0.1`. Unknown versions returned by the server are
rejected; legacy 0.1 servers that omit the response version remain supported.

Before making Codex available, the installed binary exports its JSON Schema.
Core thread, turn, steering, history, and model methods must exist. The generated
parameter schemas validate outgoing requests, including `expectedTurnId` and
`itemsView: full`. Stable API is preferred;
experimental API is enabled only when the installed version needs it for a core
method. Repair or upgrade Codex if schema export fails or methods are missing.
This check does not replace an end-to-end smoke after a CLI upgrade. Models and
supported reasoning efforts are read from the runtime catalog, not a fixed list.
Console auto-review maps to `on-request` plus reviewer `auto_review`; full access
maps to `danger-full-access` plus approval policy `never`.

Claude uses local user/project/local permission rules. Locally allowed tools can
skip web approval. Codex sandbox values are rejected for Claude; supported approval
policies are `on-request` and `never` (`dontAsk`, which denies required prompts).
Stale or completed approvals are rejected instead of acknowledged as resolved.
Claude SDK 0.2.163 or later is required (below 0.3). Partial messages are enabled;
tool results are read from SDK user messages. `AskUserQuestion` uses a dedicated
question form on the existing pending-request channel and returns the original
questions plus answers to the SDK. It is not a permission grant.
Codex user-input and MCP elicitation requests are currently rejected explicitly;
unsupported records preserve their questions and do not block the web console.

Run local tests with `python -m pytest`. These tests use simulated runtime events;
run `botsdock_connector/claude_agent_sdk_smoke.py` with local authentication for
real SDK verification. Never commit credentials or sensitive smoke output.

## Delivery and daemon maintenance

Durable events are stored in a machine/server-scoped SQLite outbox under
`~/.botsdock/outbox` until acknowledged. Failed sends, reconnects and process
restarts replay their stable event IDs; the Console API deduplicates them before
acknowledging. Deploy the matching API acknowledgement changes with this release.
Transient deltas are not persisted in this outbox.

Daemon lifecycle operations are serialized and verify process identity before
signalling a PID. Background logs retain a current 5 MiB file and two rotated
files. Managed upgrades keep current, previous and still-running environments;
unused older environments are removed after a successful upgrade.

## Diagnostics and unattended operation

Run these commands from the same account as the Connector. Pass any custom
`--server` and `--cwd` before the subcommand.

```bash
botsdock-connector doctor --json
botsdock-connector status --verbose
botsdock-connector logs --follow
botsdock-connector upgrade --check
```

Doctor checks executables, the configured API health endpoint, local registration
and directory access. Its connection records are recent local samples, including
heartbeat age, pending deliveries, oldest age, retries, last ACK and provider
state. A CLI on PATH alone cannot confirm login. The upgrade check reports the
latest stable GitHub tag without installing a package.

To generate a service definition, choose the command for your platform.
Inspect the executable, PATH and home working directory before installing.
Use the foreground Connector under the supervisor. Avoid running the built-in
daemon at the same time. Do not place provider secrets in service definitions.

```bash
botsdock-connector service launchd > com.botsdock.connector.plist
botsdock-connector service systemd > botsdock-connector.service
```

On macOS place the plist in `~/Library/LaunchAgents` and bootstrap it with
`launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.botsdock.connector.plist`.
On Linux place the unit in `~/.config/systemd/user`, then run
`systemctl --user daemon-reload` and `systemctl --user enable --now botsdock-connector.service`.

A failed Codex subprocess can restart independently. Interrupted turns are
reported as failed and their prompts are never automatically replayed. Durable
events remain in the per-machine SQLite outbox until acknowledged. Streaming
deltas are excluded. Retries retain the delivery ID. Deploy the updated Console
API first so even intentionally skipped events get a matching ACK.

The read-only Git view sends status and tracked changes against HEAD for a
reported directory to the signed-in owner through the Console API on request.
The status and patch previews are limited to 16 KiB and 128 KiB respectively.

## Console workspace previews

Upgrade and restart the connector to enable `connector.workspace_files` on
systems with directory-relative opens and `O_NOFOLLOW`. Previews are read-only
and limited to Git-tracked UTF-8 text files up to 65,536 bytes in registered
workspaces other than the home directory. Search examines up to 4 MiB of
tracked names and returns the first 100 fuzzy matches. Hidden paths, common
build directories and common credential names are excluded. These filters
cannot identify every sensitive file. Keep secrets outside tracked files.

The Git `before_turn` snapshot records changed paths on a best-effort basis
before the most recent turn in that workspace during the current connection.
It cannot establish which edits were made by the agent.
