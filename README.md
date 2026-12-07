# sijba-cursor-plugin

Standalone Cursor Agent plugin for sijba — a `kind: git` catalog plugin for
[sijba-agent-controller](https://REDACTED-GIT-HOST/sijba/sijba-agent-controller),
but runnable on its own too. No dependency on the controller's own code;
just the documented env-var contract.

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install websockets

export SIJBA_URL=https://<account>.sijba.eu
export SIJBA_TOKEN=your-token-here
export PROJECT_NAME=my-project
export WORK_DIR=/path/to/my-project
export REGISTRY_FILE=/path/to/registry.json   # shared with the controller, for /archive and /pause

python main.py
```

## Usage in sijba

Registers one channel, `cursor:<PROJECT_NAME>`, triggered by the project
name itself:

```
my-project refactor this function to use async/await
```

In-channel commands (handled locally, never reach the `cursor-agent` CLI):

- `/archive` — write `REGISTRY_FILE`'s status for this project to
  `archived`, then exit with code `90` and stop. No auto-restart.
- `/pause` — same, status `paused`, exit code `91`.
- `/reset` — drop the remembered `cursor-agent` session id; the next turn
  omits `--resume` and starts a brand-new conversation. No prior context;
  doesn't touch the registry or the sijba channel.
- `/session [id]` — show the conversation this project continues, or continue another one (a
  `cursor-agent` chat id, see `cursor-agent ls`). The id is kept in `WORK_DIR/.cursor-agent.json`, so the
  conversation survives a restart of the plugin; `/reset` and a failed resume clear it. To move an agent to
  another host copy `~/.cursor/chats/<md5 of the project path>/<id>` and the project folder, then `/session <id>`.
- `/log [n]` — last `n` (default 10) of this process's own log lines.
- `/model [name]` — one command for everything:
  - `/model` — current model + an overview of the account's models by family
    (from `cursor-agent --list-models`, ~270 entries, so grouped)
  - `/model sonnet` — sets it if exactly one model matches, otherwise lists the matches
  - `/model claude-opus-5-5*` — a pattern (`*`, `?`) only lists, never sets
  - `/model default` — back to the default. Stored in `WORK_DIR/.cursor-agent.json`.

## Showing images

The agent marks images it wants the user to see; the plugin uploads exactly those files to Core
(`POST /api/upload`) and sends only their ids with the reply. The app fetches the picture itself when it
needs it (message metadata never contains image data).

- an `sijba-attach` block, one path per line:

  ````
  ```sijba-attach
  path/to/image.png
  ```
  ````
- or a markdown image with a local path: `![caption](path/to/image.png)` (markdown images inside code are examples and are not sent)

Only png/jpg/gif/webp files inside `WORK_DIR` (symlinks resolved), up to 20 MB, at most 6 per reply;
URLs and paths outside the project folder are ignored. The marker is removed from the visible text.
A fresh Cursor session gets a short hint about this in front of its first prompt (`SESSION_HINT`), an
already running session only after `/reset`.

## Robustness: the CLI's background service

The newer unified (grok-based) `cursor-agent` starts a background service. When that service dies while a
turn is running, the CLI prints `This session stopped unexpectedly. Run grok --resume <id> to continue it.`
and exits 1. The plugin then retries the turn **once**, resuming exactly the session named in the message
(no context lost) before it reports an error. The line `grok: still waiting for Grok's background service to
start (5s)` alone is only a warning and not treated as a failure. Logs of the service itself:
`~/.grok/agent-host/daemon-logs/`; `CURSOR_ARGS="--debug-file /tmp/grok-debug.log"` makes the CLI write its own.

## Small hosts: limit parallel turns

Every `cursor-agent` turn needs a few hundred MB (measured: about 250 MB each with the grok-based CLI). On a
2 GB machine several agents running a turn at once push it into swap and the turns die. Set
`CURSOR_MAX_PARALLEL=1` (or 2, ...) in the plugin's env file and at most that many turns run at the same time
on the machine; all plugin processes of the same user share the slots through lock files in `/tmp`, the others
wait (the channel shows "waiting for another agent's turn"). `0`, the default, means no limit.

## Cursor CLI requirements

- Cursor must be installed and in PATH (or set `CURSOR_CMD`)
- Uses `cursor-agent -p --force --resume <session>` per turn (headless,
  auto-approves tool calls — no TTY to prompt on)
- Extra args via `CURSOR_ARGS`

## Managed by the controller

Registered in `sijba-agent-controller`'s catalog as:

```
catalog add cursor --git ssh://git@REDACTED-GIT-HOST:7999/sijba/sijba-cursor-plugin.git
```

The controller clones this repo into its own `_plugins/cursor/`, then runs
`main.py` with `SIJBA_URL`/`SIJBA_TOKEN`/`PROJECT_NAME`/`WORK_DIR`/`REGISTRY_FILE`
set for whichever project it's supervising.
