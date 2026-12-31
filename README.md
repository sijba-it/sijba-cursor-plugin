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
- `/login` — log Cursor in again, see "Login" below.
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

## Live messages while a turn runs

While the agent works, the plugin streams what it does into the channel: the text it writes, one line per tool
call (`_[shell: ...]_`, `_[read: file]_`) and, with the grok-based CLI, one short line with its reasoning
(`_[thinking: ...]_`) plus, when the agent keeps a task list, where it is (`_[todo 1/3 ▶ current step]_`). That CLI also repeats each finished paragraph as a whole after its pieces; the repeat is
left out, so the live text is not shown twice.

## Reconnects and busy sessions

- A turn that is running when the connection to Core drops (Core restart, network) **carries on**; the plugin
  keeps its worker across reconnects and a cancelled turn always ends its `cursor-agent` (no orphan process
  holding the conversation open). If the connection changed during the turn, the answer goes out as a post into
  the channel's thread, because Core has forgotten the envelope after a restart.
- `Couldn't create session: session ... is open in another grok process (pid N)`: the conversation is fine, another
  process still holds it. The plugin waits for that process (up to `CURSOR_BUSY_WAIT`, default 900 s) and tries
  again; if it is still busy it says so and **keeps** the conversation (it is not reset).

## Turn limits

A turn is stopped when the CLI goes **quiet**, not for being long: an agent legitimately works for many minutes
(installing packages, building a model). `CURSOR_IDLE_TIMEOUT` (default 1200 s) is the time without any output
from the CLI, `CURSOR_MAX_TURN` (default 14400 s) a hard cap on one turn. Before, every turn was cut off after a
flat 600 s. After a timeout the conversation is kept: just send a message to continue.

## Questions of the agent

When the agent asks a question (its AskQuestion tool), headless Cursor would skip it and let the agent guess. The plugin
stops the turn there instead (tool calls running in parallel finish first), and posts the question with numbered
options as the reply. The next message is the answer: a number (`2`), with several questions `1a, 2b`, or free text.
It continues the same conversation. No process runs while waiting, and the open question survives a plugin restart.

## Login

The Cursor login expires after 60 days. When a turn fails because of that, the plugin runs `cursor-agent login` itself,
posts the link into the channel, waits up to 15 minutes for the confirmation in the browser and then answers the
message that had failed. The conversation is kept. Nothing happens before a message arrives.
One login counts for all Cursor projects of the user. `/kill` cancels the waiting, `/login` starts a login by hand. Whoever opens the
link decides which Cursor account is used, so keep the channel to trusted people.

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
