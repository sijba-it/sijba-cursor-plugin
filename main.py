#!/usr/bin/env python3
"""Cursor Agent plugin for sijba — standalone, no dependency on
sijba-agent-controller's own code. Runnable on its own (env vars below) or
spawned by the controller as a `kind: git` catalog plugin.

Plugin contract (documented in sijba-agent-controller/README.md):
  - read SIJBA_URL / SIJBA_TOKEN / PROJECT_NAME / WORK_DIR / REGISTRY_FILE
    from the environment
  - self-register exactly one sijba channel over its own WebSocket connection
  - handle /archive and /pause locally: write REGISTRY_FILE's own status
    entry directly (no shared import — see _set_registry_status below) and
    exit with the reserved code (90 archived / 91 paused) *before* the
    process actually stops, so the controller can tell "stopped on
    purpose" apart from "crashed" purely from the exit code
  - handle /log [n] locally from an in-memory ring buffer
  - handle /model [name] locally: persists a per-project override to
    WORK_DIR/.cursor-agent.json, read fresh every turn (see CONFIG_PATH)

Environment variables
----------------------
SIJBA_URL       sijba WebSocket URL (required) — e.g. wss://<account>.sijba.eu
SIJBA_TOKEN     Auth token (required)
PROJECT_NAME    Registry key / trigger word (required) — e.g. "sijba-web"
WORK_DIR        Working directory for Cursor (required)
REGISTRY_FILE   Path to the controller's registry.json (required)
CURSOR_CMD      Cursor CLI command (default: cursor-agent)
CURSOR_ARGS     Extra args for cursor-agent (default: "")
CURSOR_MODEL    Catalog-wide default model passed as --model (default: unset,
                i.e. cursor-agent's own default). Per-project override via
                the in-channel /model [name] command — see CONFIG_PATH below.
"""
from __future__ import annotations

import asyncio
import collections
import fnmatch
import fcntl
import hashlib
import json
import os
import re
import signal
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import websockets

# Exit-code contract with the controller — see sijba-agent-controller/exit_codes.py.
EXIT_ARCHIVED = 90
EXIT_PAUSED = 91

PLUGIN_NAME = "cursor"  # this repo *is* the cursor plugin — no TOOL switch needed

SIJBA_URL = os.environ.get("SIJBA_URL", "")
if not SIJBA_URL:
    print("ERROR: SIJBA_URL environment variable required (e.g. wss://<account>.sijba.eu)", file=sys.stderr)
    sys.exit(1)

SIJBA_TOKEN = os.environ.get("SIJBA_TOKEN", "")
PROJECT_NAME = os.environ.get("PROJECT_NAME", "")
WORK_DIR = Path(os.environ.get("WORK_DIR", ""))
REGISTRY_FILE = os.environ.get("REGISTRY_FILE", "")
CURSOR_CMD = os.environ.get("CURSOR_CMD", "cursor-agent")
CURSOR_ARGS = os.environ.get("CURSOR_ARGS", "").split()
DEFAULT_MODEL = os.environ.get("CURSOR_MODEL", "")

if not SIJBA_TOKEN:
    print("ERROR: SIJBA_TOKEN environment variable required", file=sys.stderr)
    sys.exit(1)
if not PROJECT_NAME:
    print("ERROR: PROJECT_NAME environment variable required", file=sys.stderr)
    sys.exit(1)
if not WORK_DIR.is_dir():
    print(f"ERROR: WORK_DIR {WORK_DIR} does not exist", file=sys.stderr)
    sys.exit(1)
if not REGISTRY_FILE:
    print("ERROR: REGISTRY_FILE environment variable required", file=sys.stderr)
    sys.exit(1)

PLUGIN_ID = f"{PLUGIN_NAME}-{PROJECT_NAME}"
CHANNEL_ID = f"{PLUGIN_NAME}:{PROJECT_NAME}"

# Per-project model override — same shape/rationale as sijba-pi-plugin's
# .pi.json: one cursor-agent project might want a stronger/cheaper model
# than another, so it lives in the project's own WORK_DIR rather than the
# shared catalog entry (an env var can't express "just this one channel").
CONFIG_PATH = WORK_DIR / ".cursor-agent.json"

_LOG_BUFFER: collections.deque[str] = collections.deque(maxlen=200)

# Env vars the spawned cursor-agent subprocess (and anything its own bash
# tool runs) has no legitimate need for. Found live: asyncio's
# create_subprocess_exec inherits the *full* parent environment by default
# when no env= is given — so without this, every cursor-agent turn (and
# any shell command the agent itself decides to run) got a free copy of
# SIJBA_TOKEN, the one shared bearer token that also authorizes sijba
# Core's entire HTTP API (queue/transcript/message/store — not just this
# plugin's own WebSocket). An LLM-driven agent executing arbitrary,
# potentially prompt-injected shell commands must not carry that around.
_AGENT_ENV_STRIP = ("SIJBA_TOKEN", "SIJBA_URL", "REGISTRY_FILE")


def _agent_env() -> dict:
    return {k: v for k, v in os.environ.items() if k not in _AGENT_ENV_STRIP}


def _log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    line = f"{ts} [{PROJECT_NAME}] {msg}"
    _LOG_BUFFER.append(line)
    print(line, flush=True)


def _load_config() -> dict:
    if not CONFIG_PATH.exists():
        return {}
    try:
        return json.loads(CONFIG_PATH.read_text())
    except (json.JSONDecodeError, OSError) as exc:
        _log(f"ignoring unreadable {CONFIG_PATH}: {exc}")
        return {}


def _save_config(cfg: dict) -> None:
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2))


# A turn is cut off when it goes quiet, not for being long: an agent legitimately works for many minutes
# (installing packages, building a model). IDLE = seconds without any output from the CLI, MAX = hard cap
# on one turn. (It used to be a flat 600 s per turn, which ended real work half way.)
IDLE_TIMEOUT = max(30, int(os.environ.get("CURSOR_IDLE_TIMEOUT", "1200") or 1200))
MAX_TURN_SECONDS = max(60, int(os.environ.get("CURSOR_MAX_TURN", "14400") or 14400))
_POLL_SECONDS = 2.0


class _TurnTimeout(Exception):
    pass


# The cursor-agent conversation this project continues. Kept in CONFIG_PATH so a restart of the plugin
# (or a move to another host together with ~/.cursor/chats/<md5 of the path>/<id>) resumes the same
# conversation instead of starting a new one. /reset and a failed resume clear it.
_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
# The unified (grok) CLI starts a background service; when it dies under a running turn the CLI prints
# "This session stopped unexpectedly. Run `grok --resume <id>` to continue it." and exits 1.
_SERVICE_DIED_RE = re.compile(r"stopped unexpectedly|background service (?:died|exited|crashed)", re.IGNORECASE)
_RESUME_ID_RE = re.compile(r"--resume[ =]+([A-Za-z0-9_-]{8,64})")
# "Couldn't create session: session '<id>' is open in another grok process (pid N)": the conversation is fine,
# another process (often an abandoned earlier turn) still holds it. Wait for that process, then try again.
_SESSION_BUSY_RE = re.compile(r"open in another \w+ process \(pid (\d+)\)")
BUSY_WAIT_SECONDS = int(os.environ.get("CURSOR_BUSY_WAIT", "900") or 900)

# The CLI's login expires (after 60 days). `cursor-agent status` still says "logged in" then, so only the failed
# turn itself is a reliable sign.
_AUTH_REQUIRED_RE = re.compile(r"Authentication required|run '[\w-]*agent login'", re.IGNORECASE)
_LOGIN_URL_RE = re.compile(r"https://(?:[\w-]+\.)*cursor\.com/\S*login\S*(?=\s)", re.IGNORECASE)  # (?=\s): complete
LOGIN_TIMEOUT_SECONDS = 900
LOGIN_URL_SECONDS = 30


class CursorLogin:
    """`cursor-agent login`: prints a link and waits until it was confirmed in a browser (no code to paste)."""

    def __init__(self) -> None:
        self.proc: asyncio.subprocess.Process | None = None
        self.running = False
        self.cancelled = False

    def cancel(self) -> bool:
        if not self.running:
            return False
        self.cancelled = True
        if self.proc and self.proc.returncode is None:
            self.proc.kill()
        return True

    async def run(self, on_url) -> str:
        """Returns "" when logged in, else the reason why not. `on_url(url)` is awaited once with the link."""
        self.running, self.cancelled = True, False
        try:
            return await self._login(on_url)
        except OSError as exc:
            return str(exc)
        finally:
            self.running = False

    async def _login(self, on_url) -> str:
        proc = self.proc = await asyncio.create_subprocess_exec(
            CURSOR_CMD, "login",
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            env={**_agent_env(), "NO_OPEN_BROWSER": "1"},
        )
        out, url = "", ""
        deadline = time.monotonic() + LOGIN_URL_SECONDS
        try:
            while True:
                try:
                    chunk = await asyncio.wait_for(proc.stdout.read(4096), max(0.1, deadline - time.monotonic()))
                except asyncio.TimeoutError:
                    return "the link was not confirmed in time" if url else "cursor-agent login printed no link"
                out += chunk.decode(errors="replace")
                m = None if url else _LOGIN_URL_RE.search(out)
                if m:
                    url = m.group(0)
                    deadline = time.monotonic() + LOGIN_TIMEOUT_SECONDS
                    _log("login: link shown, waiting for the confirmation")
                    await on_url(url)
                if not chunk:
                    break
            code = await proc.wait()
            if self.cancelled:
                return "cancelled"
            if code == 0:
                _log("login: logged in")
                return ""
            tail = _LOGIN_URL_RE.sub("<link>", out).strip().splitlines()[-3:]
            return " ".join(tail)[:300] or f"cursor-agent login exited {code}"
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
            self.proc = None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:  # a zombie is as good as gone
        return Path(f"/proc/{pid}/stat").read_text().split(")")[-1].split()[0] != "Z"
    except OSError:
        return True


def saved_session_id() -> str | None:
    sid = _load_config().get("session_id")
    return sid if isinstance(sid, str) and _SESSION_ID_RE.match(sid) else None


def save_session_id(sid: str | None) -> None:
    try:
        cfg = _load_config()
        if sid:
            cfg["session_id"] = sid
        else:
            cfg.pop("session_id", None)
        _save_config(cfg)
    except OSError as exc:
        _log(f"could not save session id to {CONFIG_PATH}: {exc}")


def _cursor_chats_dir() -> Path:
    digest = hashlib.md5(str(WORK_DIR.resolve()).encode()).hexdigest()
    return Path.home() / ".cursor" / "chats" / digest


def _format_title(text: str) -> str:
    text = " ".join((text or "").split())
    if not text:
        return ""
    if len(text) > 72:
        return text[:69] + "…"
    return text


def _short_session_id(sid: str) -> str:
    sid = sid.strip()
    return sid if len(sid) <= 12 else sid[:8] + "…"


def _format_age(updated_at_ms: int) -> str:
    try:
        age_s = max(0, time.time() - updated_at_ms / 1000.0)
    except (TypeError, ValueError, OverflowError):
        return "?"
    if age_s < 90:
        return f"{int(age_s)}s ago"
    if age_s < 7200:
        return f"{int(age_s / 60)}m ago"
    if age_s < 172800:
        return f"{int(age_s / 3600)}h ago"
    return f"{int(age_s / 86400)}d ago"


def _cursor_user_text(obj: dict) -> str:
    content = obj.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            (p.get("text") or "") if isinstance(p, dict) else str(p) for p in content
        )
    return ""


def _cursor_title_from_store(store_db: Path) -> str:
    if not store_db.is_file():
        return ""
    try:
        con = sqlite3.connect(f"file:{store_db}?mode=ro", uri=True)
        for _, data in con.execute("SELECT id, data FROM blobs ORDER BY rowid"):
            try:
                obj = json.loads(data)
            except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
                continue
            if obj.get("role") != "user":
                continue
            text = _cursor_user_text(obj)
            if not text.strip() or "<user_info>" in text:
                continue
            return _format_title(text)
        row = con.execute("SELECT value FROM meta WHERE key='0'").fetchone()
        con.close()
        if row and row[0]:
            meta = json.loads(bytes.fromhex(row[0]).decode())
            name = (meta.get("name") or "").strip()
            if name and name.lower() != "new agent":
                return _format_title(name)
    except (sqlite3.Error, OSError, ValueError, UnicodeDecodeError) as exc:
        _log(f"store.db read failed ({store_db.name}): {exc}")
    return ""


def list_sessions_for_work_dir() -> list[dict]:
    """Cursor chat sessions for this WORK_DIR, newest first."""
    chat_root = _cursor_chats_dir()
    work = str(WORK_DIR.resolve())
    by_id: dict[str, dict] = {}
    if chat_root.is_dir():
        for child in chat_root.iterdir():
            if not child.is_dir() or not _SESSION_ID_RE.match(child.name):
                continue
            meta_path = child / "meta.json"
            updated_ms = 0
            if meta_path.is_file():
                try:
                    meta = json.loads(meta_path.read_text())
                    cwd = meta.get("cwd")
                    if cwd:
                        try:
                            if Path(cwd).resolve() != WORK_DIR.resolve():
                                continue
                        except OSError:
                            if cwd != work:
                                continue
                    updated_ms = int(meta.get("updatedAtMs") or meta.get("createdAtMs") or 0)
                except (json.JSONDecodeError, OSError, ValueError, TypeError):
                    pass
            if not updated_ms:
                try:
                    updated_ms = int(child.stat().st_mtime * 1000)
                except OSError:
                    updated_ms = 0
            by_id[child.name] = {
                "session_id": child.name,
                "title": _cursor_title_from_store(child / "store.db"),
                "updated_at_ms": updated_ms,
            }
    current = saved_session_id()
    if current and current not in by_id:
        by_id[current] = {"session_id": current, "title": "", "updated_at_ms": int(time.time() * 1000)}
    return sorted(by_id.values(), key=lambda s: s["updated_at_ms"], reverse=True)


def _find_session_by_arg(arg: str, sessions: list[dict]) -> str | None:
    arg = arg.strip()
    if _SESSION_ID_RE.match(arg):
        for s in sessions:
            if s["session_id"] == arg:
                return s["session_id"]
        return arg
    low = arg.lower()
    for s in sessions:
        sid = s["session_id"]
        if sid.lower().startswith(low) or low in sid.lower():
            return sid
    return None


def _session_list_text(sessions: list[dict], current: str | None) -> str:
    if not sessions:
        if current:
            return (
                f"No sessions on disk under {_cursor_chats_dir()}.\n"
                f"Current: `{_short_session_id(current)}` (kept in {CONFIG_PATH.name})."
            )
        return "No session yet — the next message starts one."
    lines = ["Sessions for this project (newest first):"]
    for i, s in enumerate(sessions, start=1):
        mark = "*" if s["session_id"] == current else " "
        line = f"{mark}{i}. `{_short_session_id(s['session_id'])}` · {_format_age(s['updated_at_ms'])}"
        if s.get("title"):
            line += f" — {s['title']}"
        lines.append(line)
    if current and not any(s["session_id"] == current for s in sessions):
        lines.append(f"\nCurrent (not in list): `{_short_session_id(current)}`")
    lines.append("\nPick: /session <n> or /session <id>. * = current.")
    return "\n".join(lines)


def current_model() -> str:
    """Empty string means "no --model flag" — cursor-agent picks its own
    default (whatever the account's normally-selected model is), same as
    today's behavior for every project that never sets one."""
    return _load_config().get("model") or DEFAULT_MODEL


_MODEL_CACHE: tuple[float, list[tuple[str, str]]] | None = None


async def available_models() -> list[tuple[str, str]] | None:
    """(id, name) pairs from `cursor-agent --list-models` — what this account
    can use right now. Cached for an hour; None if the list can't be read."""
    global _MODEL_CACHE
    if _MODEL_CACHE and time.monotonic() - _MODEL_CACHE[0] < 3600:
        return _MODEL_CACHE[1]
    try:
        proc = await asyncio.create_subprocess_exec(
            CURSOR_CMD, "--list-models", stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, env=_agent_env(),
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=60)
    except (asyncio.TimeoutError, OSError) as exc:
        _log(f"model list unavailable: {exc!r}")
        return None
    models = []
    for line in out.decode(errors="replace").replace("\u200b", "").splitlines():
        model_id, sep, name = line.partition(" - ")
        if sep and model_id.strip() and " " not in model_id.strip():
            name = " ".join(name.split()).removesuffix(" (current)")
            models.append((model_id.strip(), name))
    if not models:
        return None
    _MODEL_CACHE = (time.monotonic(), models)
    return models


_VARIANT_TOKENS = {"low", "medium", "high", "xhigh", "max", "fast", "thinking"}


def _family(model_id: str) -> str:
    """claude-opus-5-thinking-high-fast -> claude-opus-5: the list has one entry
    per effort/speed variant, far too many to show one by one."""
    tokens = model_id.split("-")
    while len(tokens) > 1 and tokens[-1] in _VARIANT_TOKENS:
        tokens.pop()
    return "-".join(tokens)


def _model_list(models: list[tuple[str, str]], current: str) -> str:
    current = current or "auto"
    if len(models) <= 30:
        return "Available:\n" + "\n".join(
            f"  {mid} — {name}{' ←' if mid == current else ''}" for mid, name in models)
    families: dict[str, int] = {}
    for mid, _ in models:
        families[_family(mid)] = families.get(_family(mid), 0) + 1
    lines = [f"  {fam}" + (f" ({n} variants)" if n > 1 else "") + (" ←" if fam == _family(current) else "")
             for fam, n in families.items()]
    return (f"{len(models)} models in {len(families)} families:\n" + "\n".join(lines)
            + "\n\nSee the variants with /model <text> or a pattern, e.g. /model sonnet or /model claude-opus-5-5*.")


def _set_registry_status(name: str, status: str) -> None:
    """Read-modify-write REGISTRY_FILE directly — same JSON shape as
    sijba-agent-controller/registry.py, but no import of it: this repo has
    to stand on its own, same as any other git-sourced plugin would."""
    path = Path(REGISTRY_FILE)
    with open(path, "r+") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            raw = f.read().strip()
            data = json.loads(raw) if raw else {"roots": [], "projects": {}}
            data.setdefault("projects", {}).setdefault(name, {})["status"] = status
            data["projects"][name]["status_changed_at"] = time.time()
            tmp = path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data, indent=2, sort_keys=True))
            os.replace(tmp, path)
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


# ---------------------------------------------------------------------------
# Cursor backend (one-shot `cursor-agent -p --resume` per turn, streamed)
# ---------------------------------------------------------------------------

def _fmt_tokens(n: int) -> str:
    return f"{n / 1000:.1f}k" if n >= 1000 else str(n)


# Chat bubbles aren't the place for a raw multi-KB/MB blob (a tool result
# embedding a big file read, a huge diff, ...) — cap what actually reaches
# sijba, independent of how large the underlying event was.
MAX_CHARS_TO_UI = 8000


def _truncate(text: str, limit: int = MAX_CHARS_TO_UI) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + f"\n…[truncated, {len(text) - limit} more chars]"


async def _iter_json_lines(stream: asyncio.StreamReader):
    """Yield complete newline-delimited lines with no hard size limit.

    `StreamReader.readline()` has a fixed buffer limit (64KiB by default)
    and *raises* LimitOverrunError if a single line exceeds it before the
    separator is found — which happened live: a JSON-lines event with a
    large embedded file/diff blew past that, and the exception replaced
    the whole in-progress reply with an error instead of just being one
    long event. Read raw chunks and split on our own unbounded buffer
    instead — a huge line just accumulates in memory (bounded only by
    what's actually available, not an arbitrary fixed ceiling) rather than
    blowing up the read.
    """
    buf = bytearray()
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            if buf:
                yield bytes(buf)
            return
        buf.extend(chunk)
        while True:
            idx = buf.find(b"\n")
            if idx < 0:
                break
            yield bytes(buf[:idx])
            del buf[: idx + 1]


def _http_base() -> str:
    return SIJBA_URL.replace("wss://", "https://").replace("ws://", "http://")


def _download_attachment(url: str, token: str, dest: Path) -> None:
    # Explicit User-Agent required: urllib's default ("Python-urllib/x.y")
    # gets a 403 from the WAF in front of sijba before the request ever
    # reaches Core's own auth check — verified live (curl with the same
    # bearer token but its own UA reaches the app fine and gets a normal
    # 401/404; the bare Python UA gets 403 regardless of the header).
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {token}", "User-Agent": "sijba-cursor-plugin/1.0"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        dest.write_bytes(resp.read())


async def _fetch_attachments(attachments: list, work_dir: Path) -> list[str]:
    """Download attachments from Core into work_dir/sijba-uploads — Cursor's
    plugin process runs on its own host, no filesystem shared with Core, so
    the file has to be pulled over HTTP before cursor-agent can see it."""
    if not attachments:
        return []
    dest_dir = work_dir / "sijba-uploads"
    dest_dir.mkdir(exist_ok=True)
    fetched = []
    for att in attachments:
        filename = Path(att.get("filename") or "file").name
        dest = dest_dir / filename
        url = f"{_http_base()}/api/upload/{att['id']}"
        try:
            await asyncio.to_thread(_download_attachment, url, SIJBA_TOKEN, dest)
            fetched.append(f"sijba-uploads/{filename}")
            _log(f"downloaded attachment: {filename}")
        except (urllib.error.URLError, OSError, KeyError) as exc:
            _log(f"attachment download failed ({filename}): {exc}")
    return fetched


# ---- images the agent wants to show: it marks them, we upload them and attach them to the reply ----
#
# Two explicit markers (nothing is guessed from the file system):
#   ```sijba-attach            one image path per line
#   path/to/image.png
#   ```
#   ![caption](path/to/image.png)        markdown image with a local path
# The files are uploaded to Core (/api/upload); only an id travels with the reply, the app fetches the
# image itself when it needs it.

IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}  # no svg: the app cannot show it inline
MAX_IMAGES_PER_REPLY = 6
MAX_IMAGE_BYTES = 20 * 1024 * 1024  # Core refuses uploads over 25 MB
_ATTACH_BLOCK_RE = re.compile(r"```sijba-attach[ \t]*\n(.*?)\n?```[ \t]*\n?", re.DOTALL)
_MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
SESSION_HINT = (
    "[sijba] To show the user an image, put its path (inside the project folder) in a block:\n"
    "```sijba-attach\npath/to/image.png\n```\n"
    "or use a markdown image with a local path. Do not paste image data.\n\n"
)


def _resolve_image(raw: str, work_dir: Path) -> Path | None:
    """The file `raw` names, if it is an image inside work_dir (symlinks resolved) and small enough."""
    raw = raw.strip().strip("'\"")
    if not raw or "://" in raw:
        return None
    root = work_dir.resolve()
    cand = Path(os.path.expanduser(raw))
    try:
        real = (cand if cand.is_absolute() else root / cand).resolve()
        if (real.suffix.lower() in IMAGE_EXTS and real.is_file() and root in real.parents
                and 0 < real.stat().st_size <= MAX_IMAGE_BYTES):
            return real
    except (OSError, ValueError):
        pass
    return None


_CODE_RE = re.compile(r"(```.*?```|`[^`\n]*`)", re.DOTALL)


def _extract_images(text: str, work_dir: Path) -> tuple[str, list[Path]]:
    """(text without the sijba-attach blocks and the attached markdown images, the images to upload).

    Markdown images inside code (a fenced block or `inline code`) are examples the agent is *showing*,
    not images it wants to send, so they are left alone."""
    raw: list[str] = []
    for m in _ATTACH_BLOCK_RE.finditer(text or ""):
        raw += [ln for ln in m.group(1).splitlines() if ln.strip()]
    text = _ATTACH_BLOCK_RE.sub("", text or "")
    seen: dict[Path, None] = {}
    for r in raw:
        p = _resolve_image(r, work_dir)
        if p:
            seen.setdefault(p)

    def _md(m: re.Match) -> str:  # a markdown image that became an attachment leaves the text
        p = _resolve_image(m.group(1), work_dir)
        if p:
            seen.setdefault(p)
            return ""
        return m.group(0)

    parts = _CODE_RE.split(text)  # odd entries are the code segments
    text = "".join(part if i % 2 else _MD_IMAGE_RE.sub(_md, part) for i, part in enumerate(parts))
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text, list(seen)[:MAX_IMAGES_PER_REPLY]


def _upload_image(path: Path) -> dict:
    """POST the file to Core's /api/upload (multipart, stdlib only). Returns Core's JSON."""
    import mimetypes
    import uuid
    boundary = uuid.uuid4().hex
    name = re.sub(r'["\r\n]', "_", path.name)
    ctype = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{name}"\r\n'
            f"Content-Type: {ctype}\r\n\r\n").encode() + path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        f"{_http_base()}/api/upload", data=body, method="POST",
        headers={"Authorization": f"Bearer {SIJBA_TOKEN}", "User-Agent": "sijba-cursor-plugin/1.0",
                 "Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


async def _upload_images(paths: list[Path]) -> list[dict]:
    attachments = []
    for path in paths:
        try:
            res = await asyncio.to_thread(_upload_image, path)
            attachments.append({"id": res["id"]})
            _log(f"image attached: {path.name} ({res.get('size')} bytes)")
        except (urllib.error.URLError, OSError, KeyError, ValueError) as exc:
            _log(f"image upload failed ({path.name}): {exc}")
    return attachments


_INJECT_BLOCK_RE = re.compile(r"```sijba-inject ([^\n]+)\n(.*?)\n```", re.DOTALL)


def _extract_inject_blocks(text: str) -> list[tuple[str, str]]:
    """Find ` ```sijba-inject <channel_id>\\n...\\n``` ` blocks in a
    *complete* reply (never partial/streamed text — a marker split across
    two text_delta chunks would just fail to match, which is fine, but
    matching on partial content risks matching a half-written block that
    later turns out different once the model finishes). Deliberately does
    NOT strip the block from the text it was found in — the human should
    see what their agent asked to forward and where, not have it vanish
    into a hidden side channel."""
    return [(target.strip(), content.strip()) for target, content in _INJECT_BLOCK_RE.findall(text)]


def _describe_tool_call(tool_call: dict) -> str:
    for key, val in tool_call.items():
        if not key.endswith("ToolCall") or not isinstance(val, dict):
            continue
        label = key[: -len("ToolCall")]
        args = val.get("args", {})
        detail = (
            args.get("command") or args.get("path")
            or args.get("globPattern") or args.get("query") or args.get("description")
        )
        return f"{label}: {detail}" if detail else label
    return "tool"


def _function_call(tool_call: dict) -> tuple[str | None, dict]:
    """The grok-based CLI reports many tools as {"function": {"name", "arguments": "<json>"}}."""
    f = tool_call.get("function")
    if not isinstance(f, dict):
        return None, {}
    try:
        args = json.loads(f.get("arguments") or "{}")
    except ValueError:
        args = {}
    return (f.get("name") or "tool"), (args if isinstance(args, dict) else {})


def _describe_function(name: str, args: dict) -> str:
    detail = next((str(args[k]) for k in ("file_path", "path", "command", "query", "pattern", "url",
                                          "description", "glob_pattern") if args.get(k)), "")
    detail = " ".join(detail.split())[:100]
    return f"{name}: {detail}" if detail else name


def _todo_progress(todos: dict, args: dict) -> str | None:
    """Keep the agent's task list (merge=true sends only the changed items) and say where it is."""
    items = args.get("todos")
    if not isinstance(items, list):
        return None
    if not args.get("merge"):
        todos.clear()
    for it in items:
        if isinstance(it, dict) and it.get("id") is not None:
            todos.setdefault(str(it["id"]), {}).update({k: it[k] for k in ("content", "status") if k in it})
    total = len(todos)
    done = sum(1 for t in todos.values() if t.get("status") == "completed")
    active = [str(t.get("content", "")) for t in todos.values() if t.get("status") == "in_progress"]
    if active:
        return f"todo {done}/{total} ▶ {' · '.join(active)[:140]}"
    return f"todo {done}/{total}" + (" ✓ all done" if total and done == total else "")

# ---- questions of the agent: shown as a normal chat message, answered by the user's next message ----

def _norm_questions(raw) -> list[dict]:
    """The questions of a question tool call as [{"q", "multi", "options": [[label, description], ...]}]."""
    out = []
    for q in raw if isinstance(raw, list) else []:
        if not isinstance(q, dict):
            continue
        text = str(q.get("prompt") or q.get("question") or "").strip()
        options = [[str(o.get("label") or o.get("id") or "").strip(), str(o.get("description") or "").strip()]
                   for o in q.get("options") or [] if isinstance(o, dict)]
        if text:
            out.append({"q": text, "multi": bool(q.get("allowMultiple") or q.get("multiSelect")), "options": options[:26]})
    return out


def _format_questions(questions: list[dict]) -> str:
    several = len(questions) > 1
    blocks = []
    for n, q in enumerate(questions, 1):
        lines = [f"❓ **{f'{n}. ' if several else ''}{q['q']}**" + (" (several possible)" if q["multi"] else "")]
        for i, (label, desc) in enumerate(q["options"]):
            key = f"**{n}{chr(97 + i)}**" if several else f"**{i + 1}**"
            lines.append(f"- {key} {label}" + (f" – {desc}" if desc and desc != label else ""))
        blocks.append("\n".join(lines))
    if any(q["options"] for q in questions):
        blocks.append("_Reply with " + ("e.g. `1a, 2b`" if several else "the number") + " or in your own words._")
    return "\n\n".join(blocks)


def _picked_options(questions: list[dict], text: str) -> list[str] | None:
    """The labels a short reply like "2" or "1a, 2bc" stands for, one entry per question; None if it is free text."""
    text = text.strip().lower().rstrip(".)")
    picks: dict[int, list[int]] = {}
    if len(questions) == 1:
        if not re.fullmatch(r"\d+(?:[\s,;+]+\d+)*", text):
            return None
        picks[0] = [int(n) - 1 for n in re.findall(r"\d+", text)]
    else:
        if not re.fullmatch(r"\d+\s?[a-z]+(?:[\s,;+]+\d+\s?[a-z]+)*", text):
            return None
        for n, letters in re.findall(r"(\d+)\s?([a-z]+)", text):
            picks.setdefault(int(n) - 1, []).extend(ord(c) - 97 for c in letters)
    out = ["(not answered)"] * len(questions)
    for n, chosen in picks.items():
        if not 0 <= n < len(questions) or (len(chosen) > 1 and not questions[n]["multi"]):
            return None
        options = questions[n]["options"]
        if any(not 0 <= c < len(options) for c in chosen):
            return None
        out[n] = ", ".join(options[c][0] for c in chosen)
    return out


def _answer_prompt(questions: list[dict], text: str) -> str:
    """What the agent gets to read when the user replied `text` to its questions."""
    picked = _picked_options(questions, text)
    if picked is None:
        asked = " / ".join(q["q"] for q in questions)
        return f"{text}\n\n(This is my reply to the question you asked me: {asked} - do not ask it again.)"
    lines = "\n".join(f"- {q['q']} → {a}" for q, a in zip(questions, picked))
    return (f"You asked me with your question tool, here are my answers:\n{lines}\n\n"
            "The questions are settled, do not ask them again. Continue with what comes after them and do not repeat "
            "finished steps.")


# In headless mode the CLI rejects the agent's question itself within milliseconds ("Questions skipped by the user") and
# the agent goes on guessing. So the turn is stopped there, and the user's answer resumes the conversation. Tool calls of
# the same step may be announced a moment after the question and are allowed to finish first.
_ASK_SETTLE_SECONDS = 0.7


def saved_questions() -> list[dict]:
    q = _load_config().get("question")
    return q if isinstance(q, list) else []


def save_questions(questions: list[dict]) -> None:
    try:
        cfg = _load_config()
        if questions:
            cfg["question"] = questions
        elif cfg.pop("question", None) is None:
            return
        _save_config(cfg)
    except OSError as exc:
        _log(f"could not save the open question to {CONFIG_PATH}: {exc}")


class CursorSession:
    """One sijba channel's ongoing Cursor conversation.

    `cursor-agent -p` has no long-lived process to attach to — instead each
    turn is a fresh invocation chained via `--resume <cursor_session_id>`,
    which cursor-agent resolves server-side to the full prior conversation.
    """

    def __init__(self, work_dir: Path):
        self.work_dir = work_dir
        self.cursor_session_id: str | None = saved_session_id()
        self.current_proc: asyncio.subprocess.Process | None = None

    async def start(self):
        if self.cursor_session_id:
            _log(f"Cursor session ready (conversation mode) - resuming saved session {self.cursor_session_id}")
        else:
            _log("Cursor session ready (conversation mode)")

    async def reset(self) -> str | None:
        """Drop the remembered cursor-agent session id — the next turn omits
        --resume, so cursor-agent starts a brand-new conversation instead of
        continuing the old one."""
        parked = self.cursor_session_id
        self.cursor_session_id = None
        try:
            cfg = _load_config()
            if parked:
                cfg["parked_session_id"] = parked
            cfg.pop("session_id", None)
            _save_config(cfg)
        except OSError as exc:
            _log(f"could not save reset state: {exc}")
        save_questions([])
        _log(f"Cursor session reset (parked={parked})")
        return parked

    def set_session(self, session_id: str) -> None:
        self.cursor_session_id = session_id
        save_session_id(session_id)
        save_questions([])  # an open question belongs to the other conversation

    async def kill(self) -> bool:
        """Abort whatever turn is currently running, then reset — same
        effect as /reset, plus actually terminating a still-running
        cursor-agent invocation instead of waiting it out. Returns whether
        anything was actually running to kill."""
        proc = self.current_proc
        killed = bool(proc and proc.returncode is None)
        if killed:
            proc.kill()
        await self.reset()
        return killed

    async def send(self, text: str, request_id: int, on_chunk=None) -> dict:
        """One turn. If the CLI's background service dies under it ("This session stopped unexpectedly"),
        the turn is tried once more, resuming the very session the error names - nothing was lost."""
        result = await self._send_once(text, request_id, on_chunk, first_attempt=True)
        if result.pop("_retry", False):
            _log("cursor-agent could not run the turn (background service died / session busy) - retrying once")
            result = await self._send_once(text, request_id, on_chunk, first_attempt=False)
        result.pop("_retry", None)
        return result

    async def _send_once(self, text: str, request_id: int, on_chunk=None, first_attempt: bool = True) -> dict:
        cmd = [CURSOR_CMD, "-p", "--force", "--output-format", "stream-json", "--stream-partial-output"]
        if self.cursor_session_id:
            cmd += ["--resume", self.cursor_session_id]
        model = current_model()
        if model:
            cmd += ["--model", model]
        if not self.cursor_session_id:  # a fresh conversation: tell the agent how to show an image
            text = SESSION_HINT + text
        cmd += CURSOR_ARGS + [text]

        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=self.work_dir,
                env=_agent_env(),
            )
            self.current_proc = proc
            final_text = ""
            model = "?"
            usage: dict = {}
            stderr_buf = bytearray()
            last_output = time.monotonic()  # any sign of life from the CLI

            think_buf: list[str] = []   # reasoning of the grok-based CLI, shown as one short line per block
            msg_text = ""               # text streamed so far for the current assistant message
            todos: dict = {}            # the agent's task list, to show which step is in progress
            said = ""                   # everything the agent wrote in this turn
            questions: list[dict] = []  # what the agent asked the user in this turn
            asked_at = 0.0
            open_calls: set[str] = set()
            sid_seen = ""

            async def _pump_stdout() -> None:
                nonlocal final_text, model, usage, last_output, msg_text, said, asked_at, sid_seen
                async for line in _iter_json_lines(proc.stdout):
                    last_output = time.monotonic()
                    try:
                        event = json.loads(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    etype = event.get("type")
                    sid_seen = event.get("session_id") or sid_seen
                    if etype == "tool_call" and event.get("call_id"):
                        (open_calls.add if event.get("subtype") == "started" else open_calls.discard)(event["call_id"])
                    if etype == "interaction_query" and event.get("subtype") == "request":
                        ask = (event.get("query") or {}).get("askQuestionInteractionQuery") or {}
                        new = _norm_questions((ask.get("args") or {}).get("questions"))
                        if new:
                            questions.extend(new)
                            asked_at = time.monotonic()
                        continue
                    if questions and etype in ("assistant", "thinking"):
                        continue  # guesses made without the answer
                    if etype == "system" and event.get("subtype") == "init":
                        model = event.get("model", model)
                    elif etype == "assistant":
                        is_delta = "timestamp_ms" in event and "model_call_id" not in event
                        if not is_delta:
                            continue
                        for part in event.get("message", {}).get("content", []):
                            delta = part.get("text", "")
                            if not delta:
                                continue
                            if msg_text and delta.strip() == msg_text.strip():
                                msg_text = ""   # the complete message again after its pieces (grok-based CLI)
                                continue
                            msg_text += delta
                            said += delta
                            if on_chunk:
                                await on_chunk(_truncate(delta))
                    elif etype == "thinking":
                        if event.get("subtype") == "delta":
                            think_buf.append(event.get("text", ""))
                        elif event.get("subtype") == "completed":
                            thought = " ".join("".join(think_buf).split())
                            think_buf.clear()
                            if thought and on_chunk:
                                await on_chunk(f"\n_[thinking: {thought[:240]}{'…' if len(thought) > 240 else ''}]_\n")
                    elif etype == "tool_call" and event.get("subtype") == "started":
                        msg_text = ""
                        said = said.rstrip() + "\n\n" if said.strip() else ""
                        tool_call = event.get("tool_call") or {}
                        if "askQuestionToolCall" in tool_call:
                            continue
                        fname, fargs = _function_call(tool_call)
                        if fname == "todo_write":
                            note = _todo_progress(todos, fargs)
                        elif fname == "search_tool":
                            note = None  # tool discovery, nothing the user needs to see
                        elif fname:
                            note = _describe_function(fname, fargs)
                        else:
                            note = _describe_tool_call(tool_call)
                        if note and on_chunk:
                            await on_chunk(f"\n_[{note}]_\n")
                    elif etype == "result":
                        final_text = _truncate(event.get("result", ""))
                        usage = event.get("usage") or {}
                        sid = event.get("session_id")
                        if sid and sid != self.cursor_session_id:
                            self.cursor_session_id = sid
                            save_session_id(sid)

            async def _pump_stderr() -> None:
                while True:
                    nonlocal last_output
                    chunk = await proc.stderr.read(4096)
                    if not chunk:
                        break
                    last_output = time.monotonic()
                    stderr_buf.extend(chunk)

            pump = asyncio.ensure_future(asyncio.gather(_pump_stdout(), _pump_stderr()))
            started = time.monotonic()
            why = ""
            while True:
                done, _ = await asyncio.wait({pump}, timeout=0.2)
                if done:
                    pump.result()
                    break
                now = time.monotonic()
                if questions and not open_calls and now - asked_at >= _ASK_SETTLE_SECONDS:
                    proc.kill()  # nothing else is running: stop here, the answer resumes the conversation
                    pump.cancel()
                    await asyncio.gather(pump, return_exceptions=True)
                    break
                if now - last_output > IDLE_TIMEOUT:
                    why = f"no output for {IDLE_TIMEOUT}s"
                    break
                if now - started > MAX_TURN_SECONDS:
                    why = f"turn longer than {MAX_TURN_SECONDS}s"
                    break
            if why:
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)  # collect the cancellation, no stray warning
                raise _TurnTimeout(why)
            await proc.wait()

            stderr_text = bytes(stderr_buf).decode(errors="replace").strip()
            if stderr_text:
                _log(f"stderr: {stderr_text}")
            _log(
                f"usage model={model} in={_fmt_tokens(usage.get('inputTokens', 0))} "
                f"cached={_fmt_tokens(usage.get('cacheReadTokens', 0))} out={_fmt_tokens(usage.get('outputTokens', 0))}"
            )

            if questions:
                if sid_seen and sid_seen != self.cursor_session_id:
                    self.cursor_session_id = sid_seen
                    save_session_id(sid_seen)
                save_questions(questions)
                _log(f"the agent asked {len(questions)} question(s) - waiting for the user's answer")
                return {"text": _truncate(f"{said.strip()}\n\n{_format_questions(questions)}".strip()),
                        "request_id": request_id, "model": model, "usage": usage}

            # cursor-agent failed (quota, crash, broken
            # --resume, ...): it exits non-zero and emits no `result`, so
            # `final_text` stays empty. Surface the real error to the channel
            # instead of a mystifying "(no output)", and drop the session id so
            # the next turn starts clean rather than re-resuming a bad state.
            if proc.returncode != 0 and not final_text:
                if _AUTH_REQUIRED_RE.search(stderr_text):
                    # nothing wrong with the conversation: keep it, the caller logs in and repeats the turn
                    _log("Cursor is not logged in - conversation kept")
                    return {"_auth": True, "text": "Error: Cursor is not logged in. Send /login for a login link.",
                            "request_id": request_id}
                busy = _SESSION_BUSY_RE.search(stderr_text)
                if busy:
                    pid = int(busy.group(1))
                    if first_attempt:
                        _log(f"session is open in another process (pid {pid}) - waiting for it")
                        if on_chunk:
                            await on_chunk(f"\n_[the conversation is still open in another process (pid {pid}) - waiting for it]_\n")
                        waited = 0
                        while _pid_alive(pid) and waited < BUSY_WAIT_SECONDS:
                            await asyncio.sleep(2)
                            waited += 2
                        return {"_retry": True, "text": "", "request_id": request_id, "model": model}
                    # still busy after waiting: report it, but keep the conversation
                    return {"text": f"Error: the conversation is still open in another process (pid {pid}). "
                                    f"Close it (kill {pid}) and send the message again - nothing was lost.",
                            "request_id": request_id, "model": model}
                if first_attempt and _SERVICE_DIED_RE.search(stderr_text):
                    # The CLI says which session to resume; keep it instead of throwing the context away.
                    m = _RESUME_ID_RE.search(stderr_text)
                    if m:
                        self.cursor_session_id = m.group(1)
                        save_session_id(m.group(1))
                    _log(f"invocation failed (exit {proc.returncode}): {stderr_text.splitlines()[-1][:200] if stderr_text else ''}")
                    return {"_retry": True, "text": "", "request_id": request_id, "model": model}
                self.cursor_session_id = None
                save_session_id(None)
                detail = stderr_text or f"exited {proc.returncode}, no output"
                _log(f"invocation failed (exit {proc.returncode}) — session reset")
                return {
                    "text": f"Error: cursor-agent failed — {_truncate(detail, 800)}",
                    "request_id": request_id,
                    "model": model,
                }

            return {"text": final_text or "(no output)", "request_id": request_id, "model": model, "usage": usage}
        except asyncio.CancelledError:
            if proc and proc.returncode is None:
                proc.kill()  # never leave an orphan holding the session open
            pending_pump = locals().get("pump")
            if pending_pump is not None:
                pending_pump.cancel()
                await asyncio.gather(pending_pump, return_exceptions=True)
            raise
        except (_TurnTimeout, asyncio.TimeoutError) as exc:
            if proc and proc.returncode is None:
                proc.kill()
            _log(f"turn stopped: {exc or 'timeout'}")
            return {"text": f"Error: Cursor timeout ({exc or 'timeout'}) - the conversation is kept, send a message to continue",
                    "request_id": request_id}
        except Exception as exc:
            if proc and proc.returncode is None:
                proc.kill()
            return {"text": f"Error: {exc}", "request_id": request_id}
        finally:
            self.current_proc = None

    async def close(self):
        _log("Cursor session closed")


# ---------------------------------------------------------------------------
# sijba plugin protocol (single project channel, self-registered)
# ---------------------------------------------------------------------------

def _strip_trigger(text: str) -> str:
    for trigger in (PROJECT_NAME, CHANNEL_ID):
        if text.lower().startswith(trigger.lower()):
            return text[len(trigger):].strip()
    return text.strip()


def _is_kill_command(text: str) -> bool:
    stripped = _strip_trigger(text)
    if not stripped.startswith("/"):
        return False
    cmd, _, _ = stripped[1:].partition(" ")
    return cmd.lower().strip() == "kill"


def _project_description() -> str:
    """The channel hint: what this project is about. sijba's router tells
    channels apart by it, so it has to be specific to the project — generic
    plugin text would read the same on every channel. The controller's
    per-project description (PROJECT_DESCRIPTION, `describe` command) wins,
    else the first paragraph of the project's README.md, else just the
    project name. Not CLAUDE.md / AGENTS.md: those are instructions to the
    agent (personas, internal URLs), not a description of the project."""
    desc = os.environ.get("PROJECT_DESCRIPTION", "").strip()
    if desc:
        return desc
    for name in ("README.md",):
        try:
            text = (WORK_DIR / name).read_text(errors="replace")
        except OSError:
            continue
        para: list[str] = []
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith(("#", "![", "[![", "<", "---", "```", "|", ">")):
                if para:
                    break
                continue
            para.append(line)
        if para:
            text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", " ".join(para))   # [text](url) -> text
            text = re.sub(r"[*_`]", "", text).strip()
            if text:
                return text[:300] + ("…" if len(text) > 300 else "")
    return f"Project {PROJECT_NAME}"


class PluginClient:
    def __init__(self):
        self.ws = None
        self.session = CursorSession(WORK_DIR)
        self.session_started = False
        self.shutdown_event = asyncio.Event()
        self.exit_code = 0
        self._reconnect_backoff = 5
        self._request_id = 0
        # Keep the WS read loop free to answer pings while a turn runs —
        # blocking `await handle_message` caused keepalive timeouts and
        # dropped follow-up messages when the socket then died.
        self._msg_queue: asyncio.Queue = asyncio.Queue()
        self._worker_task: asyncio.Task | None = None
        self._epoch = 0  # counts connections: a turn that spans a reconnect answers with a post (see below)
        # envelope_id -> Event (set when the turn finishes). Lets a Core
        # redelivery wait for the in-flight turn instead of double-running.
        self._inflight: dict[str, asyncio.Event] = {}
        # envelope_id -> final reply text (resend on redelivery, no re-run).
        self._completed_replies: dict[str, str] = {}
        self._login = CursorLogin()
        self._session_list: list[dict] = []

    async def _login_flow(self, channel_id: str) -> str:
        """Log Cursor in: put the link into the chat, wait for the confirmation. "" = logged in, else the reason.
        The link goes out as a post: a reply would close the message that is still to be answered."""
        async def _show(url: str) -> None:
            await self._post_answer(channel_id, "🔑 Cursor needs to log in. Open this link and confirm with your Cursor "
                                                f"account - I continue by myself afterwards:\n{url}")
        return await self._login.run(_show)

    async def connect(self):
        ws_url = SIJBA_URL.replace("https://", "wss://").replace("http://", "ws://")
        ws_url = f"{ws_url}/api/plugin/ws"
        _log(f"Connecting to {ws_url} as {PLUGIN_ID}")
        # Generous ping_timeout: long agent turns + proxies that delay
        # protocol pongs. App-level JSON ping/pong is handled in message_loop.
        self.ws = await websockets.connect(
            ws_url, ping_interval=30, ping_timeout=60, close_timeout=5,
            additional_headers={"Authorization": f"Bearer {SIJBA_TOKEN}"},
        )
        _log("Connected!")
        self._epoch += 1

        await self.ws.send(json.dumps({
            "type": "register",
            "plugin_id": PLUGIN_ID,
            "capabilities": ["conversation", "tools", "files", "code", "agent"],
            "channels": {
                CHANNEL_ID: {
                    "label": f"Cursor: {PROJECT_NAME}",
                    "hint": _project_description(),
                    # Core only routes message text on an explicit @mention, so
                    # a bare project name cannot hijack a sentence that merely
                    # starts with that word.
                    "triggers": [f"@{PROJECT_NAME}", f"@{CHANNEL_ID}"],
                    "capabilities": ["code", "analysis", "debugging", "files", "terminal", "refactor", "test"],
                    "metadata": {"plugin": PLUGIN_NAME, "project": PROJECT_NAME, "working_dir": str(WORK_DIR)},
                }
            },
        }))
        self._reconnect_backoff = 5
        # The worker outlives the connection: a turn that is running when the socket drops (Core restart,
        # network) must carry on and answer through the new connection, not be abandoned half way.
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(self._message_worker())
        await self.message_loop()

    async def _message_worker(self) -> None:
        while True:
            msg = await self._msg_queue.get()
            try:
                await self.handle_message(msg)
            except Exception as exc:
                _log(f"handle_message error: {exc}")
            finally:
                self._msg_queue.task_done()

    async def message_loop(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                mtype = msg.get("type")
                if mtype == "registered":
                    _log(f"Plugin registered: {msg['plugin_id']}")
                elif mtype == "channel_registered":
                    _log(f"Channel registered: {msg['channel_id']} (ok={msg.get('ok')})")
                elif mtype == "message":
                    if _is_kill_command(msg["payload"]["text"]):
                        # Bypasses _msg_queue on purpose: the one-turn-at-a-
                        # time worker would otherwise queue /kill behind the
                        # very turn it's meant to abort, making it useless
                        # against a stuck/looping agent. Runs concurrently
                        # with whatever the worker is currently doing.
                        asyncio.create_task(self._handle_kill(msg))
                    else:
                        await self._msg_queue.put(msg)
                elif mtype == "ping":
                    await self.ws.send(json.dumps({"type": "pong"}))
                elif mtype == "error":
                    _log(f"Server error: {msg.get('message')}")
        except websockets.ConnectionClosed:
            _log("Connection closed")
        except Exception as exc:
            _log(f"Message loop error: {exc}")

    def _remember_reply(self, envelope_id: str, text: str) -> None:
        self._completed_replies[envelope_id] = text
        # Bound memory — keep the most recent ~50 completed turns.
        while len(self._completed_replies) > 50:
            oldest = next(iter(self._completed_replies))
            self._completed_replies.pop(oldest, None)

    async def _send_ws(self, payload: dict) -> None:
        """Send over the current connection; if it is down, wait for the reconnect (up to ~2 min)."""
        data = json.dumps(payload)
        for attempt in range(60):
            try:
                await self.ws.send(data)
                return
            except Exception as exc:
                if attempt == 0:
                    _log(f"message not sent yet ({exc}) - waiting for the connection")
                await asyncio.sleep(2)
        _log("Failed to send message: connection did not come back")

    async def _reply(self, channel_id: str, envelope_id: str, text: str, attachments: list | None = None) -> None:
        await self._send_ws({
            "type": "reply", "channel": channel_id, "envelope_id": envelope_id,
            "text": text, "continue": True,
            **({"attachments": attachments} if attachments else {}),
        })

    async def _post_answer(self, channel_id: str, text: str, attachments: list | None = None) -> None:
        """The answer of a turn that outlived a Core restart: Core no longer knows the envelope, so a plain
        reply would be dropped. A post puts it into this channel's thread (persisted and live)."""
        await self._send_ws({
            "type": "post", "channel": channel_id, "role": "bot", "text": text, "source": "cursor",
            **({"attachments": attachments} if attachments else {}),
        })

    async def _handle_kill(self, msg: dict) -> None:
        """See message_loop — runs outside _msg_queue so it takes effect
        immediately against a running turn instead of waiting behind it."""
        channel_id = msg["channel"]
        envelope_id = msg["payload"]["envelope_id"]
        if self._login.cancel():  # only the login was waiting: the conversation stays
            reply = f"{PROJECT_NAME}: login cancelled."
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return
        killed = await self.session.kill()
        self.session_started = False
        reply = (
            f"{PROJECT_NAME}: killed running turn, session reset — next message starts fresh."
            if killed else
            f"{PROJECT_NAME}: nothing running, session reset anyway."
        )
        parked = _load_config().get("parked_session_id")
        if parked:
            reply += f" Parked session {parked} — use /session to restore it."
        _log(f"killed via /kill (had_running_turn={killed})")
        self._remember_reply(envelope_id, reply)
        await self._reply(channel_id, envelope_id, reply)

    async def _handle_local_command(self, channel_id: str, envelope_id: str, text: str) -> bool:
        cmd, _, rest = text[1:].partition(" ")
        cmd = cmd.lower().strip()

        if cmd == "log":
            n = 10
            if rest.strip().isdigit():
                n = min(int(rest.strip()), len(_LOG_BUFFER) or 10)
            lines = list(_LOG_BUFFER)[-n:]
            reply = "\n".join(lines) or "(no logs yet)"
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True

        if cmd == "model":
            arg = rest.strip()
            models = await available_models()
            cfg = _load_config()
            if not arg:
                if cfg.get("model"):
                    source = f"set for this project ({CONFIG_PATH.name})"
                elif DEFAULT_MODEL:
                    source = f"catalog default (CURSOR_MODEL={DEFAULT_MODEL})"
                else:
                    source = "cursor-agent's own default"
                reply = f"Current model: {current_model() or 'auto'} — {source}"
                reply += "\n\n" + (_model_list(models, current_model()) if models else "(model list unavailable right now)")
                reply += "\n\nSet with /model <id> — back with /model default."
            elif arg.lower() == "default":
                cfg.pop("model", None)
                _save_config(cfg)
                fallback = DEFAULT_MODEL or "cursor-agent's own default"
                reply = f"Model for {PROJECT_NAME} back to {fallback} (next turn uses it)."
                _log("model override removed via /model default")
            else:
                pattern = any(ch in arg for ch in "*?")     # /model claude-opus-5-5* only ever lists
                needle = arg.lower()
                if pattern:
                    hits = [(mid, name) for mid, name in models or []
                            if fnmatch.fnmatch(mid.lower(), needle) or fnmatch.fnmatch(name.lower(), needle)]
                else:
                    hits = [(mid, name) for mid, name in models or []
                            if needle in mid.lower() or needle in name.lower()]
                exact = None if pattern else next(
                    (mid for mid, name in models or [] if needle in (mid.lower(), name.lower())), None)
                if pattern and models is None:
                    reply = "(model list unavailable right now)"
                elif pattern and not hits:
                    reply = f"No model matches {arg!r}.\n\n{_model_list(models, current_model())}"
                elif pattern or (not exact and len(hits) > 1):
                    shown = "\n".join(f"  {mid} — {name}" for mid, name in hits[:40])
                    more = f"\n  …and {len(hits) - 40} more" if len(hits) > 40 else ""
                    reply = f"{len(hits)} model(s) match {arg!r} — set one with /model <id>:\n{shown}{more}"
                elif exact or len(hits) == 1 or models is None:
                    cfg["model"] = exact or (hits[0][0] if hits else arg)
                    _save_config(cfg)
                    reply = f"Model for {PROJECT_NAME} set to {cfg['model']} (next turn uses it)."
                    if models is None:
                        reply += " Couldn't check it against the model list — if the next turn fails, it doesn't exist."
                    _log(f"model changed to {cfg['model']!r} via /model")
                else:
                    reply = f"Unknown model {arg!r}.\n\n{_model_list(models, current_model())}"
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True

        if cmd in ("archive", "pause"):
            status = "archived" if cmd == "archive" else "paused"
            code = EXIT_ARCHIVED if cmd == "archive" else EXIT_PAUSED
            try:
                _set_registry_status(PROJECT_NAME, status)
            except Exception as exc:
                reply = f"Error updating registry: {exc}"
                self._remember_reply(envelope_id, reply)
                await self._reply(channel_id, envelope_id, reply)
                return True
            reply = f"{PROJECT_NAME} {status}. Stopping."
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            _log(f"{status} via /{cmd} — shutting down (exit {code})")
            self.exit_code = code
            self.shutdown_event.set()
            await self.ws.close()
            return True

        if cmd == "login":
            problem = await self._login_flow(channel_id)
            reply = f"❌ Cursor login failed: {problem}" if problem else "✅ Cursor is logged in."
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True

        if cmd == "session":
            arg = rest.strip()
            current = self.session.cursor_session_id
            if not arg:
                self._session_list = list_sessions_for_work_dir()
                reply = _session_list_text(self._session_list, current)
            elif arg.isdigit():
                n = int(arg)
                if not self._session_list:
                    self._session_list = list_sessions_for_work_dir()
                if n < 1 or n > len(self._session_list):
                    reply = (
                        f"No session #{n} — run /session to refresh the list "
                        f"({len(self._session_list)} shown)."
                    )
                else:
                    sid = self._session_list[n - 1]["session_id"]
                    self.session.set_session(sid)
                    reply = f"Session set to {sid} — next message continues it."
            else:
                if not self._session_list:
                    self._session_list = list_sessions_for_work_dir()
                sid = _find_session_by_arg(arg, self._session_list)
                if not sid and _SESSION_ID_RE.match(arg):
                    sid = arg
                if sid:
                    self.session.set_session(sid)
                    reply = f"Session set to {sid} — next message continues it."
                else:
                    reply = (
                        f"Unknown session {arg!r}. Run /session for this project's list, "
                        "or pass a full session id."
                    )
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True

        if cmd == "reset":
            parked = await self.session.reset()
            self.session_started = False
            if parked:
                reply = (
                    f"{PROJECT_NAME} reset — parked session {parked}. "
                    f"Next message starts fresh. Use /session to restore {parked} or pick another."
                )
            else:
                reply = f"{PROJECT_NAME} reset — next message starts fresh, no prior context."
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True

        if cmd:
            # Slash commands meant for cursor-agent itself (/help, ...) hang
            # indefinitely in headless mode — fail fast instead. /model is
            # handled above, locally, precisely because passing it straight
            # through would hit this same hang.
            reply = (
                "Unsupported here: /archive, /pause, /reset, /kill, /session [n|id], /model [name], /login, /log [n]. "
                "Anything else — just plain text."
            )
            self._remember_reply(envelope_id, reply)
            await self._reply(channel_id, envelope_id, reply)
            return True
        return False

    async def handle_message(self, msg: dict):
        channel_id = msg["channel"]
        payload = msg["payload"]
        envelope_id = payload["envelope_id"]
        text = payload["text"]
        attachments = payload.get("attachments") or []

        # Core redelivers unanswered envelopes after reconnect. If we already
        # finished this turn, just resend the cached reply. If it's still
        # running, wait — don't start a second cursor-agent.
        if envelope_id in self._completed_replies:
            _log(f"redelivery of completed envelope={envelope_id} — resending reply")
            await self._reply(channel_id, envelope_id, self._completed_replies[envelope_id])
            return
        if envelope_id in self._inflight:
            _log(f"redelivery of in-flight envelope={envelope_id} — waiting")
            await self._inflight[envelope_id].wait()
            if envelope_id in self._completed_replies:
                await self._reply(channel_id, envelope_id, self._completed_replies[envelope_id])
            return

        done = asyncio.Event()
        self._inflight[envelope_id] = done
        try:
            await self._handle_message_inner(channel_id, envelope_id, text, attachments)
        finally:
            done.set()
            self._inflight.pop(envelope_id, None)

    async def _handle_message_inner(
        self, channel_id: str, envelope_id: str, text: str, attachments: list,
    ) -> None:
        text = _strip_trigger(text)
        if not text and not attachments:
            # Still ack so Core clears the pending entry.
            self._remember_reply(envelope_id, "")
            await self._reply(channel_id, envelope_id, "")
            return

        if text.lstrip().startswith("/"):
            if await self._handle_local_command(channel_id, envelope_id, text.lstrip()):
                return

        fetched = await _fetch_attachments(attachments, WORK_DIR)
        note = ""
        if fetched:
            note += f"[Angehängte Datei(en): {', '.join(fetched)}]\n\n"
        if len(fetched) < len(attachments):
            # Surfaced in-chat rather than only in the plugin's own log — a
            # silently-dropped attachment otherwise looks indistinguishable
            # from "the agent just ignored the file".
            note += f"[Achtung: {len(attachments) - len(fetched)} Anhang/Anhänge konnten nicht geladen werden]\n\n"
        text = f"{note}{text}".strip()
        if not text:
            self._remember_reply(envelope_id, "")
            await self._reply(channel_id, envelope_id, "")
            return

        if not self.session_started:
            await self.session.start()
            self.session_started = True

        async def _on_chunk(delta: str) -> None:
            try:
                await self.ws.send(json.dumps({
                    "type": "reply_chunk", "channel": channel_id, "envelope_id": envelope_id, "text": delta,
                }))
            except Exception as exc:
                _log(f"Failed to send reply_chunk: {exc}")

        _log(f"handling envelope={envelope_id} text={text[:120]!r}")
        self._request_id += 1
        start_epoch = self._epoch  # connection this turn started on
        questions = saved_questions()
        if questions:
            text = _answer_prompt(questions, text)
            save_questions([])
        response: dict = {}
        try:
            response = await self.session.send(text, request_id=self._request_id, on_chunk=_on_chunk)
            if response.get("_auth"):
                problem = await self._login_flow(channel_id)
                if problem:
                    response["text"] = (f"❌ Cursor login failed: {problem}. Your message was not processed, the "
                                        "conversation is kept - send it again for a new link.")
                else:
                    response = await self.session.send(text, request_id=self._request_id, on_chunk=_on_chunk)
            reply_text = response.get("text", "")
            if questions and response.get("_auth"):
                save_questions(questions)  # the answer did not reach the agent: the question is still open
        except Exception as exc:
            reply_text = f"Error: {exc}"

        if response.get("model"):
            try:
                await self.ws.send(json.dumps({
                    "type": "channel_update", "channel_id": channel_id,
                    "metadata": {"model": response["model"], "context_tokens": (response.get("usage") or {}).get("inputTokens", 0)},
                }))
            except Exception as exc:
                _log(f"Failed to send channel_update: {exc}")

        for target, inject_text in _extract_inject_blocks(reply_text):
            try:
                await self.ws.send(json.dumps({
                    "type": "inject", "channel": channel_id, "target": target, "text": inject_text,
                }))
                _log(f"inject -> {target!r} ({len(inject_text)} chars)")
            except Exception as exc:
                _log(f"Failed to send inject to {target!r}: {exc}")

        reply_text, image_paths = _extract_images(reply_text, WORK_DIR)
        images = await _upload_images(image_paths)
        self._remember_reply(envelope_id, reply_text)
        if self._epoch != start_epoch:
            await self._post_answer(channel_id, reply_text, images)
        else:
            await self._reply(channel_id, envelope_id, reply_text, images)

    async def run_forever(self):
        loop = asyncio.get_event_loop()

        def _request_shutdown() -> None:
            # Setting the event alone doesn't unblock message_loop()'s
            # `async for raw in self.ws` below — close the socket too, or
            # shutdown just hangs until the connection drops on its own.
            self.shutdown_event.set()
            if self.ws is not None:
                asyncio.ensure_future(self.ws.close())

        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, _request_shutdown)
            except NotImplementedError:
                pass

        while not self.shutdown_event.is_set():
            try:
                await self.connect()
            except Exception as exc:
                _log(f"Connection failed: {exc}")
            if self.shutdown_event.is_set():
                break
            _log(f"Reconnecting in {self._reconnect_backoff}s...")
            try:
                await asyncio.wait_for(self.shutdown_event.wait(), timeout=self._reconnect_backoff)
            except asyncio.TimeoutError:
                pass
            self._reconnect_backoff = min(self._reconnect_backoff * 2, 300)

        if self._worker_task is not None:
            self._worker_task.cancel()  # kills a running cursor-agent (see _send_once)
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
        await self.session.close()
        _log("Shutdown complete")


async def main() -> int:
    client = PluginClient()
    await client.run_forever()
    return client.exit_code


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
