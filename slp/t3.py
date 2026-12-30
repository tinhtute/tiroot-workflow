#!/usr/bin/env python3
"""SLP/1 <-> T3 Code local CLI adapter (read-only by default, fail closed).

Contract: docs/t3-v1.md (frozen). Usage: docs/t3-usage.md.
Python stdlib only. Calls the local `t3` binary via argv, never a shell, never
SSH, never a stored MCP URL and never T3's own data files. Starting a thread is
the only mutation and is gated behind `--execute` plus SLP_T3_PILOT=1.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

# --- contract constants -----------------------------------------------------

CONTRACT_VERSION = 1
EXPECTED_HOST = "oracle-sg"
EXPECTED_ENV = "oracle-sg"
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_STATE_DIR = REPO_ROOT / "state" / "slp-t3"
DEFAULT_T3 = str(Path.home() / ".local" / "bin" / "t3")
DEFAULT_TIMEOUT = 20.0
MAX_TIMEOUT = 300.0
MAX_TEXT = 4000
MAX_JSON = 2 * 1024 * 1024
MAX_ENTRIES = 2000
STALE_SECONDS = 1200
MAX_TITLE_CANDIDATES = 5
MAX_RECONCILE_CANDIDATES = 50
SKEW_SECONDS = 120

ALLOWED_PROJECTS = (
    REPO_ROOT,
    Path("/home/ubuntu/projects/tiroot-auth"),
    Path("/home/ubuntu/projects/voice-studio"),
    Path("/home/ubuntu/projects/spinupmail"),
)

REPLY_KINDS = ("result", "challenge", "blocked")
VERDICTS = ("pass", "fail", "blocked", "unverified")
BLOCKING_STATES = ("pending", "unconfirmed", "started")
JOURNAL_STATES = BLOCKING_STATES + ("absent",)

EXIT_OK = 0
EXIT_REJECT = 2
EXIT_DUPLICATE = 3
EXIT_PREFLIGHT = 4
EXIT_AMBIGUOUS = 5
EXIT_OPT_IN = 6


class SlpError(Exception):
    """A fail-closed adapter error. `kind` is stable, `code` is the exit code."""

    def __init__(self, kind: str, message: str, code: int = EXIT_REJECT):
        super().__init__(message)
        self.kind = kind
        self.code = code


# --- redaction / sanitisation ----------------------------------------------

_ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
_ZWSP = re.compile(r"[\u200b-\u200f\u2028-\u202e\ufeff]")
_HSPACE = re.compile(r"[ \t\r\f\v]+")
_URL = re.compile(r"\b(?:https?|ftp)://\S+", re.IGNORECASE)
_SECRET_ENV = re.compile(r"(?i)(token|secret|passw|credential|api[_-]?key|private[_-]?key)")

_THREAD_ID = re.compile(r"^(?:mcp:)?[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")
_STATUS = re.compile(r"^[a-z][a-z0-9_-]{0,31}$")
_TASK = re.compile(r"^[A-Z][A-Z0-9-]{0,63}$")
_SCOPE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_FINDING_ID = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,63}$")
_BUILD = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:+@=-]{0,127}$")
_OWNER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._@:/-]{0,63}$")
_ENV_NAME = re.compile(r"^" + re.escape(EXPECTED_ENV) + r"(?:\s|$|\(|/)")


def scrub(text, limit: int = MAX_TEXT) -> str:
    """Strip ANSI, control and zero-width characters, URLs; bound the length."""
    value = _ANSI.sub("", str(text))
    value = _URL.sub("<url>", value)
    value = _ZWSP.sub("", value)
    value = _CONTROL.sub(" ", value)
    value = value.replace("\n", " ").replace("\u2028", " ").replace("\u2029", " ")
    value = _HSPACE.sub(" ", value).strip()
    return value[:limit]


def clean_env() -> dict:
    """Environment for the child CLI, with secret-looking keys removed."""
    env = {key: value for key, value in os.environ.items() if not _SECRET_ENV.search(key)}
    env.setdefault("PATH", "/usr/bin:/bin")
    return env


# --- CLI transport ----------------------------------------------------------


@dataclass
class CliResult:
    status: str  # ok | timeout | missing | error
    code: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.status == "ok" and self.code == 0


def t3_binary() -> str:
    return os.environ.get("T3_BIN", DEFAULT_T3)


def bounded_timeout(value) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise SlpError("usage", "timeout must be a number")
    if not (1.0 <= number <= MAX_TIMEOUT):
        raise SlpError("usage", f"timeout must be between 1 and {MAX_TIMEOUT:g} seconds")
    return number


def run_t3(args, timeout: float = DEFAULT_TIMEOUT, binary: str | None = None) -> CliResult:
    """Run `t3` with argv only. Timeouts and spawn failures are fail-closed."""
    binary = binary or t3_binary()
    if not Path(binary).is_file():
        return CliResult("missing", -1, "", "t3 binary not found")
    try:
        proc = subprocess.run(
            [binary, *[str(a) for a in args]],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env=clean_env(),
        )
    except subprocess.TimeoutExpired:
        return CliResult("timeout", -1, "", "t3 timed out")
    except OSError as exc:
        return CliResult("missing", -1, "", scrub(exc, 200))
    return CliResult(
        "ok",
        proc.returncode,
        proc.stdout[:MAX_JSON],
        scrub(proc.stderr, 1000),
    )


def parse_json(text: str, where: str):
    """Strict JSON parse: no NaN/Infinity, bounded size, explicit failure kind."""
    if not isinstance(text, str) or not text.strip():
        raise SlpError("malformed", f"{where}: empty output")
    if len(text) > MAX_JSON:
        raise SlpError("malformed", f"{where}: output too large")

    def _reject(constant):
        raise ValueError(f"non-finite {constant}")

    try:
        return json.loads(text, parse_constant=_reject)
    except ValueError:
        raise SlpError("malformed", f"{where}: invalid JSON")


# --- preflight pins ---------------------------------------------------------


def check_host(hostname: str | None = None) -> str:
    actual = hostname if hostname is not None else socket.gethostname()
    if actual != EXPECTED_HOST:
        raise SlpError(
            "host_mismatch",
            f"host is {scrub(actual, 80)!r}, pinned host is {EXPECTED_HOST!r}",
            EXIT_PREFLIGHT,
        )
    return actual


def check_environment(runner=run_t3, timeout: float = DEFAULT_TIMEOUT) -> str:
    result = runner(["environment", "name"], timeout)
    if result.status == "timeout":
        raise SlpError("timeout", "t3 environment name timed out", EXIT_PREFLIGHT)
    if result.status == "missing":
        raise SlpError("missing_cli", "t3 binary is not available", EXIT_PREFLIGHT)
    if result.code != 0:
        raise SlpError(
            "query_error", f"t3 environment name exited {result.code}", EXIT_PREFLIGHT
        )
    name = scrub(result.stdout, 200)
    if not _ENV_NAME.match(name):
        raise SlpError(
            "env_mismatch",
            f"t3 environment is {name!r}, pinned environment is {EXPECTED_ENV!r}",
            EXIT_PREFLIGHT,
        )
    return name


def preflight(project: Path | None = None, runner=run_t3, timeout: float = DEFAULT_TIMEOUT):
    check_host()
    name = check_environment(runner, timeout)
    return {"host": EXPECTED_HOST, "environment": name, "project": str(project) if project else None}


def resolve_project(path, allowed=None) -> Path:
    """Allowlist by canonical real path; absolute, existing directory only."""
    if not isinstance(path, (str, Path)) or not str(path).strip():
        raise SlpError("project_rejected", "project path is required")
    raw = str(path)
    if _CONTROL.search(raw) or "\x00" in raw:
        raise SlpError("project_rejected", "project path contains control characters")
    candidate = Path(raw)
    if not candidate.is_absolute():
        raise SlpError("project_rejected", "project path must be absolute")
    roots = tuple(Path(os.path.realpath(p)) for p in (allowed or ALLOWED_PROJECTS))
    real = Path(os.path.realpath(candidate))
    if real not in roots:
        raise SlpError("project_rejected", f"project {scrub(candidate, 120)!r} is not allowlisted")
    if not real.is_dir():
        raise SlpError("project_rejected", f"project {scrub(real, 120)!r} is not a directory")
    return real


# --- thread observation -----------------------------------------------------


def _iso(ts: dt.datetime | None = None) -> str:
    ts = ts or dt.datetime.now(dt.timezone.utc)
    return ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_iso(value, where: str) -> dt.datetime:
    if not isinstance(value, str) or not value.strip():
        raise SlpError("malformed", f"{where}: timestamp missing")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        raise SlpError("malformed", f"{where}: invalid timestamp")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def validate_thread_id(thread_id) -> str:
    if not isinstance(thread_id, str) or not _THREAD_ID.match(thread_id) or ".." in thread_id:
        raise SlpError("unsafe_id", f"invalid thread id {scrub(thread_id, 80)!r}")
    return thread_id


def parse_thread(obj, where: str) -> dict:
    if not isinstance(obj, dict):
        raise SlpError("malformed", f"{where}: thread is not an object")
    thread_id = validate_thread_id(obj.get("threadId"))
    status = obj.get("status")
    if not isinstance(status, str) or not _STATUS.match(status):
        raise SlpError("malformed", f"{where}: invalid status")
    latest_run = obj.get("latestRunId")
    if latest_run is not None and (not isinstance(latest_run, str) or not latest_run.strip()):
        raise SlpError("malformed", f"{where}: invalid latestRunId")
    waiting = obj.get("waitingForInput", False)
    if not isinstance(waiting, bool):
        raise SlpError("malformed", f"{where}: invalid waitingForInput")
    settled = obj.get("settled", False)
    if not isinstance(settled, bool):
        raise SlpError("malformed", f"{where}: invalid settled")
    title = obj.get("title", "")
    if not isinstance(title, str):
        raise SlpError("malformed", f"{where}: invalid title")
    created = parse_iso(obj.get("createdAt"), f"{where}.createdAt")
    updated_raw = obj.get("updatedAt")
    updated = parse_iso(updated_raw, f"{where}.updatedAt") if updated_raw else created
    return {
        "threadId": thread_id,
        "projectId": obj.get("projectId") if isinstance(obj.get("projectId"), str) else None,
        "title": scrub(title, 200),
        "status": status,
        "latestRunId": latest_run,
        "waitingForInput": waiting,
        "settled": settled,
        "createdAt": _iso(created),
        "updatedAt": _iso(updated),
    }


def list_threads(project: Path, runner=run_t3, timeout: float = DEFAULT_TIMEOUT) -> list[dict]:
    result = runner(["thread", "list", "--project", str(project), "--json"], timeout)
    if result.status == "timeout":
        raise SlpError("timeout", "thread list timed out", EXIT_PREFLIGHT)
    if result.status == "missing":
        raise SlpError("missing_cli", "t3 binary is not available", EXIT_PREFLIGHT)
    if result.code != 0:
        raise SlpError("query_error", f"thread list exited {result.code}", EXIT_PREFLIGHT)
    payload = parse_json(result.stdout, "thread list")
    if not isinstance(payload, list):
        raise SlpError("malformed", "thread list: expected a JSON array")
    if len(payload) > 5000:
        raise SlpError("malformed", "thread list: too many entries")
    threads = [parse_thread(item, f"thread list[{index}]") for index, item in enumerate(payload)]
    seen = set()
    for thread in threads:
        if thread["threadId"] in seen:
            raise SlpError("malformed", "thread list: duplicate threadId")
        seen.add(thread["threadId"])
    return threads


def _parse_messages(items, where: str) -> list[dict]:
    if not isinstance(items, list):
        raise SlpError("malformed", f"{where}: messages is not a list")
    if len(items) > 200:
        raise SlpError("malformed", f"{where}: too many messages")
    parsed = []
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            raise SlpError("malformed", f"{where}[{index}]: message is not an object")
        role = item.get("role")
        if not isinstance(role, str) or not _STATUS.match(role):
            raise SlpError("malformed", f"{where}[{index}]: invalid role")
        text = item.get("text", "")
        if not isinstance(text, str) or len(text) > 200_000:
            raise SlpError("malformed", f"{where}[{index}]: invalid text")
        run_id = item.get("runId")
        if run_id is not None and (not isinstance(run_id, str) or not run_id.strip()):
            raise SlpError("malformed", f"{where}[{index}]: invalid runId")
        parsed.append({"role": role, "text": text, "runId": run_id})
    return parsed


def show_thread(
    thread_id: str, messages: int = 0, runner=run_t3, timeout: float = DEFAULT_TIMEOUT
) -> dict:
    thread_id = validate_thread_id(thread_id)
    try:
        count = int(messages)
    except (TypeError, ValueError):
        raise SlpError("usage", "messages must be an integer")
    if not (0 <= count <= 100):
        raise SlpError("usage", "messages must be between 0 and 100")
    args = ["thread", "show", thread_id, "--json"]
    if count:
        args += ["--messages", str(count)]
    result = runner(args, timeout)
    if result.status == "timeout":
        raise SlpError("timeout", "thread show timed out", EXIT_PREFLIGHT)
    if result.status == "missing":
        raise SlpError("missing_cli", "t3 binary is not available", EXIT_PREFLIGHT)
    if result.code != 0:
        raise SlpError("missing", f"thread {scrub(thread_id, 80)} is not readable", EXIT_PREFLIGHT)
    payload = parse_json(result.stdout, "thread show")
    if not isinstance(payload, dict):
        raise SlpError("malformed", "thread show: expected a JSON object")
    thread = parse_thread(payload.get("thread"), "thread show.thread")
    if thread["threadId"] != thread_id:
        raise SlpError("malformed", "thread show: threadId does not match the request")
    return {"thread": thread, "messages": _parse_messages(payload.get("messages", []), "thread show")}


def classify(thread: dict, now: dt.datetime | None = None) -> str:
    """Observation bucket only; never an acceptance or release decision."""
    now = now or dt.datetime.now(dt.timezone.utc)
    status = thread["status"]
    if status == "completed":
        return "review"
    if status == "failed":
        return "failed"
    if status == "stopped":
        return "stopped"
    if status in ("queued", "starting", "running"):
        if thread.get("waitingForInput"):
            return "waiting"
        try:
            age = (now - parse_iso(thread.get("updatedAt"), "thread.updatedAt")).total_seconds()
        except SlpError:
            return "unknown"
        if age >= STALE_SECONDS:
            return "stale"
        return status
    return "unknown"


# --- assignment request -----------------------------------------------------


@dataclass(frozen=True)
class Assignment:
    project: Path
    task: str
    revision: int
    attempt: int
    scope: str
    goal: str
    checks: tuple[str, ...] = ()
    constraints: tuple[str, ...] = ()

    def title(self) -> str:
        return f"SLP/1 {self.task} r{self.revision} a{self.attempt}"

    def request(self) -> dict:
        return {
            "v": CONTRACT_VERSION,
            "kind": "assign",
            "task": self.task,
            "revision": self.revision,
            "attempt": self.attempt,
            "scope": self.scope,
            "goal": self.goal,
            "checks": list(self.checks),
            "constraints": list(self.constraints),
        }

    def message(self) -> str:
        return json.dumps(self.request(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def sha256(self) -> str:
        return hashlib.sha256(self.message().encode("utf-8")).hexdigest()

    def key(self) -> str:
        material = "\x00".join(
            (str(self.project), self.task, str(self.revision), str(self.attempt))
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _positive_int(value, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not (1 <= value <= 1_000_000):
        raise SlpError("usage", f"{name} must be a positive integer")
    return value


def _label_list(values, name: str) -> tuple[str, ...]:
    out = []
    for value in values or ():
        if not isinstance(value, str):
            raise SlpError("usage", f"{name} entries must be strings")
        text = value.strip()
        if not text or len(text) > 80:
            raise SlpError("usage", f"{name} entries must be 1-80 characters")
        if _CONTROL.search(text) or "\n" in text or "\x00" in text:
            raise SlpError("usage", f"{name} entries must be single-line")
        out.append(text)
    if len(out) > 20:
        raise SlpError("usage", f"{name} has too many entries")
    return tuple(out)


def build_assignment(
    project, task, revision, attempt, scope, goal, checks=(), constraints=()
) -> Assignment:
    resolved = resolve_project(project)
    if not isinstance(task, str) or not _TASK.match(task.strip()):
        raise SlpError("usage", "task must look like DEMO-1 (A-Z, 0-9, dash; max 64)")
    if not isinstance(scope, str) or not _SCOPE.match(scope.strip()):
        raise SlpError("usage", "scope must be a lowercase slug (max 64)")
    if not isinstance(goal, str):
        raise SlpError("usage", "goal must be a string")
    goal_text = goal.strip()
    if not goal_text or len(goal_text) > 500:
        raise SlpError("usage", "goal must be 1-500 characters")
    if _CONTROL.search(goal_text) or "\n" in goal_text or "\x00" in goal_text:
        raise SlpError("usage", "goal must be single-line without control characters")
    return Assignment(
        project=resolved,
        task=task.strip(),
        revision=_positive_int(revision, "revision"),
        attempt=_positive_int(attempt, "attempt"),
        scope=scope.strip(),
        goal=goal_text,
        checks=_label_list(checks, "checks"),
        constraints=_label_list(constraints, "constraints"),
    )


def start_argv(assignment: Assignment, binary: str | None = None) -> list[str]:
    return [
        binary or t3_binary(),
        "thread",
        "start",
        "--local",
        "--provider",
        "pi",
        "--model",
        "default",
        "--title",
        assignment.title(),
        str(assignment.project),
        assignment.message(),
    ]


# --- pending journal (local, fail-closed) ----------------------------------

_ENTRY_FIELDS = {
    "key",
    "project",
    "task",
    "revision",
    "attempt",
    "state",
    "request",
    "request_sha256",
    "at",
    "threadId",
    "latestRunId",
    "build",
    "unconfirmedAt",
    "reason",
}


class Journal:
    """Append-and-verify journal of assignment attempts; never auto-repaired."""

    def __init__(self, state_dir: Path | str | None = None):
        override = state_dir or os.environ.get("SLP_T3_STATE_DIR")
        self.dir = Path(override) if override else DEFAULT_STATE_DIR
        if self.dir.is_symlink():
            raise SlpError("unsafe_state", "state dir must not be a symlink")
        self.path = self.dir / "pending.json"
        self.lock_path = self.dir / "pending.lock"

    @contextlib.contextmanager
    def _locked(self):
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.path.is_symlink():
            raise SlpError("unsafe_state", "journal must not be a symlink")
        with open(self.lock_path, "a+", encoding="utf-8") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise SlpError("busy", "journal is locked by another process", EXIT_PREFLIGHT)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def load(self) -> list[dict]:
        if not self.path.exists():
            return []
        if self.path.is_symlink():
            raise SlpError("unsafe_state", "journal must not be a symlink")
        try:
            payload = parse_json(self.path.read_text(encoding="utf-8"), "journal")
        except OSError:
            raise SlpError("malformed", "journal is not readable")
        if not isinstance(payload, dict) or payload.get("v") != CONTRACT_VERSION:
            raise SlpError("malformed", "journal version is not 1")
        entries = payload.get("entries")
        if not isinstance(entries, list) or len(entries) > MAX_ENTRIES * 2:
            raise SlpError("malformed", "journal entries are invalid")
        for index, entry in enumerate(entries):
            _validate_entry(entry, f"journal[{index}]")
        return entries

    def find(self, key: str) -> dict | None:
        for entry in self.load():
            if entry["key"] == key:
                return entry
        return None

    def _write(self, entries: list[dict]) -> None:
        pruned = [entry for entry in entries if entry["state"] != "absent"][-MAX_ENTRIES:]
        pruned += [entry for entry in entries if entry["state"] == "absent"][-100:]
        payload = {"v": CONTRACT_VERSION, "entries": pruned}
        temp = self.path.with_name(self.path.name + ".tmp")
        fd = os.open(
            temp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600
        )
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, self.path)
        dir_fd = os.open(self.dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def add_pending(self, assignment: Assignment) -> dict:
        entry = {
            "key": assignment.key(),
            "project": str(assignment.project),
            "task": assignment.task,
            "revision": assignment.revision,
            "attempt": assignment.attempt,
            "state": "pending",
            "request": assignment.message(),
            "request_sha256": assignment.sha256(),
            "at": _iso(),
            "threadId": None,
            "latestRunId": None,
            "build": None,
            "unconfirmedAt": None,
            "reason": None,
        }
        with self._locked():
            entries = [e for e in self.load() if e["key"] != entry["key"]]
            entries.append(entry)
            self._write(entries)
        return entry

    def update(self, key: str, **fields) -> dict:
        allowed = {"state", "threadId", "latestRunId", "unconfirmedAt", "reason", "build"}
        unknown = set(fields) - allowed
        if unknown:
            raise SlpError("usage", f"unknown journal fields: {sorted(unknown)}")
        with self._locked():
            entries = self.load()
            for entry in entries:
                if entry["key"] != key:
                    continue
                if entry["state"] == "started" and fields.get("state") in BLOCKING_STATES:
                    raise SlpError("unsafe_state", "journal entry is already started")
                if fields.get("state") is not None and fields["state"] not in JOURNAL_STATES:
                    raise SlpError("usage", "invalid journal state")
                entry.update(fields)
                _validate_entry(entry, "journal entry")
                self._write(entries)
                return entry
        raise SlpError("missing", "no journal entry for this assignment")


def _validate_entry(entry, where: str) -> None:
    if not isinstance(entry, dict) or set(entry) != _ENTRY_FIELDS:
        raise SlpError("malformed", f"{where}: unexpected fields")
    if entry["state"] not in JOURNAL_STATES:
        raise SlpError("malformed", f"{where}: invalid state")
    for field in ("key", "project", "task", "request_sha256", "at"):
        if not isinstance(entry[field], str) or not entry[field]:
            raise SlpError("malformed", f"{where}: invalid {field}")
    if not isinstance(entry["request"], str) or len(entry["request"]) > 4096:
        raise SlpError("malformed", f"{where}: invalid request")
    if hashlib.sha256(entry["request"].encode("utf-8")).hexdigest() != entry["request_sha256"]:
        raise SlpError("malformed", f"{where}: request hash mismatch")
    parsed = parse_json(entry["request"], f"{where}.request")
    if not isinstance(parsed, dict) or parsed.get("kind") != "assign":
        raise SlpError("malformed", f"{where}: request is not an assign")
    if parsed.get("task") != entry["task"] or parsed.get("revision") != entry["revision"]:
        raise SlpError("malformed", f"{where}: request does not match the entry")
    if parsed.get("attempt") != entry["attempt"]:
        raise SlpError("malformed", f"{where}: request does not match the entry")
    for field in ("revision", "attempt"):
        if isinstance(entry[field], bool) or not isinstance(entry[field], int):
            raise SlpError("malformed", f"{where}: invalid {field}")
    for field in ("threadId", "latestRunId", "build", "unconfirmedAt", "reason"):
        if entry[field] is not None and not isinstance(entry[field], str):
            raise SlpError("malformed", f"{where}: invalid {field}")


def assignment_from_entry(entry: dict) -> Assignment:
    request = parse_json(entry["request"], "journal.request")
    return Assignment(
        project=Path(entry["project"]),
        task=request["task"],
        revision=request["revision"],
        attempt=request["attempt"],
        scope=request["scope"],
        goal=request["goal"],
        checks=tuple(request.get("checks") or ()),
        constraints=tuple(request.get("constraints") or ()),
    )


def _duplicate_from_journal(entries, assignment: Assignment) -> dict | None:
    for entry in entries:
        if entry["key"] == assignment.key() and entry["state"] in BLOCKING_STATES:
            return entry
    return None


def _live_duplicate(assignment: Assignment, threads, runner, timeout: float) -> dict | None:
    """Exact canonical-message match on same-title threads; title is a filter only."""
    candidates = [t for t in threads if t["title"] == assignment.title()]
    if len(candidates) > MAX_TITLE_CANDIDATES:
        raise SlpError(
            "ambiguous",
            f"{len(candidates)} threads share this title; resolve manually before claiming",
            EXIT_AMBIGUOUS,
        )
    for thread in candidates:
        observed = show_thread(thread["threadId"], messages=2, runner=runner, timeout=timeout)
        first_user = next(
            (m["text"] for m in observed["messages"] if m["role"] == "user"), None
        )
        if first_user is not None and first_user.strip() == assignment.message():
            return observed["thread"]
    return None


# --- assignment execution ---------------------------------------------------


def pilot_enabled() -> bool:
    return os.environ.get("SLP_T3_PILOT", "").strip() == "1"


def require_pilot() -> None:
    if not pilot_enabled():
        raise SlpError(
            "opt_in_required",
            "live start needs --execute and SLP_T3_PILOT=1 (local pilot only)",
            EXIT_OPT_IN,
        )


def assign(
    assignment: Assignment,
    execute: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
    journal: Journal | None = None,
    runner=run_t3,
    preflight_fn=preflight,
) -> dict:
    """Dry-run by default. `execute` starts one thread, after pending is on disk."""
    journal = journal or Journal()
    entries = journal.load()
    recorded = _duplicate_from_journal(entries, assignment)
    if recorded:
        raise SlpError(
            "duplicate",
            f"{assignment.task} r{assignment.revision} a{assignment.attempt} already "
            f"{recorded['state']} ({scrub(recorded.get('threadId') or 'no thread', 80)})",
            EXIT_DUPLICATE,
        )
    if execute:
        require_pilot()
    report = preflight_fn(assignment.project, runner=runner, timeout=timeout)
    threads = list_threads(assignment.project, runner=runner, timeout=timeout)
    live = _live_duplicate(assignment, threads, runner, timeout)
    argv = start_argv(assignment)
    if live:
        raise SlpError(
            "duplicate_live",
            f"{assignment.task} r{assignment.revision} a{assignment.attempt} already exists "
            f"as {live['threadId']}",
            EXIT_DUPLICATE,
        )
    result = {
        "mode": "execute" if execute else "dry-run",
        "project": str(assignment.project),
        "title": assignment.title(),
        "key": assignment.key(),
        "request": assignment.request(),
        "request_sha256": assignment.sha256(),
        "argv": argv,
        "journal": str(journal.path),
        "preflight": report,
        "duplicate_scan": {"threads": len(threads), "same_title": sum(
            1 for t in threads if t["title"] == assignment.title()
        )},
    }
    if not execute:
        return result

    journal.add_pending(assignment)  # persisted BEFORE the start call
    started = runner(argv[1:], timeout)
    if started.status == "timeout":
        journal.update(assignment.key(), state="unconfirmed", unconfirmedAt=_iso(),
                       reason="start timed out; outcome unknown")
        raise SlpError(
            "ambiguous",
            f"start timed out for key {assignment.key()[:12]}; run reconcile, do not retry",
            EXIT_AMBIGUOUS,
        )
    if started.status == "missing":
        journal.update(assignment.key(), state="unconfirmed", unconfirmedAt=_iso(),
                       reason="t3 binary missing after pending write")
        raise SlpError("missing_cli", "t3 binary disappeared after pending write", EXIT_PREFLIGHT)
    if started.code != 0:
        journal.update(assignment.key(), state="unconfirmed", unconfirmedAt=_iso(),
                       reason=f"start exited {started.code}; outcome unknown")
        raise SlpError(
            "ambiguous",
            f"start exited {started.code}; run reconcile, do not retry",
            EXIT_AMBIGUOUS,
        )
    thread_id = started.stdout.strip()
    try:
        validate_thread_id(thread_id)
    except SlpError:
        journal.update(assignment.key(), state="unconfirmed", unconfirmedAt=_iso(),
                       reason="start output was not an opaque thread id")
        raise SlpError(
            "ambiguous", "start output was not a thread id; run reconcile, do not retry",
            EXIT_AMBIGUOUS,
        )

    try:
        listed = list_threads(assignment.project, runner=runner, timeout=timeout)
        match = [t for t in listed if t["threadId"] == thread_id]
        if not match:
            raise SlpError("unconfirmed", "thread is not in the project list after start")
        observed = show_thread(thread_id, messages=2, runner=runner, timeout=timeout)
        if observed["thread"]["threadId"] != thread_id:
            raise SlpError("unconfirmed", "thread show returned a different thread")
        if match[0]["projectId"] and observed["thread"]["projectId"] != match[0]["projectId"]:
            raise SlpError("unconfirmed", "list and show disagree on projectId")
        first_user = next(
            (m["text"] for m in observed["messages"] if m["role"] == "user"), None
        )
        if first_user is None or first_user.strip() != assignment.message():
            raise SlpError("unconfirmed", "thread does not carry the request message")
        run_id = observed["thread"]["latestRunId"]  # recorded verbatim, never inferred
        if not run_id:
            raise SlpError("unconfirmed", "thread has no latestRunId")
    except SlpError as exc:
        with contextlib.suppress(SlpError):
            journal.update(assignment.key(), state="unconfirmed", unconfirmedAt=_iso(),
                           reason=scrub(f"{exc.kind}: {exc}", 200))
        raise SlpError(
            "ambiguous",
            f"start not confirmed: {exc.kind} {exc}; run reconcile, do not retry",
            EXIT_AMBIGUOUS,
        )
    entry = journal.update(
        assignment.key(), state="started", threadId=thread_id, latestRunId=run_id
    )
    result.update(
        {
            "threadId": thread_id,
            "latestRunId": run_id,
            "status": observed["thread"]["status"],
            "phase": classify(observed["thread"]),
            "journal_state": entry["state"],
        }
    )
    return result


# --- ambiguous-start reconciliation ----------------------------------------


def reconcile(
    assignment: Assignment,
    apply: bool = False,
    timeout: float = DEFAULT_TIMEOUT,
    journal: Journal | None = None,
    runner=run_t3,
) -> dict:
    """Find whether an ambiguous start really happened; never starts anything."""
    journal = journal or Journal()
    entry = journal.find(assignment.key())
    if not entry:
        raise SlpError("missing", "no pending assignment to reconcile")
    if entry["state"] not in ("pending", "unconfirmed"):
        raise SlpError("reject", f"assignment is {entry['state']}, nothing to reconcile")
    if entry["project"] != str(assignment.project):
        raise SlpError("reject", "journal project does not match this assignment")
    original = entry["request"]
    watermark = parse_iso(entry["at"], "journal.at") - dt.timedelta(seconds=SKEW_SECONDS)
    threads = list_threads(assignment.project, runner=runner, timeout=timeout)
    candidates = [
        thread
        for thread in threads
        if parse_iso(thread["createdAt"], "thread.createdAt") >= watermark
    ]
    if len(candidates) > MAX_RECONCILE_CANDIDATES:
        raise SlpError(
            "ambiguous",
            f"too many candidate threads ({len(candidates)}); resolve manually",
            EXIT_AMBIGUOUS,
        )
    matches = []
    for thread in candidates:
        observed = show_thread(thread["threadId"], messages=2, runner=runner, timeout=timeout)
        first_user = next(
            (m["text"] for m in observed["messages"] if m["role"] == "user"), None
        )
        if first_user is not None and first_user.strip() == original:
            matches.append((thread, observed))
    if len(matches) > 1:
        raise SlpError(
            "ambiguous",
            f"{len(matches)} threads match this request; resolve manually",
            EXIT_AMBIGUOUS,
        )
    if not matches:
        if apply:
            journal.update(entry["key"], state="absent", reason="reconcile found no thread")
        return {"result": "absent", "applied": apply, "candidates": len(candidates)}
    thread, observed = matches[0]
    run_id = observed["thread"]["latestRunId"]
    if not run_id:
        raise SlpError("ambiguous", "matching thread has no latestRunId", EXIT_AMBIGUOUS)
    if apply:
        journal.update(
            entry["key"], state="started", threadId=thread["threadId"], latestRunId=run_id,
            reason="reconciled from matching request message",
        )
    return {
        "result": "found",
        "applied": apply,
        "threadId": thread["threadId"],
        "latestRunId": run_id,
        "status": observed["thread"]["status"],
        "phase": classify(observed["thread"]),
        "candidates": len(candidates),
    }


# --- peer reply validation --------------------------------------------------


def _reply_error(errors: list[str], text: str) -> None:
    if len(errors) < 20:
        errors.append(text)


def _evidence_path(value, project_root: Path | None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SlpError("proof", "evidence is required")
    text = value.strip()
    if len(text) > 512:
        raise SlpError("proof", "evidence path is too long")
    if _CONTROL.search(text) or "\x00" in text or "\n" in text:
        raise SlpError("unsafe_evidence", "evidence path contains control characters")
    if "\\" in text:
        raise SlpError("unsafe_evidence", "evidence path must use forward slashes")
    if text.startswith("/") or re.match(r"^[A-Za-z]:", text) or "://" in text:
        raise SlpError("unsafe_evidence", "evidence path must be relative")
    parts = Path(text).parts
    if not parts or any(part in ("..", "") for part in parts) or text in (".", ""):
        raise SlpError("unsafe_evidence", "evidence path must not traverse")
    if project_root is not None:
        root = Path(os.path.realpath(project_root))
        target = Path(os.path.realpath(root / text))
        try:
            target.relative_to(root)
        except ValueError:
            raise SlpError("unsafe_evidence", "evidence escapes the project root")
        if not target.is_file():
            raise SlpError("missing_proof", f"evidence file not found: {scrub(text, 120)}")
    return text


def validate_reply(
    payload,
    assignment: Assignment,
    expect_build: str | None = None,
    project_root: Path | None = "auto",
) -> dict:
    """Structural validation of a peer reply. Returns REVIEWING at most."""
    if project_root == "auto":
        project_root = assignment.project
    if not isinstance(payload, dict):
        raise SlpError("reply", "reply must be a JSON object")
    errors: list[str] = []
    allowed = {"v", "kind", "task", "revision", "attempt", "build", "findings"}
    for key in sorted(set(payload) - allowed):
        _reply_error(errors, f"unknown field {scrub(key, 40)!r}")
    if payload.get("v") != CONTRACT_VERSION or isinstance(payload.get("v"), bool):
        _reply_error(errors, "v must be 1")
    kind = payload.get("kind")
    if kind not in REPLY_KINDS:
        _reply_error(errors, "kind must be result, challenge or blocked")
    if payload.get("task") != assignment.task:
        _reply_error(errors, "task does not match the assignment")
    for field, expected in (("revision", assignment.revision), ("attempt", assignment.attempt)):
        value = payload.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value != expected:
            _reply_error(errors, f"wrong {field}: expected {expected}")
    build = payload.get("build")
    if not isinstance(build, str) or not _BUILD.match(build):
        _reply_error(errors, "build must be a non-empty version token")
    elif expect_build and build != expect_build:
        _reply_error(errors, f"stale build: expected {scrub(expect_build, 60)}")
    findings = payload.get("findings")
    normalized_findings = []
    if not isinstance(findings, list) or not (1 <= len(findings) <= 50):
        _reply_error(errors, "findings must be a list of 1-50 items")
        findings = []
    seen_ids = set()
    for index, finding in enumerate(findings):
        where = f"findings[{index}]"
        if not isinstance(finding, dict):
            _reply_error(errors, f"{where} is not an object")
            continue
        expected_fields = {"id", "verdict", "evidence", "owner", "next"}
        for key in sorted(set(finding) - expected_fields):
            _reply_error(errors, f"{where}: unknown field {scrub(key, 40)!r}")
        finding_id = finding.get("id")
        if not isinstance(finding_id, str) or not _FINDING_ID.match(finding_id):
            _reply_error(errors, f"{where}: invalid id")
        elif finding_id in seen_ids:
            _reply_error(errors, f"{where}: duplicate id")
        else:
            seen_ids.add(finding_id)
        verdict = finding.get("verdict")
        if verdict not in VERDICTS:
            _reply_error(errors, f"{where}: unknown verdict {scrub(verdict, 30)!r}")
        try:
            evidence = _evidence_path(finding.get("evidence"), project_root)
        except SlpError as exc:
            _reply_error(errors, f"{where}: {exc.kind}: {exc}")
            evidence = None
        owner = finding.get("owner")
        if not isinstance(owner, str) or not _OWNER.match(owner.strip()):
            _reply_error(errors, f"{where}: invalid owner")
            owner = None
        next_step = finding.get("next")
        if (
            not isinstance(next_step, str)
            or not next_step.strip()
            or len(next_step) > 200
            or _CONTROL.search(next_step)
            or "\n" in next_step
        ):
            _reply_error(errors, f"{where}: invalid next step")
            next_step = None
        normalized_findings.append(
            {
                "id": scrub(finding_id, 64) if isinstance(finding_id, str) else None,
                "verdict": verdict if verdict in VERDICTS else None,
                "evidence": evidence,
                "owner": scrub(owner, 64) if owner else None,
                "next": scrub(next_step, 200) if next_step else None,
            }
        )
    if errors:
        raise SlpError("reply_rejected", "; ".join(errors[:10]))
    return {
        "kind": kind,
        "task": assignment.task,
        "revision": assignment.revision,
        "attempt": assignment.attempt,
        "build": build,
        "findings": normalized_findings,
        "next_state": "REVIEWING",  # completed replies never self-accept
        "review_only": True,
    }


def bind_reply(entry: dict, payload, expect_build=None, runner=run_t3,
               timeout: float = DEFAULT_TIMEOUT) -> dict:
    """Bind a reply to the journal entry and current T3 run before validating."""
    if entry["state"] != "started" or not entry.get("threadId"):
        raise SlpError("reject", "assignment is not started; no reply is acceptable")
    assignment = assignment_from_entry(entry)
    observed = show_thread(entry["threadId"], messages=2, runner=runner, timeout=timeout)
    if observed["thread"]["latestRunId"] != entry["latestRunId"]:
        raise SlpError("run_changed", "a new run invalidates this reply")
    if observed["thread"]["status"] != "completed":
        raise SlpError("not_completed", "thread is not completed yet")
    return validate_reply(
        payload, assignment, expect_build=expect_build or entry.get("build"),
        project_root=Path(entry["project"]),
    )


# --- rendering --------------------------------------------------------------


def _thread_summary(thread: dict) -> dict:
    return {
        "threadId": thread["threadId"],
        "title": scrub(thread["title"], 80),
        "status": thread["status"],
        "phase": classify(thread),
        "latestRunId": thread["latestRunId"],
        "waitingForInput": thread["waitingForInput"],
        "settled": thread["settled"],
        "updatedAt": thread["updatedAt"],
    }


def _render_list(payload: dict) -> str:
    lines = [f"project {payload['project']} · {payload['count']} thread(s)"]
    for thread in payload["threads"]:
        run = (thread["latestRunId"] or "-").rsplit(":", 1)[-1]
        lines.append(
            f"{thread['threadId']}  {thread['phase']:<8} {run:<12} {thread['title']}"
        )
    return "\n".join(lines)


def _render_show(payload: dict) -> str:
    thread = payload["thread"]
    lines = [
        f"thread {thread['threadId']}",
        f"status {thread['status']} · phase {thread['phase']} · run {thread['latestRunId'] or '-'}",
        f"title  {thread['title']}",
        f"messages {len(payload['messages'])}",
    ]
    for message in payload["messages"][-5:]:
        lines.append(f"  {message['role']}: {scrub(message['text'], 160)}")
    return "\n".join(lines)


def _render_assign(payload: dict) -> str:
    lines = [
        f"{payload['mode']}: {payload['title']}",
        f"project {payload['project']}",
        f"journal {payload['journal']}",
        "argv    " + json.dumps(payload["argv"], ensure_ascii=False),
    ]
    if payload.get("threadId"):
        lines.append(f"thread  {payload['threadId']} run {payload['latestRunId']}")
        lines.append(f"status  {payload['status']} · phase {payload.get('phase')}")
    return "\n".join(lines)


# --- CLI --------------------------------------------------------------------


def _state_dir(args) -> Journal:
    return Journal(args.state_dir)


def _cmd_preflight(args) -> int:
    project = resolve_project(args.project) if args.project else None
    payload = preflight(project, timeout=bounded_timeout(args.timeout))
    print(json.dumps(payload, indent=2, sort_keys=True) if args.json_out else
          f"host {payload['host']} · environment {payload['environment']}")
    return EXIT_OK


def _cmd_list(args) -> int:
    project = resolve_project(args.project)
    timeout = bounded_timeout(args.timeout)
    preflight(project, timeout=timeout)
    threads = list_threads(project, timeout=timeout)
    payload = {
        "project": str(project),
        "count": len(threads),
        "threads": [_thread_summary(thread) for thread in threads],
    }
    print(json.dumps(payload, indent=2, sort_keys=True) if args.json_out else _render_list(payload))
    return EXIT_OK


def _cmd_show(args) -> int:
    timeout = bounded_timeout(args.timeout)
    preflight(None, timeout=timeout)
    payload = show_thread(args.thread, messages=args.messages, timeout=timeout)
    payload["thread"]["phase"] = classify(payload["thread"])
    payload["messages"] = [
        {**message, "text": scrub(message["text"], 500)} for message in payload["messages"]
    ]
    print(json.dumps(payload, indent=2, sort_keys=True) if args.json_out else _render_show(payload))
    return EXIT_OK


def _cmd_assign(args) -> int:
    assignment = build_assignment(
        args.project, args.task, args.revision, args.attempt, args.scope, args.goal,
        args.check, args.constraint,
    )
    payload = assign(
        assignment, execute=args.execute, timeout=bounded_timeout(args.timeout),
        journal=_state_dir(args),
    )
    print(json.dumps(payload, indent=2, sort_keys=True) if args.json_out else _render_assign(payload))
    return EXIT_OK


def _cmd_reconcile(args) -> int:
    assignment = build_assignment(
        args.project, args.task, args.revision, args.attempt, "reconcile", "reconcile"
    )
    payload = reconcile(
        assignment, apply=args.apply, timeout=bounded_timeout(args.timeout),
        journal=_state_dir(args),
    )
    print(json.dumps(payload, indent=2, sort_keys=True) if args.json_out else
          f"reconcile {payload['result']} · candidates {payload['candidates']}" +
          (f" · {payload['threadId']}" if payload.get("threadId") else ""))
    return EXIT_OK


def _cmd_validate_reply(args) -> int:
    journal = _state_dir(args)
    assignment = build_assignment(
        args.project, args.task, args.revision, args.attempt, "reply", "reply"
    )
    entry = journal.find(assignment.key())
    if not entry:
        raise SlpError("missing", "no journal entry for this assignment")
    if args.file in (None, "-"):
        raw = sys.stdin.read(MAX_JSON + 1)
    else:
        path = Path(args.file)
        if not path.is_file():
            raise SlpError("usage", "reply file not found")
        raw = path.read_text(encoding="utf-8", errors="replace")[: MAX_JSON + 1]
    if len(raw) > MAX_JSON:
        raise SlpError("malformed", "reply is too large")
    payload = parse_json(raw, "reply")
    result = bind_reply(entry, payload, expect_build=args.expect_build,
                        timeout=bounded_timeout(args.timeout))
    print(json.dumps(result, indent=2, sort_keys=True))
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slp/t3.py",
        description="SLP/1 local T3 adapter (read-only unless --execute and SLP_T3_PILOT=1)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def common(target, timeout=True, json_out=True, state=True):
        if timeout:
            target.add_argument("--timeout", default=DEFAULT_TIMEOUT)
        if json_out:
            target.add_argument("--json", dest="json_out", action="store_true")
        if state:
            target.add_argument("--state-dir", default=None, help="test override for the journal")

    pre = sub.add_parser("preflight", help="check host and t3 environment pins")
    pre.add_argument("--project")
    common(pre)
    pre.set_defaults(func=_cmd_preflight)

    listing = sub.add_parser("list", help="read-only thread list for an allowlisted project")
    listing.add_argument("--project", required=True)
    common(listing)
    listing.set_defaults(func=_cmd_list)

    show = sub.add_parser("show", help="read-only thread show")
    show.add_argument("thread")
    show.add_argument("--messages", type=int, default=0)
    common(show, state=False)
    show.set_defaults(func=_cmd_show)

    assign_parser = sub.add_parser("assign", help="dry-run an assignment; --execute is opt-in")
    assign_parser.add_argument("--project", required=True)
    assign_parser.add_argument("--task", required=True)
    assign_parser.add_argument("--revision", type=int, required=True)
    assign_parser.add_argument("--attempt", type=int, required=True)
    assign_parser.add_argument("--scope", required=True)
    assign_parser.add_argument("--goal", required=True)
    assign_parser.add_argument("--check", action="append", default=[])
    assign_parser.add_argument("--constraint", action="append", default=[])
    assign_parser.add_argument("--execute", action="store_true")
    common(assign_parser)
    assign_parser.set_defaults(func=_cmd_assign)

    rec = sub.add_parser("reconcile", help="resolve an ambiguous start; never starts a thread")
    rec.add_argument("--project", required=True)
    rec.add_argument("--task", required=True)
    rec.add_argument("--revision", type=int, required=True)
    rec.add_argument("--attempt", type=int, required=True)
    rec.add_argument("--apply", action="store_true")
    common(rec)
    rec.set_defaults(func=_cmd_reconcile)

    reply = sub.add_parser("validate-reply", help="validate a peer reply against journal and T3")
    reply.add_argument("--project", required=True)
    reply.add_argument("--task", required=True)
    reply.add_argument("--revision", type=int, required=True)
    reply.add_argument("--attempt", type=int, required=True)
    reply.add_argument("--file", default="-")
    reply.add_argument("--expect-build", default=None)
    common(reply)
    reply.set_defaults(func=_cmd_validate_reply)
    return parser


def main(argv=None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    try:
        return int(args.func(args))
    except SlpError as exc:
        print(f"error[{exc.kind}]: {scrub(exc, 500)}", file=sys.stderr)
        return exc.code
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
