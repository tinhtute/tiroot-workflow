#!/usr/bin/env python3
"""SLP/1 local task store. Python stdlib + SQLite, single authoritative store.

Scope (plans/slp/01.md): task claims, dependencies, revision guards, handoff
and acceptance gates. No T3 transport, no CLI calls, no subprocesses: untrusted
peer text can never trigger commands from this module.

Boundaries:
  * One host, one database file. Atomicity comes from SQLite ``BEGIN IMMEDIATE``
    transactions, not from a broker.
  * A ``Store`` owns one connection; use one ``Store`` per thread or process
    (WAL + ``busy_timeout`` makes cross-process claims safe).
  * All mutators take ``expected_revision`` and raise ``StaleRevision`` rather
    than overwriting newer state.
  * Evidence is a *relative* path, optionally checked against
    ``evidence_root``; absolute paths and ``..`` traversal are rejected.
  * Task lifecycle (contract): BACKLOG -> PLANNED -> READY -> IMPLEMENTING ->
    VERIFYING -> REVIEWING -> ACCEPTED -> DONE (local) or RELEASED ->
    LIVE_VERIFIED -> DONE. REWORK is an event: it invalidates evidence and
    starts a new attempt. BLOCKED, ESCALATED, WAITING, FAILED, SUPERSEDED,
    PAUSED, ROLLED_BACK carry a reason and (except SUPERSEDED/ROLLED_BACK) can
    be resumed.

This module intentionally has no import-time side effects and creates no
package: phase 01 owns only ``slp/store.py`` and ``tests/test_store.py``.
"""

import json
import re
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

SCHEMA_VERSION = 1

STATES = (
    "BACKLOG",
    "PLANNED",
    "READY",
    "IMPLEMENTING",
    "VERIFYING",
    "REVIEWING",
    "ACCEPTED",
    "RELEASED",
    "LIVE_VERIFIED",
    "DONE",
    "BLOCKED",
    "ESCALATED",
    "WAITING",
    "FAILED",
    "PAUSED",
    "SUPERSEDED",
    "ROLLED_BACK",
)

#: States that pause a task and must record a reason.
HOLD_STATES = frozenset({"BLOCKED", "ESCALATED", "WAITING", "FAILED", "PAUSED"})
#: No further transitions from these.
TERMINAL_STATES = frozenset({"DONE", "SUPERSEDED", "ROLLED_BACK"})
#: A dependency counts as satisfied once review accepted it.
DEP_SATISFIED = frozenset({"ACCEPTED", "RELEASED", "LIVE_VERIFIED", "DONE"})
#: States allowed to hold the single writer slot for a project+scope.
WRITER_STATES = frozenset({"IMPLEMENTING"})
#: Where acceptance may be revoked by a new run.
ACCEPTANCE_STATES = frozenset({"ACCEPTED", "RELEASED", "LIVE_VERIFIED"})

CHECK_VERDICTS = ("pass", "fail")
FINDING_VERDICTS = ("blocker", "issue", "nit")
#: Open findings with these verdicts block acceptance ("no false DONE").
BLOCKING_FINDING_VERDICTS = ("blocker", "issue")

ASSIGNMENT_STATES = ("pending", "confirmed", "unknown", "failed", "superseded")

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


# --------------------------------------------------------------------------
# errors


class StoreError(Exception):
    """Base class for every rejection raised by the store."""

    code = "store_error"


class InvalidInput(StoreError, ValueError):
    """Malformed argument (bad id, empty reason, unknown verdict, ...)."""

    code = "invalid_input"


class TaskNotFound(StoreError, KeyError):
    code = "task_not_found"

    def __str__(self) -> str:  # KeyError quotes look like tuples otherwise
        return f"task not found: {self.args[0]}"


class StaleRevision(StoreError):
    """Caller acted on an outdated revision; the store refuses to overwrite."""

    code = "stale_revision"

    def __init__(self, task_id: str, expected: int, actual: int) -> None:
        self.task_id = task_id
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"stale revision for {task_id}: expected {expected}, actual {actual}"
        )


class Conflict(StoreError):
    """The requested action is impossible in the current state."""

    code = "conflict"


class GateFailure(StoreError):
    """A gate (checks, evidence, dependency, approval) is not satisfied."""

    code = "gate_failure"


class DependencyError(GateFailure):
    code = "dependency"


class DuplicateAssignment(Conflict):
    code = "duplicate_assignment"


class StoreUnavailable(StoreError):
    code = "store_unavailable"


# --------------------------------------------------------------------------
# values


@dataclass(frozen=True)
class Task:
    id: str
    project: str
    goal: str
    scope: str
    state: str
    owner: str | None
    revision: int
    attempt: int
    priority: int
    thread_id: str | None
    latest_run_id: str | None
    build: str | None
    release_required: bool
    resume_state: str | None
    reason: str | None
    accepted_by: str | None
    accepted_at: str | None
    release_by: str | None
    created_at: str
    updated_at: str

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "project": self.project,
            "goal": self.goal,
            "scope": self.scope,
            "state": self.state,
            "owner": self.owner,
            "revision": self.revision,
            "attempt": self.attempt,
            "priority": self.priority,
            "thread_id": self.thread_id,
            "latest_run_id": self.latest_run_id,
            "build": self.build,
            "releaseRequired": self.release_required,
            "resume_state": self.resume_state,
            "reason": self.reason,
            "accepted_by": self.accepted_by,
            "accepted_at": self.accepted_at,
            "release_by": self.release_by,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class Assignment:
    task_id: str
    revision: int
    attempt: int
    state: str
    thread_id: str | None
    latest_run_id: str | None
    note: str | None
    created_at: str
    confirmed_at: str | None

    def to_dict(self) -> dict:
        return {
            "task": self.task_id,
            "revision": self.revision,
            "attempt": self.attempt,
            "state": self.state,
            "threadId": self.thread_id,
            "latestRunId": self.latest_run_id,
            "note": self.note,
            "created_at": self.created_at,
            "confirmed_at": self.confirmed_at,
        }


# --------------------------------------------------------------------------
# validation helpers


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _validate_task_id(value: object, field: str = "task id") -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field} must be a string")
    if ".." in value or not _ID_RE.match(value):
        raise InvalidInput(f"invalid {field}: {value!r}")
    return value


def _validate_name(value: object, field: str = "name") -> str:
    if not isinstance(value, str) or not _NAME_RE.match(value):
        raise InvalidInput(f"invalid {field}: {value!r}")
    return value


def _validate_text(value: object, field: str, *, limit: int = 512) -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidInput(f"{field} must not be empty")
    if len(text) > limit:
        raise InvalidInput(f"{field} is longer than {limit} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise InvalidInput(f"{field} contains control characters")
    return text


def _validate_verdict(value: object, allowed: tuple[str, ...]) -> str:
    if value not in allowed:
        raise InvalidInput(f"unknown verdict {value!r}; expected one of {allowed}")
    return value  # type: ignore[return-value]


def _validate_evidence(value: object) -> str:
    """Evidence must be a relative POSIX path inside the evidence root."""
    if not isinstance(value, str):
        raise InvalidInput("evidence must be a relative path string")
    text = value.strip()
    if not text:
        raise InvalidInput("evidence path must not be empty")
    if len(text) > 512:
        raise InvalidInput("evidence path is too long")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise InvalidInput("evidence path contains control characters")
    if "\\" in text:
        raise InvalidInput("evidence path must use '/' separators")
    if text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        raise InvalidInput(f"evidence path must be relative: {text!r}")
    parts = PurePosixPath(text).parts
    if not parts or any(part in ("..", "") for part in parts):
        raise InvalidInput(f"evidence path must not traverse: {text!r}")
    return text


# --------------------------------------------------------------------------
# store

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id               TEXT PRIMARY KEY,
    project          TEXT NOT NULL,
    goal             TEXT NOT NULL,
    scope            TEXT NOT NULL,
    state            TEXT NOT NULL,
    owner            TEXT,
    revision         INTEGER NOT NULL,
    attempt          INTEGER NOT NULL,
    priority         INTEGER NOT NULL DEFAULT 0,
    thread_id        TEXT,
    latest_run_id    TEXT,
    build            TEXT,
    release_required INTEGER NOT NULL DEFAULT 0,
    resume_state     TEXT,
    reason           TEXT,
    accepted_by      TEXT,
    accepted_at      TEXT,
    release_by       TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    CHECK (state IN (
        'BACKLOG','PLANNED','READY','IMPLEMENTING','VERIFYING','REVIEWING',
        'ACCEPTED','RELEASED','LIVE_VERIFIED','DONE','BLOCKED','ESCALATED',
        'WAITING','FAILED','PAUSED','SUPERSEDED','ROLLED_BACK'
    )),
    CHECK (release_required IN (0, 1))
);

CREATE TABLE IF NOT EXISTS task_checks (
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    name    TEXT NOT NULL,
    PRIMARY KEY (task_id, name)
);

CREATE TABLE IF NOT EXISTS checks (
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    verdict     TEXT NOT NULL CHECK (verdict IN ('pass','fail')),
    evidence    TEXT NOT NULL,
    build       TEXT,
    revision    INTEGER NOT NULL,
    attempt     INTEGER NOT NULL,
    note        TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (task_id, name)
);

CREATE TABLE IF NOT EXISTS deps (
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    depends_on TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, depends_on),
    CHECK (task_id <> depends_on)
);

CREATE TABLE IF NOT EXISTS findings (
    task_id     TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    finding_id  TEXT NOT NULL,
    verdict     TEXT NOT NULL CHECK (verdict IN ('blocker','issue','nit')),
    evidence    TEXT NOT NULL,
    owner       TEXT,
    next_step   TEXT,
    status      TEXT NOT NULL DEFAULT 'OPEN'
                CHECK (status IN ('OPEN','RESOLVED','SUPERSEDED','REJECTED')),
    revision    INTEGER NOT NULL,
    attempt     INTEGER NOT NULL,
    created_at  TEXT NOT NULL,
    resolved_at TEXT,
    resolution  TEXT,
    PRIMARY KEY (task_id, finding_id)
);

CREATE TABLE IF NOT EXISTS owners (
    task_id    TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    revision   INTEGER NOT NULL,
    attempt    INTEGER NOT NULL,
    owner      TEXT NOT NULL,
    reason     TEXT,
    recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS assignments (
    task_id       TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    revision      INTEGER NOT NULL,
    attempt       INTEGER NOT NULL,
    state         TEXT NOT NULL
                  CHECK (state IN ('pending','confirmed','unknown','failed','superseded')),
    thread_id     TEXT,
    latest_run_id TEXT,
    note          TEXT,
    created_at    TEXT NOT NULL,
    confirmed_at  TEXT,
    PRIMARY KEY (task_id, revision, attempt)
);

CREATE TABLE IF NOT EXISTS events (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id   TEXT NOT NULL,
    at        TEXT NOT NULL,
    kind      TEXT NOT NULL,
    from_state TEXT,
    to_state  TEXT,
    actor     TEXT,
    revision  INTEGER,
    attempt   INTEGER,
    detail    TEXT
);
"""


class Store:
    """SQLite-backed task store with atomic claims and revision guards."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        evidence_root: str | Path | None = None,
        timeout: float = 5.0,
    ) -> None:
        self.path = str(db_path)
        self.timeout = float(timeout)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.evidence_root = Path(evidence_root).resolve() if evidence_root else None
        self._conn = sqlite3.connect(
            self.path, timeout=self.timeout, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        try:
            self._conn.execute(f"PRAGMA busy_timeout={int(self.timeout * 1000)}")
            self._conn.execute("PRAGMA foreign_keys=ON")
            # WAL is an optimisation, not a correctness requirement: concurrent
            # first-open may briefly hold the write lock.
            try:
                self._exec_retry("PRAGMA journal_mode=WAL")
                self._exec_retry("PRAGMA synchronous=NORMAL")
            except StoreUnavailable:
                pass
            # executescript commits implicitly, so keep it outside the tx.
            self._script_retry(_SCHEMA)
            with self._tx():
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key='schema_version'"
                ).fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT OR IGNORE INTO meta(key, value) "
                        "VALUES('schema_version', ?)",
                        (str(SCHEMA_VERSION),),
                    )
                elif int(row["value"]) != SCHEMA_VERSION:
                    raise StoreUnavailable(
                        f"unsupported schema version {row['value']} "
                        f"(expected {SCHEMA_VERSION})"
                    )
        except Exception:
            self._conn.close()
            raise

    # -- connection / transactions -----------------------------------------

    def _exec_retry(self, sql: str) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.execute(sql)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise StoreUnavailable(str(exc)) from exc
                time.sleep(0.01)

    def _script_retry(self, script: str) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.executescript(script)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise StoreUnavailable(str(exc)) from exc
                time.sleep(0.01)

    @contextmanager
    def _tx(self):
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise StoreUnavailable(str(exc)) from exc
                time.sleep(0.01)
        try:
            yield
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        else:
            self._conn.execute("COMMIT")

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # -- reads --------------------------------------------------------------

    def _load(self, task_id: str) -> sqlite3.Row:
        row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            raise TaskNotFound(task_id)
        return row

    def _task(self, task_id: str) -> Task:
        return self._row_to_task(self._load(task_id))

    @staticmethod
    def _row_to_task(row: sqlite3.Row) -> Task:
        return Task(
            id=row["id"],
            project=row["project"],
            goal=row["goal"],
            scope=row["scope"],
            state=row["state"],
            owner=row["owner"],
            revision=row["revision"],
            attempt=row["attempt"],
            priority=row["priority"],
            thread_id=row["thread_id"],
            latest_run_id=row["latest_run_id"],
            build=row["build"],
            release_required=bool(row["release_required"]),
            resume_state=row["resume_state"],
            reason=row["reason"],
            accepted_by=row["accepted_by"],
            accepted_at=row["accepted_at"],
            release_by=row["release_by"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def get(self, task_id: str) -> Task:
        _validate_task_id(task_id)
        return self._task(task_id)

    def list_tasks(
        self, *, project: str | None = None, state: str | None = None
    ) -> list[Task]:
        sql = "SELECT * FROM tasks"
        clauses: list[str] = []
        params: list[object] = []
        if project is not None:
            clauses.append("project=?")
            params.append(_validate_text(project, "project", limit=128))
        if state is not None:
            if state not in STATES:
                raise InvalidInput(f"unknown state {state!r}")
            clauses.append("state=?")
            params.append(state)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY priority DESC, created_at, id"
        return [self._row_to_task(r) for r in self._conn.execute(sql, params)]

    def dependency_ids(self, task_id: str) -> list[str]:
        _validate_task_id(task_id)
        self._load(task_id)
        rows = self._conn.execute(
            "SELECT depends_on FROM deps WHERE task_id=? ORDER BY depends_on",
            (task_id,),
        )
        return [r["depends_on"] for r in rows]

    def unresolved_dependencies(self, task_id: str) -> list[dict]:
        _validate_task_id(task_id)
        self._load(task_id)
        placeholders = ", ".join("?" for _ in DEP_SATISFIED)
        rows = self._conn.execute(
            f"""SELECT d.depends_on AS id, t.state AS state
                  FROM deps d JOIN tasks t ON t.id = d.depends_on
                 WHERE d.task_id=? AND t.state NOT IN ({placeholders})
                 ORDER BY d.depends_on""",
            (task_id, *sorted(DEP_SATISFIED)),
        )
        return [{"id": r["id"], "state": r["state"]} for r in rows]

    def history(self, task_id: str) -> list[dict]:
        _validate_task_id(task_id)
        self._load(task_id)
        rows = self._conn.execute(
            "SELECT * FROM events WHERE task_id=? ORDER BY seq", (task_id,)
        )
        return [
            {
                "seq": r["seq"],
                "at": r["at"],
                "kind": r["kind"],
                "from": r["from_state"],
                "to": r["to_state"],
                "actor": r["actor"],
                "revision": r["revision"],
                "attempt": r["attempt"],
                "detail": json.loads(r["detail"]) if r["detail"] else None,
            }
            for r in rows
        ]

    def findings(self, task_id: str, *, status: str | None = None) -> list[dict]:
        _validate_task_id(task_id)
        self._load(task_id)
        sql = "SELECT * FROM findings WHERE task_id=?"
        params: list[object] = [task_id]
        if status is not None:
            if status not in ("OPEN", "RESOLVED", "SUPERSEDED", "REJECTED"):
                raise InvalidInput(f"unknown finding status {status!r}")
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY finding_id"
        return [
            {
                "id": r["finding_id"],
                "verdict": r["verdict"],
                "evidence": r["evidence"],
                "owner": r["owner"],
                "next": r["next_step"],
                "status": r["status"],
                "revision": r["revision"],
                "attempt": r["attempt"],
                "resolution": r["resolution"],
            }
            for r in self._conn.execute(sql, params)
        ]

    def snapshot(self, task_id: str) -> dict:
        """Everything an adapter needs for one task, in one call."""
        task = self.get(task_id)
        checks = [
            {
                "name": r["name"],
                "verdict": r["verdict"],
                "evidence": r["evidence"],
                "build": r["build"],
                "revision": r["revision"],
                "attempt": r["attempt"],
            }
            for r in self._conn.execute(
                "SELECT * FROM checks WHERE task_id=? ORDER BY name", (task_id,)
            )
        ]
        return {
            "task": task.to_dict(),
            "required_checks": [
                r["name"]
                for r in self._conn.execute(
                    "SELECT name FROM task_checks WHERE task_id=? ORDER BY name",
                    (task_id,),
                )
            ],
            "checks": checks,
            "findings": self.findings(task_id),
            "dependencies": self.dependency_ids(task_id),
            "unresolved_dependencies": self.unresolved_dependencies(task_id),
            "assignments": [a.to_dict() for a in self.assignments(task_id)],
        }

    # -- internal writes ----------------------------------------------------

    def _event(
        self,
        task_id: str,
        kind: str,
        actor: str | None,
        *,
        from_state: str | None,
        to_state: str | None,
        revision: int | None,
        attempt: int | None,
        detail: object = None,
    ) -> None:
        self._conn.execute(
            """INSERT INTO events(task_id, at, kind, from_state, to_state, actor,
                                  revision, attempt, detail)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            (
                task_id,
                _now(),
                kind,
                from_state,
                to_state,
                actor,
                revision,
                attempt,
                json.dumps(detail, sort_keys=True) if detail is not None else None,
            ),
        )

    def _update(
        self,
        row: sqlite3.Row,
        fields: dict,
        *,
        kind: str,
        actor: str | None,
        bump: bool = True,
        detail: object = None,
    ) -> Task:
        now = _now()
        revision = row["revision"] + (1 if bump else 0)
        cols = list(fields)
        assignments = [f"{col}=?" for col in cols] + ["updated_at=?", "revision=?"]
        sql = (
            "UPDATE tasks SET "
            + ", ".join(assignments)
            + " WHERE id=? AND revision=?"
        )
        params = [fields[col] for col in cols] + [
            now,
            revision,
            row["id"],
            row["revision"],
        ]
        cur = self._conn.execute(sql, params)
        if cur.rowcount != 1:
            current = self._load(row["id"])
            raise StaleRevision(row["id"], row["revision"], current["revision"])
        self._event(
            row["id"],
            kind,
            actor,
            from_state=row["state"],
            to_state=fields.get("state", row["state"]),
            revision=revision,
            attempt=fields.get("attempt", row["attempt"]),
            detail=detail,
        )
        return self._task(row["id"])

    def _guard(self, row: sqlite3.Row, expected_revision: int | None) -> None:
        if expected_revision is None:
            raise InvalidInput("expected_revision is required for mutations")
        if not isinstance(expected_revision, int) or isinstance(expected_revision, bool):
            raise InvalidInput("expected_revision must be an integer")
        if expected_revision != row["revision"]:
            raise StaleRevision(row["id"], expected_revision, row["revision"])

    def _require_state(self, row: sqlite3.Row, *states: str) -> None:
        if row["state"] not in states:
            raise Conflict(
                f"{row['id']} is {row['state']}, expected one of {states}"
            )

    def _require_actor(self, actor: str | None, field: str = "actor") -> str:
        return _validate_text(actor, field, limit=128)

    def _require_owner(self, row: sqlite3.Row, actor: str) -> None:
        if not row["owner"] or row["owner"] != actor:
            raise Conflict(
                f"{row['id']} is owned by {row['owner']!r}, not {actor!r}"
            )

    def _check_evidence(self, evidence: str) -> str:
        path = _validate_evidence(evidence)
        if self.evidence_root is not None:
            root = self.evidence_root
            target = (root / path).resolve()
            if not target.is_relative_to(root):
                raise InvalidInput(f"evidence path escapes root: {path!r}")
            if not target.is_file():
                raise GateFailure(f"evidence not found: {path}")
        return path

    def _owners_this_attempt(self, row: sqlite3.Row) -> set[str]:
        rows = self._conn.execute(
            """SELECT owner FROM owners
                WHERE task_id=? AND revision<=? AND attempt=?""",
            (row["id"], row["revision"], row["attempt"]),
        )
        return {r["owner"] for r in rows} | ({row["owner"]} if row["owner"] else set())

    def _check_report(self, row: sqlite3.Row) -> dict:
        required = [
            r["name"]
            for r in self._conn.execute(
                "SELECT name FROM task_checks WHERE task_id=?", (row["id"],)
            )
        ]
        recorded = {
            r["name"]: r
            for r in self._conn.execute(
                "SELECT * FROM checks WHERE task_id=?", (row["id"],)
            )
        }
        # Evidence from an older attempt is not "stale but usable": it is
        # simply missing for this attempt (REWORK invalidates it).
        current = {
            name: value
            for name, value in recorded.items()
            if value["attempt"] == row["attempt"]
        }
        missing = sorted(name for name in required if name not in current)
        failing = sorted(
            name
            for name in required
            if name in current and current[name]["verdict"] != "pass"
        )
        stale = sorted(
            name
            for name in required
            if name in current
            and (current[name]["build"] or None) != (row["build"] or None)
        )
        return {
            "required": required,
            "missing": missing,
            "failing": failing,
            "stale": stale,
            "recorded": sorted(recorded),
        }

    def _open_blocking_findings(self, task_id: str) -> list[str]:
        placeholders = ", ".join("?" for _ in BLOCKING_FINDING_VERDICTS)
        rows = self._conn.execute(
            f"""SELECT finding_id FROM findings
                 WHERE task_id=? AND status='OPEN'
                   AND verdict IN ({placeholders})
                 ORDER BY finding_id""",
            (task_id, *BLOCKING_FINDING_VERDICTS),
        )
        return [r["finding_id"] for r in rows]

    # -- definition ---------------------------------------------------------

    def create_task(
        self,
        task_id: str,
        *,
        project: str,
        goal: str,
        scope: str,
        checks: object = (),
        dependencies: object = (),
        release_required: bool = False,
        priority: int = 0,
        owner: str | None = None,
        actor: str | None = None,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        project_text = _validate_text(project, "project", limit=128)
        goal_text = _validate_text(goal, "goal", limit=2048)
        scope_text = _validate_text(scope, "scope", limit=128)
        if not isinstance(release_required, bool):
            raise InvalidInput("release_required must be a boolean")
        if not isinstance(priority, int) or isinstance(priority, bool):
            raise InvalidInput("priority must be an integer")
        if not 0 <= priority <= 1000:
            raise InvalidInput("priority must be between 0 and 1000")
        owner_id = self._require_actor(owner, "owner") if owner is not None else None
        if isinstance(checks, (str, bytes)) or not hasattr(checks, "__iter__"):
            raise InvalidInput("checks must be a list of names")
        if isinstance(dependencies, (str, bytes)) or not hasattr(
            dependencies, "__iter__"
        ):
            raise InvalidInput("dependencies must be a list of task ids")
        check_names = list(dict.fromkeys(_validate_name(n, "check name") for n in checks))
        actor_id = actor or "system"
        now = _now()

        with self._tx():
            if self._conn.execute(
                "SELECT 1 FROM tasks WHERE id=?", (task_id,)
            ).fetchone():
                raise Conflict(f"task already exists: {task_id}")
            self._conn.execute(
                """INSERT INTO tasks(id, project, goal, scope, state, owner, revision,
                                     attempt, priority, thread_id, latest_run_id, build,
                                     release_required, resume_state, reason, accepted_by,
                                     accepted_at, release_by, created_at, updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    task_id,
                    project_text,
                    goal_text,
                    scope_text,
                    "BACKLOG",
                    owner_id,
                    1,
                    1,
                    priority,
                    None,
                    None,
                    None,
                    1 if release_required else 0,
                    None,
                    None,
                    None,
                    None,
                    None,
                    now,
                    now,
                ),
            )
            self._conn.executemany(
                "INSERT INTO task_checks(task_id, name) VALUES(?, ?)",
                [(task_id, name) for name in check_names],
            )
            for dep in dependencies:
                dep_id = _validate_task_id(dep, "dependency id")
                if dep_id == task_id:
                    raise DependencyError("a task cannot depend on itself")
                if not self._conn.execute(
                    "SELECT 1 FROM tasks WHERE id=?", (dep_id,)
                ).fetchone():
                    raise DependencyError(f"unknown dependency: {dep_id}")
                self._conn.execute(
                    "INSERT INTO deps(task_id, depends_on) VALUES(?, ?)",
                    (task_id, dep_id),
                )
            self._event(
                task_id,
                "CREATED",
                actor_id,
                from_state=None,
                to_state="BACKLOG",
                revision=1,
                attempt=1,
                detail={"checks": check_names, "releaseRequired": release_required},
            )
            return self._task(task_id)

    def plan(self, task_id: str, *, expected_revision: int, actor: str) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "BACKLOG")
            if not self._conn.execute(
                "SELECT 1 FROM task_checks WHERE task_id=?", (task_id,)
            ).fetchone():
                raise GateFailure("a planned task needs at least one required check")
            return self._update(
                row, {"state": "PLANNED"}, kind="PLANNED", actor=actor_id
            )

    def add_dependency(
        self, task_id: str, depends_on: str, *, expected_revision: int, actor: str
    ) -> Task:
        task_id = _validate_task_id(task_id)
        depends_on = _validate_task_id(depends_on, "dependency id")
        actor_id = self._require_actor(actor)
        if task_id == depends_on:
            raise DependencyError("a task cannot depend on itself")
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            if row["state"] in TERMINAL_STATES:
                raise Conflict(f"{task_id} is {row['state']}")
            if not self._conn.execute(
                "SELECT 1 FROM tasks WHERE id=?", (depends_on,)
            ).fetchone():
                raise DependencyError(f"unknown dependency: {depends_on}")
            if self._conn.execute(
                "SELECT 1 FROM deps WHERE task_id=? AND depends_on=?",
                (task_id, depends_on),
            ).fetchone():
                raise Conflict(f"{task_id} already depends on {depends_on}")
            cycle = self._conn.execute(
                """WITH RECURSIVE chain(id) AS (
                       SELECT depends_on FROM deps WHERE task_id=?
                       UNION
                       SELECT d.depends_on FROM deps d JOIN chain c ON d.task_id=c.id
                   )
                   SELECT 1 FROM chain WHERE id=? LIMIT 1""",
                (depends_on, task_id),
            ).fetchone()
            if cycle:
                raise DependencyError(
                    f"{depends_on} already depends on {task_id}; cycle rejected"
                )
            self._conn.execute(
                "INSERT INTO deps(task_id, depends_on) VALUES(?, ?)",
                (task_id, depends_on),
            )
            return self._update(
                row,
                {},
                kind="DEPENDENCY_ADDED",
                actor=actor_id,
                detail={"depends_on": depends_on},
            )

    def mark_ready(self, task_id: str, *, expected_revision: int, actor: str) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "PLANNED")
            unresolved = self.unresolved_dependencies(task_id)
            if unresolved:
                raise DependencyError(
                    f"{task_id} waits on {[d['id'] for d in unresolved]}"
                )
            return self._update(
                row, {"state": "READY"}, kind="READY", actor=actor_id
            )

    def promote_dependents(self, task_id: str, *, actor: str) -> list[str]:
        """Move PLANNED dependents to READY once their deps are satisfied."""
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        promoted: list[str] = []
        with self._tx():
            self._load(task_id)
            candidates = [
                r["task_id"]
                for r in self._conn.execute(
                    "SELECT task_id FROM deps WHERE depends_on=?", (task_id,)
                )
            ]
            for candidate in sorted(candidates):
                row = self._load(candidate)
                if row["state"] != "PLANNED" or self.unresolved_dependencies(candidate):
                    continue
                self._update(
                    row,
                    {"state": "READY"},
                    kind="READY",
                    actor=actor_id,
                    detail={"promoted_by": task_id},
                )
                promoted.append(candidate)
        return promoted

    # -- claims -------------------------------------------------------------

    def claim(
        self,
        task_id: str,
        owner: str,
        *,
        expected_revision: int,
    ) -> Task:
        """Atomically take the single writer slot for READY task ``task_id``."""
        task_id = _validate_task_id(task_id)
        owner_id = self._require_actor(owner, "owner")
        if expected_revision is None:
            raise InvalidInput("expected_revision is required for claims")
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "READY")
            unresolved = self.unresolved_dependencies(task_id)
            if unresolved:
                raise DependencyError(
                    f"{task_id} waits on {[d['id'] for d in unresolved]}"
                )
            placeholders = ", ".join("?" for _ in WRITER_STATES)
            busy = self._conn.execute(
                f"""SELECT id, owner FROM tasks
                     WHERE project=? AND scope=? AND state IN ({placeholders})
                       AND id<>?""",
                (row["project"], row["scope"], *sorted(WRITER_STATES), task_id),
            ).fetchone()
            if busy is not None:
                raise Conflict(
                    f"one writer per scope: {row['project']}/{row['scope']} "
                    f"already claimed by {busy['owner']} ({busy['id']})"
                )
            task = self._update(
                row,
                {
                    "state": "IMPLEMENTING",
                    "owner": owner_id,
                    "build": None,
                    "thread_id": None,
                    "latest_run_id": None,
                    "accepted_by": None,
                    "accepted_at": None,
                    "release_by": None,
                    "resume_state": None,
                    "reason": None,
                },
                kind="CLAIMED",
                actor=owner_id,
            )
            self._conn.execute(
                """INSERT INTO owners(task_id, revision, attempt, owner, reason,
                                      recorded_at)
                   VALUES(?,?,?,?,?,?)""",
                (task_id, task.revision, task.attempt, owner_id, "claim", _now()),
            )
            return task

    def claim_next(
        self,
        owner: str,
        *,
        project: str | None = None,
        scope: str | None = None,
        max_attempts: int = 25,
    ) -> Task | None:
        """Claim the highest-priority READY task this owner may take."""
        owner_id = self._require_actor(owner, "owner")
        project_text = (
            _validate_text(project, "project", limit=128) if project else None
        )
        scope_text = _validate_text(scope, "scope", limit=128) if scope else None
        dep_placeholders = ", ".join("?" for _ in DEP_SATISFIED)
        writer_placeholders = ", ".join("?" for _ in WRITER_STATES)
        for _ in range(max(1, max_attempts)):
            sql = f"""SELECT t.id, t.revision FROM tasks t
                       WHERE t.state='READY'
                         AND NOT EXISTS (
                             SELECT 1 FROM deps d JOIN tasks dep ON dep.id=d.depends_on
                              WHERE d.task_id=t.id
                                AND dep.state NOT IN ({dep_placeholders}))
                         AND NOT EXISTS (
                             SELECT 1 FROM tasks w
                              WHERE w.project=t.project AND w.scope=t.scope
                                AND w.state IN ({writer_placeholders})
                                AND w.id<>t.id)"""
            params: list[object] = [*sorted(DEP_SATISFIED), *sorted(WRITER_STATES)]
            if project_text:
                sql += " AND t.project=?"
                params.append(project_text)
            if scope_text:
                sql += " AND t.scope=?"
                params.append(scope_text)
            sql += " ORDER BY t.priority DESC, t.created_at, t.id LIMIT 1"
            candidate = self._conn.execute(sql, params).fetchone()
            if candidate is None:
                return None
            try:
                return self.claim(
                    candidate["id"],
                    owner_id,
                    expected_revision=candidate["revision"],
                )
            except (Conflict, StaleRevision):
                continue
        return None

    # -- work evidence ------------------------------------------------------

    def set_build(
        self, task_id: str, build: str, *, expected_revision: int, actor: str
    ) -> Task:
        task_id = _validate_task_id(task_id)
        build_text = _validate_text(build, "build", limit=128)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "IMPLEMENTING", "VERIFYING")
            self._require_owner(row, actor_id)
            return self._update(
                row, {"build": build_text}, kind="BUILD_SET", actor=actor_id
            )

    def start_verification(
        self, task_id: str, *, expected_revision: int, actor: str
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "IMPLEMENTING")
            self._require_owner(row, actor_id)
            if not row["build"]:
                raise GateFailure("set a build before verification")
            return self._update(
                row, {"state": "VERIFYING"}, kind="VERIFYING", actor=actor_id
            )

    def record_check(
        self,
        task_id: str,
        name: str,
        *,
        verdict: str,
        evidence: str,
        expected_revision: int,
        actor: str,
        build: str | None = None,
        note: str | None = None,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        name = _validate_name(name, "check name")
        verdict = _validate_verdict(verdict, CHECK_VERDICTS)
        evidence_path = self._check_evidence(evidence)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "IMPLEMENTING", "VERIFYING")
            self._require_owner(row, actor_id)
            if not row["build"]:
                raise GateFailure("set a build before recording checks")
            if build is not None and build != row["build"]:
                raise GateFailure(
                    f"stale build for {name}: {build!r} != {row['build']!r}"
                )
            self._conn.execute(
                """INSERT INTO checks(task_id, name, verdict, evidence, build,
                                      revision, attempt, note, recorded_at)
                   VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(task_id, name) DO UPDATE SET
                       verdict=excluded.verdict,
                       evidence=excluded.evidence,
                       build=excluded.build,
                       revision=excluded.revision,
                       attempt=excluded.attempt,
                       note=excluded.note,
                       recorded_at=excluded.recorded_at""",
                (
                    task_id,
                    name,
                    verdict,
                    evidence_path,
                    row["build"],
                    row["revision"],
                    row["attempt"],
                    _validate_text(note, "note", limit=1024) if note else None,
                    _now(),
                ),
            )
            return self._update(
                row,
                {},
                kind="CHECK_RECORDED",
                actor=actor_id,
                bump=False,
                detail={"check": name, "verdict": verdict, "evidence": evidence_path},
            )

    def submit_review(
        self, task_id: str, *, expected_revision: int, actor: str
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "VERIFYING", "IMPLEMENTING")
            self._require_owner(row, actor_id)
            report = self._check_report(row)
            verified = (
                set(report["required"])
                - set(report["missing"])
                - set(report["failing"])
                - set(report["stale"])
            )
            if not verified or report["failing"] or report["stale"]:
                raise GateFailure(
                    f"cannot submit {task_id} for review: "
                    f"verified={sorted(verified)} "
                    f"missing={report['missing']} "
                    f"failing={report['failing']} stale={report['stale']}"
                )
            # Incomplete evidence may start review; acceptance is the strict
            # gate (it refuses missing, failing, stale checks and open findings).
            return self._update(
                row,
                {"state": "REVIEWING"},
                kind="REVIEWING",
                actor=actor_id,
                detail={"unproven": report["missing"]},
            )

    # -- review / findings --------------------------------------------------

    def record_finding(
        self,
        task_id: str,
        finding_id: str,
        *,
        verdict: str,
        evidence: str,
        expected_revision: int,
        actor: str,
        owner: str | None = None,
        next_step: str | None = None,
    ) -> dict:
        task_id = _validate_task_id(task_id)
        finding_id = _validate_task_id(finding_id, "finding id")
        verdict = _validate_verdict(verdict, FINDING_VERDICTS)
        evidence_path = self._check_evidence(evidence)
        actor_id = self._require_actor(actor)
        owner_id = self._require_actor(owner, "owner") if owner else None
        next_text = _validate_text(next_step, "next", limit=1024) if next_step else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "VERIFYING", "REVIEWING")
            if self._conn.execute(
                "SELECT 1 FROM findings WHERE task_id=? AND finding_id=?",
                (task_id, finding_id),
            ).fetchone():
                raise Conflict(f"finding already recorded: {finding_id}")
            self._conn.execute(
                """INSERT INTO findings(task_id, finding_id, verdict, evidence, owner,
                                        next_step, status, revision, attempt, created_at)
                   VALUES(?,?,?,?,?,?,'OPEN',?,?,?)""",
                (
                    task_id,
                    finding_id,
                    verdict,
                    evidence_path,
                    owner_id,
                    next_text,
                    row["revision"],
                    row["attempt"],
                    _now(),
                ),
            )
            self._event(
                task_id,
                "FINDING_RECORDED",
                actor_id,
                from_state=row["state"],
                to_state=row["state"],
                revision=row["revision"],
                attempt=row["attempt"],
                detail={"finding": finding_id, "verdict": verdict},
            )
        return next(f for f in self.findings(task_id) if f["id"] == finding_id)

    def resolve_finding(
        self,
        task_id: str,
        finding_id: str,
        *,
        status: str,
        note: str,
        expected_revision: int,
        actor: str,
    ) -> dict:
        task_id = _validate_task_id(task_id)
        finding_id = _validate_task_id(finding_id, "finding id")
        if status not in ("RESOLVED", "REJECTED"):
            raise InvalidInput(f"unknown finding resolution {status!r}")
        note_text = _validate_text(note, "note", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            finding = self._conn.execute(
                "SELECT status FROM findings WHERE task_id=? AND finding_id=?",
                (task_id, finding_id),
            ).fetchone()
            if finding is None:
                raise TaskNotFound(f"{task_id}/{finding_id}")
            if finding["status"] != "OPEN":
                raise Conflict(f"finding {finding_id} is {finding['status']}")
            self._conn.execute(
                """UPDATE findings SET status=?, resolution=?, resolved_at=?
                    WHERE task_id=? AND finding_id=?""",
                (status, note_text, _now(), task_id, finding_id),
            )
            self._event(
                task_id,
                "FINDING_" + status,
                actor_id,
                from_state=row["state"],
                to_state=row["state"],
                revision=row["revision"],
                attempt=row["attempt"],
                detail={"finding": finding_id},
            )
        return next(f for f in self.findings(task_id) if f["id"] == finding_id)

    def supersede_findings(
        self,
        task_id: str,
        finding_ids: list[str],
        *,
        evidence: str,
        expected_revision: int,
        actor: str,
    ) -> dict:
        """Supersede an explicit subset of open findings, with proof.

        Unknown or already-closed ids fail the whole call: supersession is
        all-or-nothing and never inferred from peer text.
        """
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        if not isinstance(finding_ids, (list, tuple)) or not finding_ids:
            raise InvalidInput("finding_ids must be a non-empty list")
        ids = list(dict.fromkeys(_validate_task_id(i, "finding id") for i in finding_ids))
        evidence_path = self._check_evidence(evidence)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            known = {
                r["finding_id"]: r["status"]
                for r in self._conn.execute(
                    "SELECT finding_id, status FROM findings WHERE task_id=?",
                    (task_id,),
                )
            }
            unknown = [i for i in ids if i not in known]
            closed = [i for i in ids if i in known and known[i] != "OPEN"]
            if unknown or closed:
                raise GateFailure(
                    f"only open, recorded findings may be superseded; "
                    f"unknown={unknown} closed={closed}"
                )
            self._conn.executemany(
                """UPDATE findings SET status='SUPERSEDED', resolution=?,
                                       resolved_at=?
                    WHERE task_id=? AND finding_id=? AND status='OPEN'""",
                [
                    (evidence_path, _now(), task_id, finding_id)
                    for finding_id in ids
                ],
            )
            self._event(
                task_id,
                "FINDINGS_SUPERSEDED",
                actor_id,
                from_state=row["state"],
                to_state=row["state"],
                revision=row["revision"],
                attempt=row["attempt"],
                detail={"findings": ids, "evidence": evidence_path},
            )
        return {"superseded": ids, "evidence": evidence_path}

    # -- acceptance ---------------------------------------------------------

    def _gate_report(self, row: sqlite3.Row) -> dict:
        report = self._check_report(row)
        report["build"] = row["build"]
        report["open_blocking"] = self._open_blocking_findings(row["id"])
        report["ok"] = bool(
            row["build"]
            and report["required"]
            and not report["missing"]
            and not report["failing"]
            and not report["stale"]
            and not report["open_blocking"]
        )
        return report

    def accept(
        self,
        task_id: str,
        *,
        by: str,
        expected_revision: int,
        note: str | None = None,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        reviewer = self._require_actor(by, "reviewer")
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "REVIEWING")
            if reviewer in self._owners_this_attempt(row):
                raise GateFailure(
                    f"no self-approval: {reviewer} wrote {task_id} in this attempt"
                )
            report = self._gate_report(row)
            if not report["ok"]:
                raise GateFailure(
                    f"acceptance gates failed for {task_id}: "
                    f"build={report['build']!r} "
                    f"missing={report['missing']} failing={report['failing']} "
                    f"stale={report['stale']} "
                    f"open={report['open_blocking']}"
                )
            return self._update(
                row,
                {
                    "state": "ACCEPTED",
                    "accepted_by": reviewer,
                    "accepted_at": _now(),
                    "reason": note_text,
                },
                kind="ACCEPTED",
                actor=reviewer,
                detail={"checks": report["required"]},
            )

    def finish_local(
        self, task_id: str, *, by: str, expected_revision: int, note: str | None = None
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(by)
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "ACCEPTED")
            if row["release_required"]:
                raise GateFailure(
                    f"{task_id} requires release: ACCEPTED -> RELEASED -> "
                    "LIVE_VERIFIED -> DONE"
                )
            if actor_id in self._owners_this_attempt(row):
                raise GateFailure("no self-approval: writer cannot close the task")
            return self._update(
                row,
                {"state": "DONE", "reason": note_text},
                kind="DONE",
                actor=actor_id,
            )

    def release(
        self,
        task_id: str,
        *,
        by: str,
        evidence: str,
        human_approval: bool,
        expected_revision: int,
        note: str | None = None,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(by)
        evidence_path = self._check_evidence(evidence)
        if human_approval is not True:
            raise GateFailure("release needs explicit human approval")
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "ACCEPTED")
            if not row["release_required"]:
                raise GateFailure(f"{task_id} is local-only; release is not allowed")
            if actor_id in self._owners_this_attempt(row):
                raise GateFailure("no self-approval: writer cannot release")
            return self._update(
                row,
                {
                    "state": "RELEASED",
                    "release_by": actor_id,
                    "reason": note_text,
                },
                kind="RELEASED",
                actor=actor_id,
                detail={"evidence": evidence_path, "human_approval": True},
            )

    def mark_live_verified(
        self,
        task_id: str,
        *,
        by: str,
        evidence: str,
        expected_revision: int,
        note: str | None = None,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(by)
        evidence_path = self._check_evidence(evidence)
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "RELEASED")
            if actor_id in self._owners_this_attempt(row) or actor_id == row["release_by"]:
                raise GateFailure(
                    "no self-approval: live verification needs an independent actor"
                )
            task = self._update(
                row,
                {"state": "LIVE_VERIFIED"},
                kind="LIVE_VERIFIED",
                actor=actor_id,
                detail={"evidence": evidence_path},
            )
            self._conn.execute(
                """INSERT INTO checks(task_id, name, verdict, evidence, build,
                                      revision, attempt, note, recorded_at)
                   VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(task_id, name) DO UPDATE SET
                       verdict=excluded.verdict, evidence=excluded.evidence,
                       build=excluded.build, revision=excluded.revision,
                       attempt=excluded.attempt, note=excluded.note,
                       recorded_at=excluded.recorded_at""",
                (
                    task_id,
                    "__live__",
                    "pass",
                    evidence_path,
                    task.build,
                    task.revision,
                    task.attempt,
                    note_text,
                    _now(),
                ),
            )
            return task

    def finish_release(
        self, task_id: str, *, by: str, expected_revision: int, note: str | None = None
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(by)
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "LIVE_VERIFIED")
            live = self._conn.execute(
                """SELECT * FROM checks
                    WHERE task_id=? AND name='__live__' AND verdict='pass'
                      AND attempt=? AND build IS ?""",
                (task_id, row["attempt"], row["build"]),
            ).fetchone()
            if live is None:
                raise GateFailure("live verification proof missing or stale")
            if actor_id in self._owners_this_attempt(row):
                raise GateFailure("no self-approval: writer cannot close the task")
            return self._update(
                row,
                {"state": "DONE", "reason": note_text},
                kind="DONE",
                actor=actor_id,
            )

    # -- rework / handoff / holds ------------------------------------------

    def rework(
        self,
        task_id: str,
        *,
        reason: str,
        expected_revision: int,
        actor: str,
    ) -> Task:
        """Invalidate evidence: new attempt, new revision, READY for re-claim."""
        task_id = _validate_task_id(task_id)
        reason_text = _validate_text(reason, "reason", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(
                row,
                "IMPLEMENTING",
                "VERIFYING",
                "REVIEWING",
                "ACCEPTED",
                *sorted(HOLD_STATES),
            )
            return self._update(
                row,
                {
                    "state": "READY",
                    "owner": None,
                    "attempt": row["attempt"] + 1,
                    "build": None,
                    "thread_id": None,
                    "latest_run_id": None,
                    "accepted_by": None,
                    "accepted_at": None,
                    "release_by": None,
                    "resume_state": None,
                    "reason": reason_text,
                },
                kind="REWORK",
                actor=actor_id,
                detail={"reason": reason_text, "previous_attempt": row["attempt"]},
            )

    def handoff(
        self,
        task_id: str,
        *,
        to_owner: str,
        reason: str,
        expected_revision: int,
        actor: str,
    ) -> Task:
        """Explicit ownership transfer; the new owner gets a fresh attempt."""
        task_id = _validate_task_id(task_id)
        to_owner_id = self._require_actor(to_owner, "to_owner")
        reason_text = _validate_text(reason, "reason", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(
                row,
                "IMPLEMENTING",
                "VERIFYING",
                "REVIEWING",
                *sorted(HOLD_STATES),
            )
            self._require_owner(row, actor_id)
            if to_owner_id == actor_id:
                raise Conflict("handoff needs a different owner")
            task = self._update(
                row,
                {
                    "state": "IMPLEMENTING",
                    "owner": to_owner_id,
                    "attempt": row["attempt"] + 1,
                    "resume_state": None,
                    "reason": reason_text,
                },
                kind="HANDOFF",
                actor=actor_id,
                detail={"from": actor_id, "to": to_owner_id, "reason": reason_text},
            )
            self._conn.execute(
                """INSERT INTO owners(task_id, revision, attempt, owner, reason,
                                      recorded_at)
                   VALUES(?,?,?,?,?,?)""",
                (task_id, task.revision, task.attempt, to_owner_id, reason_text, _now()),
            )
            return task

    def hold(
        self,
        task_id: str,
        state: str,
        *,
        reason: str,
        expected_revision: int,
        actor: str,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        if state not in HOLD_STATES:
            raise InvalidInput(f"unknown hold state {state!r}")
        reason_text = _validate_text(reason, "reason", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            if row["state"] in TERMINAL_STATES or row["state"] in HOLD_STATES:
                raise Conflict(
                    f"{task_id} cannot be held from {row['state']}"
                )
            return self._update(
                row,
                {
                    "state": state,
                    "resume_state": row["state"],
                    "reason": reason_text,
                },
                kind="HOLD",
                actor=actor_id,
                detail={"reason": reason_text},
            )

    def resume(
        self, task_id: str, *, expected_revision: int, actor: str
    ) -> Task:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, *sorted(HOLD_STATES))
            target = row["resume_state"]
            if target not in STATES or target in TERMINAL_STATES:
                raise Conflict(f"{task_id} has no resumable state")
            if target in ("IMPLEMENTING", "VERIFYING") and not row["owner"]:
                target = "READY"
            return self._update(
                row,
                {"state": target, "resume_state": None, "reason": None},
                kind="RESUMED",
                actor=actor_id,
                detail={"resumed_to": target},
            )

    def supersede_task(
        self,
        task_id: str,
        *,
        reason: str,
        expected_revision: int,
        actor: str,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        reason_text = _validate_text(reason, "reason", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            if row["state"] in TERMINAL_STATES:
                raise Conflict(f"{task_id} is already {row['state']}")
            return self._update(
                row,
                {
                    "state": "SUPERSEDED",
                    "owner": None,
                    "reason": reason_text,
                    "resume_state": None,
                },
                kind="SUPERSEDED",
                actor=actor_id,
                detail={"reason": reason_text},
            )

    def rollback(
        self,
        task_id: str,
        *,
        reason: str,
        expected_revision: int,
        actor: str,
    ) -> Task:
        task_id = _validate_task_id(task_id)
        reason_text = _validate_text(reason, "reason", limit=1024)
        actor_id = self._require_actor(actor)
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(row, "RELEASED", "LIVE_VERIFIED")
            return self._update(
                row,
                {"state": "ROLLED_BACK", "reason": reason_text},
                kind="ROLLED_BACK",
                actor=actor_id,
                detail={"reason": reason_text},
            )

    # -- assignments (persist pending BEFORE starting a run) ---------------

    def _assignment(self, task_id: str, revision: int, attempt: int) -> Assignment:
        row = self._conn.execute(
            """SELECT * FROM assignments
                WHERE task_id=? AND revision=? AND attempt=?""",
            (task_id, revision, attempt),
        ).fetchone()
        if row is None:
            raise TaskNotFound(f"assignment {task_id}/{revision}/{attempt}")
        return Assignment(
            task_id=row["task_id"],
            revision=row["revision"],
            attempt=row["attempt"],
            state=row["state"],
            thread_id=row["thread_id"],
            latest_run_id=row["latest_run_id"],
            note=row["note"],
            created_at=row["created_at"],
            confirmed_at=row["confirmed_at"],
        )

    def assignments(self, task_id: str) -> list[Assignment]:
        _validate_task_id(task_id)
        self._load(task_id)
        rows = self._conn.execute(
            "SELECT * FROM assignments WHERE task_id=? ORDER BY revision, attempt",
            (task_id,),
        )
        return [
            Assignment(
                task_id=r["task_id"],
                revision=r["revision"],
                attempt=r["attempt"],
                state=r["state"],
                thread_id=r["thread_id"],
                latest_run_id=r["latest_run_id"],
                note=r["note"],
                created_at=r["created_at"],
                confirmed_at=r["confirmed_at"],
            )
            for r in rows
        ]

    def prepare_assignment(
        self,
        task_id: str,
        *,
        expected_revision: int,
        actor: str,
        note: str | None = None,
    ) -> Assignment:
        """Persist a pending run BEFORE the CLI starts. Never blind-retry.

        Starting a run on a task that already has a run (or an acceptance)
        is a *new run*: it bumps the revision, returns the task to
        IMPLEMENTING and clears acceptance, so old evidence cannot be
        reused. The returned revision/attempt are what the request must carry.
        """
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            row = self._load(task_id)
            self._guard(row, expected_revision)
            self._require_state(
                row, "IMPLEMENTING", "VERIFYING", "REVIEWING", "ACCEPTED"
            )
            pending = self._conn.execute(
                "SELECT revision, attempt, state FROM assignments "
                "WHERE task_id=? AND state IN ('pending','unknown')",
                (task_id,),
            ).fetchone()
            if pending is not None:
                raise DuplicateAssignment(
                    f"unresolved assignment {task_id}/r{pending['revision']}"
                    f"/a{pending['attempt']} ({pending['state']}); reconcile first"
                )
            new_run = row["state"] in ACCEPTANCE_STATES or bool(
                row["latest_run_id"]
            )
            if new_run:
                row_task = self._update(
                    row,
                    {
                        "state": "IMPLEMENTING",
                        "attempt": row["attempt"] + 1,
                        "accepted_by": None,
                        "accepted_at": None,
                        "release_by": None,
                    },
                    kind="NEW_RUN",
                    actor=actor_id,
                    detail={"reason": "new run invalidates acceptance"},
                )
            else:
                row_task = self._task(task_id)
            if self._conn.execute(
                "SELECT 1 FROM assignments WHERE task_id=? AND revision=? AND attempt=?",
                (task_id, row_task.revision, row_task.attempt),
            ).fetchone():
                raise DuplicateAssignment(
                    f"assignment {task_id}/r{row_task.revision}"
                    f"/a{row_task.attempt} already recorded"
                )
            self._conn.execute(
                """INSERT INTO assignments(task_id, revision, attempt, state, note,
                                           created_at)
                   VALUES(?,?,?,'pending',?,?)""",
                (task_id, row_task.revision, row_task.attempt, note_text, _now()),
            )
            self._event(
                task_id,
                "ASSIGNMENT_PENDING",
                actor_id,
                from_state=row["state"],
                to_state=row_task.state,
                revision=row_task.revision,
                attempt=row_task.attempt,
                detail={"note": note_text, "invalidated": new_run},
            )
            return self._assignment(task_id, row_task.revision, row_task.attempt)

    def bind_run(
        self,
        task_id: str,
        *,
        revision: int,
        attempt: int,
        thread_id: str,
        latest_run_id: str,
        actor: str,
    ) -> Task:
        """Bind the CLI-confirmed threadId/latestRunId to the pending request.

        The revision supplied by the CLI must match the pending assignment:
        a run for another revision is rejected, never inferred from a title.
        """
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        thread = _validate_text(thread_id, "thread id", limit=256)
        run = _validate_text(latest_run_id, "run id", limit=256)
        with self._tx():
            row = self._load(task_id)
            if revision != row["revision"] or attempt != row["attempt"]:
                raise StaleRevision(task_id, revision, row["revision"])
            if row["state"] in ACCEPTANCE_STATES:
                raise Conflict(
                    "acceptance must be invalidated by prepare_assignment "
                    "before binding a new run"
                )
            assignment = self._assignment(task_id, revision, attempt)
            if assignment.state != "pending":
                raise Conflict(
                    f"assignment {task_id}/r{revision}/a{attempt} is "
                    f"{assignment.state}"
                )
            task = self._update(
                row,
                {"thread_id": thread, "latest_run_id": run},
                kind="RUN_BOUND",
                actor=actor_id,
                bump=False,
                detail={"threadId": thread, "latestRunId": run},
            )
            self._conn.execute(
                """UPDATE assignments
                      SET state='confirmed', thread_id=?, latest_run_id=?,
                          confirmed_at=?
                    WHERE task_id=? AND revision=? AND attempt=?""",
                (thread, run, _now(), task_id, revision, attempt),
            )
            self._conn.execute(
                """UPDATE assignments SET state='superseded'
                    WHERE task_id=? AND state='pending'
                      AND NOT (revision=? AND attempt=?)""",
                (task_id, revision, attempt),
            )
            return task

    def mark_assignment_unknown(
        self,
        task_id: str,
        *,
        revision: int,
        attempt: int,
        note: str,
        actor: str,
    ) -> Assignment:
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        note_text = _validate_text(note, "note", limit=1024)
        with self._tx():
            self._load(task_id)
            assignment = self._assignment(task_id, revision, attempt)
            if assignment.state != "pending":
                raise Conflict(
                    f"assignment {task_id}/r{revision}/a{attempt} is "
                    f"{assignment.state}"
                )
            self._conn.execute(
                """UPDATE assignments SET state='unknown', note=?
                    WHERE task_id=? AND revision=? AND attempt=?""",
                (note_text, task_id, revision, attempt),
            )
            self._event(
                task_id,
                "ASSIGNMENT_UNKNOWN",
                actor_id,
                from_state=None,
                to_state=None,
                revision=revision,
                attempt=attempt,
                detail={"note": note_text},
            )
            return self._assignment(task_id, revision, attempt)

    def resolve_assignment(
        self,
        task_id: str,
        *,
        revision: int,
        attempt: int,
        outcome: str,
        actor: str,
        thread_id: str | None = None,
        latest_run_id: str | None = None,
        note: str | None = None,
    ) -> Assignment:
        """Explicitly reconcile an ambiguous run; never retries automatically."""
        task_id = _validate_task_id(task_id)
        actor_id = self._require_actor(actor)
        if outcome not in ("confirmed", "failed"):
            raise InvalidInput(f"unknown assignment outcome {outcome!r}")
        note_text = _validate_text(note, "note", limit=1024) if note else None
        with self._tx():
            self._load(task_id)
            assignment = self._assignment(task_id, revision, attempt)
            if assignment.state != "unknown":
                raise Conflict(
                    f"assignment {task_id}/r{revision}/a{attempt} is "
                    f"{assignment.state}, not unknown"
                )
            if outcome == "confirmed":
                thread = _validate_text(thread_id, "thread id", limit=256)
                run = _validate_text(latest_run_id, "run id", limit=256)
                current = self._load(task_id)
                if (current["revision"], current["attempt"]) != (revision, attempt):
                    raise StaleRevision(task_id, revision, current["revision"])
                self._conn.execute(
                    """UPDATE assignments
                          SET state='confirmed', thread_id=?, latest_run_id=?,
                              confirmed_at=?, note=?
                        WHERE task_id=? AND revision=? AND attempt=?""",
                    (thread, run, _now(), note_text, task_id, revision, attempt),
                )
                self._conn.execute(
                    "UPDATE tasks SET thread_id=?, latest_run_id=?, updated_at=? "
                    "WHERE id=?",
                    (thread, run, _now(), task_id),
                )
            else:
                self._conn.execute(
                    """UPDATE assignments SET state='failed', note=?
                        WHERE task_id=? AND revision=? AND attempt=?""",
                    (note_text, task_id, revision, attempt),
                )
            self._event(
                task_id,
                "ASSIGNMENT_RESOLVED",
                actor_id,
                from_state=None,
                to_state=None,
                revision=revision,
                attempt=attempt,
                detail={"outcome": outcome, "note": note_text},
            )
            return self._assignment(task_id, revision, attempt)
