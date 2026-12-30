#!/usr/bin/env python3
"""SLP closeout review queue: completion -> independent review, no self-accept.

Scope (``plans/closeout/review.md``): take a structured *completion* event for
one task in one batch revision, put it in a durable review queue, wake exactly
one independent reviewer, and record the reviewer's decision through the
existing :mod:`slp.acceptance` evidence gate.  This module never accepts,
releases or marks a task DONE.  A passing review emits ``review_passed``; the
authoritative store transition remains an explicit caller action.

Guarantees
----------
* **Exact batch identity.**  A queue entry is keyed by
  ``(project, batch_id, revision, task_id)`` and also pins ``thread_id``,
  ``run_id`` and ``build``.  A duplicate completion for the same key is
  idempotent only when every one of those fields, the writer and the reviewer
  agree; contradictory evidence fails closed.
* **Independent reviewer.**  The reviewer is bound when the completion is
  queued and is rejected if it equals the completing writer.  The completion
  call repeats the check against the authoritative attempt writers supplied by
  the caller, and ``slp.acceptance`` independently refuses self review.
* **Existing gate.**  A review is never evaluated by a private copy of the
  rules.  :func:`slp.acceptance.evaluate` checks the revision, attempt, thread,
  run, build, required checks, evidence artifacts, reviewer independence and
  open blocking findings.  Missing or stale evidence cannot pass.
* **Watchdog.**  An unresolved review is surfaced once, at or after
  ``WATCHDOG_SECONDS`` (10 minutes) after the completion event.  The clock is
  supplied by the caller, so replay is deterministic; duplicate ticks emit
  nothing.  A completed/reworked/stale request is never surfaced again.
* **Durable and restart-safe.**  The queue, statuses and emitted events live in
  SQLite, inside the caller's temporary or deployment path.  There is no
  network, subprocess, T3 call, notification send or repository state write.

Canonical events
----------------
Every event emitted by this module is a plain ``dict`` with exactly these keys::

    project, batch_id, revision, task_id, thread_id, run_id, build, kind, at

``at`` is a timezone-aware UTC timestamp (``...Z``).  Event kinds are
``review_requested``, ``review_missing``, ``review_passed``,
``rework_required`` and ``stale_evidence``.  Details such as the reviewer,
gate reasons and evidence hashes stay in the request row and the returned
:class:`ReviewOutcome`; the event is deliberately small enough for the
closeout pump and receipt layers to ingest without parsing free text.

Minimal use::

    from slp.close_review import ReviewQueue

    queue = ReviewQueue("state/close-review.sqlite3")
    queue.submit_completion(
        completion_event, writer="pi", reviewer="harison"
    )
    queue.watchdog(now="2026-12-30T20:00:00Z")
    outcome = queue.complete_review(
        completion_event,
        reviewer="harison",
        review=review_document,
        task=store.snapshot(task_id),
        observed=observed_thread_identity,
        writers=("pi",),
        evidence_root="/srv/evidence",
        now="2026-12-30T20:05:00Z",
    )

``attempt`` is not part of the closeout event schema; it defaults to 1 or is
taken from the task snapshot supplied at submission.  Pass it explicitly when
the completion event belongs to a later attempt.  This module is deliberately
standalone: it imports only the standard library and ``slp.acceptance``.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import acceptance

VERSION = 1

#: A review that is still unresolved after this many seconds is surfaced.
WATCHDOG_SECONDS = 600

#: Input event kinds accepted as a worker/task completion.
COMPLETION_KINDS = ("completion", "completed", "worker_done", "worker_exit")

#: The complete event vocabulary emitted by this module.
EVENT_KINDS = (
    "review_requested",
    "review_missing",
    "review_passed",
    "rework_required",
    "stale_evidence",
)

#: Required event keys, in schema order.  Emitted events contain exactly these.
EVENT_FIELDS = (
    "project",
    "batch_id",
    "revision",
    "task_id",
    "thread_id",
    "run_id",
    "build",
    "kind",
    "at",
)

#: Queue states.  ``PASSED`` means the independent review passed; it is not a
#: task acceptance and never changes an authoritative task to ACCEPTED or DONE.
PENDING = "PENDING"
PASSED = "PASSED"
REWORK = "REWORK"
STALE = "STALE"
STATUSES = (PENDING, PASSED, REWORK, STALE)

#: Acceptance reason codes that mean the evidence belongs to an older epoch.
STALE_CODES = frozenset({"stale", "mismatch"})

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}$")


# --------------------------------------------------------------------------
# errors


class ReviewError(Exception):
    """Base class for fail-closed review queue errors."""


class InvalidEvent(ReviewError, ValueError):
    """A completion/event mapping is malformed."""


class InvalidTransition(ReviewError):
    """The request cannot take the requested action in its current state."""


class UnknownRequest(ReviewError, KeyError):
    """No queue entry exists for the supplied key."""


class DuplicateConflict(ReviewError):
    """The same queue key arrived with different evidence or a different actor."""


class SelfReview(ReviewError):
    """The reviewer is also a writer of the attempt under review."""


class ReviewMismatch(ReviewError):
    """The review was submitted by an actor other than the bound reviewer."""


class StaleEvidence(ReviewError):
    """A completion event does not match the current task/thread/run/build."""


# --------------------------------------------------------------------------
# validation and canonical values


def _has_control(text: str) -> bool:
    return any(ord(char) < 32 or ord(char) == 127 for char in text)


def _text(value: object, field: str, *, limit: int = 256) -> str:
    if not isinstance(value, str):
        raise InvalidEvent(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidEvent(f"{field} must not be empty")
    if len(text) > limit:
        raise InvalidEvent(f"{field} must be at most {limit} characters")
    if _has_control(text):
        raise InvalidEvent(f"{field} contains control characters")
    return text


def _token(value: object, field: str, *, limit: int = 128) -> str:
    text = _text(value, field, limit=limit)
    if not _TOKEN_RE.match(text):
        raise InvalidEvent(f"{field} must be a short machine token")
    return text


def _id(value: object, field: str = "task_id") -> str:
    text = _text(value, field, limit=128)
    if not _ID_RE.match(text):
        raise InvalidEvent(f"{field} must be a short task id")
    return text


def _positive_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidEvent(f"{field} must be an integer")
    if value < 1:
        raise InvalidEvent(f"{field} must be >= 1")
    return value


def utc_at(value: object) -> str:
    """Return a canonical ``YYYY-MM-DDTHH:MM:SSZ`` timestamp.

    ``value`` may be a timezone-aware :class:`datetime` or an ISO-8601 string
    with an explicit offset (``Z`` is accepted).  Naive timestamps are
    rejected: a local wall clock must never be treated as UTC.
    """
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise InvalidEvent("at must not be empty")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError as exc:
            raise InvalidEvent(f"at is not an ISO-8601 timestamp: {value!r}") from exc
    else:
        raise InvalidEvent("at must be an ISO-8601 string or datetime")
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise InvalidEvent("at must include an explicit UTC offset")
    moment = moment.astimezone(timezone.utc).replace(microsecond=0)
    return moment.isoformat().replace("+00:00", "Z")


def _parse_at(value: str) -> datetime:
    """Parse a stored canonical timestamp back into an aware UTC datetime."""
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:  # pragma: no cover - defensive
        raise ReviewError(f"corrupt queued timestamp: {value!r}") from exc


def _now(now: object) -> str:
    """Canonicalise a caller clock; ``None`` means the real UTC clock."""
    if now is None:
        return utc_at(datetime.now(timezone.utc))
    return utc_at(now)


def parse_event(
    event: Mapping, *, expected_kinds: Iterable[str] | None = None
) -> dict:
    """Validate one event mapping and return the canonical nine-key dict.

    Extra keys supplied by a producer are ignored.  Missing/blank keys,
    non-positive revisions, bad ids and naive timestamps are rejected; the
    returned ``at`` is always UTC and canonical.
    """
    if not isinstance(event, Mapping):
        raise InvalidEvent("event must be a mapping")
    missing = [field for field in EVENT_FIELDS if field not in event]
    if missing:
        raise InvalidEvent(f"event is missing required keys: {missing}")
    parsed = {
        "project": _text(event["project"], "project", limit=512),
        "batch_id": _token(event["batch_id"], "batch_id"),
        "revision": _positive_int(event["revision"], "revision"),
        "task_id": _id(event["task_id"], "task_id"),
        "thread_id": _text(event["thread_id"], "thread_id", limit=512),
        "run_id": _text(event["run_id"], "run_id", limit=512),
        "build": _text(event["build"], "build", limit=128),
        "kind": _token(event["kind"], "kind"),
        "at": utc_at(event["at"]),
    }
    if expected_kinds is not None:
        allowed = tuple(expected_kinds)
        if parsed["kind"] not in allowed:
            raise InvalidEvent(
                f"event kind {parsed['kind']!r} is not one of {list(allowed)}"
            )
    return parsed


def make_event(request: "ReviewRequest", kind: str, at: object) -> dict:
    """Build the canonical event dict for one queue request."""
    if kind not in EVENT_KINDS:
        raise InvalidEvent(f"unknown review event kind: {kind!r}")
    return {
        "project": request.project,
        "batch_id": request.batch_id,
        "revision": request.revision,
        "task_id": request.task_id,
        "thread_id": request.thread_id,
        "run_id": request.run_id,
        "build": request.build,
        "kind": kind,
        "at": utc_at(at),
    }


def _identifiers(value: Mapping, label: str) -> dict:
    """Normalise a task snapshot core or a read-only observation."""
    if not isinstance(value, Mapping):
        raise InvalidEvent(f"{label} must be a mapping")
    core = value.get("task", value)
    if not isinstance(core, Mapping):
        raise InvalidEvent(f"{label}.task must be a mapping")
    return {
        "project": core.get("project"),
        "id": core.get("id", core.get("task_id", core.get("taskId"))),
        "revision": core.get("revision"),
        "attempt": core.get("attempt"),
        "thread_id": core.get(
            "thread_id", core.get("thread", core.get("threadId"))
        ),
        "latest_run_id": core.get(
            "latest_run_id",
            core.get("run_id", core.get("run", core.get("latestRunId"))),
        ),
        "build": core.get("build"),
    }


def _verify_identity(
    event: Mapping,
    *,
    snapshot: Mapping | None,
    observed: Mapping | None,
    attempt: int,
) -> None:
    """Refuse a completion event from an older task/thread/run/build epoch."""
    if snapshot is not None:
        seen = _identifiers(snapshot, "task snapshot")
        expected = {
            "project": event["project"],
            "id": event["task_id"],
            "revision": event["revision"],
            "thread_id": event["thread_id"],
            "latest_run_id": event["run_id"],
            "build": event["build"],
        }
        mismatches = {
            field: (expected[field], seen[field])
            for field in expected
            if seen[field] != expected[field]
        }
        if mismatches:
            detail = ", ".join(
                f"{field}: expected {wanted!r}, observed {got!r}"
                for field, (wanted, got) in mismatches.items()
            )
            raise StaleEvidence(f"completion does not match task snapshot ({detail})")
        if seen["attempt"] is not None and seen["attempt"] != attempt:
            raise StaleEvidence(
                "completion attempt does not match task snapshot: "
                f"expected {attempt}, observed {seen['attempt']!r}"
            )
    if observed is not None:
        seen = _identifiers(observed, "observed thread")
        expected = {
            "project": event["project"],
            "id": event["task_id"],
            "revision": event["revision"],
            "thread_id": event["thread_id"],
            "latest_run_id": event["run_id"],
            "build": event["build"],
        }
        mismatches = {
            field: (expected[field], seen[field])
            for field in expected
            if seen[field] != expected[field]
        }
        if mismatches:
            detail = ", ".join(
                f"{field}: expected {wanted!r}, observed {got!r}"
                for field, (wanted, got) in mismatches.items()
            )
            raise StaleEvidence(f"completion does not match observation ({detail})")


def _writers(values: Iterable[str]) -> frozenset[str]:
    if isinstance(values, (str, bytes)) or not hasattr(values, "__iter__"):
        raise InvalidEvent("writers must be an iterable of names")
    names: set[str] = set()
    for value in values:
        names.add(_text(value, "writer", limit=128))
    return frozenset(names)


# --------------------------------------------------------------------------
# public values


@dataclass(frozen=True)
class ReviewRequest:
    """One durable review queue entry, bound to an exact evidence epoch."""

    project: str
    batch_id: str
    revision: int
    task_id: str
    thread_id: str
    run_id: str
    build: str
    writer: str
    reviewer: str
    attempt: int
    requested_at: str
    status: str = PENDING
    completed_at: str | None = None
    watchdog_at: str | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _text(self.project, "project", limit=512))
        object.__setattr__(self, "batch_id", _token(self.batch_id, "batch_id"))
        object.__setattr__(
            self, "revision", _positive_int(self.revision, "revision")
        )
        object.__setattr__(self, "task_id", _id(self.task_id))
        object.__setattr__(
            self, "thread_id", _text(self.thread_id, "thread_id", limit=512)
        )
        object.__setattr__(self, "run_id", _text(self.run_id, "run_id", limit=512))
        object.__setattr__(self, "build", _text(self.build, "build", limit=128))
        object.__setattr__(self, "writer", _text(self.writer, "writer", limit=128))
        object.__setattr__(
            self, "reviewer", _text(self.reviewer, "reviewer", limit=128)
        )
        object.__setattr__(
            self, "attempt", _positive_int(self.attempt, "attempt")
        )
        object.__setattr__(
            self, "requested_at", utc_at(self.requested_at)
        )
        if self.status not in STATUSES:
            raise ReviewError(f"unknown review status: {self.status!r}")
        for field in ("completed_at", "watchdog_at"):
            value = getattr(self, field)
            if value is not None:
                object.__setattr__(self, field, utc_at(value))
        if self.reason is not None:
            object.__setattr__(
                self, "reason", _text(self.reason, "reason", limit=1024)
            )

    @property
    def key(self) -> tuple[str, str, int, str]:
        """Exact batch membership key: project, batch, revision, task."""
        return (self.project, self.batch_id, self.revision, self.task_id)

    @property
    def identity(self) -> acceptance.Identity:
        """The identity tuple passed to the existing acceptance gate."""
        return acceptance.Identity(
            self.project,
            self.task_id,
            self.revision,
            self.attempt,
            self.thread_id,
            self.run_id,
            self.build,
        )

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "task_id": self.task_id,
            "thread_id": self.thread_id,
            "run_id": self.run_id,
            "build": self.build,
            "writer": self.writer,
            "reviewer": self.reviewer,
            "attempt": self.attempt,
            "requested_at": self.requested_at,
            "status": self.status,
            "completed_at": self.completed_at,
            "watchdog_at": self.watchdog_at,
            "reason": self.reason,
        }

    def event(self, kind: str, at: object) -> dict:
        return make_event(self, kind, at)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"ReviewRequest({self.project!r}, {self.batch_id!r}, "
            f"r{self.revision}, {self.task_id!r}, status={self.status!r})"
        )


@dataclass(frozen=True)
class ReviewOutcome:
    """The durable result of a review action plus the event it emitted."""

    request: ReviewRequest
    event: dict | None
    report: acceptance.Report | None = None
    reasons: tuple[str, ...] = ()
    duplicate: bool = False

    @property
    def passed(self) -> bool:
        return self.request.status == PASSED

    @property
    def status(self) -> str:
        return self.request.status

    def to_dict(self) -> dict:
        return {
            "request": self.request.to_dict(),
            "event": dict(self.event) if self.event else None,
            "passed": self.passed,
            "reasons": list(self.reasons),
            "duplicate": self.duplicate,
            "gate": self.report.to_dict() if self.report is not None else None,
        }


# --------------------------------------------------------------------------
# durable queue


_SCHEMA = """
CREATE TABLE IF NOT EXISTS review_requests (
    project       TEXT    NOT NULL,
    batch_id      TEXT    NOT NULL,
    revision      INTEGER NOT NULL,
    task_id       TEXT    NOT NULL,
    thread_id     TEXT    NOT NULL,
    run_id        TEXT    NOT NULL,
    build         TEXT    NOT NULL,
    writer        TEXT    NOT NULL,
    reviewer      TEXT    NOT NULL,
    attempt       INTEGER NOT NULL,
    requested_at  TEXT    NOT NULL,
    status        TEXT    NOT NULL,
    completed_at  TEXT,
    watchdog_at   TEXT,
    reason        TEXT,
    PRIMARY KEY (project, batch_id, revision, task_id)
);
CREATE INDEX IF NOT EXISTS review_requests_status
    ON review_requests(status, requested_at);
CREATE TABLE IF NOT EXISTS review_events (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    project   TEXT    NOT NULL,
    batch_id  TEXT    NOT NULL,
    revision  INTEGER NOT NULL,
    task_id   TEXT    NOT NULL,
    thread_id TEXT    NOT NULL,
    run_id    TEXT    NOT NULL,
    build     TEXT    NOT NULL,
    kind      TEXT    NOT NULL,
    at        TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS review_events_request
    ON review_events(project, batch_id, revision, task_id, seq);
"""


class ReviewQueue:
    """SQLite-backed review queue with exact-once wake/watchdog events."""

    def __init__(
        self, path: str | Path, *, watchdog_seconds: int = WATCHDOG_SECONDS
    ) -> None:
        if isinstance(watchdog_seconds, bool) or not isinstance(watchdog_seconds, int):
            raise InvalidEvent("watchdog_seconds must be an integer")
        if watchdog_seconds < 1:
            raise InvalidEvent("watchdog_seconds must be >= 1")
        self.path = str(path)
        self.watchdog_seconds = watchdog_seconds
        self._conn = sqlite3.connect(self.path)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    # -- lifecycle --------------------------------------------------------

    def __enter__(self) -> "ReviewQueue":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None  # type: ignore[assignment]

    @contextmanager
    def _tx(self):
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._conn.rollback()
            raise
        else:
            self._conn.commit()

    # -- conversion -------------------------------------------------------

    @staticmethod
    def _from_row(row: sqlite3.Row) -> ReviewRequest:
        return ReviewRequest(
            project=row["project"],
            batch_id=row["batch_id"],
            revision=row["revision"],
            task_id=row["task_id"],
            thread_id=row["thread_id"],
            run_id=row["run_id"],
            build=row["build"],
            writer=row["writer"],
            reviewer=row["reviewer"],
            attempt=row["attempt"],
            requested_at=row["requested_at"],
            status=row["status"],
            completed_at=row["completed_at"],
            watchdog_at=row["watchdog_at"],
            reason=row["reason"],
        )

    @staticmethod
    def _key(value: object) -> tuple[str, str, int, str]:
        if isinstance(value, ReviewRequest):
            return value.key
        if isinstance(value, Mapping):
            parsed = parse_event(value)
            return (
                parsed["project"],
                parsed["batch_id"],
                parsed["revision"],
                parsed["task_id"],
            )
        if isinstance(value, (tuple, list)) and len(value) == 4:
            return (
                _text(value[0], "project", limit=512),
                _token(value[1], "batch_id"),
                _positive_int(value[2], "revision"),
                _id(value[3], "task_id"),
            )
        raise InvalidEvent(
            "request must be a ReviewRequest, event mapping or "
            "(project, batch_id, revision, task_id) tuple"
        )

    def _request(self, key: tuple[str, str, int, str]) -> ReviewRequest:
        row = self._conn.execute(
            """SELECT * FROM review_requests
                WHERE project=? AND batch_id=? AND revision=? AND task_id=?""",
            key,
        ).fetchone()
        if row is None:
            raise UnknownRequest(
                f"no review request for {key[0]}/{key[1]}/r{key[2]}/{key[3]}"
            )
        return self._from_row(row)

    def get(self, request: object) -> ReviewRequest:
        """Look up one request by object, event mapping or key tuple."""
        return self._request(self._key(request))

    def pending(self) -> tuple[ReviewRequest, ...]:
        """All unresolved requests in deterministic completion order."""
        rows = self._conn.execute(
            """SELECT * FROM review_requests
                WHERE status=?
                ORDER BY requested_at, project, batch_id, revision, task_id""",
            (PENDING,),
        )
        return tuple(self._from_row(row) for row in rows)

    def requests(self, *, status: str | None = None) -> tuple[ReviewRequest, ...]:
        """All requests, optionally filtered by status, in stable order."""
        if status is not None and status not in STATUSES:
            raise InvalidEvent(f"unknown review status: {status!r}")
        sql = "SELECT * FROM review_requests"
        params: tuple[object, ...] = ()
        if status is not None:
            sql += " WHERE status=?"
            params = (status,)
        sql += " ORDER BY requested_at, project, batch_id, revision, task_id"
        return tuple(self._from_row(row) for row in self._conn.execute(sql, params))

    def events(self, *, after: int = 0) -> tuple[dict, ...]:
        """Emitted events after sequence ``after``, oldest first."""
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            raise InvalidEvent("after must be a non-negative integer")
        rows = self._conn.execute(
            """SELECT project, batch_id, revision, task_id, thread_id, run_id,
                      build, kind, at
                FROM review_events WHERE seq>? ORDER BY seq""",
            (after,),
        )
        return tuple({field: row[field] for field in EVENT_FIELDS} for row in rows)

    def _emit(self, request: ReviewRequest, kind: str, at: object) -> dict:
        event = request.event(kind, at)
        self._conn.execute(
            """INSERT INTO review_events(project, batch_id, revision, task_id,
                                         thread_id, run_id, build, kind, at)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            tuple(event[field] for field in EVENT_FIELDS),
        )
        return event

    # -- completion -> review queue ---------------------------------------

    def submit_completion(
        self,
        event: Mapping,
        *,
        writer: str,
        reviewer: str,
        attempt: int | None = None,
        snapshot: Mapping | None = None,
        observed: Mapping | None = None,
    ) -> ReviewRequest:
        """Durably queue one completion for independent review.

        ``writer`` is the completing owner and ``reviewer`` the bound
        independent reviewer.  ``snapshot`` (``Store.snapshot()``) and
        ``observed`` (read-only thread/run identity) are optional preflight
        checks: a completion from an older revision, thread, run or build is
        refused before it can enter the queue.  A duplicate event is idempotent
        only when the pinned reviewer, writer, attempt and evidence agree.
        """
        parsed = parse_event(event, expected_kinds=COMPLETION_KINDS)
        writer_id = _text(writer, "writer", limit=128)
        reviewer_id = _text(reviewer, "reviewer", limit=128)
        if reviewer_id == writer_id:
            raise SelfReview(
                f"reviewer {reviewer_id!r} wrote {parsed['task_id']}; "
                "independent review required"
            )
        if attempt is None:
            attempt = 1
            if snapshot is not None:
                seen = _identifiers(snapshot, "task snapshot")["attempt"]
                if seen is not None:
                    attempt = _positive_int(seen, "attempt")
        attempt_id = _positive_int(attempt, "attempt")
        _verify_identity(
            parsed,
            snapshot=snapshot,
            observed=observed,
            attempt=attempt_id,
        )

        key = (
            parsed["project"],
            parsed["batch_id"],
            parsed["revision"],
            parsed["task_id"],
        )
        with self._tx():
            row = self._conn.execute(
                """SELECT * FROM review_requests
                    WHERE project=? AND batch_id=? AND revision=? AND task_id=?""",
                key,
            ).fetchone()
            if row is not None:
                existing = self._from_row(row)
                same = (
                    existing.thread_id == parsed["thread_id"]
                    and existing.run_id == parsed["run_id"]
                    and existing.build == parsed["build"]
                    and existing.writer == writer_id
                    and existing.reviewer == reviewer_id
                    and existing.attempt == attempt_id
                )
                if not same:
                    raise DuplicateConflict(
                        f"review key {key} already pins different evidence or actors"
                    )
                return existing
            self._conn.execute(
                """INSERT INTO review_requests(
                       project, batch_id, revision, task_id, thread_id, run_id,
                       build, writer, reviewer, attempt, requested_at, status)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    parsed["project"],
                    parsed["batch_id"],
                    parsed["revision"],
                    parsed["task_id"],
                    parsed["thread_id"],
                    parsed["run_id"],
                    parsed["build"],
                    writer_id,
                    reviewer_id,
                    attempt_id,
                    parsed["at"],
                    PENDING,
                ),
            )
            request = self._request(key)
            self._emit(request, "review_requested", parsed["at"])
        return request

    # -- review decisions --------------------------------------------------

    def complete_review(
        self,
        request: object,
        *,
        reviewer: str,
        review: Mapping,
        task: Mapping,
        observed: Mapping,
        writers: Iterable[str],
        evidence_root: str | Path,
        now: object = None,
    ) -> ReviewOutcome:
        """Evaluate one independent review through ``slp.acceptance``.

        A pass records ``PASSED`` and emits ``review_passed`` only.  It never
        transitions a task to ACCEPTED/DONE.  Missing, failing, symlinked or
        blocking evidence records ``REWORK`` and emits ``rework_required``;
        stale/mismatched identity records ``STALE`` and emits
        ``stale_evidence``.  Repeating a completed pass is idempotent and emits
        no second event.
        """
        current = self.get(request)
        reviewer_id = _text(reviewer, "reviewer", limit=128)
        if current.status == PASSED:
            if reviewer_id != current.reviewer:
                raise ReviewMismatch(
                    f"{current.task_id} was reviewed by {current.reviewer!r}, "
                    f"not {reviewer_id!r}"
                )
            return ReviewOutcome(current, event=None, duplicate=True)
        if current.status != PENDING:
            raise InvalidTransition(
                f"{current.task_id} is {current.status}; a review is not pending"
            )
        if not isinstance(review, Mapping):
            raise InvalidEvent("review must be a mapping")
        document_reviewer = review.get("reviewer")
        if document_reviewer != reviewer_id:
            raise ReviewMismatch(
                "review document reviewer must equal the acting reviewer"
            )
        if reviewer_id == current.writer:
            raise SelfReview(
                f"reviewer {reviewer_id!r} wrote {current.task_id}; "
                "independent review required"
            )
        if reviewer_id != current.reviewer:
            raise ReviewMismatch(
                f"{current.task_id} is bound to reviewer {current.reviewer!r}, "
                f"not {reviewer_id!r}"
            )
        writer_ids = _writers(writers)
        if reviewer_id in writer_ids:
            raise SelfReview(
                f"reviewer {reviewer_id!r} wrote attempt {current.attempt} "
                f"of {current.task_id}; independent review required"
            )

        at = _now(now)
        try:
            report = acceptance.evaluate(
                current.identity,
                task=task,
                observed=observed,
                review=review,
                writers=writer_ids,
                evidence_root=evidence_root,
            )
        except acceptance.GateError as exc:
            raise InvalidEvent(f"invalid acceptance bundle: {exc}") from exc

        reasons = tuple(
            f"{reason.code}:{reason.subject}"
            for reason in report.reasons
        )
        if report.accepted:
            status = PASSED
            kind = "review_passed"
        elif any(reason.code in STALE_CODES for reason in report.reasons):
            status = STALE
            kind = "stale_evidence"
        else:
            status = REWORK
            kind = "rework_required"
        reason_text = "; ".join(reasons)[:1024] or None

        with self._tx():
            row = self._conn.execute(
                """UPDATE review_requests
                      SET status=?, completed_at=?, reason=?
                    WHERE project=? AND batch_id=? AND revision=? AND task_id=?
                      AND status=?""",
                (
                    status,
                    at,
                    reason_text,
                    *current.key,
                    PENDING,
                ),
            )
            if row.rowcount != 1:
                raise InvalidTransition(
                    f"{current.task_id} changed while the review was evaluated"
                )
            updated = self._request(current.key)
            event = self._emit(updated, kind, at)
        return ReviewOutcome(updated, event=event, report=report, reasons=reasons)

    def rework(
        self, request: object, *, reason: str, now: object = None
    ) -> ReviewOutcome:
        """Explicitly return a pending review to rework (never acceptance)."""
        current = self.get(request)
        if current.status != PENDING:
            raise InvalidTransition(
                f"{current.task_id} is {current.status}; cannot rework"
            )
        reason_text = _text(reason, "reason", limit=1024)
        at = _now(now)
        with self._tx():
            row = self._conn.execute(
                """UPDATE review_requests SET status=?, completed_at=?, reason=?
                    WHERE project=? AND batch_id=? AND revision=? AND task_id=?
                      AND status=?""",
                (REWORK, at, reason_text, *current.key, PENDING),
            )
            if row.rowcount != 1:
                raise InvalidTransition(
                    f"{current.task_id} changed while rework was requested"
                )
            updated = self._request(current.key)
            event = self._emit(updated, "rework_required", at)
        return ReviewOutcome(updated, event=event, reasons=(reason_text,))

    def mark_stale(
        self, request: object, *, reason: str, now: object = None
    ) -> ReviewOutcome:
        """Explicitly mark evidence stale for a pending review."""
        current = self.get(request)
        if current.status != PENDING:
            raise InvalidTransition(
                f"{current.task_id} is {current.status}; cannot mark stale"
            )
        reason_text = _text(reason, "reason", limit=1024)
        at = _now(now)
        with self._tx():
            row = self._conn.execute(
                """UPDATE review_requests SET status=?, completed_at=?, reason=?
                    WHERE project=? AND batch_id=? AND revision=? AND task_id=?
                      AND status=?""",
                (STALE, at, reason_text, *current.key, PENDING),
            )
            if row.rowcount != 1:
                raise InvalidTransition(
                    f"{current.task_id} changed while stale evidence was recorded"
                )
            updated = self._request(current.key)
            event = self._emit(updated, "stale_evidence", at)
        return ReviewOutcome(updated, event=event, reasons=(reason_text,))

    # -- watchdog ----------------------------------------------------------

    def watchdog(
        self, now: object = None, *, request: object | None = None
    ) -> tuple[dict, ...]:
        """Surface each unresolved review once at/after the 10-minute deadline.

        The deadline is measured from the completion event's ``at``.  A call
        before ``requested_at + watchdog_seconds`` emits nothing.  Exactly one
        ``review_missing`` event is emitted per request; later calls (or
        duplicate ticks) are silent, and settled requests are skipped.
        """
        at = _now(now)
        threshold = _parse_at(at) - timedelta(seconds=self.watchdog_seconds)
        emitted: list[dict] = []
        with self._tx():
            if request is not None:
                candidates = (self.get(request),)
            else:
                candidates = tuple(
                    self._from_row(row)
                    for row in self._conn.execute(
                        """SELECT * FROM review_requests
                            WHERE status=? AND watchdog_at IS NULL
                            ORDER BY requested_at, project, batch_id, revision,
                                     task_id""",
                        (PENDING,),
                    )
                )
            for candidate in candidates:
                if candidate.status != PENDING or candidate.watchdog_at is not None:
                    continue
                if _parse_at(candidate.requested_at) > threshold:
                    continue
                row = self._conn.execute(
                    """UPDATE review_requests SET watchdog_at=?
                        WHERE project=? AND batch_id=? AND revision=? AND task_id=?
                          AND status=? AND watchdog_at IS NULL""",
                    (at, *candidate.key, PENDING),
                )
                if row.rowcount != 1:
                    continue
                updated = self._request(candidate.key)
                emitted.append(self._emit(updated, "review_missing", at))
        return tuple(emitted)

    # -- small helpers -----------------------------------------------------

    def __len__(self) -> int:
        return self._conn.execute(
            "SELECT COUNT(*) FROM review_requests"
        ).fetchone()[0]

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"ReviewQueue({self.path!r}, requests={len(self)})"


__all__ = [
    "COMPLETION_KINDS",
    "EVENT_FIELDS",
    "EVENT_KINDS",
    "DuplicateConflict",
    "InvalidEvent",
    "InvalidTransition",
    "PASSED",
    "PENDING",
    "REWORK",
    "ReviewError",
    "ReviewMismatch",
    "ReviewOutcome",
    "ReviewQueue",
    "ReviewRequest",
    "STALE",
    "STATUSES",
    "SelfReview",
    "StaleEvidence",
    "UnknownRequest",
    "VERSION",
    "WATCHDOG_SECONDS",
    "make_event",
    "parse_event",
    "utc_at",
]
