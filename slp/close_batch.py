#!/usr/bin/env python3
"""SLP closeout: durable batch manifest and review queue.

Scope (``plans/closeout/batch.md``): bind a batch revision to its *expected*
project/task/thread/run/build membership, persist that manifest and one review
job per member in SQLite, and provide an atomic queue with idempotent
transitions that survive a process restart. This module deliberately owns no
live operation:

  * no T3 call, subprocess, socket, HTTP, cron, profile or supervisor state
  * no task-store write: the only database is the caller-supplied queue path
  * no reviewer wake-up and no acceptance: completing a queue job is evidence
    that a worker finished, never that the batch was accepted
  * no ``DONE`` state for a task; ``batch_completed`` is emitted only after
    every *expected* member job is ``DONE`` and every expected member was
    observed with its exact thread/run/build

Why the manifest is explicit
----------------------------

The retro incident (``plans/slp-v2/notification-retro.md``) reported a batch
of 8 expected threads as "REVIEWING 15/15" because totals were taken from the
repository instead of the batch. The manifest therefore stores the exact
expected ``task_id``, ``thread_id``, ``run_id`` and ``build`` for every member.
``membership()`` reports ``missing``, ``extra`` and field ``mismatches``, and
``finalize()`` counts only the expected members. A repository total of 15 can
never become a 15/15 batch report for an 8-member manifest: it is reported as
8/8 with 7 extras, and an extra is never allowed to substitute for a missing
expected member. Missing or changed expected members block completion.

Extras do not block a batch that otherwise matches its manifest exactly;
they are another batch's or unrelated threads. They are surfaced in the
membership report and persisted as an event, never folded into progress.

Event contract
--------------

Every persisted event is a plain ``dict`` with exactly these keys::

    project, batch_id, revision, task_id, thread_id, run_id, build, kind, at

``at`` is an ISO-8601 UTC timestamp (``+00:00``). Batch-level events carry
``None`` for ``task_id``/``thread_id``/``run_id``/``build``. Events are ordered
by a monotonic SQLite sequence and have a unique dedup key, so replaying the
same transition does not emit a second event.

Queue model
-----------

Jobs are one per expected member. States::

    PENDING -> CLAIMED -> DONE
                       -> FAILED
              CLAIMED -> PENDING   (explicit retry or expired lease)

A claim is atomic (``BEGIN IMMEDIATE``), carries a fencing token derived from
the member key and attempt number, and expires after a lease. ``complete``
requires the token *and* the expected thread/run/build identity. Every
mutating call accepts an optional idempotency key; replaying the same key
returns the stored outcome and writes nothing. ``recover()`` requeues expired
claims and fails them once the attempt budget is spent, so a worker crash
cannot loop forever.

Import style: relative (``slp`` is a namespace package). No import-time I/O.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

VERSION = 1
SCHEMA_VERSION = 1

#: Persisted event keys, in canonical order. No event may add or omit a key.
EVENT_KEYS = (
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

EVENT_BATCH_OPENED = "batch_opened"
EVENT_MEMBERSHIP_MISMATCH = "batch_membership_mismatch"
EVENT_MEMBERSHIP_EXTRA = "batch_membership_extra"
EVENT_JOB_CLAIMED = "job_claimed"
EVENT_JOB_RECOVERED = "job_recovered"
EVENT_JOB_RETRIED = "job_retried"
EVENT_JOB_COMPLETED = "job_completed"
EVENT_JOB_FAILED = "job_failed"
EVENT_BATCH_COMPLETED = "batch_completed"

EVENT_KINDS = (
    EVENT_BATCH_OPENED,
    EVENT_MEMBERSHIP_MISMATCH,
    EVENT_MEMBERSHIP_EXTRA,
    EVENT_JOB_CLAIMED,
    EVENT_JOB_RECOVERED,
    EVENT_JOB_RETRIED,
    EVENT_JOB_COMPLETED,
    EVENT_JOB_FAILED,
    EVENT_BATCH_COMPLETED,
)

BATCH_OPEN = "OPEN"
BATCH_COMPLETE = "COMPLETE"
BATCH_STATES = (BATCH_OPEN, BATCH_COMPLETE)

JOB_PENDING = "PENDING"
JOB_CLAIMED = "CLAIMED"
JOB_DONE = "DONE"
JOB_FAILED = "FAILED"
JOB_STATES = (JOB_PENDING, JOB_CLAIMED, JOB_DONE, JOB_FAILED)

FINAL_COMPLETE = "complete"
FINAL_INCOMPLETE = "incomplete"
FINAL_BLOCKED = "blocked"
FINAL_STATUSES = (FINAL_COMPLETE, FINAL_INCOMPLETE, FINAL_BLOCKED)

REASON_MISSING_MEMBERS = "missing_members"
REASON_EXTRA_MEMBERS = "extra_members"
REASON_MISMATCHED_MEMBERS = "mismatched_members"
REASON_JOBS_PENDING = "jobs_pending"
REASON_JOBS_CLAIMED = "jobs_claimed"
REASON_JOBS_FAILED = "jobs_failed"

MISMATCH_FIELDS = ("thread_id", "run_id", "build")

MAX_MEMBERS = 10_000
MAX_ATTEMPTS = 100
MAX_LEASE_SECONDS = 7 * 24 * 3600
MAX_REASON_CHARS = 512
MAX_SECONDS = 7 * 24 * 3600

_ID_RE = re.compile(r"^(?:mcp:)?[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")
_TASK_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batches (
    project        TEXT NOT NULL,
    batch_id       TEXT NOT NULL,
    revision       INTEGER NOT NULL CHECK (revision >= 1),
    suite          TEXT NOT NULL,
    state          TEXT NOT NULL CHECK (state IN ('OPEN','COMPLETE')),
    expected_count INTEGER NOT NULL CHECK (expected_count >= 1),
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    closed_at      TEXT,
    PRIMARY KEY (project, batch_id, revision)
);

CREATE TABLE IF NOT EXISTS batch_members (
    project    TEXT NOT NULL,
    batch_id   TEXT NOT NULL,
    revision   INTEGER NOT NULL,
    task_id    TEXT NOT NULL,
    thread_id  TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    build      TEXT,
    position   INTEGER NOT NULL CHECK (position >= 0),
    PRIMARY KEY (project, batch_id, revision, task_id),
    UNIQUE (project, batch_id, revision, thread_id),
    UNIQUE (project, batch_id, revision, run_id),
    UNIQUE (project, batch_id, revision, position),
    FOREIGN KEY (project, batch_id, revision)
        REFERENCES batches(project, batch_id, revision) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS jobs (
    project       TEXT NOT NULL,
    batch_id      TEXT NOT NULL,
    revision      INTEGER NOT NULL,
    task_id       TEXT NOT NULL,
    thread_id     TEXT NOT NULL,
    run_id        TEXT NOT NULL,
    build         TEXT,
    kind          TEXT NOT NULL,
    state         TEXT NOT NULL
                  CHECK (state IN ('PENDING','CLAIMED','DONE','FAILED')),
    position      INTEGER NOT NULL CHECK (position >= 0),
    attempts      INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts  INTEGER NOT NULL CHECK (max_attempts >= 1),
    available_at  TEXT NOT NULL,
    lease_owner   TEXT,
    lease_until   TEXT,
    claim_token   TEXT,
    last_error    TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (project, batch_id, revision, task_id),
    FOREIGN KEY (project, batch_id, revision, task_id)
        REFERENCES batch_members(project, batch_id, revision, task_id)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS jobs_ready
    ON jobs(project, batch_id, revision, state, available_at, position);

CREATE TABLE IF NOT EXISTS claim_keys (
    project         TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    revision        INTEGER NOT NULL,
    idempotency_key TEXT NOT NULL,
    task_id         TEXT NOT NULL,
    token           TEXT NOT NULL,
    at              TEXT NOT NULL,
    PRIMARY KEY (project, batch_id, revision, idempotency_key)
);

CREATE TABLE IF NOT EXISTS job_transitions (
    project         TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    revision        INTEGER NOT NULL,
    task_id         TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    action          TEXT NOT NULL,
    state           TEXT NOT NULL,
    at              TEXT NOT NULL,
    PRIMARY KEY (project, batch_id, revision, task_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS events (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    project   TEXT NOT NULL,
    batch_id  TEXT NOT NULL,
    revision  INTEGER NOT NULL,
    task_id   TEXT,
    thread_id TEXT,
    run_id    TEXT,
    build     TEXT,
    kind      TEXT NOT NULL,
    at        TEXT NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS events_batch
    ON events(project, batch_id, revision, seq);
"""


class BatchError(Exception):
    """Base class for every fail-closed batch rejection."""


class InvalidBatch(BatchError, ValueError):
    """A manifest, observation, job key or report value is malformed."""


class BatchConflict(InvalidBatch):
    """A batch revision or idempotency key was reused with different input."""


class ForeignProject(InvalidBatch):
    """An observation belongs to another project."""


class UnknownBatch(BatchError):
    """The requested batch revision does not exist."""


class UnknownJob(BatchError):
    """The requested job does not exist in the batch."""


class StaleClaim(BatchError):
    """The claim token does not own the job any more."""


class IdentityMismatch(BatchError):
    """The observed thread/run/build is not the expected batch member."""


class InvalidTransition(BatchError):
    """The job is not in a state that allows this transition."""


class RetriesExhausted(BatchError):
    """The attempt budget is spent; fail or recover instead of retrying."""


# --------------------------------------------------------------------------
# validation helpers


def _text(
    value: object,
    field_name: str,
    *,
    optional: bool = False,
    limit: int = 512,
):
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise InvalidBatch(f"{field_name} must be a string")
    if not value.strip():
        raise InvalidBatch(f"{field_name} must not be empty")
    if len(value) > limit:
        raise InvalidBatch(f"{field_name} must be at most {limit} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise InvalidBatch(f"{field_name} must not contain control characters")
    return value


def _identifier(value: object, field_name: str) -> str:
    text = _text(value, field_name, limit=200)
    if not _ID_RE.match(text) or ".." in text:
        raise InvalidBatch(f"{field_name} is not a safe identifier: {text!r}")
    return text


def _task_identifier(value: object, field_name: str) -> str:
    text = _text(value, field_name, limit=128)
    if not _TASK_RE.match(text) or ".." in text:
        raise InvalidBatch(f"{field_name} is not a safe task id: {text!r}")
    return text


def _integer(
    value: object,
    field_name: str,
    *,
    minimum: int = 1,
    maximum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidBatch(f"{field_name} must be an integer")
    if value < minimum:
        raise InvalidBatch(f"{field_name} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise InvalidBatch(f"{field_name} must be <= {maximum}")
    return value


def _iso(moment: datetime) -> str:
    """Canonical persisted timestamp: UTC, microseconds, ``+00:00`` suffix."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise InvalidBatch("timestamps must be timezone-aware")
    return moment.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _default_clock() -> datetime:
    return datetime.now(timezone.utc)


def _digest(*parts: object) -> str:
    payload = "\x00".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------
# public value objects


@dataclass(frozen=True)
class Member:
    """One exact expected batch member."""

    task_id: str
    thread_id: str
    run_id: str
    build: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _task_identifier(self.task_id, "task_id"))
        object.__setattr__(self, "thread_id", _identifier(self.thread_id, "thread_id"))
        object.__setattr__(self, "run_id", _identifier(self.run_id, "run_id"))
        object.__setattr__(
            self, "build", _text(self.build, "build", optional=True, limit=256)
        )

    @property
    def key(self) -> tuple[str, str, str, str | None]:
        return (self.task_id, self.thread_id, self.run_id, self.build)

    @property
    def identity(self) -> tuple[str, str, str | None]:
        return (self.thread_id, self.run_id, self.build)

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "thread_id": self.thread_id,
            "run_id": self.run_id,
            "build": self.build,
        }


@dataclass(frozen=True)
class ObservedMember:
    """One thread/run observed in the repository or reported by a worker."""

    thread_id: str
    run_id: str
    task_id: str | None = None
    build: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "thread_id", _identifier(self.thread_id, "thread_id"))
        object.__setattr__(self, "run_id", _identifier(self.run_id, "run_id"))
        object.__setattr__(
            self,
            "task_id",
            None
            if self.task_id is None
            else _task_identifier(self.task_id, "task_id"),
        )
        object.__setattr__(
            self, "build", _text(self.build, "build", optional=True, limit=256)
        )

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "thread_id": self.thread_id,
            "run_id": self.run_id,
            "build": self.build,
        }


@dataclass(frozen=True)
class MembershipMismatch:
    """An expected member was observed with different thread/run/build."""

    expected: Member
    observed: ObservedMember
    fields: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.expected, Member):
            raise InvalidBatch("mismatch expected must be a Member")
        if not isinstance(self.observed, ObservedMember):
            raise InvalidBatch("mismatch observed must be an ObservedMember")
        fields = tuple(sorted(set(self.fields)))
        if not fields or any(field not in MISMATCH_FIELDS for field in fields):
            raise InvalidBatch(f"mismatch fields must be from {MISMATCH_FIELDS}")
        object.__setattr__(self, "fields", fields)

    def to_dict(self) -> dict:
        return {
            "expected": self.expected.to_dict(),
            "observed": self.observed.to_dict(),
            "fields": list(self.fields),
        }


@dataclass(frozen=True)
class Membership:
    """Result of comparing one observation with a batch manifest."""

    project: str
    batch_id: str
    revision: int
    expected_count: int
    observed: tuple[ObservedMember, ...]
    matched: tuple[Member, ...]
    missing: tuple[Member, ...]
    extra: tuple[ObservedMember, ...]
    mismatches: tuple[MembershipMismatch, ...]
    checked_at: str

    def __post_init__(self) -> None:
        _identifier(self.project, "project")
        _identifier(self.batch_id, "batch_id")
        _integer(self.revision, "revision")
        _integer(self.expected_count, "expected_count")
        _text(self.checked_at, "checked_at")
        for name in ("observed", "matched", "missing", "extra", "mismatches"):
            object.__setattr__(self, name, tuple(getattr(self, name)))

    @property
    def observed_count(self) -> int:
        return len(self.observed)

    @property
    def matched_count(self) -> int:
        return len(self.matched)

    @property
    def batch_ready(self) -> bool:
        """Every expected member matched exactly; extras are outside the batch."""
        return (
            not self.missing
            and not self.mismatches
            and len(self.matched) == self.expected_count
        )

    @property
    def ok(self) -> bool:
        """Strict audit: every expected member matched and nothing extra."""
        return (
            self.batch_ready
            and not self.extra
            and self.observed_count == self.expected_count
        )

    @property
    def progress(self) -> str:
        return f"{self.matched_count}/{self.expected_count}"

    def fingerprint(self) -> str:
        """Stable digest for event dedup; excludes the check timestamp."""
        observed = sorted(
            (
                item.task_id or "",
                item.thread_id,
                item.run_id,
                item.build or "",
            )
            for item in self.observed
        )
        payload = {
            "expected_count": self.expected_count,
            "observed": observed,
            "matched": [item.key for item in self.matched],
            "missing": [item.key for item in self.missing],
            "extra": [item.to_dict() for item in self.extra],
            "mismatches": [item.to_dict() for item in self.mismatches],
        }
        return _digest(json.dumps(payload, sort_keys=True, separators=(",", ":")))

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "expected_count": self.expected_count,
            "observed_count": self.observed_count,
            "matched_count": self.matched_count,
            "progress": self.progress,
            "ok": self.ok,
            "batch_ready": self.batch_ready,
            "observed": [item.to_dict() for item in self.observed],
            "matched": [item.to_dict() for item in self.matched],
            "missing": [item.to_dict() for item in self.missing],
            "extra": [item.to_dict() for item in self.extra],
            "mismatches": [item.to_dict() for item in self.mismatches],
            "checked_at": self.checked_at,
        }


@dataclass(frozen=True)
class BatchRecord:
    """The persisted manifest header for one project/batch/revision."""

    project: str
    batch_id: str
    revision: int
    suite: str
    state: str
    expected_count: int
    created_at: str
    updated_at: str
    closed_at: str | None = None

    def __post_init__(self) -> None:
        _identifier(self.project, "project")
        _identifier(self.batch_id, "batch_id")
        _integer(self.revision, "revision")
        _text(self.suite, "suite")
        if self.state not in BATCH_STATES:
            raise InvalidBatch(f"unknown batch state: {self.state!r}")
        _integer(self.expected_count, "expected_count")
        _text(self.created_at, "created_at")
        _text(self.updated_at, "updated_at")
        object.__setattr__(
            self, "closed_at", _text(self.closed_at, "closed_at", optional=True)
        )

    @property
    def key(self) -> tuple[str, str, int]:
        return (self.project, self.batch_id, self.revision)

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "suite": self.suite,
            "state": self.state,
            "expected_count": self.expected_count,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "closed_at": self.closed_at,
        }


@dataclass(frozen=True)
class Job:
    """One durable review job, bound to an exact manifest member."""

    project: str
    batch_id: str
    revision: int
    task_id: str
    thread_id: str
    run_id: str
    build: str | None
    kind: str
    state: str
    position: int
    attempts: int
    max_attempts: int
    available_at: str
    lease_owner: str | None
    lease_until: str | None
    claim_token: str | None
    last_error: str | None
    created_at: str
    updated_at: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _identifier(self.project, "project"))
        object.__setattr__(self, "batch_id", _identifier(self.batch_id, "batch_id"))
        object.__setattr__(self, "revision", _integer(self.revision, "revision"))
        object.__setattr__(
            self, "task_id", _task_identifier(self.task_id, "task_id")
        )
        object.__setattr__(
            self, "thread_id", _identifier(self.thread_id, "thread_id")
        )
        object.__setattr__(self, "run_id", _identifier(self.run_id, "run_id"))
        object.__setattr__(
            self, "build", _text(self.build, "build", optional=True, limit=256)
        )
        object.__setattr__(self, "kind", _text(self.kind, "kind", limit=64))
        if self.state not in JOB_STATES:
            raise InvalidBatch(f"unknown job state: {self.state!r}")
        object.__setattr__(
            self, "position", _integer(self.position, "position", minimum=0)
        )
        object.__setattr__(
            self, "attempts", _integer(self.attempts, "attempts", minimum=0)
        )
        object.__setattr__(
            self,
            "max_attempts",
            _integer(self.max_attempts, "max_attempts", maximum=MAX_ATTEMPTS),
        )
        for field in ("available_at", "created_at", "updated_at"):
            object.__setattr__(self, field, _text(getattr(self, field), field))
        for field, limit in (("lease_owner", 128), ("claim_token", 128)):
            object.__setattr__(
                self,
                field,
                _text(getattr(self, field), field, optional=True, limit=limit),
            )
        object.__setattr__(
            self,
            "lease_until",
            _text(self.lease_until, "lease_until", optional=True),
        )
        object.__setattr__(
            self,
            "last_error",
            _text(self.last_error, "last_error", optional=True, limit=512),
        )

    @property
    def key(self) -> tuple[str, str, int, str]:
        return (self.project, self.batch_id, self.revision, self.task_id)

    @property
    def member(self) -> Member:
        return Member(
            task_id=self.task_id,
            thread_id=self.thread_id,
            run_id=self.run_id,
            build=self.build,
        )

    @property
    def identity(self) -> tuple[str, str, str | None]:
        return (self.thread_id, self.run_id, self.build)

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "task_id": self.task_id,
            "thread_id": self.thread_id,
            "run_id": self.run_id,
            "build": self.build,
            "kind": self.kind,
            "state": self.state,
            "position": self.position,
            "attempts": self.attempts,
            "max_attempts": self.max_attempts,
            "available_at": self.available_at,
            "lease_owner": self.lease_owner,
            "lease_until": self.lease_until,
            "claim_token": self.claim_token,
            "last_error": self.last_error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class Claim:
    """A claimed job plus its fencing token."""

    job: Job
    token: str
    applied: bool

    def to_dict(self) -> dict:
        return {
            "job": self.job.to_dict(),
            "token": self.token,
            "applied": self.applied,
        }


@dataclass(frozen=True)
class Transition:
    """The outcome of an idempotent job transition."""

    job: Job
    action: str
    state: str
    applied: bool
    at: str

    def to_dict(self) -> dict:
        return {
            "job": self.job.to_dict(),
            "action": self.action,
            "state": self.state,
            "applied": self.applied,
            "at": self.at,
        }


@dataclass(frozen=True)
class BatchSummary:
    """Read-only progress view over one batch revision."""

    batch: BatchRecord
    members: tuple[Member, ...]
    jobs: tuple[Job, ...]

    @property
    def expected(self) -> int:
        return self.batch.expected_count

    def _count(self, state: str) -> int:
        return sum(1 for job in self.jobs if job.state == state)

    @property
    def done(self) -> int:
        return self._count(JOB_DONE)

    @property
    def failed(self) -> int:
        return self._count(JOB_FAILED)

    @property
    def pending(self) -> int:
        return self._count(JOB_PENDING)

    @property
    def claimed(self) -> int:
        return self._count(JOB_CLAIMED)

    @property
    def progress(self) -> str:
        """Batch-scoped progress, e.g. ``8/8``. Never a repository total."""
        return f"{self.done}/{self.expected}"

    @property
    def complete(self) -> bool:
        return self.batch.state == BATCH_COMPLETE

    def to_dict(self) -> dict:
        return {
            "batch": self.batch.to_dict(),
            "expected": self.expected,
            "done": self.done,
            "failed": self.failed,
            "pending": self.pending,
            "claimed": self.claimed,
            "progress": self.progress,
            "complete": self.complete,
            "members": [member.to_dict() for member in self.members],
            "jobs": [job.to_dict() for job in self.jobs],
        }


@dataclass(frozen=True)
class FinalReport:
    """The result of one ``finalize()`` call; PASS only for exact membership."""

    summary: BatchSummary
    status: str
    applied: bool
    reasons: tuple[str, ...] = ()
    membership: Membership | None = None
    at: str = ""

    def __post_init__(self) -> None:
        if self.status not in FINAL_STATUSES:
            raise InvalidBatch(f"unknown final status: {self.status!r}")
        object.__setattr__(self, "reasons", tuple(sorted(set(self.reasons))))
        if not isinstance(self.summary, BatchSummary):
            raise InvalidBatch("final report summary must be a BatchSummary")
        if self.membership is not None and not isinstance(
            self.membership, Membership
        ):
            raise InvalidBatch("final report membership must be a Membership")

    @property
    def ok(self) -> bool:
        """A completed batch with every expected member matched exactly.

        Extras are allowed here: they were never part of this batch. They are
        still visible through ``membership`` and the ``extra_members`` reason.
        """
        return self.status == FINAL_COMPLETE and (
            self.membership is None or self.membership.batch_ready
        )

    @property
    def membership_progress(self) -> str | None:
        """Expected members matched by the observation, if one was supplied."""
        return None if self.membership is None else self.membership.progress

    @property
    def job_progress(self) -> str:
        """Queue jobs completed, independent of the observation."""
        return self.summary.progress

    @property
    def progress(self) -> str:
        """Expected members that are both matched and queue-DONE.

        This is never a repository total. An observation of 15 threads for an
        8-member manifest still shows at most ``8/8``. A pending job or a
        missing/changed expected member lowers the numerator.
        """
        if self.membership is None:
            return self.summary.progress
        done = {
            job.task_id
            for job in self.summary.jobs
            if job.state == JOB_DONE
        }
        matched = {member.task_id for member in self.membership.matched}
        return f"{len(done & matched)}/{self.summary.expected}"

    def to_dict(self) -> dict:
        return {
            "project": self.summary.batch.project,
            "batch_id": self.summary.batch.batch_id,
            "revision": self.summary.batch.revision,
            "suite": self.summary.batch.suite,
            "status": self.status,
            "applied": self.applied,
            "ok": self.ok,
            "progress": self.progress,
            "job_progress": self.job_progress,
            "membership_progress": self.membership_progress,
            "reasons": list(self.reasons),
            "counts": {
                "expected": self.summary.expected,
                "done": self.summary.done,
                "failed": self.summary.failed,
                "pending": self.summary.pending,
                "claimed": self.summary.claimed,
            },
            "membership": (
                None if self.membership is None else self.membership.to_dict()
            ),
            "at": self.at,
        }


# --------------------------------------------------------------------------
# coercion helpers


def _coerce_member(value: object) -> Member:
    if isinstance(value, Member):
        return value
    if isinstance(value, Mapping):
        task_id = value.get("task_id", value.get("id"))
        run_id = value.get("run_id", value.get("latest_run_id"))
        try:
            return Member(
                task_id=task_id,
                thread_id=value.get("thread_id"),
                run_id=run_id,
                build=value.get("build"),
            )
        except InvalidBatch as exc:
            raise InvalidBatch(f"invalid batch member: {exc}") from exc
    raise InvalidBatch("batch members must be Member values or mappings")


def _coerce_observed(value: object, project: str) -> ObservedMember:
    if isinstance(value, ObservedMember):
        return value
    if isinstance(value, Member):
        return ObservedMember(
            task_id=value.task_id,
            thread_id=value.thread_id,
            run_id=value.run_id,
            build=value.build,
        )
    if isinstance(value, Mapping):
        observed_project = value.get("project")
        if observed_project is not None and observed_project != project:
            raise ForeignProject(
                f"observation belongs to {observed_project!r}, not {project!r}"
            )
        try:
            return ObservedMember(
                task_id=value.get("task_id", value.get("id")),
                thread_id=value.get("thread_id"),
                run_id=value.get("run_id", value.get("latest_run_id")),
                build=value.get("build"),
            )
        except InvalidBatch as exc:
            raise InvalidBatch(f"invalid observed member: {exc}") from exc
    raise InvalidBatch("observations must be mappings, Member or ObservedMember")


def _coerce_observed_iterable(values: object, project: str) -> tuple[ObservedMember, ...]:
    if values is None:
        raise InvalidBatch("observations are required")
    if isinstance(values, (str, bytes, Mapping)):
        raise InvalidBatch("observations must be an iterable of members")
    try:
        items = tuple(values)
    except TypeError as exc:
        raise InvalidBatch("observations must be iterable") from exc
    return tuple(_coerce_observed(item, project) for item in items)


# --------------------------------------------------------------------------
# store


class BatchStore:
    """SQLite manifest and durable review queue for one host.

    Use one ``BatchStore`` per thread or process, like ``slp.store.Store``:
    cross-process claims are serialised by ``BEGIN IMMEDIATE`` and WAL. The
    connection is opened in autocommit mode and every mutator uses an explicit
    transaction.
    """

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock=None,
        timeout: float = 5.0,
    ) -> None:
        self.path = str(db_path)
        self.timeout = float(timeout)
        self.clock = clock or _default_clock
        if not callable(self.clock):
            raise InvalidBatch("clock must be callable")
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self.path, timeout=self.timeout, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        try:
            self._conn.execute(f"PRAGMA busy_timeout={int(self.timeout * 1000)}")
            self._conn.execute("PRAGMA foreign_keys=ON")
            try:
                self._exec_retry("PRAGMA journal_mode=WAL")
                self._exec_retry("PRAGMA synchronous=NORMAL")
            except BatchError:
                pass
            self._script_retry(_SCHEMA)
            with self._tx():
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key='schema_version'"
                ).fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO meta(key, value) VALUES('schema_version', ?)",
                        (str(SCHEMA_VERSION),),
                    )
                elif int(row["value"]) != SCHEMA_VERSION:
                    raise InvalidBatch(
                        f"unsupported batch schema version {row['value']} "
                        f"(expected {SCHEMA_VERSION})"
                    )
        except Exception:
            self._conn.close()
            raise

    # -- connection / clock -------------------------------------------------

    def _exec_retry(self, sql: str, params: tuple = ()) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.execute(sql, params)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise BatchError(str(exc)) from exc
                time.sleep(0.01)

    def _script_retry(self, script: str) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.executescript(script)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise BatchError(str(exc)) from exc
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
                    raise BatchError(str(exc)) from exc
                time.sleep(0.01)
        try:
            yield
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        else:
            self._conn.execute("COMMIT")

    def now(self) -> datetime:
        moment = self.clock()
        if not isinstance(moment, datetime):
            raise InvalidBatch("clock must return a datetime")
        if moment.tzinfo is None or moment.utcoffset() is None:
            raise InvalidBatch("clock must return a timezone-aware datetime")
        return moment.astimezone(timezone.utc)

    def _now_iso(self) -> str:
        return _iso(self.now())

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "BatchStore":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # -- row conversion -----------------------------------------------------

    @staticmethod
    def _batch(row: sqlite3.Row) -> BatchRecord:
        return BatchRecord(
            project=row["project"],
            batch_id=row["batch_id"],
            revision=row["revision"],
            suite=row["suite"],
            state=row["state"],
            expected_count=row["expected_count"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            closed_at=row["closed_at"],
        )

    @staticmethod
    def _member(row: sqlite3.Row) -> Member:
        return Member(
            task_id=row["task_id"],
            thread_id=row["thread_id"],
            run_id=row["run_id"],
            build=row["build"],
        )

    @staticmethod
    def _job(row: sqlite3.Row) -> Job:
        return Job(
            project=row["project"],
            batch_id=row["batch_id"],
            revision=row["revision"],
            task_id=row["task_id"],
            thread_id=row["thread_id"],
            run_id=row["run_id"],
            build=row["build"],
            kind=row["kind"],
            state=row["state"],
            position=row["position"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            available_at=row["available_at"],
            lease_owner=row["lease_owner"],
            lease_until=row["lease_until"],
            claim_token=row["claim_token"],
            last_error=row["last_error"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def _batch_row(self, project: str, batch_id: str, revision: int) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM batches WHERE project=? AND batch_id=? AND revision=?",
            (project, batch_id, revision),
        ).fetchone()
        if row is None:
            raise UnknownBatch(f"unknown batch {project}/{batch_id}@{revision}")
        return row

    def _member_rows(self, project: str, batch_id: str, revision: int):
        return self._conn.execute(
            "SELECT * FROM batch_members WHERE project=? AND batch_id=? "
            "AND revision=? ORDER BY position, task_id",
            (project, batch_id, revision),
        ).fetchall()

    def _job_row(self, project: str, batch_id: str, revision: int, task_id: str):
        row = self._conn.execute(
            "SELECT * FROM jobs WHERE project=? AND batch_id=? AND revision=? "
            "AND task_id=?",
            (project, batch_id, revision, task_id),
        ).fetchone()
        if row is None:
            raise UnknownJob(f"unknown job {task_id} in {project}/{batch_id}@{revision}")
        return row

    # -- events -------------------------------------------------------------

    def _emit(
        self,
        *,
        project: str,
        batch_id: str,
        revision: int,
        kind: str,
        at: str,
        dedup_key: str,
        task_id: str | None = None,
        thread_id: str | None = None,
        run_id: str | None = None,
        build: str | None = None,
    ) -> bool:
        if kind not in EVENT_KINDS:
            raise InvalidBatch(f"unknown event kind: {kind!r}")
        cursor = self._conn.execute(
            "INSERT OR IGNORE INTO events("
            "project, batch_id, revision, task_id, thread_id, run_id, build, "
            "kind, at, dedup_key) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                project,
                batch_id,
                revision,
                task_id,
                thread_id,
                run_id,
                build,
                kind,
                at,
                dedup_key,
            ),
        )
        return cursor.rowcount == 1

    def events(
        self,
        project: str,
        batch_id: str,
        revision: int,
        *,
        after_seq: int = 0,
        limit: int = 10_000,
        kind: str | None = None,
    ) -> tuple[dict, ...]:
        """Return persisted events in sequence order with the exact contract keys."""
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        after_seq = _integer(after_seq, "after_seq", minimum=0)
        limit = _integer(limit, "limit", minimum=1, maximum=100_000)
        if kind is not None and kind not in EVENT_KINDS:
            raise InvalidBatch(f"unknown event kind: {kind!r}")
        sql = (
            "SELECT * FROM events WHERE project=? AND batch_id=? AND revision=? "
            "AND seq>?"
        )
        params: list = [project, batch_id, revision, after_seq]
        if kind is not None:
            sql += " AND kind=?"
            params.append(kind)
        sql += " ORDER BY seq LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, tuple(params)).fetchall()
        return tuple({key: row[key] for key in EVENT_KEYS} for row in rows)

    def event_count(self, project: str, batch_id: str, revision: int) -> int:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM events WHERE project=? AND batch_id=? "
            "AND revision=?",
            (project, batch_id, revision),
        ).fetchone()
        return int(row["n"])

    # -- manifest -----------------------------------------------------------

    def open_batch(
        self,
        project: str,
        batch_id: str,
        revision: int,
        *,
        suite: str,
        members: Iterable[Member | Mapping],
        job_kind: str = "review",
        max_attempts: int = 3,
    ) -> BatchRecord:
        """Persist a manifest revision and one durable job per expected member.

        Opening the same revision with the same suite, kind, attempt budget and
        member order is idempotent: it returns the existing record and emits no
        second event. Reusing a revision with different content, or opening a
        revision older than the latest, raises :class:`BatchConflict`.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        suite = _text(suite, "suite", limit=512)
        job_kind = _text(job_kind, "job_kind", limit=64)
        max_attempts = _integer(max_attempts, "max_attempts", maximum=MAX_ATTEMPTS)
        if isinstance(members, (str, bytes, Mapping)):
            raise InvalidBatch("members must be an iterable of Member values")
        normalised = tuple(_coerce_member(member) for member in members)
        if not normalised:
            raise InvalidBatch("a batch needs at least one expected member")
        if len(normalised) > MAX_MEMBERS:
            raise InvalidBatch(f"a batch may have at most {MAX_MEMBERS} members")
        for name, values in (
            ("task id", [member.task_id for member in normalised]),
            ("thread id", [member.thread_id for member in normalised]),
            ("run id", [member.run_id for member in normalised]),
        ):
            if len(set(values)) != len(values):
                raise InvalidBatch(f"duplicate {name} in batch manifest")

        at = self._now_iso()
        with self._tx():
            existing = self._conn.execute(
                "SELECT * FROM batches WHERE project=? AND batch_id=? "
                "AND revision=?",
                (project, batch_id, revision),
            ).fetchone()
            if existing is not None:
                record = self._batch(existing)
                old_members = tuple(
                    self._member(row)
                    for row in self._member_rows(project, batch_id, revision)
                )
                old_jobs = self._conn.execute(
                    "SELECT kind, max_attempts FROM jobs WHERE project=? "
                    "AND batch_id=? AND revision=? ORDER BY position",
                    (project, batch_id, revision),
                ).fetchall()
                same_jobs = len(old_jobs) == len(normalised) and all(
                    row["kind"] == job_kind
                    and row["max_attempts"] == max_attempts
                    for row in old_jobs
                )
                if (
                    record.suite == suite
                    and same_jobs
                    and tuple(member.key for member in old_members)
                    == tuple(member.key for member in normalised)
                ):
                    return record
                raise BatchConflict(
                    f"batch {project}/{batch_id}@{revision} already exists "
                    "with a different manifest"
                )

            latest = self._conn.execute(
                "SELECT MAX(revision) AS latest FROM batches "
                "WHERE project=? AND batch_id=?",
                (project, batch_id),
            ).fetchone()
            if latest["latest"] is not None and revision < latest["latest"]:
                raise BatchConflict(
                    f"revision {revision} is older than the latest "
                    f"revision {latest['latest']} for {project}/{batch_id}"
                )

            self._conn.execute(
                "INSERT INTO batches(project, batch_id, revision, suite, state, "
                "expected_count, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    project,
                    batch_id,
                    revision,
                    suite,
                    BATCH_OPEN,
                    len(normalised),
                    at,
                    at,
                ),
            )
            for position, member in enumerate(normalised):
                self._conn.execute(
                    "INSERT INTO batch_members(project, batch_id, revision, "
                    "task_id, thread_id, run_id, build, position) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (
                        project,
                        batch_id,
                        revision,
                        member.task_id,
                        member.thread_id,
                        member.run_id,
                        member.build,
                        position,
                    ),
                )
                self._conn.execute(
                    "INSERT INTO jobs(project, batch_id, revision, task_id, "
                    "thread_id, run_id, build, kind, state, position, attempts, "
                    "max_attempts, available_at, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        project,
                        batch_id,
                        revision,
                        member.task_id,
                        member.thread_id,
                        member.run_id,
                        member.build,
                        job_kind,
                        JOB_PENDING,
                        position,
                        0,
                        max_attempts,
                        at,
                        at,
                        at,
                    ),
                )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                kind=EVENT_BATCH_OPENED,
                at=at,
                dedup_key=f"batch_opened:{project}:{batch_id}:{revision}",
            )
            return self._batch(
                self._conn.execute(
                    "SELECT * FROM batches WHERE project=? AND batch_id=? "
                    "AND revision=?",
                    (project, batch_id, revision),
                ).fetchone()
            )

    def batch(self, project: str, batch_id: str, revision: int) -> BatchRecord:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        return self._batch(self._batch_row(project, batch_id, revision))

    def latest_revision(self, project: str, batch_id: str) -> int | None:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        row = self._conn.execute(
            "SELECT MAX(revision) AS latest FROM batches "
            "WHERE project=? AND batch_id=?",
            (project, batch_id),
        ).fetchone()
        return None if row["latest"] is None else int(row["latest"])

    def members(self, project: str, batch_id: str, revision: int) -> tuple[Member, ...]:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        self._batch_row(project, batch_id, revision)
        return tuple(
            self._member(row)
            for row in self._member_rows(project, batch_id, revision)
        )

    def jobs(self, project: str, batch_id: str, revision: int) -> tuple[Job, ...]:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        self._batch_row(project, batch_id, revision)
        return tuple(
            self._job(row)
            for row in self._conn.execute(
                "SELECT * FROM jobs WHERE project=? AND batch_id=? AND revision=? "
                "ORDER BY position, task_id",
                (project, batch_id, revision),
            ).fetchall()
        )

    def job(
        self, project: str, batch_id: str, revision: int, task_id: str
    ) -> Job:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        task_id = _task_identifier(task_id, "task_id")
        return self._job(self._job_row(project, batch_id, revision, task_id))

    def summary(
        self, project: str, batch_id: str, revision: int
    ) -> BatchSummary:
        record = self.batch(project, batch_id, revision)
        return BatchSummary(
            batch=record,
            members=self.members(project, batch_id, revision),
            jobs=self.jobs(project, batch_id, revision),
        )

    # -- membership ---------------------------------------------------------

    @staticmethod
    def _membership_for(
        record: BatchRecord,
        expected: tuple[Member, ...],
        observed: tuple[ObservedMember, ...],
        checked_at: str,
    ) -> Membership:
        for name, values in (
            ("thread id", [item.thread_id for item in observed]),
            ("run id", [item.run_id for item in observed]),
        ):
            if len(set(values)) != len(values):
                raise InvalidBatch(f"duplicate observed {name}")
        provided_tasks = [
            item.task_id for item in observed if item.task_id is not None
        ]
        if len(set(provided_tasks)) != len(provided_tasks):
            raise InvalidBatch("duplicate observed task id")

        by_task = {member.task_id: member for member in expected}
        by_thread = {member.thread_id: member for member in expected}
        by_run = {member.run_id: member for member in expected}
        seen: set[str] = set()
        matched: list[Member] = []
        extra: list[ObservedMember] = []
        mismatches: list[MembershipMismatch] = []

        for item in observed:
            candidate: Member | None = None
            if item.task_id is not None:
                candidate = by_task.get(item.task_id)
                if candidate is None:
                    extra.append(item)
                    continue
            if candidate is None:
                candidate = by_thread.get(item.thread_id)
            if candidate is None:
                candidate = by_run.get(item.run_id)
            if candidate is None:
                extra.append(item)
                continue
            seen.add(candidate.task_id)
            fields = []
            if item.thread_id != candidate.thread_id:
                fields.append("thread_id")
            if item.run_id != candidate.run_id:
                fields.append("run_id")
            if item.build != candidate.build:
                fields.append("build")
            if fields:
                mismatches.append(
                    MembershipMismatch(
                        expected=candidate,
                        observed=item,
                        fields=tuple(fields),
                    )
                )
            else:
                matched.append(candidate)

        missing = tuple(
            member for member in expected if member.task_id not in seen
        )
        return Membership(
            project=record.project,
            batch_id=record.batch_id,
            revision=record.revision,
            expected_count=record.expected_count,
            observed=observed,
            matched=tuple(matched),
            missing=missing,
            extra=tuple(extra),
            mismatches=tuple(mismatches),
            checked_at=checked_at,
        )

    def membership(
        self,
        project: str,
        batch_id: str,
        revision: int,
        observed: Iterable[ObservedMember | Member | Mapping],
    ) -> Membership:
        """Compare an observation with the exact expected manifest.

        This is the 8-vs-15 guard: extras are never folded into the batch and
        missing or changed thread/run/build values make the membership fail.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        record = self.batch(project, batch_id, revision)
        expected = self.members(project, batch_id, revision)
        observed_items = _coerce_observed_iterable(observed, project)
        return self._membership_for(
            record, expected, observed_items, self._now_iso()
        )

    # -- queue --------------------------------------------------------------

    def _claim(
        self,
        project: str,
        batch_id: str,
        revision: int,
        *,
        worker: str,
        task_id: str | None,
        idempotency_key: str | None,
        lease_seconds: int,
    ) -> Claim | None:
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        worker = _text(worker, "worker", limit=128)
        if task_id is not None:
            task_id = _task_identifier(task_id, "task_id")
        if idempotency_key is not None:
            idempotency_key = _text(
                idempotency_key, "idempotency_key", limit=256
            )
        lease_seconds = _integer(
            lease_seconds, "lease_seconds", maximum=MAX_LEASE_SECONDS
        )
        self._batch_row(project, batch_id, revision)
        if task_id is not None:
            # Distinguish an unknown task from a known but unavailable one.
            self._job_row(project, batch_id, revision, task_id)

        now = self.now()
        at = _iso(now)
        lease_until = _iso(now + timedelta(seconds=lease_seconds))
        with self._tx():
            if idempotency_key is not None:
                previous = self._conn.execute(
                    "SELECT * FROM claim_keys WHERE project=? AND batch_id=? "
                    "AND revision=? AND idempotency_key=?",
                    (project, batch_id, revision, idempotency_key),
                ).fetchone()
                if previous is not None:
                    if task_id is not None and previous["task_id"] != task_id:
                        raise BatchConflict(
                            f"claim key {idempotency_key!r} already claimed "
                            f"{previous['task_id']!r}, not {task_id!r}"
                        )
                    job = self._job(
                        self._job_row(
                            project,
                            batch_id,
                            revision,
                            previous["task_id"],
                        )
                    )
                    return Claim(job=job, token=previous["token"], applied=False)

            sql = (
                "SELECT * FROM jobs WHERE project=? AND batch_id=? AND revision=? "
                "AND state=? AND available_at<=?"
            )
            params: list = [project, batch_id, revision, JOB_PENDING, at]
            if task_id is not None:
                sql += " AND task_id=?"
                params.append(task_id)
            sql += " ORDER BY position, task_id LIMIT 1"
            row = self._conn.execute(sql, tuple(params)).fetchone()
            if row is None:
                return None

            attempt = int(row["attempts"]) + 1
            token = _digest(
                "claim", project, batch_id, revision, row["task_id"], attempt
            )
            cursor = self._conn.execute(
                "UPDATE jobs SET state=?, attempts=?, lease_owner=?, "
                "lease_until=?, claim_token=?, last_error=NULL, updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=? AND task_id=? "
                "AND state=?",
                (
                    JOB_CLAIMED,
                    attempt,
                    worker,
                    lease_until,
                    token,
                    at,
                    project,
                    batch_id,
                    revision,
                    row["task_id"],
                    JOB_PENDING,
                ),
            )
            if cursor.rowcount != 1:  # pragma: no cover - BEGIN IMMEDIATE guard
                raise BatchError("claim lost a race; retry the tick")
            if idempotency_key is not None:
                self._conn.execute(
                    "INSERT INTO claim_keys(project, batch_id, revision, "
                    "idempotency_key, task_id, token, at) VALUES (?,?,?,?,?,?,?)",
                    (
                        project,
                        batch_id,
                        revision,
                        idempotency_key,
                        row["task_id"],
                        token,
                        at,
                    ),
                )
            job = self._job(
                self._job_row(project, batch_id, revision, row["task_id"])
            )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                task_id=job.task_id,
                thread_id=job.thread_id,
                run_id=job.run_id,
                build=job.build,
                kind=EVENT_JOB_CLAIMED,
                at=at,
                dedup_key=f"job_claimed:{project}:{batch_id}:{revision}:"
                f"{job.task_id}:{token}",
            )
            return Claim(job=job, token=token, applied=True)

    def claim_next(
        self,
        project: str,
        batch_id: str,
        revision: int,
        *,
        worker: str,
        idempotency_key: str | None = None,
        lease_seconds: int = 600,
    ) -> Claim | None:
        """Atomically claim the next available PENDING job, or return None.

        With ``idempotency_key`` a duplicate tick returns the original claim
        (``applied=False``) instead of claiming a second job. Without a key,
        every call is a fresh claim and callers must not retry blindly.
        """
        return self._claim(
            project,
            batch_id,
            revision,
            worker=worker,
            task_id=None,
            idempotency_key=idempotency_key,
            lease_seconds=lease_seconds,
        )

    def claim_task(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        *,
        worker: str,
        idempotency_key: str | None = None,
        lease_seconds: int = 600,
    ) -> Claim | None:
        """Atomically claim one specific PENDING job, or return None."""
        return self._claim(
            project,
            batch_id,
            revision,
            worker=worker,
            task_id=task_id,
            idempotency_key=idempotency_key,
            lease_seconds=lease_seconds,
        )

    def _check_token(self, job: Job, token: str) -> str:
        token = _text(token, "token", limit=128)
        if job.state != JOB_CLAIMED:
            raise InvalidTransition(
                f"job {job.task_id} is {job.state}, not {JOB_CLAIMED}"
            )
        if job.claim_token is None or job.claim_token != token:
            raise StaleClaim(f"claim token does not own job {job.task_id}")
        return token

    def _previous_transition(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        idempotency_key: str | None,
        action: str,
        target: str,
    ) -> sqlite3.Row | None:
        if idempotency_key is None:
            return None
        row = self._conn.execute(
            "SELECT * FROM job_transitions WHERE project=? AND batch_id=? "
            "AND revision=? AND task_id=? AND idempotency_key=?",
            (project, batch_id, revision, task_id, idempotency_key),
        ).fetchone()
        if row is None:
            return None
        if row["action"] != action or row["state"] != target:
            raise BatchConflict(
                f"idempotency key {idempotency_key!r} was already used for "
                f"{row['action']}->{row['state']}"
            )
        return row

    def _record_transition(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        idempotency_key: str | None,
        action: str,
        target: str,
        at: str,
    ) -> None:
        if idempotency_key is None:
            return
        self._conn.execute(
            "INSERT INTO job_transitions(project, batch_id, revision, task_id, "
            "idempotency_key, action, state, at) VALUES (?,?,?,?,?,?,?,?)",
            (
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                action,
                target,
                at,
            ),
        )

    def complete(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        *,
        token: str,
        thread_id: str,
        run_id: str,
        build: str | None = None,
        idempotency_key: str | None = None,
    ) -> Transition:
        """Finish a claimed job after checking its exact identity.

        ``thread_id``, ``run_id`` and ``build`` must equal the manifest member;
        a result from another thread or a stale build is rejected. Replaying
        the same idempotency key returns the stored outcome without a second
        event. A different key after completion is an invalid transition.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        task_id = _task_identifier(task_id, "task_id")
        token = _text(token, "token", limit=128)
        thread_id = _identifier(thread_id, "thread_id")
        run_id = _identifier(run_id, "run_id")
        build = _text(build, "build", optional=True, limit=256)
        if idempotency_key is not None:
            idempotency_key = _text(
                idempotency_key, "idempotency_key", limit=256
            )

        now = self.now()
        at = _iso(now)
        with self._tx():
            current = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            previous = self._previous_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "complete",
                JOB_DONE,
            )
            if previous is not None:
                return Transition(
                    job=current,
                    action="complete",
                    state=JOB_DONE,
                    applied=False,
                    at=previous["at"],
                )
            self._check_token(current, token)
            if current.identity != (thread_id, run_id, build):
                raise IdentityMismatch(
                    f"job {task_id} expects "
                    f"{current.identity}, got {(thread_id, run_id, build)}"
                )
            self._conn.execute(
                "UPDATE jobs SET state=?, lease_owner=NULL, lease_until=NULL, "
                "last_error=NULL, updated_at=? WHERE project=? AND batch_id=? "
                "AND revision=? AND task_id=? AND state=?",
                (
                    JOB_DONE,
                    at,
                    project,
                    batch_id,
                    revision,
                    task_id,
                    JOB_CLAIMED,
                ),
            )
            self._record_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "complete",
                JOB_DONE,
                at,
            )
            updated = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                task_id=updated.task_id,
                thread_id=updated.thread_id,
                run_id=updated.run_id,
                build=updated.build,
                kind=EVENT_JOB_COMPLETED,
                at=at,
                dedup_key=f"job_completed:{project}:{batch_id}:{revision}:"
                f"{task_id}:{token}",
            )
            return Transition(
                job=updated,
                action="complete",
                state=JOB_DONE,
                applied=True,
                at=at,
            )

    def fail(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        *,
        token: str,
        reason: str | None = None,
        idempotency_key: str | None = None,
    ) -> Transition:
        """Mark a claimed job FAILED; the batch can never be completed by this job."""
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        task_id = _task_identifier(task_id, "task_id")
        token = _text(token, "token", limit=128)
        reason = _text(reason, "reason", optional=True, limit=MAX_REASON_CHARS)
        if idempotency_key is not None:
            idempotency_key = _text(
                idempotency_key, "idempotency_key", limit=256
            )

        now = self.now()
        at = _iso(now)
        with self._tx():
            current = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            previous = self._previous_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "fail",
                JOB_FAILED,
            )
            if previous is not None:
                return Transition(
                    job=current,
                    action="fail",
                    state=JOB_FAILED,
                    applied=False,
                    at=previous["at"],
                )
            self._check_token(current, token)
            self._conn.execute(
                "UPDATE jobs SET state=?, lease_owner=NULL, lease_until=NULL, "
                "last_error=?, updated_at=? WHERE project=? AND batch_id=? "
                "AND revision=? AND task_id=? AND state=?",
                (
                    JOB_FAILED,
                    reason,
                    at,
                    project,
                    batch_id,
                    revision,
                    task_id,
                    JOB_CLAIMED,
                ),
            )
            self._record_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "fail",
                JOB_FAILED,
                at,
            )
            updated = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                task_id=updated.task_id,
                thread_id=updated.thread_id,
                run_id=updated.run_id,
                build=updated.build,
                kind=EVENT_JOB_FAILED,
                at=at,
                dedup_key=f"job_failed:{project}:{batch_id}:{revision}:"
                f"{task_id}:{token}",
            )
            return Transition(
                job=updated,
                action="fail",
                state=JOB_FAILED,
                applied=True,
                at=at,
            )

    def retry(
        self,
        project: str,
        batch_id: str,
        revision: int,
        task_id: str,
        *,
        token: str,
        reason: str | None = None,
        delay_seconds: int = 0,
        idempotency_key: str | None = None,
    ) -> Transition:
        """Return a claimed job to PENDING after an optional bounded delay.

        The attempt already counted at claim time. If the attempt budget is
        spent, this raises :class:`RetriesExhausted`; the caller must fail the
        job instead of retrying indefinitely.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        task_id = _task_identifier(task_id, "task_id")
        token = _text(token, "token", limit=128)
        reason = _text(reason, "reason", optional=True, limit=MAX_REASON_CHARS)
        delay_seconds = _integer(
            delay_seconds, "delay_seconds", minimum=0, maximum=MAX_SECONDS
        )
        if idempotency_key is not None:
            idempotency_key = _text(
                idempotency_key, "idempotency_key", limit=256
            )

        now = self.now()
        at = _iso(now)
        available_at = _iso(now + timedelta(seconds=delay_seconds))
        with self._tx():
            current = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            previous = self._previous_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "retry",
                JOB_PENDING,
            )
            if previous is not None:
                return Transition(
                    job=current,
                    action="retry",
                    state=JOB_PENDING,
                    applied=False,
                    at=previous["at"],
                )
            self._check_token(current, token)
            if current.attempts >= current.max_attempts:
                raise RetriesExhausted(
                    f"job {task_id} used {current.attempts}/"
                    f"{current.max_attempts} attempts"
                )
            self._conn.execute(
                "UPDATE jobs SET state=?, lease_owner=NULL, lease_until=NULL, "
                "claim_token=NULL, available_at=?, last_error=?, updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=? AND task_id=? "
                "AND state=?",
                (
                    JOB_PENDING,
                    available_at,
                    reason,
                    at,
                    project,
                    batch_id,
                    revision,
                    task_id,
                    JOB_CLAIMED,
                ),
            )
            self._record_transition(
                project,
                batch_id,
                revision,
                task_id,
                idempotency_key,
                "retry",
                JOB_PENDING,
                at,
            )
            updated = self._job(
                self._job_row(project, batch_id, revision, task_id)
            )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                task_id=updated.task_id,
                thread_id=updated.thread_id,
                run_id=updated.run_id,
                build=updated.build,
                kind=EVENT_JOB_RETRIED,
                at=at,
                dedup_key=f"job_retried:{project}:{batch_id}:{revision}:"
                f"{task_id}:{token}:{available_at}",
            )
            return Transition(
                job=updated,
                action="retry",
                state=JOB_PENDING,
                applied=True,
                at=at,
            )

    def recover(
        self, project: str, batch_id: str, revision: int
    ) -> tuple[Job, ...]:
        """Requeue expired claims; fail those whose attempt budget is spent.

        Idempotent: after a job is requeued or failed it is no longer an
        expired claim, so a second call returns an empty tuple. A restarted
        process calls this before claiming again.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        self._batch_row(project, batch_id, revision)
        now = self.now()
        at = _iso(now)
        recovered: list[Job] = []
        with self._tx():
            rows = self._conn.execute(
                "SELECT * FROM jobs WHERE project=? AND batch_id=? AND revision=? "
                "AND state=? AND lease_until IS NOT NULL AND lease_until<=? "
                "ORDER BY position, task_id",
                (project, batch_id, revision, JOB_CLAIMED, at),
            ).fetchall()
            for row in rows:
                job = self._job(row)
                if job.attempts >= job.max_attempts:
                    self._conn.execute(
                        "UPDATE jobs SET state=?, lease_owner=NULL, "
                        "lease_until=NULL, last_error=?, updated_at=? "
                        "WHERE project=? AND batch_id=? AND revision=? "
                        "AND task_id=? AND state=?",
                        (
                            JOB_FAILED,
                            "lease_expired",
                            at,
                            project,
                            batch_id,
                            revision,
                            job.task_id,
                            JOB_CLAIMED,
                        ),
                    )
                    updated = self._job(
                        self._job_row(project, batch_id, revision, job.task_id)
                    )
                    self._emit(
                        project=project,
                        batch_id=batch_id,
                        revision=revision,
                        task_id=updated.task_id,
                        thread_id=updated.thread_id,
                        run_id=updated.run_id,
                        build=updated.build,
                        kind=EVENT_JOB_FAILED,
                        at=at,
                        dedup_key=f"job_failed:{project}:{batch_id}:{revision}:"
                        f"{job.task_id}:{job.claim_token}:lease_expired",
                    )
                else:
                    self._conn.execute(
                        "UPDATE jobs SET state=?, lease_owner=NULL, "
                        "lease_until=NULL, claim_token=NULL, available_at=?, "
                        "last_error=?, updated_at=? WHERE project=? AND batch_id=? "
                        "AND revision=? AND task_id=? AND state=?",
                        (
                            JOB_PENDING,
                            at,
                            "lease_expired",
                            at,
                            project,
                            batch_id,
                            revision,
                            job.task_id,
                            JOB_CLAIMED,
                        ),
                    )
                    updated = self._job(
                        self._job_row(project, batch_id, revision, job.task_id)
                    )
                    self._emit(
                        project=project,
                        batch_id=batch_id,
                        revision=revision,
                        task_id=updated.task_id,
                        thread_id=updated.thread_id,
                        run_id=updated.run_id,
                        build=updated.build,
                        kind=EVENT_JOB_RECOVERED,
                        at=at,
                        dedup_key=f"job_recovered:{project}:{batch_id}:"
                        f"{revision}:{job.task_id}:{job.claim_token}",
                    )
                recovered.append(updated)
        return tuple(recovered)

    # -- finalisation -------------------------------------------------------

    def finalize(
        self,
        project: str,
        batch_id: str,
        revision: int,
        *,
        observed: Iterable[ObservedMember | Member | Mapping] | None = None,
    ) -> FinalReport:
        """Complete a batch only when all expected jobs are DONE.

        Every expected member must be present with its exact thread/run/build.
        Missing or changed expected members make the call ``blocked`` with no
        completion event. Extra observed threads (the 15-vs-8 case) are
        reported and persisted, but do not replace a missing member and are
        never counted: progress stays batch-scoped (``8/8``). Omitting
        ``observed`` only evaluates the persisted manifest, which is already
        exact by construction. A second call on a COMPLETE batch returns
        ``applied=False`` and emits no duplicate event.
        """
        project = _identifier(project, "project")
        batch_id = _identifier(batch_id, "batch_id")
        revision = _integer(revision, "revision")
        if observed is not None:
            observations = _coerce_observed_iterable(observed, project)
        else:
            observations = None

        now = self.now()
        at = _iso(now)
        with self._tx():
            record = self._batch(self._batch_row(project, batch_id, revision))
            members = tuple(
                self._member(row)
                for row in self._member_rows(project, batch_id, revision)
            )
            jobs = tuple(
                self._job(row)
                for row in self._conn.execute(
                    "SELECT * FROM jobs WHERE project=? AND batch_id=? "
                    "AND revision=? ORDER BY position, task_id",
                    (project, batch_id, revision),
                ).fetchall()
            )
            summary = BatchSummary(batch=record, members=members, jobs=jobs)
            membership = (
                None
                if observations is None
                else self._membership_for(record, members, observations, at)
            )

            if record.state == BATCH_COMPLETE:
                completed_reasons: set[str] = set()
                if membership is not None:
                    if membership.missing:
                        completed_reasons.add(REASON_MISSING_MEMBERS)
                    if membership.extra:
                        completed_reasons.add(REASON_EXTRA_MEMBERS)
                    if membership.mismatches:
                        completed_reasons.add(REASON_MISMATCHED_MEMBERS)
                return FinalReport(
                    summary=summary,
                    status=FINAL_COMPLETE,
                    applied=False,
                    reasons=tuple(completed_reasons),
                    membership=membership,
                    at=at,
                )

            reasons: set[str] = set()
            if membership is not None:
                if membership.missing:
                    reasons.add(REASON_MISSING_MEMBERS)
                if membership.extra:
                    reasons.add(REASON_EXTRA_MEMBERS)
                if membership.mismatches:
                    reasons.add(REASON_MISMATCHED_MEMBERS)
                fingerprint = membership.fingerprint()
                if membership.extra:
                    self._emit(
                        project=project,
                        batch_id=batch_id,
                        revision=revision,
                        kind=EVENT_MEMBERSHIP_EXTRA,
                        at=at,
                        dedup_key=f"membership_extra:{project}:{batch_id}:"
                        f"{revision}:{fingerprint}",
                    )
                if membership.missing or membership.mismatches:
                    self._emit(
                        project=project,
                        batch_id=batch_id,
                        revision=revision,
                        kind=EVENT_MEMBERSHIP_MISMATCH,
                        at=at,
                        dedup_key=f"membership_mismatch:{project}:{batch_id}:"
                        f"{revision}:{fingerprint}",
                    )
            if summary.pending:
                reasons.add(REASON_JOBS_PENDING)
            if summary.claimed:
                reasons.add(REASON_JOBS_CLAIMED)
            if summary.failed:
                reasons.add(REASON_JOBS_FAILED)

            if membership is not None and not membership.batch_ready:
                return FinalReport(
                    summary=summary,
                    status=FINAL_BLOCKED,
                    applied=False,
                    reasons=tuple(reasons),
                    membership=membership,
                    at=at,
                )

            if summary.done != summary.expected:
                return FinalReport(
                    summary=summary,
                    status=FINAL_INCOMPLETE,
                    applied=False,
                    reasons=tuple(reasons),
                    membership=membership,
                    at=at,
                )

            self._conn.execute(
                "UPDATE batches SET state=?, updated_at=?, closed_at=? "
                "WHERE project=? AND batch_id=? AND revision=? AND state=?",
                (
                    BATCH_COMPLETE,
                    at,
                    at,
                    project,
                    batch_id,
                    revision,
                    BATCH_OPEN,
                ),
            )
            self._emit(
                project=project,
                batch_id=batch_id,
                revision=revision,
                kind=EVENT_BATCH_COMPLETED,
                at=at,
                dedup_key=f"batch_completed:{project}:{batch_id}:{revision}",
            )
            record = self._batch(self._batch_row(project, batch_id, revision))
            summary = BatchSummary(batch=record, members=members, jobs=jobs)
            return FinalReport(
                summary=summary,
                status=FINAL_COMPLETE,
                applied=True,
                reasons=tuple(reasons),
                membership=membership,
                at=at,
            )
