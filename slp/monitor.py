#!/usr/bin/env python3
"""SLP/1 phase 05: offline monitor, replay and retrospective.

This module is a *reader*. It consumes replay documents built from
``Store.snapshot()`` output and never opens the task database, a socket or a
subprocess. It has no dispatch, send, accept, settle or release path.

Offline replay document (JSON)::

    {
      "v": 1,
      "batch": "pilot-1",
      "frames": [
        {"seq": 1, "at": "2026-01-01T00:00:00Z",
         "tasks": [<Store.snapshot(task_id)>, ...]},
        ...
      ]
    }

``at`` is optional; when absent, the latest task ``updated_at`` (or the epoch)
is used so replay stays deterministic. Frames are applied in file order. A
frame whose ``seq`` is not greater than
the last applied sequence is either an exact duplicate (same digest) or stale
conflicting evidence; neither mutates task state. Inside a frame, a task
snapshot older than the remembered ``attempt``/``revision`` is stale and is
skipped. The monitor is deterministic: it reads no wall clock, uses no
randomness and sorts all output.

Notifications are deduplicated with a persistent JSON state file (flock +
atomic ``os.replace``). The dedup keys cover task transitions, open
blocker/issue findings and the batch final. Replaying the same document with
the same state file emits nothing the second time. A batch final is emitted at
most once per batch.

No package wiring is added here; phase 03 owns the shared integration layer.
This module deliberately imports nothing from ``slp`` and nothing outside the
Python standard library.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:  # POSIX only; the pilot host is Linux.
    import fcntl
except ImportError:  # pragma: no cover - defensive fallback
    fcntl = None  # type: ignore[assignment]

VERSION = 1
STATE_VERSION = 1
MAX_DOCUMENT_BYTES = 16 * 1024 * 1024
MAX_FRAME_HASHES = 2048
MAX_NOTIFIED_KEYS = 200_000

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

HOLD_STATES = frozenset({"BLOCKED", "ESCALATED", "WAITING", "FAILED", "PAUSED"})
TERMINAL_STATES = frozenset({"DONE", "SUPERSEDED", "ROLLED_BACK"})
ACCEPTED_STATES = frozenset({"ACCEPTED", "RELEASED", "LIVE_VERIFIED", "DONE"})
#: States worth a notification when first observed mid-batch.
ATTENTION_STATES = frozenset(
    {
        "REVIEWING",
        "ACCEPTED",
        "RELEASED",
        "LIVE_VERIFIED",
        "DONE",
        "SUPERSEDED",
        "ROLLED_BACK",
        *HOLD_STATES,
    }
)

CHECK_VERDICTS = ("pass", "fail")
FINDING_VERDICTS = ("blocker", "issue", "nit")
FINDING_STATUSES = ("OPEN", "RESOLVED", "SUPERSEDED", "REJECTED")
BLOCKING_FINDING_VERDICTS = ("blocker", "issue")
ASSIGNMENT_STATES = ("pending", "confirmed", "unknown", "failed", "superseded")

LOCAL_PATH = (
    "BACKLOG",
    "PLANNED",
    "READY",
    "IMPLEMENTING",
    "VERIFYING",
    "REVIEWING",
    "ACCEPTED",
    "DONE",
)
RELEASE_PATH = (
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
)

STAT_KEYS = (
    "frames_applied",
    "duplicate_frames",
    "stale_frames",
    "frame_gaps",
    "stale_tasks",
    "missed_transitions",
    "notifications",
    "notifications_suppressed",
    "batch_finals",
)

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_MISSING = object()


# --------------------------------------------------------------------------
# errors


class MonitorError(Exception):
    """Base class for rejected replay documents and state files."""


class InvalidSnapshot(MonitorError, ValueError):
    """A snapshot or frame is malformed; fail closed before any state write."""


# --------------------------------------------------------------------------
# validation helpers


def _id(value: object, what: str) -> str:
    if not isinstance(value, str) or ".." in value or not _ID_RE.match(value):
        raise InvalidSnapshot(f"invalid {what}: {value!r}")
    return value


def _text(
    value: object,
    what: str,
    *,
    limit: int = 512,
    required: bool = True,
) -> str | None:
    if value is None:
        if required:
            raise InvalidSnapshot(f"{what} must be a string")
        return None
    if not isinstance(value, str):
        raise InvalidSnapshot(f"{what} must be a string")
    text = value.strip()
    if not text:
        if required:
            raise InvalidSnapshot(f"{what} must not be empty")
        return None
    if len(text) > limit:
        raise InvalidSnapshot(f"{what} is longer than {limit} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise InvalidSnapshot(f"{what} contains control characters")
    return text


def _int(value: object, what: str, *, minimum: int = 0) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise InvalidSnapshot(f"{what} must be an integer")
    if value < minimum:
        raise InvalidSnapshot(f"{what} must be >= {minimum}")
    return value


def _bool(value: object, what: str) -> bool:
    if not isinstance(value, bool):
        raise InvalidSnapshot(f"{what} must be a boolean")
    return value


def _aliased(
    mapping: Mapping[str, Any],
    camel: str,
    snake: str,
    default: Any = _MISSING,
) -> Any:
    first = mapping.get(camel, _MISSING)
    second = mapping.get(snake, _MISSING)
    if first is not _MISSING and second is not _MISSING and first != second:
        raise InvalidSnapshot(f"{camel} and {snake} disagree")
    if first is not _MISSING:
        return first
    if second is not _MISSING:
        return second
    if default is _MISSING:
        raise InvalidSnapshot(f"missing {camel}")
    return default


def _mapping(value: object, what: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise InvalidSnapshot(f"{what} must be an object")
    return value


def _sequence(value: object, what: str) -> Sequence[Any]:
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise InvalidSnapshot(f"{what} must be a list")
    return value


def _parse_at(value: object, what: str = "at") -> tuple[str, datetime]:
    text = _text(value, what, limit=64)
    assert text is not None
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise InvalidSnapshot(f"{what} is not ISO-8601: {value!r}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return text, parsed.astimezone(timezone.utc)


def _key(*parts: object) -> str:
    return json.dumps([str(part) for part in parts], separators=(",", ":"))


# --------------------------------------------------------------------------
# normalized task snapshot


@dataclass(frozen=True)
class CheckView:
    name: str
    verdict: str
    attempt: int
    revision: int | None
    build: str | None
    evidence: str | None


@dataclass(frozen=True)
class FindingView:
    id: str
    verdict: str
    status: str
    revision: int
    attempt: int
    evidence: str | None
    owner: str | None
    next: str | None


@dataclass(frozen=True)
class AssignmentView:
    revision: int
    attempt: int
    state: str
    thread_id: str | None
    latest_run_id: str | None


@dataclass(frozen=True)
class TaskView:
    id: str
    project: str
    scope: str
    state: str
    revision: int
    attempt: int
    owner: str | None
    build: str | None
    thread_id: str | None
    latest_run_id: str | None
    accepted_by: str | None
    release_required: bool
    resume_state: str | None
    reason: str | None
    updated_at: str | None
    required_checks: tuple[str, ...]
    checks: tuple[CheckView, ...]
    findings: tuple[FindingView, ...]
    assignments: tuple[AssignmentView, ...]

    def canonical(self) -> dict:
        return {
            "id": self.id,
            "project": self.project,
            "scope": self.scope,
            "state": self.state,
            "revision": self.revision,
            "attempt": self.attempt,
            "owner": self.owner,
            "build": self.build,
            "threadId": self.thread_id,
            "latestRunId": self.latest_run_id,
            "acceptedBy": self.accepted_by,
            "releaseRequired": self.release_required,
            "resumeState": self.resume_state,
            "reason": self.reason,
            "updatedAt": self.updated_at,
            "requiredChecks": list(self.required_checks),
            "checks": [
                {
                    "name": check.name,
                    "verdict": check.verdict,
                    "attempt": check.attempt,
                    "revision": check.revision,
                    "build": check.build,
                    "evidence": check.evidence,
                }
                for check in self.checks
            ],
            "findings": [
                {
                    "id": finding.id,
                    "verdict": finding.verdict,
                    "status": finding.status,
                    "revision": finding.revision,
                    "attempt": finding.attempt,
                    "evidence": finding.evidence,
                    "owner": finding.owner,
                    "next": finding.next,
                }
                for finding in self.findings
            ],
            "assignments": [
                {
                    "revision": assignment.revision,
                    "attempt": assignment.attempt,
                    "state": assignment.state,
                    "threadId": assignment.thread_id,
                    "latestRunId": assignment.latest_run_id,
                }
                for assignment in self.assignments
            ],
        }

    def open_blockers(self) -> tuple[FindingView, ...]:
        return tuple(
            finding
            for finding in self.findings
            if finding.status == "OPEN" and finding.verdict in BLOCKING_FINDING_VERDICTS
        )


def normalize_snapshot(raw: object) -> TaskView:
    """Validate one ``Store.snapshot(task_id)`` document.

    Unknown keys (including free-text ``blockers``/``mentions`` fields) are
    ignored on purpose: a blocker exists only as an OPEN finding in the store.
    """
    wrapper = _mapping(raw, "task snapshot")
    task = _mapping(wrapper.get("task"), "task snapshot 'task'")
    task_id = _id(task.get("id"), "task id")
    state = task.get("state")
    if state not in STATES:
        raise InvalidSnapshot(f"unknown task state: {state!r}")
    revision = _int(task.get("revision"), "task revision", minimum=1)
    attempt = _int(task.get("attempt"), "task attempt", minimum=1)

    release_raw = _aliased(task, "releaseRequired", "release_required", False)
    release_required = _bool(release_raw, "releaseRequired")

    required_raw = _sequence(wrapper.get("required_checks", ()), "required_checks")
    required: list[str] = []
    for name in required_raw:
        required.append(_id(name, "check name"))
    if len(set(required)) != len(required):
        raise InvalidSnapshot("required_checks contains duplicate names")

    checks: list[CheckView] = []
    for item in _sequence(wrapper.get("checks", ()), "checks"):
        row = _mapping(item, "check")
        name = _id(row.get("name"), "check name")
        verdict = row.get("verdict")
        if verdict not in CHECK_VERDICTS:
            raise InvalidSnapshot(f"unknown check verdict: {verdict!r}")
        check_attempt = _int(row.get("attempt"), "check attempt", minimum=1)
        if check_attempt > attempt:
            raise InvalidSnapshot(
                f"check {name} is from a future attempt {check_attempt} > {attempt}"
            )
        check_revision = (
            _int(row.get("revision"), "check revision", minimum=0)
            if row.get("revision") is not None
            else None
        )
        if check_revision is not None and check_revision > revision:
            raise InvalidSnapshot(
                f"check {name} is from a future revision "
                f"{check_revision} > {revision}"
            )
        checks.append(
            CheckView(
                name=name,
                verdict=verdict,
                attempt=check_attempt,
                revision=check_revision,
                build=_text(row.get("build"), "check build", limit=128, required=False),
                evidence=_text(
                    row.get("evidence"), "check evidence", limit=512, required=False
                ),
            )
        )

    findings: list[FindingView] = []
    for item in _sequence(wrapper.get("findings", ()), "findings"):
        row = _mapping(item, "finding")
        finding_id = _id(row.get("id"), "finding id")
        verdict = row.get("verdict")
        if verdict not in FINDING_VERDICTS:
            raise InvalidSnapshot(f"unknown finding verdict: {verdict!r}")
        status = row.get("status")
        if status not in FINDING_STATUSES:
            raise InvalidSnapshot(f"unknown finding status: {status!r}")
        finding_revision = _int(row.get("revision"), "finding revision", minimum=0)
        finding_attempt = _int(row.get("attempt"), "finding attempt", minimum=1)
        if finding_attempt > attempt:
            raise InvalidSnapshot(
                f"finding {finding_id} is from a future attempt "
                f"{finding_attempt} > {attempt}"
            )
        if finding_revision > revision:
            raise InvalidSnapshot(
                f"finding {finding_id} is from a future revision "
                f"{finding_revision} > {revision}"
            )
        findings.append(
            FindingView(
                id=finding_id,
                verdict=verdict,
                status=status,
                revision=finding_revision,
                attempt=finding_attempt,
                evidence=_text(
                    row.get("evidence"), "finding evidence", limit=512, required=False
                ),
                owner=_text(
                    row.get("owner"), "finding owner", limit=128, required=False
                ),
                next=_text(
                    row.get("next", row.get("next_step")),
                    "finding next",
                    limit=1024,
                    required=False,
                ),
            )
        )

    assignments: list[AssignmentView] = []
    for item in _sequence(wrapper.get("assignments", ()), "assignments"):
        row = _mapping(item, "assignment")
        assigned_task = row.get("task")
        if assigned_task is not None and _id(assigned_task, "assignment task") != task_id:
            raise InvalidSnapshot("assignment belongs to another task")
        assignment_revision = _int(
            row.get("revision"), "assignment revision", minimum=1
        )
        assignment_attempt = _int(row.get("attempt"), "assignment attempt", minimum=1)
        if assignment_revision > revision or assignment_attempt > attempt:
            raise InvalidSnapshot(
                f"assignment {task_id}/r{assignment_revision}/a{assignment_attempt} "
                "is ahead of the task snapshot"
            )
        assignment_state = row.get("state")
        if assignment_state not in ASSIGNMENT_STATES:
            raise InvalidSnapshot(
                f"unknown assignment state: {assignment_state!r}"
            )
        assignments.append(
            AssignmentView(
                revision=assignment_revision,
                attempt=assignment_attempt,
                state=assignment_state,
                thread_id=_text(
                    _aliased(row, "threadId", "thread_id", None),
                    "assignment thread id",
                    limit=256,
                    required=False,
                ),
                latest_run_id=_text(
                    _aliased(row, "latestRunId", "latest_run_id", None),
                    "assignment latest run id",
                    limit=256,
                    required=False,
                ),
            )
        )

    thread_id = _text(
        _aliased(task, "threadId", "thread_id", None),
        "thread id",
        limit=256,
        required=False,
    )
    latest_run_id = _text(
        _aliased(task, "latestRunId", "latest_run_id", None),
        "latest run id",
        limit=256,
        required=False,
    )

    # Bindings are the store's evidence that the run belongs to this task. A
    # confirmed assignment for the current attempt must agree with the task's
    # bound run; anything else is a stale or forged snapshot.
    current_confirmed = [
        assignment
        for assignment in assignments
        if assignment.state == "confirmed" and assignment.attempt == attempt
    ]
    if len(current_confirmed) > 1:
        raise InvalidSnapshot(
            "multiple confirmed assignments for the current attempt"
        )
    if current_confirmed:
        binding = current_confirmed[0]
        if not binding.thread_id or not binding.latest_run_id:
            raise InvalidSnapshot(
                "confirmed assignment must carry threadId and latestRunId"
            )
        if binding.thread_id != thread_id or binding.latest_run_id != latest_run_id:
            raise InvalidSnapshot(
                "stale run: confirmed assignment does not match task thread/run"
            )

    checks.sort(key=lambda item: item.name)
    findings.sort(key=lambda item: item.id)
    assignments.sort(key=lambda item: (item.revision, item.attempt))

    return TaskView(
        id=task_id,
        project=_text(task.get("project"), "project", limit=128, required=False)
        or "",
        scope=_text(task.get("scope"), "scope", limit=128, required=False) or "",
        state=state,
        revision=revision,
        attempt=attempt,
        owner=_text(task.get("owner"), "task owner", limit=128, required=False),
        build=_text(task.get("build"), "build", limit=128, required=False),
        thread_id=thread_id,
        latest_run_id=latest_run_id,
        accepted_by=_text(
            task.get("accepted_by"), "accepted_by", limit=128, required=False
        ),
        release_required=release_required,
        resume_state=_text(
            task.get("resume_state"), "resume_state", limit=64, required=False
        ),
        reason=_text(task.get("reason"), "reason", limit=1024, required=False),
        updated_at=_text(
            task.get("updated_at"), "updated_at", limit=64, required=False
        ),
        required_checks=tuple(required),
        checks=tuple(checks),
        findings=tuple(findings),
        assignments=tuple(assignments),
    )


# --------------------------------------------------------------------------
# frames and documents


@dataclass(frozen=True)
class Frame:
    seq: int
    at: str
    tasks: tuple[TaskView, ...]
    digest: str


@dataclass(frozen=True)
class ReplayDocument:
    batch: str
    frames: tuple[Frame, ...]


def normalize_frame(raw: object, *, index: int, batch: str) -> Frame:
    row = _mapping(raw, "frame")
    frame_batch = row.get("batch", batch)
    if frame_batch != batch:
        raise InvalidSnapshot(
            f"frame batch {frame_batch!r} does not match document batch {batch!r}"
        )
    seq = _int(row.get("seq", index), "frame seq", minimum=1)
    tasks: list[TaskView] = []
    for item in _sequence(row.get("tasks"), "frame tasks"):
        tasks.append(normalize_snapshot(item))
    tasks.sort(key=lambda item: item.id)
    if row.get("at") is not None:
        at, _ = _parse_at(row.get("at"), "frame at")
    else:
        # A frame may omit 'at' when the snapshot's updated_at is the only
        # timestamp available. Use the latest one, deterministically.
        stamps = [item.updated_at for item in tasks if item.updated_at]
        at = max(stamps) if stamps else "1970-01-01T00:00:00Z"
    ids = [item.id for item in tasks]
    if len(set(ids)) != len(ids):
        raise InvalidSnapshot("frame contains the same task twice")
    canonical = {
        "batch": batch,
        "seq": seq,
        "at": at,
        "tasks": [item.canonical() for item in tasks],
    }
    digest = hashlib.sha256(
        json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return Frame(seq=seq, at=at, tasks=tuple(tasks), digest=digest)


def parse_document(raw: object, *, source: str | None = None) -> ReplayDocument:
    where = f" in {source}" if source else ""
    row = _mapping(raw, f"replay document{where}")
    version = row.get("v", VERSION)
    if not isinstance(version, int) or isinstance(version, bool) or version != VERSION:
        raise InvalidSnapshot(f"unsupported replay document version: {version!r}")
    batch = _id(row.get("batch"), "batch id")
    frames_raw = _sequence(row.get("frames"), "frames")
    if not frames_raw:
        raise InvalidSnapshot("replay document needs at least one frame")
    frames: list[Frame] = []
    seen: set[int] = set()
    for index, item in enumerate(frames_raw, start=1):
        frame = normalize_frame(item, index=index, batch=batch)
        if frame.seq in seen:
            raise InvalidSnapshot(f"duplicate frame seq: {frame.seq}")
        seen.add(frame.seq)
        frames.append(frame)
    return ReplayDocument(batch=batch, frames=tuple(frames))


def load_document(path: str | Path) -> ReplayDocument:
    source = str(path)
    if source == "-":
        data = sys.stdin.read(MAX_DOCUMENT_BYTES + 1)
        if len(data.encode("utf-8")) > MAX_DOCUMENT_BYTES:
            raise MonitorError("replay document is too large")
    else:
        target = Path(path)
        try:
            if target.stat().st_size > MAX_DOCUMENT_BYTES:
                raise MonitorError(f"replay document is too large: {target}")
            data = target.read_text(encoding="utf-8")
        except OSError as exc:
            raise MonitorError(f"cannot read replay document {target}: {exc}") from exc
        except UnicodeDecodeError as exc:
            raise MonitorError(f"replay document is not UTF-8: {target}") from exc
    try:
        raw = json.loads(data)
    except json.JSONDecodeError as exc:
        raise MonitorError(f"invalid JSON in {source}: {exc}") from exc
    return parse_document(raw, source=source)


# --------------------------------------------------------------------------
# persistent state


@dataclass(frozen=True)
class TaskMark:
    attempt: int
    revision: int
    state: str
    seq: int
    at: str


@dataclass
class MonitorState:
    batch: str
    last_seq: int = 0
    frame_hashes: dict[int, str] = field(default_factory=dict)
    tasks: dict[str, TaskMark] = field(default_factory=dict)
    notified: set[str] = field(default_factory=set)
    batch_final: bool = False
    stats: dict[str, int] = field(default_factory=lambda: {key: 0 for key in STAT_KEYS})

    def clone(self) -> "MonitorState":
        return MonitorState(
            batch=self.batch,
            last_seq=self.last_seq,
            frame_hashes=dict(self.frame_hashes),
            tasks=dict(self.tasks),
            notified=set(self.notified),
            batch_final=self.batch_final,
            stats={key: int(self.stats.get(key, 0)) for key in STAT_KEYS},
        )


def state_to_dict(state: MonitorState) -> dict:
    return {
        "v": STATE_VERSION,
        "batch": state.batch,
        "last_seq": state.last_seq,
        "frames": {
            str(seq): state.frame_hashes[seq] for seq in sorted(state.frame_hashes)
        },
        "tasks": {
            task_id: {
                "attempt": mark.attempt,
                "revision": mark.revision,
                "state": mark.state,
                "seq": mark.seq,
                "at": mark.at,
            }
            for task_id, mark in sorted(state.tasks.items())
        },
        "notified": sorted(state.notified),
        "batch_final": state.batch_final,
        "stats": {key: int(state.stats.get(key, 0)) for key in STAT_KEYS},
    }


def state_from_dict(raw: object) -> MonitorState:
    row = _mapping(raw, "monitor state")
    version = row.get("v")
    if version != STATE_VERSION:
        raise MonitorError(f"unsupported state version: {version!r}")
    batch = _id(row.get("batch"), "state batch")
    last_seq = _int(row.get("last_seq", 0), "state last_seq", minimum=0)

    frames_raw = _mapping(row.get("frames", {}), "state frames")
    frame_hashes: dict[int, str] = {}
    for key, digest in frames_raw.items():
        if not isinstance(key, str) or not key.isdigit():
            raise MonitorError(f"invalid frame key in state: {key!r}")
        seq = int(key)
        if seq < 1:
            raise MonitorError(f"invalid frame seq in state: {seq}")
        if not isinstance(digest, str) or not _DIGEST_RE.match(digest):
            raise MonitorError(f"invalid frame digest in state for seq {seq}")
        frame_hashes[seq] = digest
    if frame_hashes and last_seq < max(frame_hashes):
        raise MonitorError("state last_seq is behind its recorded frames")

    tasks_raw = _mapping(row.get("tasks", {}), "state tasks")
    tasks: dict[str, TaskMark] = {}
    for task_id, mark_raw in tasks_raw.items():
        task_id = _id(task_id, "state task id")
        mark = _mapping(mark_raw, f"state mark for {task_id}")
        state = mark.get("state")
        if state not in STATES:
            raise MonitorError(f"invalid state for {task_id}: {state!r}")
        mark_seq = _int(mark.get("seq"), "state task seq", minimum=1)
        if mark_seq > last_seq:
            raise MonitorError(f"state mark for {task_id} is ahead of last_seq")
        at, _ = _parse_at(mark.get("at"), f"state mark at for {task_id}")
        tasks[task_id] = TaskMark(
            attempt=_int(mark.get("attempt"), "state task attempt", minimum=1),
            revision=_int(mark.get("revision"), "state task revision", minimum=1),
            state=state,
            seq=mark_seq,
            at=at,
        )

    notified_raw = row.get("notified", [])
    if isinstance(notified_raw, (str, bytes)) or not isinstance(
        notified_raw, Sequence
    ):
        raise MonitorError("state notified must be a list")
    if len(notified_raw) > MAX_NOTIFIED_KEYS:
        raise MonitorError("state notified list is too large")
    notified: set[str] = set()
    for key in notified_raw:
        if not isinstance(key, str) or not key or len(key) > 4096:
            raise MonitorError(f"invalid notification key in state: {key!r}")
        notified.add(key)

    stats_raw = _mapping(row.get("stats", {}), "state stats")
    stats: dict[str, int] = {}
    for key in STAT_KEYS:
        value = stats_raw.get(key, 0)
        stats[key] = _int(value, f"state stat {key}", minimum=0)

    return MonitorState(
        batch=batch,
        last_seq=last_seq,
        frame_hashes=frame_hashes,
        tasks=tasks,
        notified=notified,
        batch_final=_bool(row.get("batch_final", False), "state batch_final"),
        stats=stats,
    )


def load_state(path: str | Path) -> MonitorState:
    target = Path(path)
    try:
        data = target.read_text(encoding="utf-8")
    except OSError as exc:
        raise MonitorError(f"cannot read monitor state {target}: {exc}") from exc
    except UnicodeDecodeError as exc:
        raise MonitorError(f"monitor state is not UTF-8: {target}") from exc
    try:
        raw = json.loads(data)
    except json.JSONDecodeError as exc:
        raise MonitorError(f"invalid monitor state JSON {target}: {exc}") from exc
    return state_from_dict(raw)


def _fsync_dir(path: Path) -> None:
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def save_state(path: str | Path, state: MonitorState) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(
        state_to_dict(state), sort_keys=True, separators=(",", ":")
    ) + "\n"
    descriptor, temporary = tempfile.mkstemp(
        prefix=target.name + ".", suffix=".tmp", dir=str(target.parent)
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_dir(target.parent)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


@contextmanager
def _state_lock(path: Path):
    lock_path = Path(str(path) + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        if fcntl is not None:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
        os.close(descriptor)


def default_state_path(batch: str, root: str | Path = "state/monitor") -> Path:
    _id(batch, "batch id")
    return Path(root) / f"{batch.replace(':', '_')}.json"


# --------------------------------------------------------------------------
# replay


@dataclass(frozen=True)
class Notification:
    key: str
    kind: str
    batch: str
    task: str | None
    seq: int
    at: str
    payload: Mapping[str, Any]

    def to_dict(self) -> dict:
        data = {
            "v": VERSION,
            "kind": self.kind,
            "key": self.key,
            "batch": self.batch,
            "task": self.task,
            "seq": self.seq,
            "at": self.at,
        }
        data.update(self.payload)
        return data


@dataclass(frozen=True)
class ReplayResult:
    batch: str
    notifications: tuple[Notification, ...]
    diagnostics: tuple[dict, ...]
    state: MonitorState
    applied_frames: int
    duplicate_frames: int
    stale_frames: int
    frame_gaps: int
    applied_seqs: tuple[int, ...]

    @property
    def batch_final(self) -> bool:
        return self.state.batch_final

    def to_dict(self) -> dict:
        return {
            "v": VERSION,
            "batch": self.batch,
            "applied_frames": self.applied_frames,
            "duplicate_frames": self.duplicate_frames,
            "stale_frames": self.stale_frames,
            "frame_gaps": self.frame_gaps,
            "batch_final": self.batch_final,
            "notifications": [item.to_dict() for item in self.notifications],
            "diagnostics": [dict(item) for item in self.diagnostics],
        }


def _missed_states(
    previous: str, current: str, *, release_required: bool
) -> tuple[str, ...]:
    path = RELEASE_PATH if release_required else LOCAL_PATH
    if previous not in path or current not in path:
        return ()
    start = path.index(previous)
    end = path.index(current)
    if end <= start + 1:
        return ()
    return path[start + 1 : end]


def _emit(
    state: MonitorState,
    *,
    kind: str,
    key: str,
    batch: str,
    task: str | None,
    seq: int,
    at: str,
    payload: Mapping[str, Any],
) -> Notification | None:
    if key in state.notified:
        state.stats["notifications_suppressed"] += 1
        return None
    if len(state.notified) >= MAX_NOTIFIED_KEYS:
        raise MonitorError(
            "notification state is full; archive the batch state before replaying"
        )
    state.notified.add(key)
    state.stats["notifications"] += 1
    return Notification(
        key=key,
        kind=kind,
        batch=batch,
        task=task,
        seq=seq,
        at=at,
        payload=dict(payload),
    )


def _task_state_payload(
    view: TaskView, previous: TaskMark | None, missed: tuple[str, ...]
) -> dict:
    return {
        "from": previous.state if previous else None,
        "to": view.state,
        "state": view.state,
        "missed": list(missed),
        "revision": view.revision,
        "attempt": view.attempt,
        "previousRevision": previous.revision if previous else None,
        "previousAttempt": previous.attempt if previous else None,
        "owner": view.owner,
        "build": view.build,
        "threadId": view.thread_id,
        "latestRunId": view.latest_run_id,
        "releaseRequired": view.release_required,
        "reason": view.reason,
    }


def _apply_task(
    batch: str,
    frame: Frame,
    view: TaskView,
    state: MonitorState,
    notifications: list[Notification],
    diagnostics: list[dict],
) -> bool:
    """Apply one task snapshot; return True when it was stale and skipped."""
    previous = state.tasks.get(view.id)

    if previous is None:
        if view.state in ATTENTION_STATES:
            key = _key(
                "task",
                batch,
                view.id,
                view.attempt,
                view.revision,
                view.state,
            )
            notification = _emit(
                state,
                kind="task_state",
                key=key,
                batch=batch,
                task=view.id,
                seq=frame.seq,
                at=frame.at,
                payload=_task_state_payload(view, None, ()),
            )
            if notification is not None:
                notifications.append(notification)
        state.tasks[view.id] = TaskMark(
            attempt=view.attempt,
            revision=view.revision,
            state=view.state,
            seq=frame.seq,
            at=frame.at,
        )
        _emit_blockers(batch, frame, view, state, notifications)
        return False

    if view.attempt < previous.attempt:
        state.stats["stale_tasks"] += 1
        diagnostics.append(
            {
                "kind": "stale_task",
                "task": view.id,
                "reason": "older_attempt",
                "attempt": view.attempt,
                "revision": view.revision,
                "knownAttempt": previous.attempt,
                "knownRevision": previous.revision,
            }
        )
        return True

    if view.attempt > previous.attempt and view.revision <= previous.revision:
        raise InvalidSnapshot(
            f"{view.id} moved to attempt {view.attempt} without a revision bump"
        )

    if view.revision < previous.revision:
        state.stats["stale_tasks"] += 1
        diagnostics.append(
            {
                "kind": "stale_task",
                "task": view.id,
                "reason": "older_revision",
                "attempt": view.attempt,
                "revision": view.revision,
                "knownAttempt": previous.attempt,
                "knownRevision": previous.revision,
            }
        )
        return True
    if (
        view.attempt == previous.attempt
        and view.revision == previous.revision
        and view.state != previous.state
    ):
        raise InvalidSnapshot(
            f"{view.id} changed state {previous.state}->{view.state} "
            "without a revision bump"
        )

    state_changed = view.state != previous.state
    attempt_changed = view.attempt != previous.attempt
    if state_changed or attempt_changed:
        missed = (
            ()
            if attempt_changed
            else _missed_states(
                previous.state,
                view.state,
                release_required=view.release_required,
            )
        )
        key = _key(
            "task",
            batch,
            view.id,
            view.attempt,
            view.revision,
            view.state,
        )
        notification = _emit(
            state,
            kind="task_state",
            key=key,
            batch=batch,
            task=view.id,
            seq=frame.seq,
            at=frame.at,
            payload=_task_state_payload(view, previous, missed),
        )
        if notification is not None:
            notifications.append(notification)
            state.stats["missed_transitions"] += len(missed)

    state.tasks[view.id] = TaskMark(
        attempt=view.attempt,
        revision=view.revision,
        state=view.state,
        seq=frame.seq,
        at=frame.at,
    )
    _emit_blockers(batch, frame, view, state, notifications)
    return False


def _emit_blockers(
    batch: str,
    frame: Frame,
    view: TaskView,
    state: MonitorState,
    notifications: list[Notification],
) -> None:
    for finding in view.findings:
        if finding.status != "OPEN":
            continue
        if finding.verdict not in BLOCKING_FINDING_VERDICTS:
            continue
        # Blocking is not attempt-scoped in the store: an OPEN blocker/issue
        # keeps blocking acceptance until resolved or superseded, even if it
        # was recorded in an earlier attempt. The payload preserves both the
        # recording attempt and the current attempt instead of hiding it.
        key = _key(
            "blocker",
            batch,
            view.id,
            finding.id,
            finding.revision,
        )
        notification = _emit(
            state,
            kind="blocker",
            key=key,
            batch=batch,
            task=view.id,
            seq=frame.seq,
            at=frame.at,
            payload={
                "finding": finding.id,
                "findingRevision": finding.revision,
                "recordedAttempt": finding.attempt,
                "attempt": view.attempt,
                "revision": view.revision,
                "state": view.state,
                "verdict": finding.verdict,
                "status": finding.status,
                "evidence": finding.evidence,
                "owner": finding.owner,
                "next": finding.next,
                "carried": finding.attempt != view.attempt,
            },
        )
        if notification is not None:
            notifications.append(notification)


def _open_blockers_in_frame(frame: Frame) -> list[dict]:
    blockers: list[dict] = []
    for view in frame.tasks:
        for finding in view.open_blockers():
            blockers.append(
                {
                    "task": view.id,
                    "finding": finding.id,
                    "findingRevision": finding.revision,
                    "verdict": finding.verdict,
                }
            )
    blockers.sort(key=lambda item: (item["task"], item["finding"]))
    return blockers


def _consider_final(
    batch: str,
    frame: Frame,
    state: MonitorState,
    notifications: list[Notification],
    diagnostics: list[dict],
    *,
    had_stale: bool,
) -> None:
    if state.batch_final or not state.tasks:
        return

    missing = sorted(set(state.tasks) - {view.id for view in frame.tasks})
    terminal = all(mark.state in TERMINAL_STATES for mark in state.tasks.values())
    if missing:
        if terminal:
            diagnostics.append(
                {
                    "kind": "final_blocked",
                    "reason": "missing_tasks",
                    "missing": missing,
                }
            )
        return
    if had_stale:
        if terminal:
            diagnostics.append(
                {"kind": "final_blocked", "reason": "stale_tasks"}
            )
        return
    if not terminal:
        return

    # A DONE task with an open blocker would be an inconsistent snapshot and
    # must not produce a green batch final.
    states = {view.id: view.state for view in frame.tasks}
    unsafe = [
        item
        for item in _open_blockers_in_frame(frame)
        if states[item["task"]] == "DONE"
    ]
    if unsafe:
        diagnostics.append(
            {
                "kind": "final_blocked",
                "reason": "open_blockers",
                "blockers": unsafe,
            }
        )
        return

    key = _key("final", batch)
    if key in state.notified:
        state.batch_final = True
        return
    counts = {name: 0 for name in sorted(TERMINAL_STATES)}
    for mark in state.tasks.values():
        counts[mark.state] += 1
    outcome = "done" if counts["DONE"] == len(state.tasks) else "closed"
    notification = _emit(
        state,
        kind="batch_final",
        key=key,
        batch=batch,
        task=None,
        seq=frame.seq,
        at=frame.at,
        payload={
            "tasks": len(state.tasks),
            "done": counts["DONE"],
            "superseded": counts["SUPERSEDED"],
            "rolledBack": counts["ROLLED_BACK"],
            "outcome": outcome,
        },
    )
    if notification is not None:
        notifications.append(notification)
    state.batch_final = True
    state.stats["batch_finals"] += 1


def _prune_frame_hashes(state: MonitorState) -> None:
    while len(state.frame_hashes) > MAX_FRAME_HASHES:
        state.frame_hashes.pop(min(state.frame_hashes))


def _apply_frame(
    batch: str,
    frame: Frame,
    state: MonitorState,
    notifications: list[Notification],
    diagnostics: list[dict],
) -> bool:
    previous_seq = state.last_seq
    if frame.seq <= previous_seq:
        known = state.frame_hashes.get(frame.seq)
        if known is None:
            state.stats["stale_frames"] += 1
            diagnostics.append(
                {
                    "kind": "stale_frame",
                    "seq": frame.seq,
                    "reason": "seq_not_advanced",
                }
            )
        elif known == frame.digest:
            state.stats["duplicate_frames"] += 1
            diagnostics.append({"kind": "duplicate_frame", "seq": frame.seq})
        else:
            state.stats["stale_frames"] += 1
            diagnostics.append(
                {
                    "kind": "stale_frame",
                    "seq": frame.seq,
                    "reason": "content_conflict",
                }
            )
        return False

    if previous_seq and frame.seq > previous_seq + 1:
        state.stats["frame_gaps"] += 1
        diagnostics.append(
            {"kind": "frame_gap", "from": previous_seq, "to": frame.seq}
        )

    state.stats["frames_applied"] += 1
    had_stale = False
    for view in frame.tasks:
        if _apply_task(batch, frame, view, state, notifications, diagnostics):
            had_stale = True

    state.last_seq = frame.seq
    state.frame_hashes[frame.seq] = frame.digest
    _prune_frame_hashes(state)
    _consider_final(
        batch,
        frame,
        state,
        notifications,
        diagnostics,
        had_stale=had_stale,
    )
    return True


def apply_document(
    document: ReplayDocument, state: MonitorState | None = None
) -> ReplayResult:
    """Apply a replay document to a clone of ``state``; write nothing."""
    if state is None:
        working = MonitorState(batch=document.batch)
    else:
        if state.batch != document.batch:
            raise MonitorError(
                f"state batch {state.batch!r} does not match document "
                f"batch {document.batch!r}"
            )
        working = state.clone()

    before = {key: working.stats.get(key, 0) for key in STAT_KEYS}
    notifications: list[Notification] = []
    diagnostics: list[dict] = []
    applied_seqs: list[int] = []
    for frame in document.frames:
        if _apply_frame(
            document.batch, frame, working, notifications, diagnostics
        ):
            applied_seqs.append(frame.seq)
    after = working.stats
    return ReplayResult(
        batch=document.batch,
        notifications=tuple(notifications),
        diagnostics=tuple(diagnostics),
        state=working,
        applied_frames=after["frames_applied"] - before["frames_applied"],
        duplicate_frames=after["duplicate_frames"] - before["duplicate_frames"],
        stale_frames=after["stale_frames"] - before["stale_frames"],
        frame_gaps=after["frame_gaps"] - before["frame_gaps"],
        applied_seqs=tuple(applied_seqs),
    )


def replay_persisted(document: ReplayDocument, state_path: str | Path) -> ReplayResult:
    """Replay under an exclusive lock, persisting dedup state atomically."""
    target = Path(state_path)
    with _state_lock(target):
        if target.exists():
            state = load_state(target)
        else:
            state = MonitorState(batch=document.batch)
        if state.batch != document.batch:
            raise MonitorError(
                f"state batch {state.batch!r} does not match document "
                f"batch {document.batch!r}"
            )
        result = apply_document(document, state)
        save_state(target, result.state)
        return result


# --------------------------------------------------------------------------
# retrospective


def _seconds(start: str, end: str) -> float | None:
    try:
        _, first = _parse_at(start)
        _, last = _parse_at(end)
    except InvalidSnapshot:
        return None
    delta = (last - first).total_seconds()
    if delta < 0:
        return None
    return round(delta, 3)


def _check_stats(view: TaskView) -> dict:
    required = set(view.required_checks)
    current = {
        check.name: check
        for check in view.checks
        if check.attempt == view.attempt
    }
    present = 0
    verified = 0
    failing = 0
    stale = 0
    for name in required:
        check = current.get(name)
        if check is None:
            continue
        present += 1
        if check.verdict != "pass":
            failing += 1
        if (check.build or None) != (view.build or None):
            stale += 1
        elif check.verdict == "pass":
            verified += 1
    return {
        "required": len(required),
        "verified": verified,
        "failing": failing,
        "stale": stale,
        "missing": len(required) - present,
    }


def _blocker_record(view: TaskView, finding: FindingView) -> dict:
    return {
        "task": view.id,
        "finding": finding.id,
        "verdict": finding.verdict,
        "status": finding.status,
        "findingRevision": finding.revision,
        "recordedAttempt": finding.attempt,
        "taskRevision": view.revision,
        "taskAttempt": view.attempt,
        "carried": finding.attempt != view.attempt,
    }


def retro(document: ReplayDocument) -> dict:
    """Deterministic retrospective over a replay document; writes nothing."""
    result = apply_document(document)
    applied = set(result.applied_seqs)

    progress: dict[str, dict] = {}
    for frame in document.frames:
        if frame.seq not in applied:
            continue
        for view in frame.tasks:
            item = progress.get(view.id)
            if item is None:
                progress[view.id] = {
                    "first_at": frame.at,
                    "last_at": frame.at,
                    "max_attempt": view.attempt,
                    "states": [view.state],
                    "last": view,
                }
                continue
            previous: TaskView = item["last"]
            if view.attempt < previous.attempt or view.revision < previous.revision:
                continue
            if (
                view.attempt == previous.attempt
                and view.revision == previous.revision
                and view.state != previous.state
            ):
                continue
            if view.state not in item["states"]:
                item["states"].append(view.state)
            item["last_at"] = frame.at
            item["max_attempt"] = max(item["max_attempt"], view.attempt)
            item["last"] = view

    transitions: list[dict] = []
    open_blockers: list[dict] = []
    false_blockers: list[dict] = []
    reopen_reasons: list[dict] = []
    checks = {"required": 0, "verified": 0, "failing": 0, "stale": 0, "missing": 0}
    task_rows: list[dict] = []

    for notification in result.notifications:
        if notification.kind != "task_state":
            continue
        previous_state = notification.payload.get("from")
        if previous_state is None:
            continue
        missed = list(notification.payload.get("missed") or ())
        transitions.append(
            {
                "task": notification.task,
                "from": previous_state,
                "to": notification.payload.get("to"),
                "at": notification.at,
                "seq": notification.seq,
                "revision": notification.payload.get("revision"),
                "attempt": notification.payload.get("attempt"),
                "missed": missed,
            }
        )

    for task_id in sorted(progress):
        item = progress[task_id]
        view: TaskView = item["last"]
        terminal_at = None
        for notification in result.notifications:
            if (
                notification.kind == "task_state"
                and notification.task == task_id
                and notification.payload.get("to") in TERMINAL_STATES
            ):
                terminal_at = notification.at
                break
        if terminal_at is None and view.state in TERMINAL_STATES:
            terminal_at = item["last_at"]
        cycle = (
            _seconds(item["first_at"], terminal_at)
            if terminal_at is not None
            else None
        )

        item_checks = _check_stats(view)
        for key in checks:
            checks[key] += item_checks[key]

        task_blockers: list[dict] = []
        for finding in view.findings:
            if finding.verdict not in BLOCKING_FINDING_VERDICTS:
                continue
            if finding.status == "OPEN":
                record = _blocker_record(view, finding)
                open_blockers.append(record)
                task_blockers.append(record)
            elif finding.status == "REJECTED":
                false_blockers.append(_blocker_record(view, finding))

        attempts = max(0, item["max_attempt"] - 1)
        task_rows.append(
            {
                "id": task_id,
                "state": view.state,
                "attempt": view.attempt,
                "attempts": attempts,
                "first_at": item["first_at"],
                "last_at": item["last_at"],
                "cycle_seconds": cycle,
                "states": item["states"],
                "required_checks": list(view.required_checks),
                "checks": item_checks,
                "blockers": [record["finding"] for record in task_blockers],
                "releaseRequired": view.release_required,
            }
        )

    # Reopen reasons are observable without the event log: a hold clears, or
    # the attempt increases. The reason is the snapshot's stored reason.
    previous_views: dict[str, TaskView] = {}
    for frame in document.frames:
        if frame.seq not in applied:
            continue
        for view in frame.tasks:
            previous = previous_views.get(view.id)
            if previous is None:
                previous_views[view.id] = view
                continue
            if view.attempt < previous.attempt or view.revision < previous.revision:
                continue
            if view.attempt > previous.attempt:
                reopen_reasons.append(
                    {
                        "task": view.id,
                        "at": frame.at,
                        "kind": "new_attempt",
                        "reason": view.reason or previous.reason,
                        "from": previous.state,
                        "to": view.state,
                        "previousAttempt": previous.attempt,
                        "attempt": view.attempt,
                    }
                )
            elif previous.state in HOLD_STATES and view.state not in HOLD_STATES:
                reopen_reasons.append(
                    {
                        "task": view.id,
                        "at": frame.at,
                        "kind": "resume",
                        "reason": previous.reason,
                        "from": previous.state,
                        "to": view.state,
                    }
                )
            previous_views[view.id] = view

    counts_by_kind: dict[str, int] = {}
    for notification in result.notifications:
        counts_by_kind[notification.kind] = counts_by_kind.get(notification.kind, 0) + 1
    diagnostic_counts: dict[str, int] = {}
    for diagnostic in result.diagnostics:
        kind = str(diagnostic.get("kind"))
        diagnostic_counts[kind] = diagnostic_counts.get(kind, 0) + 1

    rework_tasks = [row["id"] for row in task_rows if row["attempts"] > 0]
    first_pass = [
        row
        for row in task_rows
        if row["attempts"] == 0 and row["state"] in ACCEPTED_STATES
    ]
    all_terminal = bool(task_rows) and all(
        row["state"] in TERMINAL_STATES for row in task_rows
    )
    final_blocked = next(
        (
            diagnostic
            for diagnostic in reversed(result.diagnostics)
            if diagnostic.get("kind") == "final_blocked"
        ),
        None,
    )
    missing_from_last: list[str] = []
    final_blocked_reason = None
    if (
        final_blocked is not None
        and not result.batch_final
        and all_terminal
    ):
        final_blocked_reason = str(final_blocked.get("reason"))
        if final_blocked_reason == "missing_tasks":
            missing_from_last = list(final_blocked.get("missing") or ())
    elif all_terminal and not result.batch_final:
        last_applied = next(
            (frame for frame in reversed(document.frames) if frame.seq in applied),
            None,
        )
        if last_applied is not None:
            present = {view.id for view in last_applied.tasks}
            missing_from_last = sorted(set(progress) - present)

    return {
        "v": VERSION,
        "batch": document.batch,
        "frames": len(document.frames),
        "applied_frames": result.applied_frames,
        "seq": {
            "first": min(frame.seq for frame in document.frames),
            "last": max(frame.seq for frame in document.frames),
        },
        "tasks": task_rows,
        "transitions": transitions,
        "notifications": {
            "total": len(result.notifications),
            "by_kind": dict(sorted(counts_by_kind.items())),
        },
        "diagnostics": {
            "total": len(result.diagnostics),
            "by_kind": dict(sorted(diagnostic_counts.items())),
        },
        "stale": {
            "frames": result.stale_frames,
            "duplicate_frames": result.duplicate_frames,
            "frame_gaps": result.frame_gaps,
            "tasks": result.state.stats["stale_tasks"],
        },
        "missed_notifications": {
            "state_jumps": sum(1 for item in transitions if item["missed"]),
            "missed_states": sum(len(item["missed"]) for item in transitions),
            "frame_gaps": result.frame_gaps,
        },
        "blockers": {
            "open": open_blockers,
            "false": false_blockers,
        },
        "reopen_reasons": {
            "total": len(reopen_reasons),
            "by_kind": {
                kind: sum(1 for item in reopen_reasons if item["kind"] == kind)
                for kind in sorted({item["kind"] for item in reopen_reasons})
            },
            "items": reopen_reasons,
        },
        "rework": {
            "total": len(rework_tasks),
            "tasks": rework_tasks,
        },
        "first_pass": {
            "accepted": len(first_pass),
            "tasks": [row["id"] for row in first_pass],
            "rate": (
                round(len(first_pass) / len(task_rows), 3) if task_rows else None
            ),
        },
        "checks": checks,
        "outcome": "final" if result.batch_final else "in_progress",
        "final_blocked_by": missing_from_last,
        "final_blocked_reason": final_blocked_reason,
    }


# --------------------------------------------------------------------------
# CLI


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slp-monitor",
        description=(
            "Offline SLP/1 monitor: replay store snapshots, persist notification "
            "dedup, and print a retrospective. No network, no dispatch."
        ),
    )
    parser.add_argument(
        "--version", action="version", version=f"slp-monitor {VERSION}"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    replay = subparsers.add_parser(
        "replay", help="apply a replay document and print new notifications"
    )
    replay.add_argument("file", help="replay JSON path, or '-' for stdin")
    replay_state = replay.add_mutually_exclusive_group()
    replay_state.add_argument(
        "--state",
        help="dedup state path (default: state/monitor/<batch>.json)",
    )
    replay_state.add_argument(
        "--no-state",
        action="store_true",
        help="dry run without persistence or cross-run dedup",
    )
    replay.add_argument("--pretty", action="store_true", help="indent JSON")

    retrospective = subparsers.add_parser(
        "retro", help="print deterministic batch statistics"
    )
    retrospective.add_argument("file", help="replay JSON path, or '-' for stdin")
    retrospective.add_argument("--pretty", action="store_true", help="indent JSON")
    return parser


def _print_json(payload: Mapping[str, Any], pretty: bool) -> None:
    if pretty:
        text = json.dumps(payload, sort_keys=True, indent=2)
    else:
        text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    print(text)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        document = load_document(args.file)
        if args.command == "replay":
            state_path: Path | None
            if args.no_state:
                state_path = None
                result = apply_document(document)
            else:
                state_path = (
                    Path(args.state)
                    if args.state
                    else default_state_path(document.batch)
                )
                result = replay_persisted(document, state_path)
            payload: dict[str, Any] = result.to_dict()
            payload["state"] = str(state_path.resolve()) if state_path else None
        else:
            payload = retro(document)
        _print_json(payload, bool(args.pretty))
        return 0
    except (MonitorError, OSError) as exc:
        print(f"slp-monitor: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
