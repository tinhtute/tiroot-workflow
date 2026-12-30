#!/usr/bin/env python3
"""SLP v2.0 dispatch: claim, durably intend, start, reconcile - fail closed.

Scope (plans/slp-v2/dispatch.md): integrate the previous v2 modules with the
existing authoritative ``slp.store.Store`` and the local ``slp.t3`` adapter.

What this module owns:

  * **atomic claims** - a READY task is claimed through ``Store.claim`` with
    the scheduler's exact revision. A lost race is recorded and never retried
    blindly; the store's one-writer-per-scope rule stays authoritative.
  * **a durable intent journal** - before claiming, before preparing and
    before starting, the decision is written to a private JSON journal with
    ``fsync`` + atomic replace. The ledger that bounds retries is written in
    the *same* atomic write as a deferred retry intent, so a crash cannot
    separate "budget spent" from "launch intended".
  * **crash reconciliation** - ambiguous or interrupted starts are resolved
    with read-only adapter observation; a run is bound when it is proven,
    marked unknown when it is not, and never started a second time.
  * **fail closed** - malformed journal, stale identity, foreign project,
    unmapped path, missing opt-in or an unknown start all refuse the action.
  * **opt-in Oracle Pi only** - execution requires ``SLP_T3_PILOT=1``, an
    allowlisted real project path and the adapter's pinned
    ``--provider pi --model default`` argv. The default is a dry run that
    performs no store write, no T3 call and no journal write.
  * **integration, not duplication** - ready selection is delegated to
    ``slp.scheduler``; stall/retry/escalation policy to ``slp.recovery``;
    independent evidence gating to ``slp.acceptance``; request construction,
    duplicate scans, pending request journal and start-confirmation to
    ``slp.t3``. This module adds no second launcher and never accepts a task.

Deliberately absent: ``Store.accept``/``release``/``finish_local`` calls, any
automatic ``DONE``, a browser, cron, profiles, deployment, network access and
a shell. Starting a thread is the only transport mutation and it is reachable
only through ``tick(apply=True)`` or ``reconcile(apply=True)`` under the
opt-in gates above.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
import json
import os
import re
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from . import acceptance, recovery, scheduler, t3
from .store import (
    Conflict,
    DependencyError,
    DuplicateAssignment,
    Store,
    StoreError,
    StaleRevision,
    Task,
    TaskNotFound,
)

# --------------------------------------------------------------------------
# contract constants

VERSION = 2
JOURNAL_VERSION = 1
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_STATE_DIR = REPO_ROOT / "state" / "slp-dispatch"
MAX_JOURNAL_BYTES = 4 * 1024 * 1024
MAX_INTENTS = 2000
MAX_LEDGERS = 500
MAX_REASON = 240
MAX_DETAIL_TEXT = 512

#: Dispatch actions recorded in the intent journal.
INTENT_ACTIONS = ("claim", "retry")
#: Intent lifecycle. ``bound`` means "transport started and the store agrees";
#: ``started`` means "transport confirmed but binding is not yet verified".
INTENT_STATES = (
    "claiming",
    "prepared",
    "starting",
    "started",
    "bound",
    "deferred",
    "ambiguous",
    "rejected",
    "failed",
    "abandoned",
    "escalated",
    "resolved",
)
TERMINAL_INTENTS = frozenset(
    {"bound", "rejected", "failed", "abandoned", "escalated", "resolved"}
)
TRANSITIONS = {
    "claiming": frozenset(
        {
            "claiming",
            "rejected",
            "prepared",
            "ambiguous",
            "failed",
            "abandoned",
            "bound",
            "escalated",
        }
    ),
    "prepared": frozenset(
        {"prepared", "starting", "ambiguous", "failed", "abandoned", "bound", "escalated"}
    ),
    "starting": frozenset(
        {"starting", "started", "ambiguous", "failed", "abandoned", "bound"}
    ),
    "started": frozenset({"started", "bound", "ambiguous", "escalated"}),
    "deferred": frozenset(
        {
            "deferred",
            "prepared",
            "starting",
            "failed",
            "ambiguous",
            "abandoned",
            "bound",
            "escalated",
            "resolved",
        }
    ),
    "ambiguous": frozenset(
        {"ambiguous", "started", "bound", "abandoned", "escalated", "resolved"}
    ),
}
FIRST_INTENT_STATES = frozenset({"claiming", "deferred"})

#: Plan/result action vocabulary.
ACTION_KINDS = (
    "claim",
    "retry",
    "observe",
    "review",
    "handoff",
    "escalate",
    "wait",
    "idle",
)
OUTCOMES = ("started", "deferred", "rejected", "blocked", "noted")

EXIT_OK = 0
EXIT_BLOCKED = 2
EXIT_RECONCILE = 3
EXIT_OPT_IN = 6

_ACTOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._@:/-]{0,63}$")
_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class DispatchError(Exception):
    """Base class for every fail-closed dispatch rejection."""

    code = "dispatch_error"
    exit_code = EXIT_BLOCKED


class Blocked(DispatchError):
    """The requested action cannot proceed safely."""

    code = "blocked"


class ProjectRejected(Blocked):
    """The task's project is not an allowlisted, mapped real path."""

    code = "project_rejected"


class InvalidJournal(Blocked):
    """The durable intent journal is unreadable or inconsistent."""

    code = "invalid_journal"


class OptInRequired(Blocked):
    """Live execution was not explicitly enabled."""

    code = "opt_in_required"
    exit_code = EXIT_OPT_IN


class ReconcileRequired(Blocked):
    """An unfinished intent must be reconciled before new work starts."""

    code = "reconcile_required"
    exit_code = EXIT_RECONCILE


# --------------------------------------------------------------------------
# small validation helpers


def _text(value: object, field_name: str, *, optional: bool = False, limit: int = 256):
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise Blocked(f"{field_name} must be a string")
    text = value.strip()
    if not text:
        raise Blocked(f"{field_name} must not be empty")
    if len(text) > limit:
        raise Blocked(f"{field_name} is longer than {limit} characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        raise Blocked(f"{field_name} contains control characters")
    return text


def _positive(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise Blocked(f"{field_name} must be a positive integer")
    return value


def _iso(moment: datetime) -> str:
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise Blocked("timestamp must be a timezone-aware datetime")
    return moment.astimezone(timezone.utc).isoformat()


def _parse_moment(value: object, field_name: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise InvalidJournal(f"{field_name} must be an ISO timestamp")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InvalidJournal(f"{field_name} is not an ISO timestamp") from exc
    if parsed.tzinfo is None:
        raise InvalidJournal(f"{field_name} must carry a timezone")
    return parsed


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _actor(value: object) -> str:
    text = _text(value, "owner", limit=64)
    if not _ACTOR_RE.match(text):
        raise Blocked("owner must be a stable single-token actor name")
    return text


def _key(project: str, task_id: str, revision: int, attempt: int) -> str:
    material = "\x00".join((project, task_id, str(revision), str(attempt)))
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _optional_text(value: object, field_name: str, limit: int = 256):
    if value is None:
        return None
    return _text(value, field_name, limit=limit)


# --------------------------------------------------------------------------
# durable intent journal


@dataclass(frozen=True)
class JournalState:
    """A validated, point-in-time view of the durable journal."""

    intents: tuple[dict, ...] = ()
    ledgers: tuple[dict, ...] = ()

    def latest(self) -> dict[str, dict]:
        seen: dict[str, dict] = {}
        for entry in self.intents:
            seen[entry["key"]] = entry
        return seen

    def active(self) -> tuple[dict, ...]:
        """Latest entry per key that has not reached a terminal state."""
        entries = tuple(
            entry
            for entry in self.latest().values()
            if entry["state"] not in TERMINAL_INTENTS
        )
        tasks: dict[tuple[str, str], str] = {}
        for entry in entries:
            slot = (entry["project"], entry["task"])
            if slot in tasks:
                raise InvalidJournal(
                    f"two active intents for {slot[0]}/{slot[1]}; "
                    "reconcile before dispatching"
                )
            tasks[slot] = entry["key"]
        return tuple(sorted(entries, key=lambda e: (e["project"], e["task"])))

    def active_for(self, project: str, task_id: str) -> dict | None:
        for entry in self.active():
            if (entry["project"], entry["task"]) == (project, task_id):
                return entry
        return None

    def ledger(self, project: str, task_id: str) -> recovery.Ledger | None:
        for record in self.ledgers:
            if (record["project"], record["task"]) == (project, task_id):
                return _ledger_from_record(record)
        return None


class IntentJournal:
    """Private JSON journal of dispatch intents and retry ledgers.

    Writes are locked, fsynced and replaced atomically; a partial write never
    becomes visible. Reads are pure filesystem reads and never create the
    state directory. Malformed content raises :class:`InvalidJournal` instead
    of being repaired or ignored.
    """

    def __init__(self, state_dir: Path | str | None = None):
        root = Path(state_dir) if state_dir is not None else DEFAULT_STATE_DIR
        self.dir = root
        self.path = self.dir / "dispatch.json"
        self.lock_path = self.dir / "dispatch.lock"

    @contextlib.contextmanager
    def _locked(self):
        if self.dir.is_symlink():
            raise InvalidJournal("state dir must not be a symlink")
        self.dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.path.is_symlink():
            raise InvalidJournal("journal must not be a symlink")
        with open(self.lock_path, "a+", encoding="utf-8") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                raise Blocked("journal is locked by another process") from exc
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def load(self) -> JournalState:
        if not self.path.exists():
            return JournalState()
        if self.path.is_symlink():
            raise InvalidJournal("journal must not be a symlink")
        try:
            with self.path.open("rb") as handle:
                raw = handle.read(MAX_JOURNAL_BYTES + 1)
        except OSError as exc:
            raise InvalidJournal("journal is not readable") from exc
        if len(raw) > MAX_JOURNAL_BYTES:
            raise InvalidJournal("journal is too large")
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise InvalidJournal("journal is not valid JSON") from exc
        if not isinstance(payload, dict) or set(payload) != {"v", "intents", "ledgers"}:
            raise InvalidJournal("journal has unexpected top-level fields")
        if payload["v"] != JOURNAL_VERSION:
            raise InvalidJournal("journal version is not 1")
        intents = payload["intents"]
        ledgers = payload["ledgers"]
        if not isinstance(intents, list) or not isinstance(ledgers, list):
            raise InvalidJournal("journal lists are invalid")
        if len(intents) > MAX_INTENTS * 2 or len(ledgers) > MAX_LEDGERS * 2:
            raise InvalidJournal("journal is over its size bound")
        checked_intents = tuple(_validate_intent(entry) for entry in intents)
        _validate_history(checked_intents)
        checked_ledgers = tuple(_validate_ledger_record(entry) for entry in ledgers)
        keys = [(record["project"], record["task"]) for record in checked_ledgers]
        if len(set(keys)) != len(keys):
            raise InvalidJournal("duplicate ledger for one task episode")
        return JournalState(intents=checked_intents, ledgers=checked_ledgers)

    # -- mutators --------------------------------------------------------

    def record_intent(
        self,
        *,
        project: str,
        task_id: str,
        revision: int,
        attempt: int,
        action: str,
        state: str,
        at: datetime,
        not_before: datetime | None = None,
        thread_id: str | None = None,
        latest_run_id: str | None = None,
        build: str | None = None,
        request_sha256: str | None = None,
        assignment_revision: int | None = None,
        assignment_attempt: int | None = None,
        reason: str | None = None,
    ) -> dict:
        entry = {
            "key": _key(project, task_id, revision, attempt),
            "project": project,
            "task": task_id,
            "revision": revision,
            "attempt": attempt,
            "action": action,
            "state": state,
            "at": _iso(at),
            "not_before": _iso(not_before) if not_before is not None else None,
            "thread_id": thread_id,
            "latest_run_id": latest_run_id,
            "build": build,
            "request_sha256": request_sha256,
            "assignment_revision": assignment_revision,
            "assignment_attempt": assignment_attempt,
            "reason": reason,
        }
        entry = _validate_intent(entry)
        if entry["state"] not in FIRST_INTENT_STATES:
            raise InvalidJournal("a first intent must be claiming or deferred")
        with self._locked():
            current = self.load()
            self._reject_second_active(current, entry)
            history = self._history_for_new(current, entry)
            intents = _prune_intents(history + (entry,))
            self._write(intents, current.ledgers)
        return entry

    def update_intent(self, key: str, *, state: str, at: datetime, **fields) -> dict:
        if not isinstance(key, str) or not _HEX_RE.match(key):
            raise InvalidJournal("intent key is invalid")
        with self._locked():
            current = self.load()
            previous = current.latest().get(key)
            if previous is None:
                raise InvalidJournal("no intent for this key")
            if previous["state"] in TERMINAL_INTENTS:
                raise InvalidJournal(
                    f"intent is already {previous['state']}; refusing an update"
                )
            if state not in TRANSITIONS.get(previous["state"], ()):
                raise InvalidJournal(
                    f"illegal intent transition {previous['state']} -> {state}"
                )
            merged = dict(previous)
            for name in (
                "not_before",
                "thread_id",
                "latest_run_id",
                "build",
                "request_sha256",
                "assignment_revision",
                "assignment_attempt",
                "reason",
            ):
                if name in fields:
                    merged[name] = fields[name]
            merged["state"] = state
            merged["at"] = _iso(at)
            entry = _validate_intent(merged)
            intents = _prune_intents(current.intents + (entry,))
            self._write(intents, current.ledgers)
        return entry

    def record_retry(self, decision: recovery.Decision, ledger: recovery.Ledger) -> dict:
        """Persist the retry ledger and its deferred intent in ONE atomic write.

        Recovery requires the budget to be durable *before* any start. Writing
        both records together also closes the crash window between "budget
        spent" and "launch intended".
        """
        if not isinstance(decision, recovery.Decision) or not decision.is_retry():
            raise Blocked("record_retry requires a retry decision")
        if not isinstance(ledger, recovery.Ledger):
            raise Blocked("record_retry requires a recovery.Ledger")
        if (ledger.project, ledger.task_id) != (
            decision.identity[0],
            decision.identity[1],
        ):
            raise Blocked("ledger does not belong to this decision")
        if decision.retry is None or decision.eligible_at is None:
            raise Blocked("retry decision is missing its plan or backoff")
        project, task_id, revision, attempt = decision.identity[:4]
        entry = _validate_intent(
            {
                "key": _key(project, task_id, revision, attempt),
                "project": project,
                "task": task_id,
                "revision": revision,
                "attempt": attempt,
                "action": "retry",
                "state": "deferred",
                "at": _iso(decision.decided_at),
                "not_before": _iso(decision.eligible_at),
                "thread_id": decision.retry.failed_thread_id,
                "latest_run_id": decision.retry.failed_run_id,
                "build": None,
                "request_sha256": None,
                "assignment_revision": None,
                "assignment_attempt": None,
                "reason": decision.reason,
            }
        )
        record = _ledger_record(ledger)
        with self._locked():
            current = self.load()
            self._reject_second_active(current, entry)
            history = self._history_for_new(current, entry)
            ledgers = _merge_ledger(current.ledgers, record)
            intents = _prune_intents(history + (entry,))
            self._write(intents, ledgers)
        return entry

    # -- internals -------------------------------------------------------

    @staticmethod
    def _reject_second_active(current: JournalState, entry: dict) -> None:
        existing = current.active_for(entry["project"], entry["task"])
        if existing is not None:
            raise Blocked(
                f"an active {existing['state']} intent already exists for "
                f"{entry['project']}/{entry['task']}"
            )

    @staticmethod
    def _history_for_new(current: JournalState, entry: dict) -> tuple[dict, ...]:
        """A terminal lifecycle for the same identity may start a new one.

        Store events and the retry ledger remain the durable audit; the
        journal keeps one lifecycle per identity so a rejected claim can be
        re-planned without duplicating a launch.
        """
        latest = None
        for record in current.intents:
            if record["key"] == entry["key"]:
                latest = record
        if latest is None:
            if entry["state"] not in FIRST_INTENT_STATES:
                raise InvalidJournal("a first intent must be claiming or deferred")
            return current.intents
        if latest["state"] not in TERMINAL_INTENTS:
            raise Blocked("an intent for this identity is already in progress")
        return tuple(
            record for record in current.intents if record["key"] != entry["key"]
        )

    def _write(self, intents: Iterable[dict], ledgers: Iterable[dict]) -> None:
        payload = {
            "v": JOURNAL_VERSION,
            "intents": list(intents),
            "ledgers": list(ledgers),
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        if len(encoded.encode("utf-8")) > MAX_JOURNAL_BYTES:
            raise InvalidJournal("journal would exceed its size bound")
        temp = self.path.with_name(self.path.name + ".tmp")
        fd = os.open(
            temp,
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0),
            0o600,
        )
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(encoded)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, self.path)
        dir_fd = os.open(self.dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)


_INTENT_FIELDS = frozenset(
    {
        "key",
        "project",
        "task",
        "revision",
        "attempt",
        "action",
        "state",
        "at",
        "not_before",
        "thread_id",
        "latest_run_id",
        "build",
        "request_sha256",
        "assignment_revision",
        "assignment_attempt",
        "reason",
    }
)
_LEDGER_FIELDS = frozenset(
    {
        "project",
        "task",
        "revision",
        "attempt",
        "retries_used",
        "retried_runs",
        "last_retry_at",
        "last_action",
        "last_reason",
        "last_decided_at",
    }
)


def _validate_intent(entry: object) -> dict:
    if not isinstance(entry, dict) or set(entry) != _INTENT_FIELDS:
        raise InvalidJournal("intent has unexpected fields")
    project = _text(entry["project"], "intent project", limit=128)
    task_id = _text(entry["task"], "intent task", limit=128)
    revision = _positive(entry["revision"], "intent revision")
    attempt = _positive(entry["attempt"], "intent attempt")
    expected_key = _key(project, task_id, revision, attempt)
    if entry["key"] != expected_key:
        raise InvalidJournal("intent key does not match its identity")
    action = entry["action"]
    if action not in INTENT_ACTIONS:
        raise InvalidJournal("intent action is invalid")
    state = entry["state"]
    if state not in INTENT_STATES:
        raise InvalidJournal("intent state is invalid")
    at = _parse_moment(entry["at"], "intent at")
    not_before = (
        _parse_moment(entry["not_before"], "intent not_before")
        if entry["not_before"] is not None
        else None
    )
    if state == "deferred" and not_before is None:
        raise InvalidJournal("a deferred intent requires not_before")
    thread_id = _optional_text(entry["thread_id"], "intent thread_id")
    latest_run_id = _optional_text(entry["latest_run_id"], "intent latest_run_id")
    build = _optional_text(entry["build"], "intent build", limit=128)
    sha = entry["request_sha256"]
    if sha is not None and (not isinstance(sha, str) or not _HEX_RE.match(sha)):
        raise InvalidJournal("intent request hash is invalid")
    assignment_revision = entry["assignment_revision"]
    assignment_attempt = entry["assignment_attempt"]
    if (assignment_revision is None) != (assignment_attempt is None):
        raise InvalidJournal("assignment revision and attempt must be set together")
    if assignment_revision is not None:
        assignment_revision = _positive(assignment_revision, "assignment revision")
        assignment_attempt = _positive(assignment_attempt, "assignment attempt")
    if state in ("prepared", "starting", "started", "bound"):
        if assignment_revision is None or sha is None:
            raise InvalidJournal("a prepared intent needs its assignment identity")
    if state in ("started", "bound", "deferred") and (
        thread_id is None or latest_run_id is None
    ):
        raise InvalidJournal("this intent state requires a thread and run")
    reason = (
        _text(entry["reason"], "intent reason", limit=MAX_REASON)
        if entry["reason"] is not None
        else None
    )
    return {
        "key": expected_key,
        "project": project,
        "task": task_id,
        "revision": revision,
        "attempt": attempt,
        "action": action,
        "state": state,
        "at": _iso(at),
        "not_before": _iso(not_before) if not_before is not None else None,
        "thread_id": thread_id,
        "latest_run_id": latest_run_id,
        "build": build,
        "request_sha256": sha,
        "assignment_revision": assignment_revision,
        "assignment_attempt": assignment_attempt,
        "reason": reason,
    }


def _validate_history(entries: tuple[dict, ...]) -> None:
    latest: dict[str, dict] = {}
    for entry in entries:
        previous = latest.get(entry["key"])
        if previous is None:
            if entry["state"] not in FIRST_INTENT_STATES:
                raise InvalidJournal("a first intent must be claiming or deferred")
        else:
            if previous["state"] in TERMINAL_INTENTS:
                raise InvalidJournal("intent history continues after a terminal state")
            if entry["state"] not in TRANSITIONS.get(previous["state"], ()):
                raise InvalidJournal(
                    f"illegal intent transition {previous['state']} -> "
                    f"{entry['state']} in the journal"
                )
            for name in ("project", "task", "revision", "attempt", "action"):
                if entry[name] != previous[name]:
                    raise InvalidJournal("intent identity changed in its history")
        latest[entry["key"]] = entry


def _prune_intents(entries: tuple[dict, ...]) -> tuple[dict, ...]:
    if len(entries) <= MAX_INTENTS:
        return entries
    active = [entry for entry in entries if entry["state"] not in TERMINAL_INTENTS]
    terminal = [entry for entry in entries if entry["state"] in TERMINAL_INTENTS]
    keep = max(0, MAX_INTENTS - len(active))
    return tuple(terminal[-keep:] + active) if keep else tuple(active)


def _ledger_record(ledger: recovery.Ledger) -> dict:
    return {
        "project": ledger.project,
        "task": ledger.task_id,
        "revision": ledger.revision,
        "attempt": ledger.attempt,
        "retries_used": ledger.retries_used,
        "retried_runs": list(ledger.retried_runs),
        "last_retry_at": _iso(ledger.last_retry_at) if ledger.last_retry_at else None,
        "last_action": ledger.last_action,
        "last_reason": ledger.last_reason,
        "last_decided_at": (
            _iso(ledger.last_decided_at) if ledger.last_decided_at else None
        ),
    }


def _validate_ledger_record(record: object) -> dict:
    if not isinstance(record, dict) or set(record) != _LEDGER_FIELDS:
        raise InvalidJournal("ledger record has unexpected fields")
    project = _text(record["project"], "ledger project", limit=128)
    task_id = _text(record["task"], "ledger task", limit=128)
    revision = _positive(record["revision"], "ledger revision")
    attempt = _positive(record["attempt"], "ledger attempt")
    retries = record["retries_used"]
    if isinstance(retries, bool) or not isinstance(retries, int):
        raise InvalidJournal("ledger retries_used must be an integer")
    runs = record["retried_runs"]
    if not isinstance(runs, list) or not all(isinstance(run, str) for run in runs):
        raise InvalidJournal("ledger retried_runs must be a list of strings")
    last_retry = (
        _parse_moment(record["last_retry_at"], "last_retry_at")
        if record["last_retry_at"] is not None
        else None
    )
    last_decided = (
        _parse_moment(record["last_decided_at"], "last_decided_at")
        if record["last_decided_at"] is not None
        else None
    )
    try:
        recovery.Ledger(
            task_id=task_id,
            project=project,
            revision=revision,
            attempt=attempt,
            retries_used=retries,
            retried_runs=tuple(runs),
            last_retry_at=last_retry,
            last_action=record["last_action"],
            last_reason=record["last_reason"],
            last_decided_at=last_decided,
        )
    except recovery.InvalidRecovery as exc:
        raise InvalidJournal(f"ledger is invalid: {exc}") from exc
    return {
        "project": project,
        "task": task_id,
        "revision": revision,
        "attempt": attempt,
        "retries_used": retries,
        "retried_runs": list(runs),
        "last_retry_at": _iso(last_retry) if last_retry else None,
        "last_action": record["last_action"],
        "last_reason": record["last_reason"],
        "last_decided_at": _iso(last_decided) if last_decided else None,
    }


def _ledger_from_record(record: Mapping) -> recovery.Ledger:
    return recovery.Ledger(
        task_id=record["task"],
        project=record["project"],
        revision=record["revision"],
        attempt=record["attempt"],
        retries_used=record["retries_used"],
        retried_runs=tuple(record["retried_runs"]),
        last_retry_at=(
            _parse_moment(record["last_retry_at"], "last_retry_at")
            if record["last_retry_at"]
            else None
        ),
        last_action=record["last_action"],
        last_reason=record["last_reason"],
        last_decided_at=(
            _parse_moment(record["last_decided_at"], "last_decided_at")
            if record["last_decided_at"]
            else None
        ),
    )


def _merge_ledger(records: tuple[dict, ...], new: dict) -> tuple[dict, ...]:
    kept = [
        record
        for record in records
        if (record["project"], record["task"]) != (new["project"], new["task"])
    ]
    previous = next(
        (
            record
            for record in records
            if (record["project"], record["task"]) == (new["project"], new["task"])
        ),
        None,
    )
    if previous is not None:
        if new["retries_used"] < previous["retries_used"]:
            raise InvalidJournal("retry budget cannot move backwards")
        if tuple(new["retried_runs"][: len(previous["retried_runs"])]) != tuple(
            previous["retried_runs"]
        ):
            raise InvalidJournal("retried runs are not append-only")
    kept.append(new)
    if len(kept) > MAX_LEDGERS:
        raise InvalidJournal("too many retry ledgers in one journal")
    return tuple(kept)


# --------------------------------------------------------------------------
# adapter boundary


class T3Adapter:
    """Thin wrapper over the frozen ``slp.t3`` local CLI adapter."""

    provider = "pi"

    def __init__(
        self,
        *,
        journal: t3.Journal | None = None,
        runner=t3.run_t3,
        timeout: float = t3.DEFAULT_TIMEOUT,
    ):
        self.journal = journal or t3.Journal()
        self.runner = runner
        self.timeout = timeout

    def start(self, assignment: t3.Assignment, *, execute: bool) -> dict:
        return t3.assign(
            assignment,
            execute=execute,
            timeout=self.timeout,
            journal=self.journal,
            runner=self.runner,
        )

    def reconcile(self, assignment: t3.Assignment, *, apply: bool) -> dict:
        return t3.reconcile(
            assignment,
            apply=apply,
            timeout=self.timeout,
            journal=self.journal,
            runner=self.runner,
        )


# --------------------------------------------------------------------------
# reports


@dataclass(frozen=True)
class Action:
    """One proposed (never applied in a dry run) dispatch action."""

    kind: str
    reason: str
    task_id: str
    project: str
    identity: tuple
    assignment: Mapping | None = None
    argv: tuple[str, ...] = ()
    detail: Mapping = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.kind not in ACTION_KINDS:
            raise DispatchError(f"unknown action kind {self.kind!r}")
        _text(self.reason, "action reason", limit=MAX_REASON)
        _text(self.task_id, "action task", limit=128)
        _text(self.project, "action project", limit=128)
        if not isinstance(self.identity, tuple) or len(self.identity) != 7:
            raise DispatchError("an action needs the seven-field identity")

    def to_dict(self) -> dict:
        return {
            "action": self.kind,
            "reason": self.reason,
            "task": self.task_id,
            "project": self.project,
            "identity": list(self.identity),
            "assignment": dict(self.assignment) if self.assignment else None,
            "argv": list(self.argv),
            "detail": dict(self.detail),
        }


@dataclass(frozen=True)
class PlanReport:
    actions: tuple[Action, ...]
    skipped: tuple[Mapping, ...] = ()
    busy_slots: tuple[tuple[str, str, tuple[str, ...]], ...] = ()
    cycles: tuple[tuple[str, ...], ...] = ()
    unknown_dependencies: tuple[tuple[str, str], ...] = ()
    stale_acceptances: tuple[tuple[str, tuple[str, ...]], ...] = ()
    decisions: Mapping[str, recovery.Decision] = field(default_factory=dict)

    def claims(self) -> tuple[Action, ...]:
        return tuple(action for action in self.actions if action.kind == "claim")

    def needs_human(self) -> tuple[Action, ...]:
        return tuple(action for action in self.actions if action.kind == "escalate")

    def to_dict(self) -> dict:
        return {
            "actions": [action.to_dict() for action in self.actions],
            "skipped": [dict(item) for item in self.skipped],
            "busy_slots": [
                {"project": slot[0], "scope": slot[1], "tasks": list(slot[2])}
                for slot in self.busy_slots
            ],
            "cycles": [list(cycle) for cycle in self.cycles],
            "unknown_dependencies": [
                list(edge) for edge in self.unknown_dependencies
            ],
            "stale_acceptances": [
                {"task": item[0], "reasons": list(item[1])}
                for item in self.stale_acceptances
            ],
        }


@dataclass(frozen=True)
class Result:
    action: str
    task_id: str
    project: str
    outcome: str
    reason: str
    identity: tuple
    revision: int | None = None
    attempt: int | None = None
    thread_id: str | None = None
    latest_run_id: str | None = None

    def __post_init__(self) -> None:
        if self.outcome not in OUTCOMES:
            raise DispatchError(f"unknown result outcome {self.outcome!r}")

    def to_dict(self) -> dict:
        return {
            "action": self.action,
            "task": self.task_id,
            "project": self.project,
            "outcome": self.outcome,
            "reason": self.reason,
            "identity": list(self.identity),
            "revision": self.revision,
            "attempt": self.attempt,
            "threadId": self.thread_id,
            "latestRunId": self.latest_run_id,
        }


@dataclass(frozen=True)
class TickReport:
    mode: str
    plan: PlanReport
    results: tuple[Result, ...] = ()

    def to_dict(self) -> dict:
        return {
            "mode": self.mode,
            "plan": self.plan.to_dict(),
            "results": [result.to_dict() for result in self.results],
        }


@dataclass(frozen=True)
class Finding:
    task_id: str
    project: str
    state: str
    action: str
    reason: str
    identity: tuple
    thread_id: str | None = None
    latest_run_id: str | None = None

    def to_dict(self) -> dict:
        return {
            "task": self.task_id,
            "project": self.project,
            "state": self.state,
            "action": self.action,
            "reason": self.reason,
            "identity": list(self.identity),
            "threadId": self.thread_id,
            "latestRunId": self.latest_run_id,
        }


@dataclass(frozen=True)
class ReconcileReport:
    applied: bool
    findings: tuple[Finding, ...] = ()

    def needs_human(self) -> tuple[Finding, ...]:
        return tuple(item for item in self.findings if item.action == "escalate")

    def to_dict(self) -> dict:
        return {
            "applied": self.applied,
            "findings": [finding.to_dict() for finding in self.findings],
        }


# --------------------------------------------------------------------------
# dispatcher


class Dispatcher:
    """Coordinator over one authoritative store and one T3 adapter.

    ``tick`` and ``reconcile`` are dry runs by default. Nothing here acquires
    the writer slot until ``tick(apply=True)``; nothing starts a thread until
    an opt-in, allowlisted, Pi-pinned action reaches the adapter.
    """

    def __init__(
        self,
        store: Store,
        *,
        owner: str,
        project: str | None = None,
        state_dir: Path | str | None = None,
        journal: IntentJournal | None = None,
        adapter: T3Adapter | None = None,
        allowed_projects: Iterable[Path | str] | None = None,
        project_paths: Mapping[str, Path | str] | None = None,
        clock=None,
        policy: recovery.Policy | None = None,
        evidence_root: Path | str | None = None,
        max_actions: int = 5,
    ):
        if not isinstance(store, Store):
            raise Blocked("store must be an slp.store.Store")
        self.store = store
        self.owner = _actor(owner)
        self.project = project
        self.journal = journal or IntentJournal(state_dir)
        self.adapter = adapter or T3Adapter()
        self.allowed_projects = tuple(
            Path(path) for path in (allowed_projects or t3.ALLOWED_PROJECTS)
        )
        self.project_paths = {
            str(key): Path(value) for key, value in (project_paths or {}).items()
        }
        self.clock = clock or _now
        self.policy = policy or recovery.Policy()
        if not isinstance(self.policy, recovery.Policy):
            raise Blocked("policy must be a recovery.Policy")
        self.evidence_root = Path(evidence_root) if evidence_root else None
        if isinstance(max_actions, bool) or not isinstance(max_actions, int):
            raise Blocked("max_actions must be an integer")
        if not 1 <= max_actions <= 50:
            raise Blocked("max_actions must be between 1 and 50")
        self.max_actions = max_actions

    # -- read-only planning ---------------------------------------------

    def now(self) -> datetime:
        moment = self.clock()
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise Blocked("clock must return a timezone-aware datetime")
        return moment

    def snapshot(self) -> scheduler.Snapshot:
        try:
            return scheduler.snapshot_from_store(self.store, project=self.project)
        except scheduler.InvalidSnapshot as exc:
            raise Blocked(f"the store snapshot is not dispatchable: {exc}") from exc

    def plan(
        self,
        observations: Mapping[str, recovery.Observation] | None = None,
    ) -> PlanReport:
        """Decide what to do next. Pure with respect to store and journal.

        No claim, no journal write, no adapter call. In-flight tasks are only
        decided when the caller supplies an authoritative observation for
        them; otherwise the plan asks for an observation instead of guessing.
        """
        state = self.journal.load()
        active = state.active()
        active_tasks = {(entry["project"], entry["task"]) for entry in active}
        snapshot = self.snapshot()
        try:
            decision_plan = scheduler.plan(snapshot)
        except scheduler.InvalidSnapshot as exc:
            raise Blocked(f"the scheduler rejected the snapshot: {exc}") from exc
        observations = observations or {}
        if not isinstance(observations, Mapping):
            raise Blocked("observations must be a mapping keyed by task id")
        for task_id, observation in observations.items():
            if not isinstance(observation, recovery.Observation):
                raise Blocked("observations must be recovery.Observation values")
            if task_id not in snapshot:
                raise Blocked(f"observation for unknown task {task_id!r}")
            node = snapshot[task_id]
            if observation.identity() != node.identity:
                raise Blocked(
                    f"observation identity does not match the store for {task_id}"
                )

        actions: list[Action] = []
        decisions: dict[str, recovery.Decision] = {}
        now = self.now()

        for entry in active:
            identity = (
                entry["project"],
                entry["task"],
                entry["revision"],
                entry["attempt"],
                entry["thread_id"],
                entry["latest_run_id"],
                entry["build"],
            )
            if entry["state"] == "deferred":
                not_before = _parse_moment(entry["not_before"], "not_before")
                ready = now >= not_before
                actions.append(
                    Action(
                        kind="retry",
                        reason="retry_ready" if ready else "retry_deferred",
                        task_id=entry["task"],
                        project=entry["project"],
                        identity=identity,
                        detail={
                            "intent_state": entry["state"],
                            "not_before": entry["not_before"],
                            "retry_index": state.ledger(
                                entry["project"], entry["task"]
                            ).retries_used
                            if state.ledger(entry["project"], entry["task"])
                            else None,
                        },
                    )
                )
            else:
                actions.append(
                    Action(
                        kind="escalate",
                        reason="reconcile_required",
                        task_id=entry["task"],
                        project=entry["project"],
                        identity=identity,
                        detail={"intent_state": entry["state"]},
                    )
                )

        for selection in decision_plan.selections:
            if (selection.identity[0], selection.task) in active_tasks:
                continue
            node = snapshot[selection.task]
            base = Action(
                kind="escalate",
                reason="project_unmapped",
                task_id=node.id,
                project=node.project,
                identity=selection.identity,
            )
            try:
                task = self.store.get(node.id)
                assignment = self._assignment(
                    task, selection.identity[2], selection.identity[3]
                )
                actions.append(
                    Action(
                        kind="claim",
                        reason="ready",
                        task_id=node.id,
                        project=node.project,
                        identity=selection.identity,
                        assignment=assignment.request(),
                        argv=tuple(t3.start_argv(assignment)),
                        detail={"slot": list(selection.slot)},
                    )
                )
            except (Blocked, t3.SlpError) as exc:
                actions.append(
                    Action(
                        kind=base.kind,
                        reason=getattr(exc, "kind", None)
                        or getattr(exc, "code", "project_rejected"),
                        task_id=base.task_id,
                        project=base.project,
                        identity=base.identity,
                        detail={"error": str(exc)[:MAX_DETAIL_TEXT]},
                    )
                )
            except StoreError as exc:
                actions.append(
                    Action(
                        kind="escalate",
                        reason="task_unreadable",
                        task_id=node.id,
                        project=node.project,
                        identity=selection.identity,
                        detail={"error": str(exc)[:MAX_DETAIL_TEXT]},
                    )
                )

        for node in sorted(snapshot.nodes, key=scheduler.stable_key):
            if node.state not in ("IMPLEMENTING", "VERIFYING"):
                continue
            if (node.project, node.id) in active_tasks:
                continue
            if node.id in observations:
                observation = observations[node.id]
                ledger = state.ledger(node.project, node.id)
                try:
                    decision = recovery.decide(
                        observation,
                        now=now,
                        policy=self.policy,
                        ledger=ledger,
                    )
                except recovery.InvalidRecovery as exc:
                    raise Blocked(
                        f"recovery cannot decide {node.id}: {exc}"
                    ) from exc
                decisions[node.id] = decision
                actions.append(
                    Action(
                        kind=decision.action,
                        reason=decision.reason,
                        task_id=node.id,
                        project=node.project,
                        identity=decision.identity,
                        detail={
                            "bucket": decision.bucket,
                            "trigger": decision.trigger,
                            "notes": list(decision.notes),
                        },
                    )
                )
            else:
                actions.append(
                    Action(
                        kind="observe",
                        reason="unobserved",
                        task_id=node.id,
                        project=node.project,
                        identity=node.identity,
                    )
                )

        for node in sorted(snapshot.nodes, key=scheduler.stable_key):
            if node.state != "REVIEWING":
                continue
            if (node.project, node.id) in active_tasks:
                continue
            actions.append(
                Action(
                    kind="review",
                    reason="independent_review_required",
                    task_id=node.id,
                    project=node.project,
                    identity=node.identity,
                )
            )

        skipped = tuple(
            {
                "task": rejection.task,
                "reason": rejection.code,
                "detail": list(rejection.related),
            }
            for rejection in decision_plan.skipped
        )
        return PlanReport(
            actions=tuple(actions),
            skipped=skipped,
            busy_slots=tuple(
                (slot.project, slot.scope, slot.tasks)
                for slot in decision_plan.busy_slots
            ),
            cycles=decision_plan.cycles,
            unknown_dependencies=decision_plan.unknown_dependencies,
            stale_acceptances=tuple(
                (item.task, item.reasons) for item in decision_plan.stale_acceptances
            ),
            decisions=decisions,
        )

    # -- execution -------------------------------------------------------

    def tick(
        self,
        *,
        apply: bool = False,
        observations: Mapping[str, recovery.Observation] | None = None,
    ) -> TickReport:
        """Plan and, only with ``apply=True``, claim/retry and start."""
        plan = self.plan(observations=observations)
        if not apply:
            return TickReport(mode="dry-run", plan=plan)
        self._require_execute()
        state = self.journal.load()
        blocking = tuple(
            entry for entry in state.active() if entry["state"] != "deferred"
        )
        if blocking:
            entry = blocking[0]
            raise ReconcileRequired(
                f"{entry['project']}/{entry['task']} has an unfinished "
                f"{entry['state']} intent; run reconcile first"
            )

        results: list[Result] = []
        started = 0
        now = self.now()
        observations = observations or {}

        # 1. Deferred retries are resumed from their own durable record, never
        #    re-derived from a fresh decision. A fresh failed observation is
        #    still required: the failed run may have recovered in the meantime.
        for action in plan.actions:
            if action.kind != "retry":
                continue
            entry = self.journal.load().latest().get(
                _key(
                    action.identity[0],
                    action.identity[1],
                    action.identity[2],
                    action.identity[3],
                )
            )
            if entry is None or entry["state"] != "deferred":
                continue
            results.append(
                self._start_deferred_retry(
                    entry, now=now, observation=observations.get(action.task_id)
                )
            )
            started += 1
            if started >= self.max_actions:
                break

        if started < self.max_actions:
            for action in plan.actions:
                if started >= self.max_actions:
                    break
                if action.kind == "claim":
                    results.append(self._claim_and_start(action))
                    started += 1
                elif action.kind == "retry":
                    decision = plan.decisions.get(action.task_id)
                    if decision is None:
                        continue
                    results.append(
                        self._record_retry(
                            decision,
                            now=now,
                            observation=observations.get(action.task_id),
                        )
                    )
                else:
                    results.append(
                        Result(
                            action=action.kind,
                            task_id=action.task_id,
                            project=action.project,
                            outcome="noted",
                            reason=action.reason,
                            identity=action.identity,
                        )
                    )
        return TickReport(mode="execute", plan=plan, results=tuple(results))

    def _record_retry(
        self,
        decision: recovery.Decision,
        *,
        now: datetime,
        observation: recovery.Observation | None = None,
    ) -> Result:
        if not decision.is_retry() or decision.retry is None:
            raise Blocked("record_retry requires a retry decision")
        ledger = self.journal.load().ledger(
            decision.identity[0], decision.identity[1]
        ) or recovery.Ledger(
            task_id=decision.identity[1], project=decision.identity[0]
        )
        try:
            updated = ledger.after(decision)
            entry = self.journal.record_retry(decision, updated)
        except recovery.InvalidRecovery as exc:
            raise Blocked(f"cannot record retry: {exc}") from exc
        if decision.retry_allowed(now):
            return self._start_deferred_retry(
                entry, now=now, observation=observation
            )
        return Result(
            action="retry",
            task_id=decision.identity[1],
            project=decision.identity[0],
            outcome="deferred",
            reason=decision.reason,
            identity=decision.identity,
            revision=decision.identity[2],
            attempt=decision.identity[3],
            thread_id=entry["thread_id"],
            latest_run_id=entry["latest_run_id"],
        )

    def _claim_and_start(self, action: Action) -> Result:
        task = self.store.get(action.task_id)
        if (task.project, task.id) != (action.project, action.task_id):
            raise Blocked("planned claim identity does not match the store")
        if (task.revision, task.attempt) != action.identity[2:4]:
            raise Blocked("planned claim revision is stale; re-plan before acting")
        intent = self.journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=self.now(),
            thread_id=task.thread_id,
            latest_run_id=task.latest_run_id,
            build=task.build,
        )
        try:
            claimed = self.store.claim(
                task.id, self.owner, expected_revision=task.revision
            )
        except (StaleRevision, Conflict, DependencyError) as exc:
            self.journal.update_intent(
                intent["key"],
                state="rejected",
                at=self.now(),
                reason=getattr(exc, "code", "claim_rejected"),
            )
            return Result(
                action="claim",
                task_id=task.id,
                project=task.project,
                outcome="rejected",
                reason=getattr(exc, "code", "claim_rejected"),
                identity=action.identity,
            )
        except TaskNotFound:
            self.journal.update_intent(
                intent["key"], state="rejected", at=self.now(), reason="task_not_found"
            )
            return Result(
                action="claim",
                task_id=task.id,
                project=task.project,
                outcome="rejected",
                reason="task_not_found",
                identity=action.identity,
            )
        return self._start(claimed, intent, new_run=False)

    def _start_deferred_retry(
        self,
        entry: dict,
        *,
        now: datetime,
        observation: recovery.Observation | None = None,
    ) -> Result:
        not_before = _parse_moment(entry["not_before"], "not_before")
        identity = (
            entry["project"],
            entry["task"],
            entry["revision"],
            entry["attempt"],
            entry["thread_id"],
            entry["latest_run_id"],
            entry["build"],
        )
        if now < not_before:
            return Result(
                action="retry",
                task_id=entry["task"],
                project=entry["project"],
                outcome="deferred",
                reason="retry_deferred",
                identity=identity,
                thread_id=entry["thread_id"],
                latest_run_id=entry["latest_run_id"],
            )
        if observation is None:
            return Result(
                action="retry",
                task_id=entry["task"],
                project=entry["project"],
                outcome="deferred",
                reason="retry_unobserved",
                identity=identity,
                thread_id=entry["thread_id"],
                latest_run_id=entry["latest_run_id"],
            )
        if not isinstance(observation, recovery.Observation):
            raise Blocked("a deferred retry needs an authoritative observation")
        if (observation.project, observation.task_id) != (
            entry["project"],
            entry["task"],
        ):
            raise Blocked("the retry observation belongs to another task")
        try:
            task = self.store.get(entry["task"])
        except TaskNotFound:
            self.journal.update_intent(
                entry["key"], state="escalated", at=now, reason="task_not_found"
            )
            return Result(
                action="retry",
                task_id=entry["task"],
                project=entry["project"],
                outcome="blocked",
                reason="task_not_found",
                identity=identity,
            )
        if task.project != entry["project"]:
            raise Blocked("retry intent belongs to another project")
        expected_identity = (
            task.project,
            task.id,
            task.revision,
            task.attempt,
            task.thread_id,
            task.latest_run_id,
            task.build,
        )
        if observation.identity() != expected_identity:
            raise Blocked("the retry observation does not match the store")
        if (task.thread_id, task.latest_run_id) != (
            entry["thread_id"],
            entry["latest_run_id"],
        ):
            self.journal.update_intent(
                entry["key"],
                state="escalated",
                at=now,
                reason="retry_identity_changed",
            )
            return Result(
                action="retry",
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="retry_identity_changed",
                identity=identity,
            )
        if (
            observation.thread_status != "failed"
            or observation.latest_run_id != entry["latest_run_id"]
        ):
            self.journal.update_intent(
                entry["key"],
                state="escalated",
                at=now,
                reason="retry_not_failed",
            )
            return Result(
                action="retry",
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="retry_not_failed",
                identity=identity,
            )
        if (
            observation.failure is None
            or not observation.failure.confirmed
            or observation.failure.kind != "transient"
        ):
            self.journal.update_intent(
                entry["key"],
                state="escalated",
                at=now,
                reason="retry_not_confirmed",
            )
            return Result(
                action="retry",
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="retry_not_confirmed",
                identity=identity,
            )
        if observation.sensitive:
            self.journal.update_intent(
                entry["key"],
                state="escalated",
                at=now,
                reason="sensitive_task",
            )
            return Result(
                action="retry",
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="sensitive_task",
                identity=identity,
            )
        ledger = self.journal.load().ledger(task.project, task.id)
        if (
            ledger is None
            or entry["latest_run_id"] not in ledger.retried_runs
            or ledger.retries_used > recovery.HARD_MAX_RETRIES
        ):
            self.journal.update_intent(
                entry["key"], state="escalated", at=now, reason="retry_ledger_missing"
            )
            return Result(
                action="retry",
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="retry_ledger_missing",
                identity=identity,
            )
        return self._start(task, entry, new_run=True)

    def _start(self, task: Task, intent: dict, *, new_run: bool) -> Result:
        key = intent["key"]
        try:
            assignment = self._assignment(task, task.revision, task.attempt)
            self._require_pi(assignment)
            prepared = self.store.prepare_assignment(
                task.id,
                expected_revision=task.revision,
                actor=self.owner,
                note="dispatch retry" if new_run else "dispatch claim",
            )
        except DuplicateAssignment as exc:
            self.journal.update_intent(
                key, state="ambiguous", at=self.now(), reason="duplicate_assignment"
            )
            return Result(
                action=intent["action"],
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="duplicate_assignment",
                identity=_intent_identity(intent),
            )
        except (StaleRevision, Conflict, StoreError) as exc:
            self.journal.update_intent(
                key,
                state="failed",
                at=self.now(),
                reason=getattr(exc, "code", "assignment_rejected"),
            )
            return Result(
                action=intent["action"],
                task_id=task.id,
                project=task.project,
                outcome="rejected",
                reason=getattr(exc, "code", "assignment_rejected"),
                identity=_intent_identity(intent),
            )
        assignment = self._assignment(task, prepared.revision, prepared.attempt)
        self.journal.update_intent(
            key,
            state="prepared",
            at=self.now(),
            request_sha256=assignment.sha256(),
            assignment_revision=prepared.revision,
            assignment_attempt=prepared.attempt,
        )
        self.journal.update_intent(key, state="starting", at=self.now())
        try:
            started = self.adapter.start(assignment, execute=True)
        except t3.SlpError as exc:
            if exc.kind in ("ambiguous", "timeout", "unconfirmed"):
                self.journal.update_intent(
                    key,
                    state="ambiguous",
                    at=self.now(),
                    reason=exc.kind[:MAX_REASON],
                    thread_id=None,
                    latest_run_id=None,
                )
                return Result(
                    action=intent["action"],
                    task_id=task.id,
                    project=task.project,
                    outcome="blocked",
                    reason=exc.kind,
                    identity=_intent_identity(intent),
                    revision=prepared.revision,
                    attempt=prepared.attempt,
                )
            with contextlib.suppress(StoreError):
                self.store.mark_assignment_unknown(
                    task.id,
                    revision=prepared.revision,
                    attempt=prepared.attempt,
                    note=f"dispatch start failed: {exc.kind}",
                    actor=self.owner,
                )
            self.journal.update_intent(
                key,
                state="failed",
                at=self.now(),
                reason=exc.kind[:MAX_REASON],
                thread_id=None,
                latest_run_id=None,
            )
            return Result(
                action=intent["action"],
                task_id=task.id,
                project=task.project,
                outcome="rejected",
                reason=exc.kind,
                identity=_intent_identity(intent),
                revision=prepared.revision,
                attempt=prepared.attempt,
            )
        try:
            thread_id = t3.validate_thread_id(started.get("threadId"))
            latest_run_id = _text(started.get("latestRunId"), "run id")
            if started.get("mode") != "execute":
                raise Blocked("adapter did not confirm execute mode")
            if started.get("project") not in (None, str(assignment.project)):
                raise Blocked("adapter returned another project")
        except (Blocked, t3.SlpError) as exc:
            self.journal.update_intent(
                key,
                state="ambiguous",
                at=self.now(),
                reason="unconfirmed_start",
                thread_id=None,
                latest_run_id=None,
            )
            return Result(
                action=intent["action"],
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="unconfirmed_start",
                identity=_intent_identity(intent),
                revision=prepared.revision,
                attempt=prepared.attempt,
            )
        self.journal.update_intent(
            key,
            state="started",
            at=self.now(),
            thread_id=thread_id,
            latest_run_id=latest_run_id,
        )
        try:
            self.store.bind_run(
                task.id,
                revision=prepared.revision,
                attempt=prepared.attempt,
                thread_id=thread_id,
                latest_run_id=latest_run_id,
                actor=self.owner,
            )
        except StoreError as exc:
            # The thread exists. Leave the non-terminal "started" intent so
            # the next tick refuses new work until reconcile binds or escalates.
            self.journal.update_intent(
                key,
                state="started",
                at=self.now(),
                reason="bind_failed",
                thread_id=thread_id,
                latest_run_id=latest_run_id,
            )
            return Result(
                action=intent["action"],
                task_id=task.id,
                project=task.project,
                outcome="blocked",
                reason="bind_failed",
                identity=_intent_identity(intent),
                revision=prepared.revision,
                attempt=prepared.attempt,
                thread_id=thread_id,
                latest_run_id=latest_run_id,
            )
        self.journal.update_intent(
            key,
            state="bound",
            at=self.now(),
            thread_id=thread_id,
            latest_run_id=latest_run_id,
        )
        return Result(
            action=intent["action"],
            task_id=task.id,
            project=task.project,
            outcome="started",
            reason="started",
            identity=_intent_identity(intent),
            revision=prepared.revision,
            attempt=prepared.attempt,
            thread_id=thread_id,
            latest_run_id=latest_run_id,
        )

    # -- crash reconciliation -------------------------------------------

    def reconcile(self, *, apply: bool = False, verify: bool = False) -> ReconcileReport:
        """Resolve interrupted intents without ever starting another run.

        A dry run with ``verify=False`` performs no adapter call. ``verify``
        allows the read-only adapter reconcile for an accurate proposal;
        ``apply`` additionally performs the safe store transition (bind a
        proven run, fail a proven-absent assignment, mark an unobservable one
        unknown). ``apply`` never starts, sends or prepares anything.
        """
        if apply:
            self._require_execute()
            verify = True
        state = self.journal.load()
        findings: list[Finding] = []
        handled: set[tuple[str, str]] = set()
        now = self.now()

        for entry in state.active():
            task_id = entry["task"]
            project = entry["project"]
            handled.add((project, task_id))
            try:
                task = self.store.get(task_id)
            except TaskNotFound:
                findings.append(
                    _finding(entry, action="escalate", reason="task_not_found")
                )
                if apply:
                    self.journal.update_intent(
                        entry["key"],
                        state="escalated",
                        at=now,
                        reason="task_not_found",
                    )
                continue
            if task.project != project:
                findings.append(
                    _finding(entry, action="escalate", reason="project_mismatch")
                )
                if apply:
                    self.journal.update_intent(
                        entry["key"],
                        state="escalated",
                        at=now,
                        reason="project_mismatch",
                    )
                continue
            assignments = self.store.assignments(task_id)
            pending = [
                item for item in assignments if item.state in ("pending", "unknown")
            ]
            if len(pending) > 1:
                findings.append(
                    _finding(entry, action="escalate", reason="multiple_assignments")
                )
                if apply:
                    self.journal.update_intent(
                        entry["key"],
                        state="ambiguous",
                        at=now,
                        reason="multiple_assignments",
                    )
                continue
            if entry["state"] == "deferred":
                if pending:
                    finding = self._reconcile_pending(
                        entry, task, pending[0], verify=verify, apply=apply, now=now
                    )
                elif (task.thread_id, task.latest_run_id) != (
                    entry["thread_id"],
                    entry["latest_run_id"],
                ):
                    finding = _finding(
                        entry, action="escalate", reason="retry_identity_changed"
                    )
                    if apply:
                        self.journal.update_intent(
                            entry["key"],
                            state="escalated",
                            at=now,
                            reason="retry_identity_changed",
                        )
                elif now < _parse_moment(entry["not_before"], "not_before"):
                    finding = _finding(entry, action="noted", reason="retry_deferred")
                else:
                    finding = _finding(entry, action="noted", reason="ready_to_retry")
                findings.append(finding)
                continue

            confirmed = [item for item in assignments if item.state == "confirmed"]
            def matches_intent(item) -> bool:
                if entry["assignment_revision"] is not None and (
                    item.revision,
                    item.attempt,
                ) != (
                    entry["assignment_revision"],
                    entry["assignment_attempt"],
                ):
                    return False
                if entry["thread_id"] is not None and (
                    item.thread_id,
                    item.latest_run_id,
                ) != (entry["thread_id"], entry["latest_run_id"]):
                    return False
                return True

            bound_for_intent = [item for item in confirmed if matches_intent(item)]
            if (
                bound_for_intent
                and task.thread_id
                and task.latest_run_id
                and any(
                    (item.thread_id, item.latest_run_id)
                    == (task.thread_id, task.latest_run_id)
                    for item in bound_for_intent
                )
            ):
                # A crash after bind_run but before the journal update.
                if entry["state"] in ("started", "ambiguous"):
                    if apply:
                        self.journal.update_intent(
                            entry["key"],
                            state="bound",
                            at=now,
                            thread_id=task.thread_id,
                            latest_run_id=task.latest_run_id,
                            reason="already_bound",
                        )
                    findings.append(
                        _finding(
                            entry,
                            action="bound",
                            reason="already_bound",
                            thread_id=task.thread_id,
                            latest_run_id=task.latest_run_id,
                        )
                    )
                else:
                    findings.append(
                        _finding(entry, action="escalate", reason="already_bound")
                    )
                continue
            if confirmed and not pending:
                findings.append(
                    _finding(entry, action="escalate", reason="binding_mismatch")
                )
                if apply:
                    self.journal.update_intent(
                        entry["key"], state="escalated", at=now, reason="binding_mismatch"
                    )
                continue

            if entry["state"] == "claiming" and not pending:
                findings.append(
                    _finding(
                        entry, action="escalate", reason="claimed_without_assignment"
                    )
                )
                if apply:
                    self.journal.update_intent(
                        entry["key"],
                        state="escalated",
                        at=now,
                        reason="claimed_without_assignment",
                    )
                continue

            if not pending:
                reason = (
                    "binding_missing"
                    if entry["state"] == "started"
                    else "assignment_missing"
                )
                findings.append(_finding(entry, action="escalate", reason=reason))
                if apply:
                    self.journal.update_intent(
                        entry["key"], state="escalated", at=now, reason=reason
                    )
                continue

            finding = self._reconcile_pending(
                entry, task, pending[0], verify=verify, apply=apply, now=now
            )
            findings.append(finding)

        # Orphan assignments from an older/ambiguous flow are never started.
        for task in self.store.list_tasks(project=self.project):
            if (task.project, task.id) in handled:
                continue
            for assignment in self.store.assignments(task.id):
                if assignment.state not in ("pending", "unknown"):
                    continue
                findings.append(
                    Finding(
                        task_id=task.id,
                        project=task.project,
                        state=f"assignment_{assignment.state}",
                        action="escalate",
                        reason="orphan_assignment",
                        identity=(
                            task.project,
                            task.id,
                            assignment.revision,
                            assignment.attempt,
                            assignment.thread_id,
                            assignment.latest_run_id,
                            task.build,
                        ),
                        thread_id=assignment.thread_id,
                        latest_run_id=assignment.latest_run_id,
                    )
                )
                if apply and assignment.state == "pending":
                    with contextlib.suppress(StoreError):
                        self.store.mark_assignment_unknown(
                            task.id,
                            revision=assignment.revision,
                            attempt=assignment.attempt,
                            note="dispatch reconcile: orphan assignment",
                            actor=self.owner,
                        )
                break
        return ReconcileReport(applied=apply, findings=tuple(findings))

    def _reconcile_pending(
        self,
        entry: dict,
        task: Task,
        assignment,
        *,
        verify: bool,
        apply: bool,
        now: datetime,
    ) -> Finding:
        if entry["assignment_revision"] is None:
            expected_note = "dispatch retry" if entry["action"] == "retry" else "dispatch claim"
            if assignment.note != expected_note:
                if apply:
                    self.journal.update_intent(
                        entry["key"],
                        state="escalated",
                        at=now,
                        reason="unclaimed_assignment",
                    )
                return _finding(
                    entry, action="escalate", reason="unclaimed_assignment"
                )
        # A crash after the adapter confirmed the start but before bind_run.
        if (
            entry["state"] in ("started", "ambiguous")
            and entry["thread_id"]
            and entry["latest_run_id"]
            and task.thread_id is None
            and task.latest_run_id is None
        ):
            if (
                entry["assignment_revision"] is not None
                and (
                    entry["assignment_revision"],
                    entry["assignment_attempt"],
                )
                != (assignment.revision, assignment.attempt)
            ):
                return self._escalate_binding(entry, "assignment_identity_mismatch", apply, now)
            if not apply:
                return _finding(entry, action="bind", reason="start_confirmed")
            try:
                self._confirm_run(
                    task, assignment, entry["thread_id"], entry["latest_run_id"]
                )
            except StoreError as exc:
                return self._escalate_binding(
                    entry, getattr(exc, "code", "bind_failed"), apply, now
                )
            self.journal.update_intent(
                entry["key"],
                state="bound",
                at=now,
                thread_id=entry["thread_id"],
                latest_run_id=entry["latest_run_id"],
            )
            return _finding(entry, action="bound", reason="start_confirmed")

        if assignment.state == "unknown" and not verify:
            return _finding(entry, action="escalate", reason="unknown_assignment")

        if not verify:
            return _finding(entry, action="escalate", reason="unverified_assignment")

        try:
            request = self._assignment(
                task, assignment.revision, assignment.attempt
            )
            report = self.adapter.reconcile(request, apply=False)
        except (Blocked, t3.SlpError, StoreError) as exc:
            if apply:
                with contextlib.suppress(StoreError):
                    if assignment.state == "pending":
                        self.store.mark_assignment_unknown(
                            task.id,
                            revision=assignment.revision,
                            attempt=assignment.attempt,
                            note=f"dispatch reconcile unverified: {exc}",
                            actor=self.owner,
                        )
                self.journal.update_intent(
                    entry["key"],
                    state="ambiguous",
                    at=now,
                    reason="reconcile_unverified",
                )
            return _finding(entry, action="escalate", reason="reconcile_unverified")

        result = report.get("result") if isinstance(report, Mapping) else None
        if result == "found":
            try:
                thread_id = t3.validate_thread_id(report.get("threadId"))
                latest_run_id = _text(report.get("latestRunId"), "run id")
            except (Blocked, t3.SlpError):
                return self._escalate_binding(entry, "matching_run_invalid", apply, now)
            if not apply:
                return _finding(
                    entry,
                    action="bind",
                    reason="reconcile_found",
                    thread_id=thread_id,
                    latest_run_id=latest_run_id,
                )
            try:
                self._confirm_run(task, assignment, thread_id, latest_run_id)
            except StoreError as exc:
                return self._escalate_binding(
                    entry, getattr(exc, "code", "bind_failed"), apply, now
                )
            self.journal.update_intent(
                entry["key"],
                state="bound",
                at=now,
                thread_id=thread_id,
                latest_run_id=latest_run_id,
            )
            return _finding(
                entry,
                action="bound",
                reason="reconcile_found",
                thread_id=thread_id,
                latest_run_id=latest_run_id,
            )
        if result == "absent":
            if not apply:
                return _finding(entry, action="abandon", reason="reconcile_absent")
            try:
                if assignment.state == "pending":
                    self.store.mark_assignment_unknown(
                        task.id,
                        revision=assignment.revision,
                        attempt=assignment.attempt,
                        note="dispatch reconcile: no matching thread",
                        actor=self.owner,
                    )
                self.store.resolve_assignment(
                    task.id,
                    revision=assignment.revision,
                    attempt=assignment.attempt,
                    outcome="failed",
                    actor=self.owner,
                    note="dispatch reconcile: no matching thread",
                )
            except StoreError as exc:
                return self._escalate_binding(
                    entry, getattr(exc, "code", "resolve_failed"), apply, now
                )
            self.journal.update_intent(
                entry["key"], state="abandoned", at=now, reason="reconcile_absent"
            )
            return _finding(entry, action="abandon", reason="reconcile_absent")

        if apply:
            with contextlib.suppress(StoreError):
                if assignment.state == "pending":
                    self.store.mark_assignment_unknown(
                        task.id,
                        revision=assignment.revision,
                        attempt=assignment.attempt,
                        note="dispatch reconcile: ambiguous result",
                        actor=self.owner,
                    )
            self.journal.update_intent(
                entry["key"], state="ambiguous", at=now, reason="ambiguous_reconcile"
            )
        return _finding(entry, action="escalate", reason="ambiguous_reconcile")

    def _confirm_run(
        self, task: Task, assignment, thread_id: str, latest_run_id: str
    ) -> None:
        """Bind a pending assignment or confirm an explicitly unknown one."""
        if assignment.state == "unknown":
            self.store.resolve_assignment(
                task.id,
                revision=assignment.revision,
                attempt=assignment.attempt,
                outcome="confirmed",
                actor=self.owner,
                thread_id=thread_id,
                latest_run_id=latest_run_id,
                note="dispatch reconcile: confirmed from adapter",
            )
            return
        self.store.bind_run(
            task.id,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=thread_id,
            latest_run_id=latest_run_id,
            actor=self.owner,
        )

    def _escalate_binding(
        self, entry: dict, reason: str, apply: bool, now: datetime
    ) -> Finding:
        if apply:
            self.journal.update_intent(
                entry["key"], state="escalated", at=now, reason=reason[:MAX_REASON]
            )
        return _finding(entry, action="escalate", reason=reason)

    # -- independent review (never applied) -----------------------------

    def review(
        self,
        task_id: str,
        *,
        observed: Mapping,
        review: Mapping | None,
        writers: Iterable[str] | None,
        evidence_root: Path | str | None = None,
    ) -> acceptance.Report:
        """Evaluate the acceptance gate for the current store identity.

        The gate is advisory here: this method never calls ``Store.accept``
        and never emits ``DONE``. The caller remains responsible for the
        explicit transition after independent review.
        """
        snapshot = self.store.snapshot(task_id)
        core = snapshot["task"]
        try:
            expected = acceptance.Identity(
                core["project"],
                core["id"],
                core["revision"],
                core["attempt"],
                core["thread_id"],
                core["latest_run_id"],
                core["build"],
            )
        except acceptance.GateError as exc:
            raise Blocked(f"cannot build the acceptance identity: {exc}") from exc
        root = evidence_root or self.evidence_root
        if root is None:
            raise Blocked("evidence_root is required for the acceptance gate")
        try:
            report = acceptance.evaluate(
                expected,
                task=snapshot,
                observed=observed,
                review=review,
                writers=writers,
                evidence_root=root,
            )
        except acceptance.GateError as exc:
            raise Blocked(f"acceptance gate rejected the bundle: {exc}") from exc
        if report.recommended_state == "DONE":
            raise Blocked("the acceptance gate must never recommend DONE")
        return report

    # -- gates -----------------------------------------------------------

    def _require_execute(self) -> None:
        if not t3.pilot_enabled():
            raise OptInRequired(
                "live dispatch needs SLP_T3_PILOT=1 and an explicit apply call"
            )

    def _resolve_project(self, project: str) -> Path:
        candidate = self.project_paths.get(project)
        if candidate is None and Path(project).is_absolute():
            candidate = Path(project)
        if candidate is None:
            raise ProjectRejected(
                f"project {project!r} is not mapped to an allowlisted path"
            )
        try:
            resolved = t3.resolve_project(candidate)
        except t3.SlpError as exc:
            raise ProjectRejected(str(exc)) from exc
        roots = {Path(os.path.realpath(path)) for path in self.allowed_projects}
        if resolved not in roots:
            raise ProjectRejected(
                f"project {project!r} is outside the dispatch allowlist"
            )
        return resolved

    def _assignment(self, task: Task, revision: int, attempt: int) -> t3.Assignment:
        root = self._resolve_project(task.project)
        checks = tuple(self.store.snapshot(task.id)["required_checks"])
        return t3.build_assignment(
            root,
            task.id,
            revision,
            attempt,
            task.scope,
            task.goal,
            checks=checks,
        )

    @staticmethod
    def _require_pi(assignment: t3.Assignment) -> None:
        argv = t3.start_argv(assignment)
        if "--provider" not in argv or "--model" not in argv:
            raise Blocked("the adapter argv does not pin provider and model")
        if argv[argv.index("--provider") + 1] != "pi":
            raise Blocked("only the Oracle Pi provider is allowed")
        if argv[argv.index("--model") + 1] != "default":
            raise Blocked("the Pi provider must use its default model")
        if "--local" not in argv:
            raise Blocked("the adapter must start locally")


def _intent_identity(entry: Mapping) -> tuple:
    return (
        entry["project"],
        entry["task"],
        entry["revision"],
        entry["attempt"],
        entry.get("thread_id"),
        entry.get("latest_run_id"),
        entry.get("build"),
    )


def _finding(
    entry: Mapping,
    *,
    action: str,
    reason: str,
    thread_id: str | None = None,
    latest_run_id: str | None = None,
) -> Finding:
    return Finding(
        task_id=entry["task"],
        project=entry["project"],
        state=entry["state"],
        action=action,
        reason=reason,
        identity=_intent_identity(entry),
        thread_id=thread_id or entry.get("thread_id"),
        latest_run_id=latest_run_id or entry.get("latest_run_id"),
    )


# --------------------------------------------------------------------------
# CLI (dry run by default)


def _parse_project_path(value: str) -> tuple[str, Path]:
    if "=" not in value:
        raise argparse.ArgumentTypeError("expected NAME=/absolute/path")
    name, path = value.split("=", 1)
    if not name.strip() or not path.strip():
        raise argparse.ArgumentTypeError("expected NAME=/absolute/path")
    return name.strip(), Path(path).expanduser()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slp/dispatch.py",
        description=(
            "SLP/2 dispatch coordinator (dry run by default; "
            "--execute needs SLP_T3_PILOT=1)"
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def common(target, *, execute=True, owner=False):
        target.add_argument("--store", required=True, help="existing SQLite path")
        target.add_argument("--project", default=None, help="store project filter")
        target.add_argument("--state-dir", default=None, help="test/ops journal dir")
        target.add_argument(
            "--project-path",
            action="append",
            default=[],
            type=_parse_project_path,
            metavar="NAME=PATH",
            help="map a store project key to an allowlisted path",
        )
        target.add_argument("--json", dest="json_out", action="store_true")
        if owner:
            target.add_argument("--owner", required=True)
        if execute:
            target.add_argument(
                "--execute",
                action="store_true",
                help="opt-in live action; dry run when omitted",
            )

    plan = sub.add_parser("plan", help="read-only ready/in-flight plan")
    common(plan, execute=False)
    plan.set_defaults(func=_cmd_plan)

    run = sub.add_parser("run", help="one dispatch cycle; dry run by default")
    common(run, owner=True)
    run.set_defaults(func=_cmd_run)

    rec = sub.add_parser("reconcile", help="propose (or apply) crash recovery only")
    common(rec, owner=True)
    rec.add_argument(
        "--verify",
        action="store_true",
        help="read-only adapter reconcile for a precise proposal",
    )
    rec.set_defaults(func=_cmd_reconcile)
    return parser


def _dispatcher(args) -> Dispatcher:
    store_path = Path(args.store)
    if not store_path.is_file():
        raise Blocked(f"store does not exist: {store_path}")
    store = Store(store_path)
    try:
        paths = dict(args.project_path or [])
        return Dispatcher(
            store,
            owner=getattr(args, "owner", None) or "dispatcher",
            project=args.project,
            state_dir=args.state_dir,
            project_paths=paths,
        )
    except Exception:
        store.close()
        raise


def _print(payload: Mapping, *, json_out: bool, render) -> None:
    if json_out:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        print(render(payload))


def _render_plan(payload: Mapping) -> str:
    actions = payload.get("actions") or []
    if not actions:
        return "dispatch plan: no action"
    lines = ["dispatch plan:"]
    for action in actions:
        lines.append(
            f"  {action['action']:<8} {action['project']}/{action['task']}  "
            f"{action['reason']}"
        )
    skipped = payload.get("skipped") or []
    for item in skipped:
        lines.append(f"  skipped  {item['task']}  {item['reason']}")
    return "\n".join(lines)


def _render_tick(payload: Mapping) -> str:
    results = payload.get("results") or []
    mode = payload.get("mode")
    if not results:
        return f"dispatch {mode}: no action"
    lines = [f"dispatch {mode}:"]
    for result in results:
        lines.append(
            f"  {result['outcome']:<9} {result['action']:<6} "
            f"{result['project']}/{result['task']}  {result['reason']}"
        )
    return "\n".join(lines)


def _render_reconcile(payload: Mapping) -> str:
    findings = payload.get("findings") or []
    mode = "applied" if payload.get("applied") else "dry-run"
    if not findings:
        return f"dispatch reconcile ({mode}): nothing to reconcile"
    lines = [f"dispatch reconcile ({mode}):"]
    for item in findings:
        lines.append(
            f"  {item['action']:<8} {item['project']}/{item['task']}  "
            f"{item['state']}  {item['reason']}"
        )
    return "\n".join(lines)


def _cmd_plan(args) -> int:
    dispatcher = _dispatcher(args)
    try:
        report = dispatcher.plan()
    finally:
        dispatcher.store.close()
    _print(report.to_dict(), json_out=args.json_out, render=_render_plan)
    return EXIT_OK


def _cmd_run(args) -> int:
    dispatcher = _dispatcher(args)
    try:
        report = dispatcher.tick(apply=args.execute)
    finally:
        dispatcher.store.close()
    _print(report.to_dict(), json_out=args.json_out, render=_render_tick)
    return EXIT_OK


def _cmd_reconcile(args) -> int:
    dispatcher = _dispatcher(args)
    try:
        report = dispatcher.reconcile(apply=args.execute, verify=args.verify)
    finally:
        dispatcher.store.close()
    _print(report.to_dict(), json_out=args.json_out, render=_render_reconcile)
    return EXIT_OK


def main(argv=None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    try:
        return int(args.func(args))
    except DispatchError as exc:
        print(f"error[{exc.code}]: {t3.scrub(exc, 500)}", file=sys.stderr)
        return exc.exit_code
    except t3.SlpError as exc:
        print(f"error[{exc.kind}]: {t3.scrub(exc, 500)}", file=sys.stderr)
        return exc.code
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
