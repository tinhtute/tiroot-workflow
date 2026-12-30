#!/usr/bin/env python3
"""SLP/2 recovery: stall detection plus bounded retry/escalation decisions.

Scope (plans/slp-v2/recovery.md): decide what to do about *one* task run that
looks unhealthy. This module only *decides*:

  * no store writes, no T3 calls, no subprocess, no network, no wall clock
  * no launch, dispatch, claim, accept or release: the caller (phase
    ``dispatch``) performs those steps through ``slp/store.py`` and the phase
    03 adapter after persisting this decision
  * the only clock is the ``now`` argument (tests and callers use
    :class:`FakeClock`); the only persistence is the immutable
    :class:`Ledger`, which the caller stores durably

The v1 identity tuple ``project, id, revision, attempt, thread_id,
latest_run_id, build`` and the v1 state vocabulary are reused verbatim; this
module never invents a new state machine and never proposes ``DONE``.

Decision table (first matching row wins)
----------------------------------------

=====================  =========================  ======================
Observation            Action                     Reason
=====================  =========================  ======================
state DONE/…           ``idle``                   ``task_terminal``
state BLOCKED/…        ``idle``                   ``task_hold``
never launched         ``idle``                   ``not_launched``
IMPLEMENTING w/o run   ``escalate``               ``unknown_launch``
thread completed       ``handoff``                ``completed``
waiting for input      ``escalate``               ``waiting_input``
launch pending/unknown ``escalate``               ``unknown_launch``
confirmed failure      ``retry``/``escalate``    ``transient_failure``,
                                                  ``sensitive_task``,
                                                  ``backoff``,
                                                  ``duplicate_retry``,
                                                  ``retries_exhausted``,
                                                  ``unconfirmed_failure``,
                                                  ``permanent_failure``
thread stopped         ``escalate``               ``stopped_run``
active, no progress ts ``escalate``               ``stall_unobserved``
active, fresh progress ``wait``                   ``progressing``
active, past threshold ``escalate``               ``stalled_run`` or
                                                  ``sensitive_task``
=====================  =========================  ======================

Hard rules derived from ``plans/slp/00-contract.md`` and ``docs/t3-v1.md``:

  * **one retry path only** - a confirmed *transient* run failure on a
    non-sensitive task. Everything else escalates.
  * **max two retries** (``HARD_MAX_RETRIES``) per task episode, enforced
    again in :class:`Policy`; a third failure escalates ``retries_exhausted``.
  * **bounded backoff** - delay ``base * factor ** (n-1)`` capped at
    ``backoff_max_seconds``; the caller records the intent and must not start
    before ``Decision.eligible_at``.
  * **never duplicate** - an unknown/pending launch, a running or waiting
    run, a stopped run and any sensitive task escalate instead of retrying;
    a run already present in ``Ledger.retried_runs`` is never retried twice;
    the module never emits a start/claim and never mints a thread or run id.
  * **stall detection is clock-injected** - ``stall_seconds`` defaults to the
    adapter's 1200 s window, and a missing progress timestamp escalates
    rather than guessing.

A retry is a *new run*: the store (``Store.prepare_assignment``) owns the new
revision/attempt/thread/run. :class:`RetryPlan` therefore carries the failed
identity and the backoff only. ``results/v2/recovery.md`` documents and tests
the exact caller sequence.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from .store import HOLD_STATES, STATES, TERMINAL_STATES

VERSION = 2

#: Action vocabulary. ``handoff`` means "completed, move on via the store";
#: it is never an acceptance and never ``DONE``.
ACTIONS = ("idle", "wait", "retry", "escalate", "handoff")

#: Launch bookkeeping: absent (never started), pending (durable intent
#: written, no CLI result), confirmed (thread bound), unknown (ambiguous).
LAUNCH_STATES = ("absent", "pending", "confirmed", "unknown")

#: Raw T3 thread statuses (see ``slp/t3.py``); buckets are derived here.
THREAD_STATUSES = ("queued", "starting", "running", "completed", "failed", "stopped")
ACTIVE_THREAD_STATUSES = ("queued", "starting", "running")

FAILURE_CLASSES = ("transient", "permanent")

#: Observation buckets, stable for tests and audit.
BUCKETS = (
    "not_launched",
    "completed",
    "waiting",
    "unknown_launch",
    "failed",
    "stopped",
    "unknown_progress",
    "running",
    "stalled",
)

#: Stable reason codes.
IDLE_NOT_LAUNCHED = "not_launched"
IDLE_TASK_TERMINAL = "task_terminal"
IDLE_TASK_HOLD = "task_hold"
WAIT_PROGRESSING = "progressing"
WAIT_BACKOFF = "backoff"
HANDOFF_COMPLETED = "completed"
RETRY_TRANSIENT = "transient_failure"
ESCALATE_SENSITIVE = "sensitive_task"
ESCALATE_STALLED = "stalled_run"
ESCALATE_STALL_UNOBSERVED = "stall_unobserved"
ESCALATE_WAITING = "waiting_input"
ESCALATE_UNKNOWN_LAUNCH = "unknown_launch"
ESCALATE_UNCONFIRMED = "unconfirmed_failure"
ESCALATE_PERMANENT = "permanent_failure"
ESCALATE_STOPPED = "stopped_run"
ESCALATE_EXHAUSTED = "retries_exhausted"
ESCALATE_DUPLICATE = "duplicate_retry"

REASONS = (
    IDLE_NOT_LAUNCHED,
    IDLE_TASK_TERMINAL,
    IDLE_TASK_HOLD,
    WAIT_PROGRESSING,
    WAIT_BACKOFF,
    HANDOFF_COMPLETED,
    RETRY_TRANSIENT,
    ESCALATE_SENSITIVE,
    ESCALATE_STALLED,
    ESCALATE_STALL_UNOBSERVED,
    ESCALATE_WAITING,
    ESCALATE_UNKNOWN_LAUNCH,
    ESCALATE_UNCONFIRMED,
    ESCALATE_PERMANENT,
    ESCALATE_STOPPED,
    ESCALATE_EXHAUSTED,
    ESCALATE_DUPLICATE,
)

#: What triggered the decision, independent of the reason code.
TRIGGERS = (
    "none",
    "completed",
    "waiting",
    "unknown_launch",
    "failure",
    "stopped",
    "stall",
    "progress",
    "backoff",
)

#: The contract bound: "bounded backoff max two retries". A policy may ask
#: for less, never for more.
HARD_MAX_RETRIES = 2

#: Identity tuple reused from the v1 contract.
Identity = tuple[str, str, int, int, str | None, str | None, str | None]

_MISSING = object()


class InvalidRecovery(ValueError):
    """A policy, observation, ledger or decision is malformed or stale."""


class InvalidPolicy(InvalidRecovery):
    """The retry/stall policy violates the contract bounds."""


class InvalidObservation(InvalidRecovery):
    """The run observation is contradictory, stale or from another task."""


class InvalidLedger(InvalidRecovery):
    """The recovery ledger is inconsistent with the observation or policy."""


class DuplicateRetry(InvalidLedger):
    """A retry was already recorded for this run; refusing a second one."""


# --------------------------------------------------------------------------
# validation helpers


def _text(value: object, field_name: str, *, optional: bool = False):
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise InvalidRecovery(f"{field_name} must be a string")
    if not value.strip():
        raise InvalidRecovery(f"{field_name} must not be empty")
    if len(value) > 512:
        raise InvalidRecovery(f"{field_name} must be at most 512 characters")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise InvalidRecovery(f"{field_name} must not contain control characters")
    return value


def _integer(value: object, field_name: str, *, minimum: int = 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidRecovery(f"{field_name} must be an integer")
    if value < minimum:
        raise InvalidRecovery(f"{field_name} must be >= {minimum}")
    return value


def _moment(value: object, field_name: str, *, optional: bool = False):
    if value is None and optional:
        return None
    if not isinstance(value, datetime):
        raise InvalidRecovery(f"{field_name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise InvalidRecovery(f"{field_name} must be timezone-aware")
    return value.astimezone(timezone.utc)


def _choice(value: object, field_name: str, allowed: Iterable[str]):
    if not isinstance(value, str) or value not in allowed:
        raise InvalidRecovery(
            f"{field_name} must be one of {tuple(allowed)}, got {value!r}"
        )
    return value


def _flag(value: object, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise InvalidRecovery(f"{field_name} must be a boolean")
    return value


def _identity(value: object, field_name: str) -> Identity:
    if not isinstance(value, tuple) or len(value) != 7:
        raise InvalidRecovery(
            f"{field_name} must be the seven-field identity tuple"
        )
    project, task_id, revision, attempt, thread_id, run_id, build = value
    for text, name in ((project, "project"), (task_id, "id")):
        if not isinstance(text, str) or not text.strip():
            raise InvalidRecovery(f"identity {name} must be a non-empty string")
    for number, name in ((revision, "revision"), (attempt, "attempt")):
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise InvalidRecovery(f"identity {name} must be a positive integer")
    for text, name in (
        (thread_id, "thread_id"),
        (run_id, "latest_run_id"),
        (build, "build"),
    ):
        if text is not None and (not isinstance(text, str) or not text.strip()):
            raise InvalidRecovery(
                f"identity {name} must be a non-empty string or None"
            )
    return value


# --------------------------------------------------------------------------
# policy


@dataclass(frozen=True)
class Policy:
    """Bounded stall window and retry/backoff settings.

    ``stall_seconds`` defaults to the adapter's 1200 s staleness window.
    ``max_retries`` may be lowered to 0 or 1 but never raised above
    :data:`HARD_MAX_RETRIES`; asking for more is a contract violation, not a
    preference.
    """

    stall_seconds: int = 1200
    max_retries: int = HARD_MAX_RETRIES
    backoff_base_seconds: int = 60
    backoff_factor: int = 4
    backoff_max_seconds: int = 3600

    def __post_init__(self) -> None:
        if isinstance(self.stall_seconds, bool) or not isinstance(
            self.stall_seconds, int
        ):
            raise InvalidPolicy("stall_seconds must be an integer")
        if self.stall_seconds < 1:
            raise InvalidPolicy("stall_seconds must be >= 1")
        if isinstance(self.max_retries, bool) or not isinstance(
            self.max_retries, int
        ):
            raise InvalidPolicy("max_retries must be an integer")
        if not 0 <= self.max_retries <= HARD_MAX_RETRIES:
            raise InvalidPolicy(
                f"max_retries must be between 0 and {HARD_MAX_RETRIES}"
            )
        for name in ("backoff_base_seconds", "backoff_factor", "backoff_max_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise InvalidPolicy(f"{name} must be an integer")
        if self.backoff_base_seconds < 1:
            raise InvalidPolicy("backoff_base_seconds must be >= 1")
        if self.backoff_factor < 1:
            raise InvalidPolicy("backoff_factor must be >= 1")
        if self.backoff_max_seconds < self.backoff_base_seconds:
            raise InvalidPolicy(
                "backoff_max_seconds must be >= backoff_base_seconds"
            )

    def backoff(self, retry_index: int) -> int:
        """Delay in seconds before retry ``retry_index`` (1-based)."""
        if isinstance(retry_index, bool) or not isinstance(retry_index, int):
            raise InvalidPolicy("retry_index must be an integer")
        if not 1 <= retry_index <= self.max_retries:
            raise InvalidPolicy(
                f"retry_index {retry_index} outside 1..{self.max_retries}"
            )
        delay = self.backoff_base_seconds * self.backoff_factor ** (retry_index - 1)
        return min(delay, self.backoff_max_seconds)


# --------------------------------------------------------------------------
# observation


@dataclass(frozen=True)
class Failure:
    """A failure reported for one confirmed run.

    ``kind`` is the failure class, not an adapter error kind: only
    ``transient`` is retryable and only when the adapter *confirmed* it. A
    timeout whose delivery is ambiguous must stay unconfirmed.
    """

    code: str
    kind: str = "transient"
    confirmed: bool = True
    run_id: str | None = None

    def __post_init__(self) -> None:
        _text(self.code, "failure code")
        _choice(self.kind, "failure kind", FAILURE_CLASSES)
        _flag(self.confirmed, "failure confirmed")
        _text(self.run_id, "failure run_id", optional=True)


@dataclass(frozen=True)
class Observation:
    """One task plus what the adapter last observed about its run.

    Build it from ``slp.store.Store`` and a read-only ``t3 thread show``:
    the identity fields come from the task, the thread fields from the
    adapter. ``sensitive`` is the caller's S4 classification and is never
    guessed from free text.
    """

    task_id: str
    project: str
    scope: str
    state: str
    revision: int
    attempt: int
    thread_id: str | None = None
    latest_run_id: str | None = None
    build: str | None = None
    launch_state: str = "absent"
    thread_status: str | None = None
    waiting_for_input: bool = False
    last_progress_at: datetime | None = None
    failure: Failure | None = None
    sensitive: bool = False

    def __post_init__(self) -> None:
        _text(self.task_id, "task id")
        _text(self.project, "project")
        _text(self.scope, "scope")
        _choice(self.state, "state", STATES)
        _integer(self.revision, "revision")
        _integer(self.attempt, "attempt")
        _text(self.thread_id, "thread id", optional=True)
        _text(self.latest_run_id, "run id", optional=True)
        _text(self.build, "build", optional=True)
        _choice(self.launch_state, "launch_state", LAUNCH_STATES)
        if self.thread_status is not None:
            _choice(self.thread_status, "thread_status", THREAD_STATUSES)
        _flag(self.waiting_for_input, "waiting_for_input")
        _flag(self.sensitive, "sensitive")
        moment = _moment(self.last_progress_at, "last_progress_at", optional=True)
        if moment is not None:
            object.__setattr__(self, "last_progress_at", moment)
        if self.failure is not None and not isinstance(self.failure, Failure):
            raise InvalidObservation("failure must be a Failure or None")

        confirmed = self.launch_state == "confirmed"
        if confirmed and self.thread_status is None:
            raise InvalidObservation(
                "a confirmed launch requires a thread status"
            )
        if not confirmed and self.thread_status is not None:
            raise InvalidObservation(
                "thread status requires a confirmed launch"
            )
        if confirmed and (self.thread_id is None or self.latest_run_id is None):
            raise InvalidObservation(
                "a confirmed launch requires thread id and run id"
            )
        if self.launch_state == "absent" and (
            self.thread_id is not None or self.last_progress_at is not None
        ):
            raise InvalidObservation(
                "an absent launch cannot have a thread or progress timestamp"
            )
        if self.waiting_for_input and self.thread_status not in ACTIVE_THREAD_STATUSES:
            raise InvalidObservation(
                "waiting_for_input requires an active thread status"
            )
        if self.failure is not None and self.thread_status != "failed":
            raise InvalidObservation(
                "a failure may only be attached to a failed thread"
            )
        if (
            self.failure is not None
            and self.failure.run_id is not None
            and self.failure.run_id != self.latest_run_id
        ):
            raise InvalidObservation(
                "failure belongs to run "
                f"{self.failure.run_id!r}, not {self.latest_run_id!r}"
            )

    def identity(self) -> Identity:
        """The v1 identity tuple, in contract order."""
        return (
            self.project,
            self.task_id,
            self.revision,
            self.attempt,
            self.thread_id,
            self.latest_run_id,
            self.build,
        )

    @property
    def active(self) -> bool:
        return self.thread_status in ACTIVE_THREAD_STATUSES

    def stall_age(self, *, now: datetime) -> float | None:
        """Seconds since the last progress, or None when unobservable.

        Raises when the run is not active (nothing can stall) or when the
        clock is inconsistent with the observation.
        """
        now = _moment(now, "now")
        if not self.active:
            raise InvalidRecovery("stall_age requires an active run")
        if self.last_progress_at is None:
            return None
        if self.last_progress_at > now:
            raise InvalidObservation(
                "last_progress_at is in the future; clock is inconsistent"
            )
        return (now - self.last_progress_at).total_seconds()

    def bucket(self, policy: Policy | None = None, *, now: datetime) -> str:
        """Classify the run without deciding; one of :data:`BUCKETS`."""
        policy = policy or Policy()
        now = _moment(now, "now")
        if self.launch_state == "absent":
            return "not_launched"
        if self.thread_status == "completed":
            return "completed"
        if self.waiting_for_input:
            return "waiting"
        if self.launch_state in ("pending", "unknown"):
            return "unknown_launch"
        if self.thread_status == "failed":
            return "failed"
        if self.thread_status == "stopped":
            return "stopped"
        age = self.stall_age(now=now)
        if age is None:
            return "unknown_progress"
        return "running" if age < policy.stall_seconds else "stalled"

    @classmethod
    def from_task(cls, task: object, **kwargs: object) -> "Observation":
        """Map a v1 ``Store`` task (dataclass or snapshot dict) to an observation.

        Only the identity/state fields are taken from the task; the run
        fields must be supplied by the caller from the adapter observation.
        """

        def field_value(name: str):
            if isinstance(task, Mapping):
                value = task.get(name, _MISSING)
            else:
                value = getattr(task, name, _MISSING)
            if value is _MISSING:
                raise InvalidObservation(f"task is missing field {name!r}")
            return value

        return cls(
            task_id=field_value("id"),
            project=field_value("project"),
            scope=field_value("scope"),
            state=field_value("state"),
            revision=field_value("revision"),
            attempt=field_value("attempt"),
            thread_id=field_value("thread_id"),
            latest_run_id=field_value("latest_run_id"),
            build=field_value("build"),
            **kwargs,
        )


# --------------------------------------------------------------------------
# ledger


@dataclass(frozen=True)
class Ledger:
    """Durable, caller-persisted retry bookkeeping for one task episode.

    Keyed by ``project`` + ``task_id`` (not revision): the store bumps the
    revision and attempt for every new run, so the retry budget must survive
    those bumps. ``retried_runs`` is the duplicate guard; ``retries_used``
    and its length must agree, so a corrupted journal fails closed.
    """

    task_id: str
    project: str
    revision: int = 1
    attempt: int = 1
    retries_used: int = 0
    retried_runs: tuple[str, ...] = ()
    last_retry_at: datetime | None = None
    last_action: str | None = None
    last_reason: str | None = None
    last_decided_at: datetime | None = None

    def __post_init__(self) -> None:
        _text(self.task_id, "ledger task id")
        _text(self.project, "ledger project")
        _integer(self.revision, "ledger revision")
        _integer(self.attempt, "ledger attempt")
        _integer(self.retries_used, "retries_used", minimum=0)
        if self.retries_used > HARD_MAX_RETRIES:
            raise InvalidLedger(
                f"retries_used must be <= {HARD_MAX_RETRIES} (contract bound)"
            )
        if isinstance(self.retried_runs, (str, bytes)) or not isinstance(
            self.retried_runs, (tuple, list)
        ):
            raise InvalidLedger("retried_runs must be a tuple of run ids")
        runs = tuple(_text(run, "retried run") for run in self.retried_runs)
        if len(set(runs)) != len(runs):
            raise InvalidLedger("retried_runs contains duplicates")
        if len(runs) != self.retries_used:
            raise InvalidLedger(
                "retried_runs length must equal retries_used "
                f"({len(runs)} != {self.retries_used})"
            )
        object.__setattr__(self, "retried_runs", runs)
        last_retry = _moment(self.last_retry_at, "last_retry_at", optional=True)
        if (last_retry is None) != (self.retries_used == 0):
            raise InvalidLedger(
                "last_retry_at is required exactly when retries_used > 0"
            )
        object.__setattr__(self, "last_retry_at", last_retry)
        last_decided = _moment(self.last_decided_at, "last_decided_at", optional=True)
        object.__setattr__(self, "last_decided_at", last_decided)
        for name in ("last_action", "last_reason"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise InvalidLedger(f"{name} must be a string or None")
        if self.last_action is not None and self.last_action not in ACTIONS:
            raise InvalidLedger(f"last_action must be one of {ACTIONS}")
        if self.last_reason is not None and self.last_reason not in REASONS:
            raise InvalidLedger("last_reason is not a known reason code")
        if (self.last_action is None) != (self.last_reason is None):
            raise InvalidLedger("last_action and last_reason must be set together")
        if (self.last_action is None) != (last_decided is None):
            raise InvalidLedger(
                "last_action and last_decided_at must be set together"
            )

    def retried(self, run_id: str | None) -> bool:
        return run_id is not None and run_id in self.retried_runs

    def backoff_until(self, policy: Policy) -> datetime | None:
        """Earliest moment the recorded retry may start (None without one).

        A policy lowered below the recorded retry count cannot describe that
        retry's backoff; ``None`` makes the caller escalate instead.
        """
        if self.last_retry_at is None or self.retries_used == 0:
            return None
        if self.retries_used > policy.max_retries:
            return None
        return self.last_retry_at + timedelta(
            seconds=policy.backoff(self.retries_used)
        )

    def check(self, observation: Observation) -> None:
        """Refuse an observation that belongs to another or an older state."""
        if (observation.project, observation.task_id) != (
            self.project,
            self.task_id,
        ):
            raise InvalidObservation(
                f"ledger is for {self.project}/{self.task_id}, "
                f"observation is {observation.project}/{observation.task_id}"
            )
        if observation.revision < self.revision:
            raise InvalidObservation(
                f"observation revision {observation.revision} is older than "
                f"ledger revision {self.revision}"
            )
        if observation.attempt < self.attempt:
            raise InvalidObservation(
                f"observation attempt {observation.attempt} is older than "
                f"ledger attempt {self.attempt}"
            )

    def after(self, decision: "Decision") -> "Ledger":
        """Pure append of one decision; the caller persists the result."""
        if not isinstance(decision, Decision):
            raise InvalidLedger("after() requires a Decision")
        project, task_id = decision.identity[0], decision.identity[1]
        if (project, task_id) != (self.project, self.task_id):
            raise InvalidLedger(
                f"decision is for {project}/{task_id}, "
                f"ledger is {self.project}/{self.task_id}"
            )
        revision, attempt = decision.identity[2], decision.identity[3]
        if revision < self.revision or (
            revision == self.revision and attempt < self.attempt
        ):
            raise InvalidLedger(
                f"decision identity r{revision}/a{attempt} is older than "
                f"ledger r{self.revision}/a{self.attempt}"
            )
        if (
            self.last_decided_at is not None
            and decision.decided_at < self.last_decided_at
        ):
            raise InvalidLedger("decision time is older than the last decision")
        retries = self.retries_used
        runs = self.retried_runs
        last_retry = self.last_retry_at
        if decision.action == "retry":
            plan = decision.retry
            if plan is None:
                raise InvalidLedger("a retry decision requires a RetryPlan")
            if plan.failed_run_id in runs:
                raise DuplicateRetry(
                    f"run {plan.failed_run_id!r} was already retried; "
                    "refusing to duplicate the launch"
                )
            retries += 1
            runs = runs + (plan.failed_run_id,)
            last_retry = decision.decided_at
        return Ledger(
            task_id=self.task_id,
            project=self.project,
            revision=max(self.revision, revision),
            attempt=max(self.attempt, attempt),
            retries_used=retries,
            retried_runs=runs,
            last_retry_at=last_retry,
            last_action=decision.action,
            last_reason=decision.reason,
            last_decided_at=decision.decided_at,
        )


# --------------------------------------------------------------------------
# decisions


@dataclass(frozen=True)
class RetryPlan:
    """What to retry and after how long - never *how* to launch.

    The failed run must be replaced by a new run: ``Store.prepare_assignment``
    returns the authoritative revision/attempt and the adapter returns the
    new thread/run. This module deliberately does not mint any of them.
    """

    retry_index: int
    delay_seconds: int
    base_identity: Identity
    failed_run_id: str
    failed_thread_id: str | None = None

    def __post_init__(self) -> None:
        _integer(self.retry_index, "retry_index")
        if self.retry_index > HARD_MAX_RETRIES:
            raise InvalidRecovery(
                f"retry_index must be <= {HARD_MAX_RETRIES} (contract bound)"
            )
        _integer(self.delay_seconds, "delay_seconds", minimum=0)
        _text(self.failed_run_id, "failed run id")
        _text(self.failed_thread_id, "failed thread id", optional=True)
        identity = _identity(self.base_identity, "base_identity")
        if identity[4] != self.failed_thread_id or identity[5] != self.failed_run_id:
            raise InvalidRecovery(
                "base_identity thread/run must match the failed run"
            )


@dataclass(frozen=True)
class Decision:
    """One recovery decision. Pure data; the caller applies it."""

    action: str
    reason: str
    identity: Identity
    decided_at: datetime
    bucket: str
    trigger: str
    retry: RetryPlan | None = None
    eligible_at: datetime | None = None
    stall_seconds: float | None = None
    sensitive: bool = False
    notes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _choice(self.action, "action", ACTIONS)
        _choice(self.reason, "reason", REASONS)
        _choice(self.bucket, "bucket", BUCKETS)
        _choice(self.trigger, "trigger", TRIGGERS)
        object.__setattr__(
            self, "decided_at", _moment(self.decided_at, "decided_at")
        )
        _identity(self.identity, "identity")
        _flag(self.sensitive, "sensitive")
        if self.stall_seconds is not None:
            if isinstance(self.stall_seconds, bool) or not isinstance(
                self.stall_seconds, (int, float)
            ):
                raise InvalidRecovery("stall_seconds must be a number or None")
            if self.stall_seconds < 0:
                raise InvalidRecovery("stall_seconds must be >= 0")
        if self.retry is not None and not isinstance(self.retry, RetryPlan):
            raise InvalidRecovery("retry must be a RetryPlan or None")
        if self.action == "retry" and self.retry is None:
            raise InvalidRecovery("a retry decision requires a RetryPlan")
        if self.action != "retry" and self.retry is not None:
            raise InvalidRecovery("only a retry decision may carry a RetryPlan")
        eligible = _moment(self.eligible_at, "eligible_at", optional=True)
        object.__setattr__(self, "eligible_at", eligible)
        if (self.action == "retry" or self.reason == WAIT_BACKOFF) and eligible is None:
            raise InvalidRecovery(
                "retry and backoff decisions require eligible_at"
            )
        if self.action not in ("retry", "wait") and eligible is not None:
            raise InvalidRecovery("only retry/wait decisions carry eligible_at")
        if isinstance(self.notes, (str, bytes)) or not isinstance(
            self.notes, (tuple, list)
        ):
            raise InvalidRecovery("notes must be a tuple of strings")
        notes = tuple(_text(note, "note") for note in self.notes)
        object.__setattr__(self, "notes", notes)

    def is_retry(self) -> bool:
        return self.action == "retry"

    def needs_human(self) -> bool:
        return self.action == "escalate"

    def retry_allowed(self, now: datetime) -> bool:
        """True only for an unexpired backoff that the caller may start."""
        if self.action != "retry":
            return False
        now = _moment(now, "now")
        return self.eligible_at is not None and now >= self.eligible_at


def identity(observation: Observation) -> Identity:
    return observation.identity()


# --------------------------------------------------------------------------
# decide


def _decision(
    observation: Observation,
    *,
    now: datetime,
    bucket: str,
    action: str,
    reason: str,
    trigger: str,
    stall_seconds: float | None = None,
    eligible_at: datetime | None = None,
    retry: RetryPlan | None = None,
    notes: tuple[str, ...] = (),
) -> Decision:
    return Decision(
        action=action,
        reason=reason,
        identity=observation.identity(),
        decided_at=now,
        bucket=bucket,
        trigger=trigger,
        retry=retry,
        eligible_at=eligible_at,
        stall_seconds=stall_seconds,
        sensitive=observation.sensitive,
        notes=notes,
    )


def _failure_decision(
    observation: Observation,
    ledger: Ledger,
    policy: Policy,
    *,
    now: datetime,
) -> Decision:
    failure = observation.failure
    run_id = observation.latest_run_id
    if failure is None or not failure.confirmed:
        return _decision(
            observation,
            now=now,
            bucket="failed",
            action="escalate",
            reason=ESCALATE_UNCONFIRMED,
            trigger="failure",
            notes=(
                "failure is not a confirmed transient error; do not retry",
                "reconcile the run with the adapter before any new start",
            ),
        )
    if failure.kind == "permanent":
        return _decision(
            observation,
            now=now,
            bucket="failed",
            action="escalate",
            reason=ESCALATE_PERMANENT,
            trigger="failure",
            notes=(
                "failure type is permanent; a retry cannot succeed",
                "route to the owner for a corrected assignment",
            ),
        )

    if ledger.retried(run_id):
        until = ledger.backoff_until(policy)
        if until is not None and now < until:
            return _decision(
                observation,
                now=now,
                bucket="failed",
                action="wait",
                reason=WAIT_BACKOFF,
                trigger="backoff",
                eligible_at=until,
                notes=(
                    "a retry for this run is already recorded and its "
                    "backoff has not elapsed",
                ),
            )
        return _decision(
            observation,
            now=now,
            bucket="failed",
            action="escalate",
            reason=ESCALATE_DUPLICATE,
            trigger="failure",
            notes=(
                "this run was already retried; a second retry would duplicate "
                "the launch",
                "check the adapter for a lost or ambiguous start",
            ),
        )

    if observation.sensitive:
        return _decision(
            observation,
            now=now,
            bucket="failed",
            action="escalate",
            reason=ESCALATE_SENSITIVE,
            trigger="failure",
            notes=(
                "sensitive task: no automatic retry, human approval required",
            ),
        )

    if ledger.retries_used >= policy.max_retries:
        return _decision(
            observation,
            now=now,
            bucket="failed",
            action="escalate",
            reason=ESCALATE_EXHAUSTED,
            trigger="failure",
            notes=(
                f"retry budget exhausted ({ledger.retries_used} of "
                f"{policy.max_retries})",
                "escalate to the lead for a decision, do not start again",
            ),
        )

    if run_id is None:
        raise InvalidObservation("a retry requires a bound failed run id")
    index = ledger.retries_used + 1
    delay = policy.backoff(index)
    plan = RetryPlan(
        retry_index=index,
        delay_seconds=delay,
        base_identity=observation.identity(),
        failed_run_id=run_id,
        failed_thread_id=observation.thread_id,
    )
    return _decision(
        observation,
        now=now,
        bucket="failed",
        action="retry",
        reason=RETRY_TRANSIENT,
        trigger="failure",
        eligible_at=now + timedelta(seconds=delay),
        retry=plan,
        notes=(
            "record this retry in the durable ledger before starting",
            f"do not start before +{delay}s; new identity comes from "
            "Store.prepare_assignment",
        ),
    )


def decide(
    observation: Observation,
    *,
    now: datetime,
    policy: Policy | None = None,
    ledger: Ledger | None = None,
) -> Decision:
    """Decide one recovery action. Pure: no I/O, no clock, no mutation.

    ``now`` is the caller's (fake or real) clock reading and must be
    timezone-aware. ``ledger`` is the durable record for this task episode;
    omitting it means "no retry has ever been recorded".
    """
    if not isinstance(observation, Observation):
        raise InvalidObservation("decide() requires an Observation")
    policy = policy or Policy()
    if not isinstance(policy, Policy):
        raise InvalidPolicy("policy must be a Policy")
    now = _moment(now, "now")
    if ledger is None:
        ledger = Ledger(task_id=observation.task_id, project=observation.project)
    if not isinstance(ledger, Ledger):
        raise InvalidLedger("ledger must be a Ledger")
    ledger.check(observation)
    if ledger.last_decided_at is not None and now < ledger.last_decided_at:
        raise InvalidRecovery(
            "now is older than the last recorded decision; clock moved backwards"
        )
    if (
        observation.last_progress_at is not None
        and observation.last_progress_at > now
    ):
        raise InvalidObservation(
            "last_progress_at is in the future; clock is inconsistent"
        )

    bucket = observation.bucket(policy, now=now)
    stall = (
        observation.stall_age(now=now)
        if bucket in ("running", "stalled", "unknown_progress")
        else None
    )

    if observation.state in TERMINAL_STATES:
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="idle",
            reason=IDLE_TASK_TERMINAL,
            trigger="none",
            stall_seconds=stall,
            notes=(f"task is already {observation.state}",),
        )
    if observation.state in HOLD_STATES:
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="idle",
            reason=IDLE_TASK_HOLD,
            trigger="none",
            stall_seconds=stall,
            notes=(
                f"task is held in {observation.state}; resume/rework is a "
                "store transition, not a recovery retry",
            ),
        )

    if bucket == "not_launched":
        if observation.state in ("IMPLEMENTING", "VERIFYING"):
            return _decision(
                observation,
                now=now,
                bucket=bucket,
                action="escalate",
                reason=ESCALATE_UNKNOWN_LAUNCH,
                trigger="unknown_launch",
                notes=(
                    f"task is {observation.state} but no run is bound",
                    "reconcile with the store before starting anything",
                ),
            )
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="idle",
            reason=IDLE_NOT_LAUNCHED,
            trigger="none",
            notes=("no run has been started for this task",),
        )

    if bucket == "completed":
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="handoff",
            reason=HANDOFF_COMPLETED,
            trigger="completed",
            notes=(
                "run completed; submit for independent review via the store",
                "completion is not acceptance",
            ),
        )

    if bucket == "waiting":
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="escalate",
            reason=ESCALATE_WAITING,
            trigger="waiting",
            notes=(
                "run is waiting for input; answer it instead of starting another",
            ),
        )

    if bucket == "unknown_launch":
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="escalate",
            reason=ESCALATE_UNKNOWN_LAUNCH,
            trigger="unknown_launch",
            notes=(
                "launch is pending or ambiguous; reconcile the intent before "
                "any new start",
                "never retry an ambiguous start blindly",
            ),
        )

    if bucket == "failed":
        return _failure_decision(observation, ledger, policy, now=now)

    if bucket == "stopped":
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="escalate",
            reason=ESCALATE_STOPPED,
            trigger="stopped",
            notes=(
                "run was stopped; this is not a transient failure",
                "a human must decide whether to start a new run",
            ),
        )

    if bucket == "unknown_progress":
        if observation.sensitive:
            return _decision(
                observation,
                now=now,
                bucket=bucket,
                action="escalate",
                reason=ESCALATE_SENSITIVE,
                trigger="stall",
                notes=(
                    "sensitive run has no progress timestamp",
                    "no automatic retry; human approval required",
                ),
            )
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="escalate",
            reason=ESCALATE_STALL_UNOBSERVED,
            trigger="stall",
            notes=(
                "active run has no progress timestamp; stall cannot be ruled out",
                "inspect the adapter rather than starting a duplicate",
            ),
        )

    if bucket == "stalled":
        if observation.sensitive:
            return _decision(
                observation,
                now=now,
                bucket=bucket,
                action="escalate",
                reason=ESCALATE_SENSITIVE,
                trigger="stall",
                stall_seconds=stall,
                notes=(
                    f"no progress for {stall:.0f}s on a sensitive run",
                    "no automatic retry; human approval required",
                ),
            )
        return _decision(
            observation,
            now=now,
            bucket=bucket,
            action="escalate",
            reason=ESCALATE_STALLED,
            trigger="stall",
            stall_seconds=stall,
            notes=(
                f"no progress for {stall:.0f}s (threshold "
                f"{policy.stall_seconds}s)",
                "the run still exists; reconcile it instead of duplicating",
            ),
        )

    # bucket == "running"
    return _decision(
        observation,
        now=now,
        bucket=bucket,
        action="wait",
        reason=WAIT_PROGRESSING,
        trigger="progress",
        stall_seconds=stall,
        notes=(f"progress {stall:.0f}s ago",) if stall is not None else (),
    )


# --------------------------------------------------------------------------
# fake clock


@dataclass
class FakeClock:
    """Deterministic clock for tests and dry runs; never reads the wall clock."""

    start: datetime = field(
        default_factory=lambda: datetime(2024, 1, 1, tzinfo=timezone.utc)
    )
    _now: datetime = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.start = _moment(self.start, "start")
        self._now = self.start

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> datetime:
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
            raise InvalidRecovery("advance() requires a number of seconds")
        if seconds < 0:
            raise InvalidRecovery("advance() requires a non-negative delta")
        self._now = self._now + timedelta(seconds=seconds)
        return self._now

    def set(self, moment: datetime) -> datetime:
        moment = _moment(moment, "moment")
        if moment < self._now:
            raise InvalidRecovery("FakeClock cannot move backwards")
        self._now = moment
        return self._now

    @property
    def elapsed(self) -> float:
        return (self._now - self.start).total_seconds()


__all__ = [
    "ACTIONS",
    "ACTIVE_THREAD_STATUSES",
    "BUCKETS",
    "Decision",
    "DuplicateRetry",
    "Failure",
    "FakeClock",
    "HARD_MAX_RETRIES",
    "Identity",
    "InvalidLedger",
    "InvalidObservation",
    "InvalidPolicy",
    "InvalidRecovery",
    "LAUNCH_STATES",
    "Ledger",
    "Observation",
    "Policy",
    "REASONS",
    "RetryPlan",
    "THREAD_STATUSES",
    "TRIGGERS",
    "VERSION",
    "decide",
    "identity",
]
