#!/usr/bin/env python3
"""SLP/2 retro: deduplicated retrospectives, rework and missed alerts.

Scope (``plans/slp-v2/retro.md``): derive a retrospective from an explicit
event stream, without replaying the store and without writing anything.

The module is deliberately a *derivation* layer:

  * it accepts caller-supplied, fully structured events (``Event``);
  * it deduplicates observations by stable event id or content fingerprint;
  * it derives rework from attempt advances and missed alerts from the
    ``missed`` states carried by alert events and from sequence gaps;
  * it routes each lifecycle phase to a PStack level through
    ``slp.policy.route``;
  * it emits skill proposals only when the evidence supports a level change,
    and every proposal is permanently marked ``applied=False``.

It never reads or writes a store, intent journal, skill file, profile, cron
entry or the network. It imports no ``sqlite3``, ``subprocess``, ``socket``,
``time``, ``os`` or random source, and it has no clock: every timestamp comes
from the caller's events. The retrospective describes what the events say,
not the live task state; acceptance and dispatch remain the job of
``slp.acceptance``, ``slp.dispatch`` and ``slp.handoff``.

Event producers (for example a monitor notifier or the pilot CLI) are free to
supply more fields than this module needs, but they must reduce an observation
to this schema. A duplicate is an event with the same id (or, without an id,
the same canonical content) as an earlier event. Duplicates are counted but
never double-counted in attempts, checks, phases, rework or missed alerts.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import PurePosixPath

from . import dispatch, handoff, policy
from .store import CHECK_VERDICTS, STATES

VERSION = 1

KINDS = ("route", "state", "alert", "check")

#: Lifecycle phases used for PStack routing. ``unmapped`` is explicit rather
#: than silently guessing a level for an observation that has no phase fact.
PHASES = (
    "intake",
    "plan",
    "implement",
    "verify",
    "review",
    "release",
    "live",
    "close",
    "unmapped",
)

#: Static phase-to-PStack routing. This is the smallest useful model: the
#: phase is taken from the event, never from the live store, and a phase may
#: be overridden explicitly on an event when its default would be wrong.
PHASE_LEVEL = {
    "intake": "S0",
    "plan": "S1",
    "implement": "S1",
    "verify": "S1",
    "review": "S2",
    "release": "S3",
    "live": "S4",
    "close": "S2",
    "unmapped": "S0",
}

#: Default phase for each v1 task state. Hold states deliberately have no
#: default: a hold can happen in any phase, so such an event stays an explicit
#: ``phase`` or falls back to ``from_state`` and finally ``unmapped``.
STATE_PHASE = {
    "BACKLOG": "intake",
    "PLANNED": "plan",
    "READY": "plan",
    "IMPLEMENTING": "implement",
    "VERIFYING": "verify",
    "REVIEWING": "review",
    "ACCEPTED": "review",
    "RELEASED": "release",
    "LIVE_VERIFIED": "live",
    "DONE": "close",
    "SUPERSEDED": "close",
    "ROLLED_BACK": "close",
}

#: Default phase for the dispatch actions a route event can carry.
ACTION_PHASE = {
    "claim": "implement",
    "retry": "implement",
    "review": "review",
    "handoff": "review",
    "escalate": "review",
    "observe": "implement",
    "wait": "implement",
    "idle": "plan",
}

LEVELS = ("S0", "S1", "S2", "S3", "S4")
_LEVEL_INDEX = {level: index for index, level in enumerate(LEVELS)}

STATES_SET = frozenset(STATES)

#: A repeated blocked route is a pattern only after two distinct observations.
REPEAT_THRESHOLD = 2

_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._@:/-]{0,127}$")
_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:/-]{0,127}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
_DRIVE_RE = re.compile(r"^[A-Za-z]:")


class RetroError(Exception):
    """Base class for a fail-closed retrospective rejection."""


class InvalidEvent(RetroError, ValueError):
    """An event, report or argument is malformed."""


class ProjectMismatch(InvalidEvent):
    """The event stream is not confined to one project."""


class EventConflict(InvalidEvent):
    """Two observations claim the same identity with different content."""


# --------------------------------------------------------------------------
# validation


def _has_control(text: str) -> bool:
    return any(ord(char) < 32 or ord(char) == 127 for char in text)


def _text(value: object, field_name: str, *, limit: int = 256) -> str:
    if not isinstance(value, str):
        raise InvalidEvent(f"{field_name} must be a string")
    text = value.strip()
    if not text:
        raise InvalidEvent(f"{field_name} must not be empty")
    if len(text) > limit:
        raise InvalidEvent(f"{field_name} must be at most {limit} characters")
    if _has_control(text):
        raise InvalidEvent(f"{field_name} must not contain control characters")
    return text


def _optional_text(
    value: object, field_name: str, *, limit: int = 256
) -> str | None:
    if value is None:
        return None
    return _text(value, field_name, limit=limit)


def _token(
    value: object, field_name: str, *, limit: int = 128
) -> str:
    text = _text(value, field_name, limit=limit)
    if not _TOKEN_RE.match(text):
        raise InvalidEvent(f"{field_name} must be a short machine token")
    return text


def _code(value: object, field_name: str, *, limit: int = 128) -> str:
    text = _text(value, field_name, limit=limit)
    if not _CODE_RE.match(text):
        raise InvalidEvent(f"{field_name} must be a short code")
    return text


def _name(value: object, field_name: str) -> str:
    text = _text(value, field_name, limit=64)
    if not _NAME_RE.match(text):
        raise InvalidEvent(f"{field_name} must be a short name")
    return text


def _integer(value: object, field_name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidEvent(f"{field_name} must be an integer")
    if value < minimum:
        raise InvalidEvent(f"{field_name} must be >= {minimum}")
    return value


def _identity(value: object, field_name: str = "identity") -> tuple:
    if isinstance(value, list):
        value = tuple(value)
    if not isinstance(value, tuple) or len(value) != 7:
        raise InvalidEvent(f"{field_name} must have seven fields")
    project = _text(value[0], f"{field_name}.project", limit=128)
    task = _text(value[1], f"{field_name}.task", limit=128)
    revision = _integer(value[2], f"{field_name}.revision", minimum=1)
    attempt = _integer(value[3], f"{field_name}.attempt", minimum=1)
    thread_id = _optional_text(
        value[4], f"{field_name}.threadId", limit=200
    )
    latest_run_id = _optional_text(
        value[5], f"{field_name}.latestRunId", limit=256
    )
    build = _optional_text(value[6], f"{field_name}.build", limit=128)
    return (project, task, revision, attempt, thread_id, latest_run_id, build)


def _timestamp(value: object, field_name: str = "at") -> str:
    if isinstance(value, datetime):
        moment = value
    else:
        text = _text(value, field_name, limit=64)
        try:
            moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise InvalidEvent(
                f"{field_name} must be an ISO-8601 timestamp"
            ) from exc
    if moment.tzinfo is None:
        raise InvalidEvent(f"{field_name} must include a timezone")
    return moment.astimezone(timezone.utc).isoformat()


def _items(value: object, field_name: str) -> tuple:
    if value is None:
        return ()
    if isinstance(value, (str, bytes)) or not isinstance(
        value, (list, tuple)
    ):
        raise InvalidEvent(f"{field_name} must be a list")
    return tuple(value)


def _state(value: object, field_name: str) -> str:
    state = _text(value, field_name, limit=32)
    if state not in STATES_SET:
        raise InvalidEvent(f"unknown v1 state {state!r}")
    return state


def _relative(value: object) -> str:
    text = _text(value, "evidence", limit=512)
    if "\\" in text or text.startswith("/") or _DRIVE_RE.match(text):
        raise InvalidEvent("evidence must be a relative POSIX path")
    path = PurePosixPath(text)
    if path.is_absolute():
        raise InvalidEvent("evidence must be a relative POSIX path")
    parts = path.parts
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise InvalidEvent("evidence must not contain traversal or empty parts")
    return str(path)


def _canonical(value: object) -> str:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise InvalidEvent("value must be JSON-native") from exc


def _hex64(value: object, field_name: str) -> str:
    text = _text(value, field_name, limit=64)
    if len(text) != 64 or any(
        char not in "0123456789abcdef" for char in text
    ):
        raise InvalidEvent(f"{field_name} must be 64 lowercase hex characters")
    return text


def _level(value: object) -> str:
    text = _text(value, "level", limit=2)
    if text not in LEVELS:
        raise InvalidEvent(f"unknown PStack level {text!r}")
    return text


def _route_for(level: str) -> policy.Route:
    try:
        return policy.route(level)
    except ValueError as exc:  # pragma: no cover - _level already rejects
        raise InvalidEvent(str(exc)) from exc


# --------------------------------------------------------------------------
# event


_FIELDS = (
    "id",
    "project",
    "task",
    "at",
    "kind",
    "identity",
    "seq",
    "stream",
    "phase",
    "action",
    "role",
    "status",
    "reason",
    "fromState",
    "toState",
    "missed",
    "alertKey",
    "check",
    "verdict",
    "evidence",
)


@dataclass(frozen=True)
class Event:
    """One validated, structured retrospective observation.

    The seven-field identity is the v1 contract tuple
    ``project, id, revision, attempt, thread_id, latest_run_id, build``. A
    route event reuses the handoff vocabulary; a state/alert event reuses the
    v1 state vocabulary; a check event reuses the acceptance check verdicts.
    """

    project: str
    task: str
    at: str
    kind: str
    identity: tuple
    id: str | None = None
    seq: int | None = None
    stream: str = "default"
    phase: str | None = None
    action: str | None = None
    role: str | None = None
    status: str | None = None
    reason: str | None = None
    from_state: str | None = None
    to_state: str | None = None
    missed: tuple[str, ...] = ()
    alert_key: str | None = None
    check: str | None = None
    verdict: str | None = None
    evidence: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        kind = _text(self.kind, "kind", limit=16)
        if kind not in KINDS:
            raise InvalidEvent(f"unknown event kind {kind!r}")
        identity = _identity(self.identity)
        project = _text(self.project, "project", limit=128)
        task = _text(self.task, "task", limit=128)
        if identity[0] != project or identity[1] != task:
            raise InvalidEvent("event identity must match project/task")
        at = _timestamp(self.at)
        event_id = _optional_text(self.id, "id", limit=200)
        seq = None if self.seq is None else _integer(self.seq, "seq")
        stream = _name(
            self.stream if self.stream is not None else "default", "stream"
        )
        phase = _optional_text(self.phase, "phase", limit=16)
        if phase is not None and phase not in PHASES:
            raise InvalidEvent(f"unknown phase {phase!r}")
        action = _optional_text(self.action, "action", limit=64)
        role = _optional_text(self.role, "role", limit=64)
        status = _optional_text(self.status, "status", limit=32)
        reason = (
            None
            if self.reason is None
            else _code(self.reason, "reason")
        )
        from_state = (
            None
            if self.from_state is None
            else _state(self.from_state, "fromState")
        )
        to_state = (
            None
            if self.to_state is None
            else _state(self.to_state, "toState")
        )
        missed = tuple(
            _state(item, "missed state") for item in _items(self.missed, "missed")
        )
        if len(set(missed)) != len(missed):
            raise InvalidEvent("missed states must be unique")
        alert_key = _optional_text(self.alert_key, "alertKey", limit=200)
        check = None if self.check is None else _name(self.check, "check")
        verdict = _optional_text(self.verdict, "verdict", limit=16)
        evidence = tuple(
            _relative(item) for item in _items(self.evidence, "evidence")
        )
        if len(set(evidence)) != len(evidence):
            raise InvalidEvent("evidence paths must be unique")

        if kind == "route":
            if action is None or role is None or status is None or reason is None:
                raise InvalidEvent(
                    "a route event needs action, role, status and reason"
                )
            if action not in dispatch.ACTION_KINDS:
                raise InvalidEvent(f"unknown dispatch action {action!r}")
            if role not in handoff.ROLES:
                raise InvalidEvent(f"unknown route role {role!r}")
            if status not in handoff.STATUSES:
                raise InvalidEvent(f"unknown route status {status!r}")
            if from_state or to_state or missed or alert_key:
                raise InvalidEvent("a route event cannot carry state/alert fields")
            if check or verdict or evidence:
                raise InvalidEvent("a route event cannot carry check fields")
        elif kind == "state":
            if to_state is None:
                raise InvalidEvent("a state event needs toState")
            if action or role or status or missed or alert_key:
                raise InvalidEvent("a state event cannot carry route/alert fields")
            if check or verdict or evidence:
                raise InvalidEvent("a state event cannot carry check fields")
        elif kind == "alert":
            if alert_key is None and to_state is None:
                raise InvalidEvent("an alert event needs alertKey or toState")
            if action or role or status:
                raise InvalidEvent("an alert event cannot carry route fields")
            if check or verdict or evidence:
                raise InvalidEvent("an alert event cannot carry check fields")
        else:  # check
            if check is None or verdict is None:
                raise InvalidEvent("a check event needs check and verdict")
            if verdict not in CHECK_VERDICTS:
                raise InvalidEvent(f"unknown check verdict {verdict!r}")
            if (
                action
                or role
                or status
                or from_state
                or to_state
                or missed
                or alert_key
            ):
                raise InvalidEvent(
                    "a check event cannot carry route/state/alert fields"
                )

        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "project", project)
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "at", at)
        object.__setattr__(self, "id", event_id)
        object.__setattr__(self, "seq", seq)
        object.__setattr__(self, "stream", stream)
        object.__setattr__(self, "phase", phase)
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "role", role)
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "from_state", from_state)
        object.__setattr__(self, "to_state", to_state)
        object.__setattr__(self, "missed", missed)
        object.__setattr__(self, "alert_key", alert_key)
        object.__setattr__(self, "check", check)
        object.__setattr__(self, "verdict", verdict)
        object.__setattr__(self, "evidence", evidence)

    @property
    def revision(self) -> int:
        return self.identity[2]

    @property
    def attempt(self) -> int:
        return self.identity[3]

    def content(self) -> dict:
        """The semantic content used for deduplication (no id, no time)."""
        return {
            "project": self.project,
            "task": self.task,
            "kind": self.kind,
            "identity": list(self.identity),
            "seq": self.seq,
            "stream": self.stream,
            "phase": self.phase,
            "action": self.action,
            "role": self.role,
            "status": self.status,
            "reason": self.reason,
            "fromState": self.from_state,
            "toState": self.to_state,
            "missed": list(self.missed),
            "alertKey": self.alert_key,
            "check": self.check,
            "verdict": self.verdict,
            "evidence": list(self.evidence),
        }

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(
            _canonical(self.content()).encode("utf-8")
        ).hexdigest()

    @property
    def key(self) -> str:
        """Stable dedup key: explicit id, else the content fingerprint."""
        return self.id if self.id is not None else self.fingerprint

    def to_dict(self) -> dict:
        payload = {
            "v": VERSION,
            "id": self.id,
            "at": self.at,
        }
        payload.update(self.content())
        return payload

    @classmethod
    def from_dict(cls, raw: object) -> "Event":
        if not isinstance(raw, Mapping):
            raise InvalidEvent("an event must be a mapping")
        if any(not isinstance(key, str) for key in raw):
            raise InvalidEvent("event fields must be strings")
        allowed = {"v", *(_FIELDS)}
        unknown = sorted(set(raw) - allowed)
        if unknown:
            raise InvalidEvent(f"unknown event fields: {unknown}")
        if "v" in raw:
            version = raw["v"]
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version != VERSION
            ):
                raise InvalidEvent("unsupported event version")
        missing = [
            name
            for name in ("project", "task", "at", "kind", "identity")
            if name not in raw
        ]
        if missing:
            raise InvalidEvent(f"missing event fields: {missing}")
        return cls(
            project=raw["project"],
            task=raw["task"],
            at=raw["at"],
            kind=raw["kind"],
            identity=raw["identity"],
            id=raw.get("id"),
            seq=raw.get("seq"),
            stream=(
                raw["stream"]
                if raw.get("stream") is not None
                else "default"
            ),
            phase=raw.get("phase"),
            action=raw.get("action"),
            role=raw.get("role"),
            status=raw.get("status"),
            reason=raw.get("reason"),
            from_state=raw.get("fromState"),
            to_state=raw.get("toState"),
            missed=_items(raw.get("missed"), "missed"),
            alert_key=raw.get("alertKey"),
            check=raw.get("check"),
            verdict=raw.get("verdict"),
            evidence=_items(raw.get("evidence"), "evidence"),
        )


# --------------------------------------------------------------------------
# derivation items


def _level_route(level: str) -> tuple[tuple[str, ...], tuple[str, ...], bool]:
    route = _route_for(level)
    return (tuple(route.roles), tuple(route.skills), bool(route.human_gate))


@dataclass(frozen=True)
class LevelRoute:
    level: str
    roles: tuple[str, ...]
    skills: tuple[str, ...]
    human_gate: bool

    def __post_init__(self) -> None:
        object.__setattr__(self, "level", _level(self.level))
        object.__setattr__(
            self,
            "roles",
            tuple(_code(item, "role", limit=64) for item in self.roles),
        )
        object.__setattr__(
            self,
            "skills",
            tuple(_code(item, "skill") for item in self.skills),
        )
        if not isinstance(self.human_gate, bool):
            raise InvalidEvent("human_gate must be a boolean")

    def to_dict(self) -> dict:
        return {
            "level": self.level,
            "roles": list(self.roles),
            "skills": list(self.skills),
            "humanGate": self.human_gate,
        }


@dataclass(frozen=True)
class PhaseRoute:
    phase: str
    level: str
    roles: tuple[str, ...]
    skills: tuple[str, ...]
    human_gate: bool
    events: int
    tasks: tuple[str, ...]

    def __post_init__(self) -> None:
        phase = _text(self.phase, "phase", limit=16)
        if phase not in PHASES:
            raise InvalidEvent(f"unknown phase {phase!r}")
        level = _level(self.level)
        if PHASE_LEVEL[phase] != level:
            raise InvalidEvent("phase route level does not match the phase")
        if _integer(self.events, "events") < 1:
            raise InvalidEvent("a phase route needs at least one event")
        object.__setattr__(self, "phase", phase)
        object.__setattr__(
            self,
            "roles",
            tuple(_code(item, "role", limit=64) for item in self.roles),
        )
        object.__setattr__(
            self,
            "skills",
            tuple(_code(item, "skill") for item in self.skills),
        )
        object.__setattr__(
            self, "tasks", tuple(_text(item, "task") for item in self.tasks)
        )

    def to_dict(self) -> dict:
        return {
            "phase": self.phase,
            "level": self.level,
            "roles": list(self.roles),
            "skills": list(self.skills),
            "humanGate": self.human_gate,
            "events": self.events,
            "tasks": list(self.tasks),
        }


@dataclass(frozen=True)
class InvalidatedCheck:
    check: str
    verdict: str
    evidence: tuple[str, ...]
    event: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "check", _name(self.check, "check"))
        if self.verdict not in CHECK_VERDICTS:
            raise InvalidEvent("unknown invalidated check verdict")
        object.__setattr__(
            self,
            "evidence",
            tuple(_relative(item) for item in self.evidence),
        )
        object.__setattr__(self, "event", _text(self.event, "event", limit=200))

    def to_dict(self) -> dict:
        return {
            "check": self.check,
            "verdict": self.verdict,
            "evidence": list(self.evidence),
            "event": self.event,
        }


@dataclass(frozen=True)
class Rework:
    task: str
    phase: str
    from_attempt: int
    to_attempt: int
    at: str
    reason: str
    events: tuple[str, ...]
    invalidated: tuple[InvalidatedCheck, ...] = ()

    def __post_init__(self) -> None:
        task = _text(self.task, "task")
        phase = _text(self.phase, "phase", limit=16)
        if phase not in PHASES:
            raise InvalidEvent(f"unknown phase {phase!r}")
        from_attempt = _integer(self.from_attempt, "from_attempt", minimum=1)
        to_attempt = _integer(self.to_attempt, "to_attempt", minimum=2)
        if to_attempt <= from_attempt:
            raise InvalidEvent("rework must advance the attempt")
        events = tuple(_text(item, "event", limit=200) for item in self.events)
        if not events:
            raise InvalidEvent("rework needs evidence events")
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "phase", phase)
        object.__setattr__(self, "from_attempt", from_attempt)
        object.__setattr__(self, "to_attempt", to_attempt)
        object.__setattr__(self, "at", _timestamp(self.at))
        object.__setattr__(self, "reason", _code(self.reason, "reason"))
        object.__setattr__(self, "events", events)

    def to_dict(self) -> dict:
        return {
            "task": self.task,
            "phase": self.phase,
            "fromAttempt": self.from_attempt,
            "toAttempt": self.to_attempt,
            "at": self.at,
            "reason": self.reason,
            "events": list(self.events),
            "invalidated": [item.to_dict() for item in self.invalidated],
        }


@dataclass(frozen=True)
class MissedAlert:
    task: str
    phase: str
    kind: str
    at: str
    stream: str
    from_state: str | None
    to_state: str | None
    missed: tuple[str, ...]
    missing: int
    events: tuple[str, ...]
    from_seq: int | None = None
    to_seq: int | None = None

    def __post_init__(self) -> None:
        task = _text(self.task, "task")
        phase = _text(self.phase, "phase", limit=16)
        if phase not in PHASES:
            raise InvalidEvent(f"unknown phase {phase!r}")
        kind = _text(self.kind, "kind", limit=16)
        if kind not in ("missed_states", "sequence_gap"):
            raise InvalidEvent(f"unknown missed alert kind {kind!r}")
        if kind == "missed_states":
            if not self.missed:
                raise InvalidEvent("missed_states needs the missed states")
            if self.missing != len(self.missed):
                raise InvalidEvent("missing must equal the missed state count")
            if self.from_state is None and self.to_state is None:
                raise InvalidEvent("missed_states needs a state boundary")
            if self.from_seq is not None or self.to_seq is not None:
                raise InvalidEvent("missed_states has no sequence bounds")
        else:
            if self.missed:
                raise InvalidEvent("a sequence gap has no state list")
            if self.missing < 1:
                raise InvalidEvent("a sequence gap needs at least one missing seq")
            if self.from_state is not None or self.to_state is not None:
                raise InvalidEvent("a sequence gap has no state boundary")
            if len(self.events) != 2:
                raise InvalidEvent("a sequence gap needs two boundary events")
            if self.from_seq is None or self.to_seq is None:
                raise InvalidEvent("a sequence gap needs both sequence bounds")
            left = _integer(self.from_seq, "from_seq")
            right = _integer(self.to_seq, "to_seq")
            if right <= left + 1:
                raise InvalidEvent("a sequence gap needs a real gap")
            if self.missing != right - left - 1:
                raise InvalidEvent("missing must match the sequence bounds")
            object.__setattr__(self, "from_seq", left)
            object.__setattr__(self, "to_seq", right)
        events = tuple(_text(item, "event", limit=200) for item in self.events)
        if not events:
            raise InvalidEvent("a missed alert needs evidence events")
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "phase", phase)
        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "at", _timestamp(self.at))
        object.__setattr__(self, "stream", _name(self.stream, "stream"))
        if self.from_state is not None:
            object.__setattr__(
                self, "from_state", _state(self.from_state, "fromState")
            )
        if self.to_state is not None:
            object.__setattr__(
                self, "to_state", _state(self.to_state, "toState")
            )
        object.__setattr__(
            self,
            "missed",
            tuple(_state(item, "missed state") for item in self.missed),
        )
        object.__setattr__(self, "missing", _integer(self.missing, "missing"))
        object.__setattr__(self, "events", events)

    def to_dict(self) -> dict:
        return {
            "task": self.task,
            "phase": self.phase,
            "kind": self.kind,
            "at": self.at,
            "stream": self.stream,
            "fromState": self.from_state,
            "toState": self.to_state,
            "fromSeq": self.from_seq,
            "toSeq": self.to_seq,
            "missed": list(self.missed),
            "missing": self.missing,
            "events": list(self.events),
        }


@dataclass(frozen=True)
class Proposal:
    """An evidence-backed PStack proposal that is never applied here."""

    id: str
    task: str
    phase: str
    from_level: str
    to_level: str
    skills: tuple[str, ...]
    triggers: tuple[Mapping, ...]
    evidence: tuple[str, ...]
    applied: bool = False
    automatic: bool = False

    def __post_init__(self) -> None:
        if self.applied or self.automatic:
            raise InvalidEvent("a retrospective proposal is never applied")
        object.__setattr__(self, "id", _hex64(self.id, "proposal id"))
        object.__setattr__(self, "task", _text(self.task, "task"))
        phase = _text(self.phase, "phase", limit=16)
        if phase not in PHASES:
            raise InvalidEvent(f"unknown phase {phase!r}")
        from_level = _level(self.from_level)
        to_level = _level(self.to_level)
        if _LEVEL_INDEX[to_level] <= _LEVEL_INDEX[from_level]:
            raise InvalidEvent("a proposal must raise the PStack level")
        if not self.skills:
            raise InvalidEvent("a proposal needs at least one skill")
        skills = tuple(_code(item, "skill") for item in self.skills)
        if any(not item.startswith("pstack:") for item in skills):
            raise InvalidEvent("proposal skills must be PStack skills")
        triggers = []
        for item in self.triggers:
            if not isinstance(item, Mapping):
                raise InvalidEvent("a trigger must be a mapping")
            trigger = dict(item)
            if set(trigger) != {"kind", "reason", "evidence"}:
                raise InvalidEvent("a trigger needs kind, reason and evidence")
            _token(trigger["kind"], "trigger kind")
            _token(trigger["reason"], "trigger reason")
            evidence = tuple(
                _text(item, "trigger evidence", limit=200)
                for item in _items(trigger["evidence"], "trigger evidence")
            )
            if not evidence:
                raise InvalidEvent("a trigger needs evidence")
            triggers.append(trigger)
        if not triggers:
            raise InvalidEvent("a proposal needs a trigger")
        evidence = tuple(
            _text(item, "evidence", limit=200)
            for item in _items(self.evidence, "evidence")
        )
        if not evidence:
            raise InvalidEvent("a proposal needs evidence")
        if len(set(evidence)) != len(evidence):
            raise InvalidEvent("proposal evidence must be unique")
        object.__setattr__(self, "phase", phase)
        object.__setattr__(self, "from_level", from_level)
        object.__setattr__(self, "to_level", to_level)
        object.__setattr__(self, "skills", skills)
        object.__setattr__(self, "triggers", triggers)
        object.__setattr__(self, "evidence", evidence)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "task": self.task,
            "phase": self.phase,
            "fromLevel": self.from_level,
            "toLevel": self.to_level,
            "skills": list(self.skills),
            "triggers": [
                {
                    "kind": item["kind"],
                    "reason": item["reason"],
                    "evidence": list(item["evidence"]),
                }
                for item in self.triggers
            ],
            "evidence": list(self.evidence),
            "applied": False,
            "automatic": False,
        }


@dataclass(frozen=True)
class TaskRetro:
    id: str
    identity: tuple
    first_at: str
    last_at: str
    observations: int
    unique: int
    duplicates: int
    attempts: tuple[int, ...]
    last_state: str | None
    route: LevelRoute
    phases: tuple[PhaseRoute, ...]
    rework: tuple[Rework, ...]
    missed: tuple[MissedAlert, ...]
    checks: Mapping
    evidence_count: int
    proposal_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        task_id = _text(self.id, "task")
        identity = _identity(self.identity)
        if identity[1] != task_id:
            raise InvalidEvent("task retrospective identity must match the id")
        object.__setattr__(self, "id", task_id)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "first_at", _timestamp(self.first_at))
        object.__setattr__(self, "last_at", _timestamp(self.last_at))
        if self.last_at < self.first_at:
            raise InvalidEvent("task last_at precedes first_at")
        object.__setattr__(
            self, "attempts", tuple(sorted(set(self.attempts)))
        )
        if not self.attempts:
            raise InvalidEvent("a task retrospective needs an attempt")
        if self.last_state is not None:
            object.__setattr__(
                self, "last_state", _state(self.last_state, "lastState")
            )
        if not isinstance(self.checks, Mapping):
            raise InvalidEvent("checks must be a mapping")
        object.__setattr__(
            self,
            "checks",
            {
                "pass": _integer(self.checks.get("pass", 0), "checks.pass"),
                "fail": _integer(self.checks.get("fail", 0), "checks.fail"),
            },
        )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "identity": list(self.identity),
            "firstAt": self.first_at,
            "lastAt": self.last_at,
            "observations": self.observations,
            "unique": self.unique,
            "duplicates": self.duplicates,
            "attempts": list(self.attempts),
            "lastState": self.last_state,
            "route": self.route.to_dict(),
            "phases": [item.to_dict() for item in self.phases],
            "rework": [item.to_dict() for item in self.rework],
            "missedAlerts": [item.to_dict() for item in self.missed],
            "checks": dict(self.checks),
            "evidence": self.evidence_count,
            "proposalIds": list(self.proposal_ids),
        }


@dataclass(frozen=True)
class Report:
    project: str
    events: Mapping
    route: LevelRoute
    phases: tuple[PhaseRoute, ...]
    tasks: tuple[TaskRetro, ...]
    rework: tuple[Rework, ...]
    missed: tuple[MissedAlert, ...]
    proposals: tuple[Proposal, ...]
    warnings: tuple[Mapping, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _text(self.project, "project"))
        if not isinstance(self.events, Mapping):
            raise InvalidEvent("events must be a mapping")
        if not isinstance(self.route, LevelRoute):
            raise InvalidEvent("the report route must be a LevelRoute")
        tasks = tuple(self.tasks)
        task_ids = [item.id for item in tasks]
        if len(set(task_ids)) != len(task_ids):
            raise InvalidEvent("duplicate task retrospective")
        object.__setattr__(self, "tasks", tasks)
        proposal_ids = [item.id for item in self.proposals]
        if len(set(proposal_ids)) != len(proposal_ids):
            raise InvalidEvent("duplicate skill proposal")
        object.__setattr__(self, "warnings", tuple(dict(item) for item in self.warnings))

    def task(self, task_id: str) -> TaskRetro | None:
        return next((item for item in self.tasks if item.id == task_id), None)

    def proposals_for(self, task_id: str) -> tuple[Proposal, ...]:
        return tuple(
            item for item in self.proposals if item.task == task_id
        )

    def to_dict(self) -> dict:
        return {
            "v": VERSION,
            "project": self.project,
            "events": dict(self.events),
            "route": self.route.to_dict(),
            "phases": [item.to_dict() for item in self.phases],
            "tasks": [item.to_dict() for item in self.tasks],
            "rework": {
                "total": len(self.rework),
                "items": [item.to_dict() for item in self.rework],
            },
            "missedAlerts": {
                "total": len(self.missed),
                "states": sum(
                    len(item.missed) for item in self.missed
                ),
                "missingSeq": sum(
                    item.missing
                    for item in self.missed
                    if item.kind == "sequence_gap"
                ),
                "items": [item.to_dict() for item in self.missed],
            },
            "skillProposals": [item.to_dict() for item in self.proposals],
            "warnings": [dict(item) for item in self.warnings],
        }

    def render(self) -> str:
        rework = len(self.rework)
        missed = len(self.missed)
        lines = [
            f"# Retro - {self.project}",
            "",
            (
                f"- events: {self.events.get('received', 0)} "
                f"(unique {self.events.get('unique', 0)}, "
                f"duplicates {self.events.get('duplicates', 0)})"
            ),
            f"- route: {self.route.level}",
            f"- rework: {rework}",
            f"- missed alerts: {missed}",
            f"- skill proposals: {len(self.proposals)} (not applied)",
        ]
        if not self.tasks:
            lines.extend(["", "No events."])
            return "\n".join(lines)
        lines.extend(["", "## Tasks"])
        for task in self.tasks:
            lines.append(
                f"- {task.id}: attempts {','.join(str(a) for a in task.attempts)}; "
                f"rework {len(task.rework)}; missed {len(task.missed)}; "
                f"level {task.route.level}"
            )
        if self.rework:
            lines.extend(["", "## Rework"])
            for item in self.rework:
                lines.append(
                    f"- {item.task} {item.from_attempt}->{item.to_attempt} "
                    f"at {item.at} in {item.phase} ({item.reason})"
                )
        if self.missed:
            lines.extend(["", "## Missed alerts"])
            for item in self.missed:
                if item.kind == "sequence_gap":
                    lines.append(
                        f"- {item.task} stream {item.stream} seq "
                        f"{item.from_seq}..{item.to_seq} ({item.missing})"
                    )
                else:
                    lines.append(
                        f"- {item.task} {item.from_state}->{item.to_state} "
                        f"missed {','.join(item.missed)}"
                    )
        if self.proposals:
            lines.extend(["", "## Skill proposals (not applied)"])
            for item in self.proposals:
                lines.append(
                    f"- [{item.from_level}->{item.to_level}] {item.task} "
                    f"{item.phase}: {', '.join(item.skills)} "
                    f"(evidence {len(item.evidence)})"
                )
        return "\n".join(lines)


# --------------------------------------------------------------------------
# event normalisation


@dataclass
class _Observed:
    event: Event
    content: str
    count: int
    first_at: str
    last_at: str


def _normalise(
    events: Iterable,
    project: str | None,
) -> tuple[str, list[Event], list[_Observed], dict[str, _Observed]]:
    if isinstance(events, (str, bytes, Mapping)) or not isinstance(
        events, Iterable
    ):
        raise InvalidEvent("events must be an iterable of events")
    received: list[Event] = []
    for raw in events:
        if isinstance(raw, Event):
            received.append(raw)
        elif isinstance(raw, Mapping):
            received.append(Event.from_dict(raw))
        else:
            raise InvalidEvent("an event must be an Event or a mapping")

    projects = {item.project for item in received}
    if project is not None:
        project = _text(project, "project", limit=128)
        if projects - {project}:
            raise ProjectMismatch(
                f"events outside the project {project!r} are not allowed"
            )
    elif len(projects) == 1:
        project = next(iter(projects))
    elif not projects:
        raise InvalidEvent("project is required for an empty event log")
    else:
        raise ProjectMismatch("events must all belong to one project")

    observed: dict[str, _Observed] = {}
    for item in received:
        content = _canonical(item.content())
        key = item.key
        prior = observed.get(key)
        if prior is None:
            observed[key] = _Observed(
                event=item,
                content=content,
                count=1,
                first_at=item.at,
                last_at=item.at,
            )
            continue
        if prior.content != content:
            raise EventConflict(
                f"event {key!r} was observed with different content"
            )
        prior.count += 1
        if item.at < prior.first_at:
            prior.event = item
            prior.first_at = item.at
        if item.at > prior.last_at:
            prior.last_at = item.at

    positions: dict[tuple[str, str, int], str] = {}
    for key, record in observed.items():
        event = record.event
        if event.seq is None:
            continue
        position = (event.task, event.stream, event.seq)
        if position in positions and positions[position] != key:
            raise EventConflict(
                f"two events claim {position[0]}/{position[1]} seq {position[2]}"
            )
        positions[position] = key

    unique = sorted(
        observed.values(), key=lambda record: (record.first_at, record.event.key)
    )
    return project, received, unique, observed


# --------------------------------------------------------------------------
# derivation


def _phase_of(event: Event) -> str:
    if event.phase is not None:
        return event.phase
    if event.kind == "route":
        return ACTION_PHASE.get(event.action, "unmapped")
    if event.kind == "check":
        return "verify"
    for state in (event.to_state, event.from_state):
        if state is not None and state in STATE_PHASE:
            return STATE_PHASE[state]
    return "unmapped"


def _missed_phase(event: Event) -> str:
    """Prefer the phases of the skipped states over the landing state."""
    if event.phase is not None:
        return event.phase
    candidates = sorted(
        {
            STATE_PHASE[state]
            for state in event.missed
            if state in STATE_PHASE
        },
        key=lambda phase: _LEVEL_INDEX[PHASE_LEVEL[phase]],
    )
    if candidates:
        return candidates[-1]
    return _phase_of(event)


def _phase_route(
    phase: str, events: int, tasks: tuple[str, ...]
) -> PhaseRoute:
    level = PHASE_LEVEL[phase]
    roles, skills, human_gate = _level_route(level)
    return PhaseRoute(
        phase=phase,
        level=level,
        roles=roles,
        skills=skills,
        human_gate=human_gate,
        events=events,
        tasks=tasks,
    )


def _task_route(levels: Iterable[str]) -> LevelRoute:
    level = max(levels, key=lambda item: _LEVEL_INDEX[item], default="S0")
    roles, skills, human_gate = _level_route(level)
    return LevelRoute(
        level=level, roles=roles, skills=skills, human_gate=human_gate
    )


def _rework_for(
    task_id: str,
    events: list[Event],
) -> tuple[Rework, ...]:
    """Derive attempt advances, assigning each stale check once."""
    attempts = sorted({event.attempt for event in events})
    checks = sorted(
        (event for event in events if event.kind == "check"),
        key=lambda item: (item.attempt, item.at, item.key),
    )
    claimed: set[str] = set()
    items: list[Rework] = []
    for previous, current in zip(attempts, attempts[1:]):
        if current <= previous:
            continue
        candidates = [event for event in events if event.attempt == current]
        earliest = min(event.at for event in candidates)
        first = min(candidates, key=lambda item: (item.at, item.key))
        prior_events = [event for event in events if event.attempt == previous]
        prior = (
            max(prior_events, key=lambda item: (item.at, item.key))
            if prior_events
            else None
        )
        evidence = {
            event.key for event in candidates if event.at == earliest
        }
        if prior is not None:
            evidence.add(prior.key)
        new_state_reason = next(
            (
                event.reason
                for event in sorted(
                    candidates, key=lambda item: (item.at, item.key)
                )
                if event.kind == "state" and event.reason
            ),
            None,
        )
        reason = (
            new_state_reason
            or (prior.reason if prior else None)
            or first.reason
            or "attempt_advanced"
        )
        invalidated: list[InvalidatedCheck] = []
        for check in checks:
            if check.attempt >= current or check.key in claimed:
                continue
            claimed.add(check.key)
            invalidated.append(
                InvalidatedCheck(
                    check=check.check,
                    verdict=check.verdict,
                    evidence=check.evidence,
                    event=check.key,
                )
            )
        items.append(
            Rework(
                task=task_id,
                phase=_phase_of(prior or first),
                from_attempt=previous,
                to_attempt=current,
                at=earliest,
                reason=reason,
                events=tuple(sorted(evidence)),
                invalidated=tuple(
                    sorted(invalidated, key=lambda item: item.check)
                ),
            )
        )
    return tuple(
        sorted(items, key=lambda item: (item.from_attempt, item.to_attempt))
    )


def _missed_for(
    task_id: str,
    events: list[Event],
) -> tuple[MissedAlert, ...]:
    items: dict[tuple, MissedAlert] = {}

    for event in events:
        if event.kind != "alert" or not event.missed:
            continue
        key = (
            event.task,
            event.stream,
            event.seq,
            event.from_state,
            event.to_state,
            event.missed,
        )
        item = MissedAlert(
            task=task_id,
            phase=_missed_phase(event),
            kind="missed_states",
            at=event.at,
            stream=event.stream,
            from_state=event.from_state,
            to_state=event.to_state,
            missed=event.missed,
            missing=len(event.missed),
            events=(event.key,),
        )
        prior = items.get(key)
        if prior is None:
            items[key] = item
            continue
        merged = tuple(sorted(set(prior.events) | set(item.events)))
        items[key] = MissedAlert(
            task=prior.task,
            phase=prior.phase,
            kind=prior.kind,
            at=min(prior.at, item.at),
            stream=prior.stream,
            from_state=prior.from_state,
            to_state=prior.to_state,
            missed=prior.missed,
            missing=prior.missing,
            events=merged,
        )

    streams: dict[tuple[str, str], list[Event]] = {}
    for event in events:
        if event.seq is not None:
            streams.setdefault((event.task, event.stream), []).append(event)
    for (stream_task, stream), members in sorted(streams.items()):
        ordered = sorted(
            {event.seq: event for event in members}.items()
        )
        for (left_seq, left), (right_seq, right) in zip(ordered, ordered[1:]):
            if right_seq <= left_seq + 1:
                continue
            key = (stream_task, stream, left_seq, right_seq, "gap")
            items[key] = MissedAlert(
                task=task_id,
                phase=_phase_of(right),
                kind="sequence_gap",
                at=right.at,
                stream=stream,
                from_state=None,
                to_state=None,
                missed=(),
                missing=right_seq - left_seq - 1,
                events=(left.key, right.key),
                from_seq=left_seq,
                to_seq=right_seq,
            )

    return tuple(
        sorted(
            items.values(),
            key=lambda item: (
                item.at,
                item.kind,
                item.stream,
                item.events,
            ),
        )
    )


def _proposal_id(
    project: str,
    task: str,
    phase: str,
    from_level: str,
    to_level: str,
    skills: tuple[str, ...],
) -> str:
    material = {
        "v": VERSION,
        "project": project,
        "task": task,
        "phase": phase,
        "from": from_level,
        "to": to_level,
        "skills": list(skills),
    }
    return hashlib.sha256(_canonical(material).encode("utf-8")).hexdigest()


def _proposals_for(
    project: str,
    task_id: str,
    events: list[Event],
    rework: tuple[Rework, ...],
    missed: tuple[MissedAlert, ...],
) -> tuple[Proposal, ...]:
    """Build evidence-backed proposals; never apply them.

    At most one proposal is kept per task and phase. When two triggers point
    at different levels, the higher level wins and the lower trigger is
    merged into it, so the report does not recommend the same control twice.
    """
    known = {event.key for event in events}
    drafts: dict[str, dict] = {}

    def add(
        phase: str,
        to_level: str,
        kind: str,
        reason: str,
        evidence: Iterable[str],
    ) -> None:
        from_level = PHASE_LEVEL[phase]
        if _LEVEL_INDEX[to_level] <= _LEVEL_INDEX[from_level]:
            return
        evidence = tuple(sorted({item for item in evidence if item}))
        if not evidence:
            return
        if set(evidence) - known:
            raise InvalidEvent("a proposal cites an unknown event")
        draft = drafts.get(phase)
        if draft is None:
            draft = {
                "phase": phase,
                "from_level": from_level,
                "to_level": to_level,
                "triggers": [],
                "evidence": set(),
            }
            drafts[phase] = draft
        elif _LEVEL_INDEX[to_level] > _LEVEL_INDEX[draft["to_level"]]:
            draft["to_level"] = to_level
        trigger = {
            "kind": kind,
            "reason": reason,
            "evidence": list(evidence),
        }
        if trigger not in draft["triggers"]:
            draft["triggers"].append(trigger)
        draft["evidence"].update(evidence)

    for item in rework:
        if item.phase not in ("implement", "verify"):
            continue
        evidence = list(item.events)
        evidence.extend(check.event for check in item.invalidated)
        add(
            item.phase,
            "S2",
            "rework",
            f"rework {item.from_attempt} to {item.to_attempt}",
            evidence,
        )

    for item in missed:
        add(
            item.phase,
            "S3",
            item.kind,
            f"{item.missing} missed in {item.phase}",
            item.events,
        )

    blocked: dict[tuple[str, str], list[Event]] = {}
    for event in events:
        if event.kind == "route" and event.status == "blocked":
            blocked.setdefault((_phase_of(event), event.reason), []).append(event)
    for (phase, reason), members in sorted(blocked.items()):
        if len(members) < REPEAT_THRESHOLD:
            continue
        add(
            phase,
            "S2",
            "blocked_route",
            f"{len(members)} blocked {reason}",
            [event.key for event in members],
        )

    proposals: list[Proposal] = []
    for draft in drafts.values():
        skills = tuple(
            sorted(
                set(_route_for(draft["to_level"]).skills)
                - set(_route_for(draft["from_level"]).skills)
            )
        )
        if not skills:
            continue
        triggers = tuple(
            sorted(
                draft["triggers"],
                key=lambda item: (
                    item["kind"],
                    item["reason"],
                    item["evidence"],
                ),
            )
        )
        evidence = tuple(sorted(draft["evidence"]))
        proposals.append(
            Proposal(
                id=_proposal_id(
                    project,
                    task_id,
                    draft["phase"],
                    draft["from_level"],
                    draft["to_level"],
                    skills,
                ),
                task=task_id,
                phase=draft["phase"],
                from_level=draft["from_level"],
                to_level=draft["to_level"],
                skills=skills,
                triggers=triggers,
                evidence=evidence,
            )
        )
    return tuple(
        sorted(
            proposals,
            key=lambda item: (
                item.phase,
                _LEVEL_INDEX[item.to_level],
                item.id,
            ),
        )
    )


def _task_retro(
    project: str, task_id: str, records: list[_Observed]
) -> tuple[TaskRetro, list[dict], tuple[Proposal, ...]]:
    events = sorted(
        (record.event for record in records),
        key=lambda item: (item.at, item.key),
    )
    observations = sum(record.count for record in records)
    unique = len(records)
    phase_counts: dict[str, int] = {}
    for event in events:
        phase = _phase_of(event)
        phase_counts[phase] = phase_counts.get(phase, 0) + 1
    phases = tuple(
        _phase_route(phase, phase_counts[phase], (task_id,))
        for phase in PHASES
        if phase_counts.get(phase)
    )
    levels = [PHASE_LEVEL[item.phase] for item in phases]
    route = _task_route(levels)
    attempts = tuple(sorted({event.attempt for event in events}))
    last = max(events, key=lambda item: (item.at, item.key))
    last_state = next(
        (
            event.to_state
            for event in reversed(events)
            if event.to_state is not None
        ),
        None,
    )
    checks = {"pass": 0, "fail": 0}
    evidence: set[str] = set()
    for event in events:
        if event.kind == "check":
            checks[event.verdict] += 1
            evidence.update(event.evidence)
    rework = _rework_for(task_id, events)
    missed = _missed_for(task_id, events)
    proposals = _proposals_for(project, task_id, events, rework, missed)

    warnings: list[dict] = []
    unmapped = phase_counts.get("unmapped", 0)
    if unmapped:
        warnings.append(
            {"code": "unmapped_phase", "task": task_id, "events": unmapped}
        )
    first_at = {attempt: None for attempt in attempts}
    for event in events:
        current = first_at[event.attempt]
        if current is None or event.at < current:
            first_at[event.attempt] = event.at
    ordered = [first_at[attempt] for attempt in attempts if first_at[attempt]]
    if ordered != sorted(ordered):
        warnings.append(
            {"code": "attempt_time_order", "task": task_id}
        )

    return TaskRetro(
        id=task_id,
        identity=last.identity,
        first_at=min(record.first_at for record in records),
        last_at=max(record.last_at for record in records),
        observations=observations,
        unique=unique,
        duplicates=observations - unique,
        attempts=attempts,
        last_state=last_state,
        route=route,
        phases=phases,
        rework=rework,
        missed=missed,
        checks=checks,
        evidence_count=len(evidence),
        proposal_ids=tuple(item.id for item in proposals),
    ), warnings, proposals


def retro(events: Iterable, *, project: str | None = None) -> Report:
    """Derive one deterministic retrospective from an event stream.

    ``events`` is a finite iterable of ``Event`` values or event mappings in
    the schema described by ``Event``. No store, clock, file or network is
    touched. Duplicate observations are collapsed; two different claims for
    the same event id are a hard error rather than a silent choice.
    """
    project, received, unique, _ = _normalise(events, project)
    by_task: dict[str, list[_Observed]] = {}
    for record in unique:
        by_task.setdefault(record.event.task, []).append(record)

    tasks: list[TaskRetro] = []
    rework: list[Rework] = []
    missed: list[MissedAlert] = []
    proposals: list[Proposal] = []
    warnings: list[dict] = []
    phase_counts: dict[str, int] = {}
    phase_tasks: dict[str, set[str]] = {}

    for task_id in sorted(by_task):
        task, task_warnings, task_proposals = _task_retro(
            project, task_id, by_task[task_id]
        )
        tasks.append(task)
        rework.extend(task.rework)
        missed.extend(task.missed)
        proposals.extend(task_proposals)
        warnings.extend(task_warnings)
        for event in (record.event for record in by_task[task_id]):
            phase = _phase_of(event)
            phase_counts[phase] = phase_counts.get(phase, 0) + 1
            phase_tasks.setdefault(phase, set()).add(task_id)

    phases = tuple(
        _phase_route(
            phase,
            phase_counts[phase],
            tuple(sorted(phase_tasks[phase])),
        )
        for phase in PHASES
        if phase_counts.get(phase)
    )
    route = _task_route([item.route.level for item in tasks])
    by_kind: dict[str, int] = {}
    by_task: dict[str, int] = {}
    for record in unique:
        by_kind[record.event.kind] = by_kind.get(record.event.kind, 0) + 1
        by_task[record.event.task] = by_task.get(record.event.task, 0) + 1

    unique_warnings: dict[str, dict] = {}
    for warning in warnings:
        unique_warnings[_canonical(warning)] = warning
    summary = {
        "received": len(received),
        "unique": len(unique),
        "duplicates": len(received) - len(unique),
        "byKind": dict(sorted(by_kind.items())),
        "byTask": dict(sorted(by_task.items())),
        "first": unique[0].first_at if unique else None,
        "last": max((item.last_at for item in unique), default=None),
    }
    return Report(
        project=project,
        events=summary,
        route=route,
        phases=phases,
        tasks=tuple(tasks),
        rework=tuple(
            sorted(
                rework,
                key=lambda item: (item.task, item.from_attempt, item.to_attempt),
            )
        ),
        missed=tuple(
            sorted(
                missed,
                key=lambda item: (item.task, item.at, item.kind, item.events),
            )
        ),
        proposals=tuple(
            sorted(
                proposals,
                key=lambda item: (
                    item.task,
                    item.phase,
                    _LEVEL_INDEX[item.to_level],
                    item.id,
                ),
            )
        ),
        warnings=tuple(
            unique_warnings[key] for key in sorted(unique_warnings)
        ),
    )


# --------------------------------------------------------------------------
# handoff adapter


def _hop_id(hop: handoff.Hop) -> str:
    material = {
        "v": VERSION,
        "project": hop.project,
        "task": hop.task,
        "identity": list(hop.identity),
        "action": hop.action,
        "role": hop.role,
        "actor": hop.actor,
        "supervisor": hop.supervisor,
        "status": hop.status,
        "reason": hop.reason,
        "context": hop.context_fingerprint,
        "request": hop.request_id,
    }
    return hashlib.sha256(_canonical(material).encode("utf-8")).hexdigest()


def from_handoff(
    report: handoff.HandoffReport, *, observed_at: object
) -> tuple[Event, ...]:
    """Convert the hops of one handoff report into route events.

    ``observed_at`` is the caller's observation time; this module has no
    clock. Re-observing the same report produces the same event ids, so a
    retrospective deduplicates repeated routes instead of inflating counts.
    """
    if not isinstance(report, handoff.HandoffReport):
        raise InvalidEvent("from_handoff needs a HandoffReport")
    at = _timestamp(observed_at, "observed_at")
    events = []
    for hop in report.hops:
        events.append(
            Event(
                project=hop.project,
                task=hop.task,
                at=at,
                kind="route",
                identity=hop.identity,
                id=_hop_id(hop),
                action=hop.action,
                role=hop.role,
                status=hop.status,
                reason=hop.reason,
            )
        )
    return tuple(events)


__all__ = [
    "VERSION",
    "KINDS",
    "PHASES",
    "PHASE_LEVEL",
    "LEVELS",
    "REPEAT_THRESHOLD",
    "RetroError",
    "InvalidEvent",
    "ProjectMismatch",
    "EventConflict",
    "Event",
    "LevelRoute",
    "PhaseRoute",
    "InvalidatedCheck",
    "Rework",
    "MissedAlert",
    "Proposal",
    "TaskRetro",
    "Report",
    "from_handoff",
    "retro",
]
