#!/usr/bin/env python3
"""SLP/2 handoff: connect durable context, dispatch plan and S0-S4 roles.

Scope (``plans/slp-v2/handoff.md``): route the actions already decided by
``slp/dispatch.py`` to the cast selected by ``slp/roles.py``, using the durable
``slp/context.py`` snapshot as the only task memory. This module is a
*decision/reporting* layer:

  * it never calls ``Dispatcher.tick`` or ``Dispatcher.reconcile``;
  * it never claims, prepares, starts, binds, retries, accepts, releases or
    settles anything;
  * it never calls the T3 CLI or the dispatch adapter;
  * it never writes the store, a profile, a journal or live state.

The only writes are in-memory report objects. The caller may read a route and
then use the existing guarded dispatch path; nothing here is a second launch
path.

Role wiring made explicit by this phase:

  * **supervisor** - required by the cast, carried on every hop, and the
    recipient of human/safety escalations. There is no default supervisor.
  * **peer** - the dispatcher owner; it must be one of the cast implementers
    (or the supervisor for an S0 direct route).
  * **independent reviewer** - the cast ``independent-reviewer`` at S2+, or the
    cast QA at S1. It must not be a writer of the current attempt.
  * **Harison lead adapter** - an explicit port for integration/dependency
    escalations. A lead handoff becomes ``acknowledged`` only after a valid,
    identity-bound acknowledgement; otherwise it stays ``waiting``. Harison is
    proposed but not connected, so the default adapter reports unavailable.

The acknowledgement binds the seven-field v1 identity
``project, id, revision, attempt, thread_id, latest_run_id, build`` and the
context fingerprint. A spoofed, stale or foreign acknowledgement is rejected,
never treated as ready.
"""

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone

from . import context as context_module
from . import dispatch, roles
from .store import Store, StoreError

VERSION = 1

#: Route outcomes. ``ready`` can proceed through the guarded dispatch path;
#: ``acknowledged`` is a lead route with a valid acknowledgement; ``waiting``
#: is a hold, never a dispatch; ``blocked`` is a fail-closed route error.
STATUSES = ("ready", "acknowledged", "waiting", "blocked")

ROLE_SUPERVISOR = "supervisor"
ROLE_PEER = "peer"
ROLE_LEAD = "lead"
ROLE_REVIEWER = "independent-reviewer"
ROLE_QA = "qa"
ROLES = (ROLE_SUPERVISOR, ROLE_PEER, ROLE_LEAD, ROLE_REVIEWER, ROLE_QA)

#: Dispatch reasons that must stay with the supervisor: they need human
#: intent/safety input, not an integration decision.
SUPERVISOR_REASONS = frozenset({"sensitive_task", "waiting_input"})

#: Reasons produced by this layer, in addition to the reused dispatch reasons.
REASONS = (
    "context_missing",
    "context_stale",
    "duplicate_action",
    "human_gate",
    "lead_acknowledged",
    "lead_ack_rejected",
    "lead_error",
    "lead_unavailable",
    "missing_checks",
    "no_independent_reviewer",
    "self_review",
    "stale_evidence",
    "task_unreadable",
    "unknown_dependency",
    "unsupported_action",
)

#: Identity tuple reused from the v1 contract.
Identity = tuple[str, str, int, int, str | None, str | None, str | None]

_HEX = frozenset("0123456789abcdef")


class HandoffError(Exception):
    """Base class for a fail-closed handoff rejection."""


class InvalidHandoff(HandoffError, ValueError):
    """A route, request, acknowledgement or report is malformed."""


class ProjectMismatch(InvalidHandoff):
    """The dispatcher and the context do not cover the same project."""


class CastMismatch(InvalidHandoff):
    """The dispatcher owner/lead adapter does not match the cast."""


class ForeignAction(InvalidHandoff):
    """A dispatch action belongs to another project."""


class DuplicateAction(InvalidHandoff):
    """The same task/action appears twice in one plan."""


class InvalidLeadAck(InvalidHandoff):
    """A lead acknowledgement is malformed, stale or for another request."""


class LeadTransportError(HandoffError):
    """The lead transport failed; the route must wait, not guess."""

    def __init__(self, message: str, *, kind: str = "Exception"):
        super().__init__(message)
        self.kind = kind


class LeadUnavailable(Exception):
    """A transport may raise this to say the lead is currently unavailable."""


# --------------------------------------------------------------------------
# validation


def _text(value: object, field_name: str, *, limit: int = 256) -> str:
    if not isinstance(value, str):
        raise InvalidHandoff(f"{field_name} must be a string")
    text = value.strip()
    if not text:
        raise InvalidHandoff(f"{field_name} must not be empty")
    if len(text) > limit:
        raise InvalidHandoff(f"{field_name} is longer than {limit} characters")
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        raise InvalidHandoff(f"{field_name} contains control characters")
    return text


def _optional_text(
    value: object, field_name: str, *, limit: int = 256
) -> str | None:
    if value is None:
        return None
    return _text(value, field_name, limit=limit)


def _integer(value: object, field_name: str, *, minimum: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise InvalidHandoff(f"{field_name} must be an integer")
    if value < minimum:
        raise InvalidHandoff(f"{field_name} must be >= {minimum}")
    return value


def _identity(value: object, field_name: str = "identity") -> Identity:
    if isinstance(value, list):
        value = tuple(value)
    if not isinstance(value, tuple) or len(value) != 7:
        raise InvalidHandoff(f"{field_name} must have seven fields")
    project = _text(value[0], f"{field_name}.project", limit=128)
    task = _text(value[1], f"{field_name}.task", limit=128)
    revision = _integer(value[2], f"{field_name}.revision")
    attempt = _integer(value[3], f"{field_name}.attempt")
    thread_id = _optional_text(value[4], f"{field_name}.threadId", limit=200)
    latest_run_id = _optional_text(value[5], f"{field_name}.latestRunId", limit=256)
    build = _optional_text(value[6], f"{field_name}.build", limit=128)
    return (project, task, revision, attempt, thread_id, latest_run_id, build)


def _fingerprint(value: object, field_name: str = "context_fingerprint") -> str:
    text = _text(value, field_name, limit=64)
    if len(text) != 64 or any(char not in _HEX for char in text):
        raise InvalidHandoff(f"{field_name} must be 64 lowercase hex characters")
    return text


def _timestamp(value: object, field_name: str = "at") -> str:
    text = _text(value, field_name, limit=64)
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidHandoff(
            f"{field_name} must be an ISO-8601 timestamp"
        ) from exc
    if moment.tzinfo is None:
        raise InvalidHandoff(f"{field_name} must include a timezone")
    return moment.astimezone(timezone.utc).isoformat()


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
        raise InvalidHandoff("value must be JSON-native") from exc


def _json_object(value: object, field_name: str) -> dict:
    if not isinstance(value, Mapping):
        raise InvalidHandoff(f"{field_name} must be a mapping")
    try:
        normalised = json.loads(_canonical(dict(value)))
    except InvalidHandoff:
        raise
    if not isinstance(normalised, dict):
        raise InvalidHandoff(f"{field_name} must be a JSON object")
    return normalised


def _warning_key(warning: Mapping) -> str:
    return _canonical(warning)


# --------------------------------------------------------------------------
# lead protocol


def request_id_for(
    project: str,
    task: str,
    identity: Identity,
    context_fingerprint: str,
    action: str,
    reason: str,
    supervisor: str,
    lead: str,
    summary: Mapping,
) -> str:
    """Deterministic id binding a lead request to identity and context."""
    material = {
        "v": VERSION,
        "project": project,
        "task": task,
        "identity": list(identity),
        "context_fingerprint": context_fingerprint,
        "action": action,
        "reason": reason,
        "supervisor": supervisor,
        "lead": lead,
        "summary": dict(summary),
    }
    return hashlib.sha256(_canonical(material).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class LeadRequest:
    """One explicit handoff to the lead, bound to the current identity."""

    request_id: str
    project: str
    task: str
    identity: Identity
    context_fingerprint: str
    action: str
    reason: str
    supervisor: str
    lead: str
    summary: Mapping = field(default_factory=dict)

    def __post_init__(self) -> None:
        request_id = _fingerprint(self.request_id, "request_id")
        project = _text(self.project, "project", limit=128)
        task = _text(self.task, "task", limit=128)
        identity = _identity(self.identity)
        fingerprint = _fingerprint(self.context_fingerprint)
        action = _text(self.action, "action", limit=64)
        reason = _text(self.reason, "reason", limit=128)
        supervisor = _text(self.supervisor, "supervisor", limit=128)
        lead = _text(self.lead, "lead", limit=128)
        summary = _json_object(self.summary, "summary")
        object.__setattr__(self, "request_id", request_id)
        object.__setattr__(self, "project", project)
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "context_fingerprint", fingerprint)
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "supervisor", supervisor)
        object.__setattr__(self, "lead", lead)
        object.__setattr__(self, "summary", summary)
        if identity[0] != project or identity[1] != task:
            raise InvalidHandoff("a lead request identity must match project/task")
        expected = request_id_for(
            project, task, identity, fingerprint, action, reason,
            supervisor, lead, summary,
        )
        if request_id != expected:
            raise InvalidHandoff("request_id does not match the request content")

    def to_dict(self) -> dict:
        return {
            "v": VERSION,
            "request_id": self.request_id,
            "project": self.project,
            "task": self.task,
            "identity": list(self.identity),
            "context_fingerprint": self.context_fingerprint,
            "action": self.action,
            "reason": self.reason,
            "supervisor": self.supervisor,
            "lead": self.lead,
            "summary": dict(self.summary),
        }


@dataclass(frozen=True)
class LeadAck:
    """A lead's explicit acknowledgement of one exact request."""

    request_id: str
    project: str
    task: str
    identity: Identity
    context_fingerprint: str
    lead: str
    at: str
    note: str | None = None

    def __post_init__(self) -> None:
        request_id = _fingerprint(self.request_id, "request_id")
        project = _text(self.project, "project", limit=128)
        task = _text(self.task, "task", limit=128)
        identity = _identity(self.identity)
        fingerprint = _fingerprint(self.context_fingerprint)
        lead = _text(self.lead, "lead", limit=128)
        at = _timestamp(self.at)
        note = _optional_text(self.note, "note", limit=1024)
        if note is not None:
            note = context_module.redact(note)[0]
        object.__setattr__(self, "request_id", request_id)
        object.__setattr__(self, "project", project)
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "context_fingerprint", fingerprint)
        object.__setattr__(self, "lead", lead)
        object.__setattr__(self, "at", at)
        object.__setattr__(self, "note", note)
        if identity[0] != project or identity[1] != task:
            raise InvalidLeadAck("an acknowledgement identity must match project/task")

    @classmethod
    def from_dict(cls, raw: object) -> "LeadAck":
        if not isinstance(raw, Mapping):
            raise InvalidLeadAck("a lead acknowledgement must be a mapping")
        if any(not isinstance(key, str) for key in raw):
            raise InvalidLeadAck(
                "lead acknowledgement fields must be strings"
            )
        allowed = {
            "v",
            "request_id",
            "project",
            "task",
            "identity",
            "context_fingerprint",
            "lead",
            "at",
            "note",
        }
        unknown = sorted(set(raw) - allowed)
        if unknown:
            raise InvalidLeadAck(
                f"unknown lead acknowledgement fields: {sorted(unknown)}"
            )
        if "v" in raw:
            if (
                not isinstance(raw["v"], int)
                or isinstance(raw["v"], bool)
                or raw["v"] != VERSION
            ):
                raise InvalidLeadAck("unsupported lead acknowledgement version")
        missing = [
            name
            for name in (
                "request_id",
                "project",
                "task",
                "identity",
                "context_fingerprint",
                "lead",
                "at",
            )
            if name not in raw
        ]
        if missing:
            raise InvalidLeadAck(
                f"missing lead acknowledgement fields: {missing}"
            )
        try:
            identity = _identity(raw["identity"], "ack.identity")
        except InvalidHandoff as exc:
            raise InvalidLeadAck(str(exc)) from exc
        try:
            return cls(
                request_id=raw["request_id"],
                project=raw["project"],
                task=raw["task"],
                identity=identity,
                context_fingerprint=raw["context_fingerprint"],
                lead=raw["lead"],
                at=raw["at"],
                note=raw.get("note"),
            )
        except InvalidHandoff as exc:
            raise InvalidLeadAck(str(exc)) from exc

    def matches(self, request: LeadRequest) -> bool:
        return (
            isinstance(request, LeadRequest)
            and self.request_id == request.request_id
            and self.project == request.project
            and self.task == request.task
            and self.identity == request.identity
            and self.context_fingerprint == request.context_fingerprint
            and self.lead == request.lead
        )

    def to_dict(self) -> dict:
        payload = {
            "v": VERSION,
            "request_id": self.request_id,
            "project": self.project,
            "task": self.task,
            "identity": list(self.identity),
            "context_fingerprint": self.context_fingerprint,
            "lead": self.lead,
            "at": self.at,
        }
        if self.note is not None:
            payload["note"] = self.note
        return payload


class LeadPort:
    """The explicit lead port. The base port is disconnected by design."""

    name = "lead"

    @property
    def available(self) -> bool:
        return False

    def request(self, request: LeadRequest) -> LeadAck | None:
        if not isinstance(request, LeadRequest):
            raise InvalidHandoff("lead port needs a LeadRequest")
        return None


class HarisonLeadAdapter(LeadPort):
    """Harison lead adapter over a caller-supplied local transport.

    ``transport`` is a callable receiving the request document and returning
    either an acknowledgement mapping/``LeadAck`` or ``None``. No transport is
    configured by default: Harison is proposed, not connected, so every lead
    route waits. A transport may raise ``LeadUnavailable`` to report a
    temporary outage; it must never return a bare truthy value.
    """

    def __init__(self, transport=None, *, name: str = "harison"):
        self.name = _text(name, "lead name", limit=128)
        if transport is not None and not callable(transport):
            raise InvalidHandoff("lead transport must be callable or None")
        self._transport = transport

    @property
    def available(self) -> bool:
        return callable(self._transport)

    def request(self, request: LeadRequest) -> LeadAck | None:
        if not isinstance(request, LeadRequest):
            raise InvalidHandoff("lead port needs a LeadRequest")
        if request.lead != self.name:
            raise InvalidHandoff("request lead does not match this adapter")
        if not self.available:
            return None
        try:
            raw = self._transport(request.to_dict())
        except LeadUnavailable:
            return None
        except Exception as exc:  # noqa: BLE001 - fail closed, never guess
            raise LeadTransportError(
                f"lead transport failed: {type(exc).__name__}",
                kind=type(exc).__name__,
            ) from exc
        if raw is None:
            return None
        if isinstance(raw, LeadAck):
            ack = raw
        elif isinstance(raw, Mapping):
            try:
                ack = LeadAck.from_dict(raw)
            except InvalidHandoff as exc:
                raise InvalidLeadAck(str(exc)) from exc
        else:
            raise InvalidLeadAck("lead acknowledgement must be a mapping")
        if not ack.matches(request):
            raise InvalidLeadAck(
                "lead acknowledgement does not match the request identity"
            )
        return ack


# --------------------------------------------------------------------------
# reports


@dataclass(frozen=True)
class CastBinding:
    """The explicit actors this route uses; no role is inferred at run time."""

    level: str
    supervisor: str
    peer: str
    peer_role: str
    reviewer: str | None
    reviewer_role: str | None
    lead: str | None
    human: str | None
    skills: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "level", _text(self.level, "level", limit=2))
        if self.level not in roles.LEVELS:
            raise InvalidHandoff(f"unknown PStack level {self.level!r}")
        object.__setattr__(
            self, "supervisor", _text(self.supervisor, "supervisor", limit=128)
        )
        object.__setattr__(self, "peer", _text(self.peer, "peer", limit=128))
        if self.peer_role not in ("implementer", "supervisor"):
            raise InvalidHandoff("peer_role must be implementer or supervisor")
        object.__setattr__(
            self,
            "reviewer",
            _optional_text(self.reviewer, "reviewer", limit=128),
        )
        if self.reviewer_role not in (None, "independent-reviewer", "qa"):
            raise InvalidHandoff("unknown reviewer role")
        if (self.reviewer is None) != (self.reviewer_role is None):
            raise InvalidHandoff("reviewer and reviewer_role must agree")
        object.__setattr__(
            self, "lead", _optional_text(self.lead, "lead", limit=128)
        )
        object.__setattr__(
            self, "human", _optional_text(self.human, "human", limit=128)
        )
        object.__setattr__(
            self,
            "skills",
            tuple(_text(item, "skill", limit=128) for item in self.skills),
        )

    def to_dict(self) -> dict:
        return {
            "level": self.level,
            "supervisor": self.supervisor,
            "peer": self.peer,
            "peerRole": self.peer_role,
            "reviewer": self.reviewer,
            "reviewerRole": self.reviewer_role,
            "lead": self.lead,
            "human": self.human,
            "skills": list(self.skills),
        }


@dataclass(frozen=True)
class Hop:
    """One dispatch action routed to one explicit actor."""

    action: str
    task: str
    project: str
    identity: Identity
    role: str
    actor: str
    supervisor: str
    status: str
    reason: str
    context_fingerprint: str
    detail: Mapping = field(default_factory=dict)
    request: LeadRequest | None = None
    ack: LeadAck | None = None

    def __post_init__(self) -> None:
        action = _text(self.action, "action", limit=64)
        task = _text(self.task, "task", limit=128)
        project = _text(self.project, "project", limit=128)
        identity = _identity(self.identity)
        if self.role not in ROLES:
            raise InvalidHandoff(f"unknown hop role {self.role!r}")
        actor = _text(self.actor, "actor", limit=128)
        supervisor = _text(self.supervisor, "supervisor", limit=128)
        if self.status not in STATUSES:
            raise InvalidHandoff(f"unknown hop status {self.status!r}")
        reason = _text(self.reason, "reason", limit=128)
        fingerprint = _fingerprint(self.context_fingerprint)
        detail = _json_object(self.detail, "detail")
        object.__setattr__(self, "action", action)
        object.__setattr__(self, "task", task)
        object.__setattr__(self, "project", project)
        object.__setattr__(self, "identity", identity)
        object.__setattr__(self, "actor", actor)
        object.__setattr__(self, "supervisor", supervisor)
        object.__setattr__(self, "reason", reason)
        object.__setattr__(self, "context_fingerprint", fingerprint)
        object.__setattr__(self, "detail", detail)
        if identity[0] != project or identity[1] != task:
            raise InvalidHandoff("hop identity must match project/task")
        if self.request is not None:
            if not isinstance(self.request, LeadRequest):
                raise InvalidHandoff("hop request must be a LeadRequest")
            if self.role != ROLE_LEAD:
                raise InvalidHandoff("only a lead hop may carry a request")
            if (
                self.request.project != project
                or self.request.task != task
                or self.request.identity != identity
                or self.request.context_fingerprint != fingerprint
            ):
                raise InvalidHandoff("hop request does not match the hop identity")
        if self.ack is not None:
            if not isinstance(self.ack, LeadAck):
                raise InvalidHandoff("hop ack must be a LeadAck")
            if self.request is None or not self.ack.matches(self.request):
                raise InvalidHandoff("hop ack does not match its request")
            if self.status != "acknowledged":
                raise InvalidHandoff("a hop with an ack must be acknowledged")
        if self.status == "acknowledged" and (
            self.request is None or self.ack is None
        ):
            raise InvalidHandoff("an acknowledged hop needs a request and ack")

    @property
    def request_id(self) -> str | None:
        return self.request.request_id if self.request else None

    def to_dict(self) -> dict:
        return {
            "action": self.action,
            "task": self.task,
            "project": self.project,
            "identity": list(self.identity),
            "role": self.role,
            "actor": self.actor,
            "supervisor": self.supervisor,
            "status": self.status,
            "reason": self.reason,
            "context_fingerprint": self.context_fingerprint,
            "detail": dict(self.detail),
            "request": self.request.to_dict() if self.request else None,
            "ack": self.ack.to_dict() if self.ack else None,
        }


@dataclass(frozen=True)
class HandoffReport:
    """A complete, deterministic handoff route. It performs no action."""

    project: str
    supervisor: str
    cast: CastBinding
    context_fingerprint: str
    context_version: int
    lead: str | None
    lead_available: bool
    hops: tuple[Hop, ...] = ()
    warnings: tuple[Mapping, ...] = ()
    diagnostics: Mapping = field(default_factory=dict)

    def __post_init__(self) -> None:
        project = _text(self.project, "project", limit=128)
        supervisor = _text(self.supervisor, "supervisor", limit=128)
        if not isinstance(self.cast, CastBinding):
            raise InvalidHandoff("cast must be a CastBinding")
        if self.cast.supervisor != supervisor:
            raise InvalidHandoff("report supervisor must match the cast")
        fingerprint = _fingerprint(self.context_fingerprint)
        version = _integer(self.context_version, "context version")
        lead = _optional_text(self.lead, "lead", limit=128)
        if lead != self.cast.lead:
            raise InvalidHandoff("report lead must match the cast")
        if not isinstance(self.lead_available, bool):
            raise InvalidHandoff("lead_available must be a boolean")
        if lead is None and self.lead_available:
            raise InvalidHandoff("a disconnected cast cannot have an available lead")
        hops = tuple(self.hops)
        if not all(isinstance(hop, Hop) for hop in hops):
            raise InvalidHandoff("hops must be Hop values")
        for hop in hops:
            if hop.project != project or hop.supervisor != supervisor:
                raise InvalidHandoff(
                    "every hop must carry the report project/supervisor"
                )
            if hop.context_fingerprint != fingerprint:
                raise InvalidHandoff("every hop must carry the report fingerprint")
            if hop.role == ROLE_PEER:
                if hop.actor != self.cast.peer:
                    raise InvalidHandoff("a peer hop must use the bound peer")
            elif hop.role == ROLE_SUPERVISOR:
                if hop.actor != self.cast.supervisor:
                    raise InvalidHandoff(
                        "a supervisor hop must use the bound supervisor"
                    )
            elif hop.role == ROLE_LEAD:
                if self.lead is None or hop.actor != self.lead:
                    raise InvalidHandoff("a lead hop must use the bound lead")
                if hop.request is None:
                    raise InvalidHandoff("a lead hop needs an explicit request")
            elif hop.role in (ROLE_REVIEWER, ROLE_QA):
                if self.cast.reviewer is None or hop.actor != self.cast.reviewer:
                    raise InvalidHandoff(
                        "a review hop must use the bound reviewer"
                    )
                if hop.role != self.cast.reviewer_role:
                    raise InvalidHandoff(
                        "a review hop role must match the binding"
                    )
        warnings = tuple(
            _json_object(warning, "warning") for warning in self.warnings
        )
        warnings = tuple(sorted(warnings, key=_warning_key))
        diagnostics = _json_object(self.diagnostics, "diagnostics")
        object.__setattr__(self, "project", project)
        object.__setattr__(self, "supervisor", supervisor)
        object.__setattr__(self, "context_fingerprint", fingerprint)
        object.__setattr__(self, "context_version", version)
        object.__setattr__(self, "lead", lead)
        object.__setattr__(self, "hops", hops)
        object.__setattr__(self, "warnings", warnings)
        object.__setattr__(self, "diagnostics", diagnostics)

    @property
    def waiting(self) -> tuple[Hop, ...]:
        return tuple(hop for hop in self.hops if hop.status == "waiting")

    @property
    def blocked(self) -> tuple[Hop, ...]:
        return tuple(hop for hop in self.hops if hop.status == "blocked")

    @property
    def acknowledged(self) -> tuple[Hop, ...]:
        return tuple(hop for hop in self.hops if hop.status == "acknowledged")

    @property
    def ready(self) -> tuple[Hop, ...]:
        return tuple(
            hop for hop in self.hops if hop.status in ("ready", "acknowledged")
        )

    @property
    def counts(self) -> dict:
        return {
            status: sum(1 for hop in self.hops if hop.status == status)
            for status in STATUSES
        }

    def to_dict(self) -> dict:
        return {
            "v": VERSION,
            "project": self.project,
            "supervisor": self.supervisor,
            "cast": self.cast.to_dict(),
            "context": {
                "v": self.context_version,
                "fingerprint": self.context_fingerprint,
            },
            "lead": {
                "name": self.lead,
                "available": self.lead_available,
                "acknowledged": len(self.acknowledged),
            },
            "counts": self.counts,
            "hops": [hop.to_dict() for hop in self.hops],
            "warnings": [dict(warning) for warning in self.warnings],
            "diagnostics": dict(self.diagnostics),
        }

    def render(self) -> str:
        lead = (
            f"{self.lead} ({'available' if self.lead_available else 'unavailable'})"
            if self.lead
            else "-"
        )
        lines = [
            f"# Handoff - {self.project}",
            "",
            f"- supervisor: {self.supervisor}",
            f"- lead: {lead}",
            f"- level: {self.cast.level}",
            f"- context: {self.context_fingerprint}",
            (
                f"- routes: {len(self.hops)} "
                f"(ready {self.counts['ready']}, "
                f"acknowledged {self.counts['acknowledged']}, "
                f"waiting {self.counts['waiting']}, "
                f"blocked {self.counts['blocked']})"
            ),
        ]
        if not self.hops:
            lines.append("")
            lines.append("No dispatch action to route.")
        else:
            lines.append("")
            lines.append("## Routes")
            for hop in self.hops:
                lines.append(
                    f"- [{hop.status}] {hop.action} {hop.project}/{hop.task} "
                    f"-> {hop.role} {hop.actor} ({hop.reason})"
                )
        if self.warnings:
            lines.append("")
            lines.append("## Warnings")
            for warning in self.warnings:
                lines.append(f"- {_canonical(warning)}")
        return "\n".join(lines)


# --------------------------------------------------------------------------
# coordinator


class HandoffCoordinator:
    """Route one dispatch plan through one explicit cast and context.

    The coordinator is read-only. It calls ``Dispatcher.plan`` and read-only
    store/role helpers; it does not call ``tick``/``reconcile``, the adapter,
    the T3 CLI, or any store mutation.
    """

    def __init__(
        self,
        store: Store,
        dispatcher: dispatch.Dispatcher,
        project_context: context_module.ProjectContext,
        cast: roles.Cast,
        *,
        lead: LeadPort | None = None,
    ):
        if not isinstance(store, Store):
            raise InvalidHandoff("store must be an slp.store.Store")
        if not isinstance(dispatcher, dispatch.Dispatcher):
            raise InvalidHandoff("dispatcher must be a dispatch.Dispatcher")
        if not isinstance(project_context, context_module.ProjectContext):
            raise InvalidHandoff("project_context must be a ProjectContext")
        if not isinstance(cast, roles.Cast):
            raise InvalidHandoff("cast must be a roles.Cast")
        if dispatcher.store is not store:
            raise InvalidHandoff("the store must be the dispatcher's store")
        if dispatcher.project != project_context.project:
            raise ProjectMismatch(
                "the dispatcher project filter must equal the context project"
            )

        if cast.implementers:
            if dispatcher.owner not in cast.implementers:
                raise CastMismatch(
                    "the dispatcher owner is not a peer in the cast"
                )
            peer_role = "implementer"
        else:
            if dispatcher.owner != cast.supervisor:
                raise CastMismatch(
                    "without an implementer the dispatcher owner must be the "
                    "supervisor (S0 direct route)"
                )
            peer_role = "supervisor"

        if cast.lead is None:
            if lead is not None:
                raise CastMismatch("this cast has no lead role")
            adapter = None
        else:
            adapter = lead if lead is not None else HarisonLeadAdapter()
            if not isinstance(adapter, LeadPort):
                raise CastMismatch("lead must implement the LeadPort protocol")
            adapter_name = getattr(adapter, "name", None)
            if not isinstance(adapter_name, str) or adapter_name.strip() != cast.lead:
                raise CastMismatch(
                    "the lead adapter name must match the cast lead"
                )

        reviewer = cast.independent_reviewer or cast.qa
        reviewer_role = (
            "independent-reviewer"
            if cast.independent_reviewer
            else ("qa" if cast.qa else None)
        )
        self.store = store
        self.dispatcher = dispatcher
        self.context = project_context
        self.cast = cast
        self.lead = adapter
        self.binding = CastBinding(
            level=cast.level,
            supervisor=cast.supervisor,
            peer=dispatcher.owner,
            peer_role=peer_role,
            reviewer=reviewer,
            reviewer_role=reviewer_role,
            lead=cast.lead,
            human=cast.human,
            skills=tuple(cast.skills),
        )

    # -- context helpers --------------------------------------------------

    def _task_maps(self):
        tasks = {task.id: task for task in self.context.tasks}
        current: dict[str, list] = {}
        stale: dict[str, list] = {}
        for pointer in self.context.evidence:
            target = current if not pointer.stale else stale
            target.setdefault(pointer.task, []).append(pointer)
        missing: dict[str, list[str]] = {}
        for item in self.context.missing_checks:
            missing.setdefault(item.task, []).append(item.check)
        unknown: dict[str, list[str]] = {}
        for task, dependency in self.context.unknown_dependencies:
            unknown.setdefault(task, []).append(dependency)
        incidents: dict[str, list[str]] = {}
        for incident in self.context.incidents:
            if incident.task and incident.status == "open":
                incidents.setdefault(incident.task, []).append(incident.id)
        return tasks, current, stale, missing, unknown, incidents

    def _context_warnings(self) -> list[dict]:
        warnings: list[dict] = []
        for task, dependency in self.context.unknown_dependencies:
            warnings.append(
                {
                    "code": "context_unknown_dependency",
                    "task": task,
                    "detail": dependency,
                }
            )
        for entry, reference in self.context.unknown_references:
            warnings.append(
                {
                    "code": "context_unknown_reference",
                    "entry": entry,
                    "detail": reference,
                }
            )
        for entry, target in self.context.unknown_supersedes:
            warnings.append(
                {
                    "code": "context_unknown_supersedes",
                    "entry": entry,
                    "detail": target,
                }
            )
        for kind, count in self.context.redactions:
            warnings.append(
                {
                    "code": "context_redacted",
                    "kind": kind,
                    "count": count,
                }
            )
        return warnings

    @staticmethod
    def _plan_warnings(plan: dispatch.PlanReport) -> list[dict]:
        warnings: list[dict] = []
        for item in plan.skipped:
            warnings.append(
                {
                    "code": "plan_skipped",
                    "task": item["task"],
                    "detail": item["reason"],
                    "related": list(item.get("detail") or ()),
                }
            )
        for project, scope, task_ids in plan.busy_slots:
            warnings.append(
                {
                    "code": "plan_busy_slot",
                    "project": project,
                    "scope": scope,
                    "tasks": list(task_ids),
                }
            )
        for cycle in plan.cycles:
            warnings.append({"code": "plan_cycle", "tasks": list(cycle)})
        for task, dependency in plan.unknown_dependencies:
            warnings.append(
                {
                    "code": "plan_unknown_dependency",
                    "task": task,
                    "detail": dependency,
                }
            )
        for task, reasons in plan.stale_acceptances:
            warnings.append(
                {
                    "code": "plan_stale_acceptance",
                    "task": task,
                    "reasons": list(reasons),
                }
            )
        return warnings

    @staticmethod
    def _diagnostics(plan: dispatch.PlanReport) -> dict:
        return {
            "skipped": [dict(item) for item in plan.skipped],
            "busySlots": [
                {"project": project, "scope": scope, "tasks": list(task_ids)}
                for project, scope, task_ids in plan.busy_slots
            ],
            "cycles": [list(cycle) for cycle in plan.cycles],
            "unknownDependencies": [
                list(pair) for pair in plan.unknown_dependencies
            ],
            "staleAcceptances": [
                {"task": task, "reasons": list(reasons)}
                for task, reasons in plan.stale_acceptances
            ],
        }

    def _evidence_detail(self, pointers: Iterable) -> list[dict]:
        return [
            {
                "check": pointer.check,
                "path": pointer.path,
                "verdict": pointer.verdict,
                "stale": pointer.stale,
                "reasons": list(pointer.reasons),
            }
            for pointer in sorted(
                pointers,
                key=lambda item: (
                    item.task,
                    item.check,
                    item.path,
                    item.entry or "",
                ),
            )
        ]

    def _task_context(self, task_id: str) -> tuple[str | None, list[str]]:
        goal = next(
            (
                item.text
                for item in self.context.goals
                if item.source == "task"
                and item.task == task_id
                and item.status != "superseded"
            ),
            None,
        )
        constraints = sorted(
            item.text
            for item in self.context.constraints
            if item.task == task_id and item.status != "superseded"
        )
        return goal, constraints

    def _lead_summary(
        self,
        action: dispatch.Action,
        task,
        current,
        stale,
        missing,
        unknown,
        incidents,
    ) -> dict:
        task_goals = [
            {"id": goal.id, "status": goal.status, "text": goal.text}
            for goal in self.context.goals
            if goal.source == "task"
            and goal.task == task.id
            and goal.status != "superseded"
        ]
        journal_goals = [
            {"id": goal.id, "status": goal.status, "text": goal.text}
            for goal in self.context.goals
            if goal.source == "journal" and goal.status != "superseded"
        ]
        constraints = [
            {"kind": item.kind, "text": item.text}
            for item in self.context.constraints
            if (item.task == task.id or item.source == "journal")
            and item.status != "superseded"
        ]
        incidents_payload = [
            {"id": item.id, "kind": item.kind, "status": item.status, "text": item.text}
            for item in self.context.incidents
            if item.task == task.id
        ]
        return {
            "v": VERSION,
            "project": self.context.project,
            "task": task.id,
            "identity": list(action.identity),
            "action": action.kind,
            "reason": action.reason,
            "level": self.cast.level,
            "supervisor": self.cast.supervisor,
            "state": task.state,
            "scope": task.scope,
            "owner": task.owner,
            "releaseRequired": task.release_required,
            "priority": task.priority,
            "skills": list(self.cast.skills),
            "humanGate": self.cast.human_gate,
            "context": {
                "v": self.context.version,
                "fingerprint": self.context.fingerprint,
                "taskGoals": task_goals,
                "journalGoals": journal_goals,
                "constraints": constraints,
                "decisions": [
                    {"id": item.id, "status": item.status, "text": item.text}
                    for item in self.context.decisions
                    if item.status != "superseded"
                ],
                "incidents": incidents_payload,
                "redactions": [
                    {"kind": kind, "count": count}
                    for kind, count in self.context.redactions
                ],
            },
            "evidence": {
                "current": self._evidence_detail(current),
                "stale": self._evidence_detail(stale),
                "missing": sorted(missing),
            },
            "unknownDependencies": sorted(unknown),
            "openIncidents": sorted(incidents),
        }

    # -- routing ----------------------------------------------------------

    def route(self, observations=None) -> HandoffReport:
        """Route the current dispatch plan; read-only and fail-closed."""
        plan = self.dispatcher.plan(observations=observations)
        if not isinstance(plan, dispatch.PlanReport):
            raise InvalidHandoff("dispatcher.plan did not return a PlanReport")
        tasks, current, stale, missing, unknown, incidents = self._task_maps()
        hops: list[Hop] = []
        seen: set[tuple[str, str]] = set()
        for action in plan.actions:
            if action.project != self.context.project:
                raise ForeignAction(
                    f"dispatch action for {action.project!r} is outside the "
                    f"context project {self.context.project!r}"
                )
            key = (action.task_id, action.kind)
            if key in seen:
                raise DuplicateAction(
                    f"duplicate {action.kind!r} action for {action.task_id!r}"
                )
            seen.add(key)
            hops.append(
                self._route_action(
                    action,
                    tasks.get(action.task_id),
                    current.get(action.task_id, ()),
                    stale.get(action.task_id, ()),
                    missing.get(action.task_id, ()),
                    unknown.get(action.task_id, ()),
                    incidents.get(action.task_id, ()),
                )
            )
        warnings = self._context_warnings() + self._plan_warnings(plan)
        for hop in hops:
            for code in hop.detail.get("warnings", ()):
                warnings.append(
                    {"code": "hop_warning", "task": hop.task, "detail": code}
                )
        return HandoffReport(
            project=self.context.project,
            supervisor=self.cast.supervisor,
            cast=self.binding,
            context_fingerprint=self.context.fingerprint,
            context_version=self.context.version,
            lead=self.cast.lead,
            lead_available=bool(self.lead and self.lead.available),
            hops=tuple(hops),
            warnings=tuple(warnings),
            diagnostics=self._diagnostics(plan),
        )

    def _route_action(
        self,
        action: dispatch.Action,
        task,
        current,
        stale,
        missing,
        unknown,
        incidents,
    ) -> Hop:
        if task is None:
            return self._hop(
                action,
                _identity(action.identity),
                ROLE_SUPERVISOR,
                self.cast.supervisor,
                "blocked",
                "context_missing",
                {"detail": "task is absent from the durable context"},
            )
        identity = (
            self.context.project,
            task.id,
            task.revision,
            task.attempt,
            task.thread_id,
            task.latest_run_id,
            task.build,
        )
        action_identity = _identity(action.identity)
        warnings: list[str] = []
        goal, constraints = self._task_context(task.id)
        base = {
            "dispatchAction": action.kind,
            "dispatchReason": action.reason,
            "goal": goal,
            "constraints": constraints,
            "state": task.state,
            "scope": task.scope,
            "owner": task.owner,
            "priority": task.priority,
            "releaseRequired": task.release_required,
            "level": self.cast.level,
            "humanGate": self.cast.human_gate,
            "currentEvidence": len(current),
            "staleEvidence": len(stale),
            "missingChecks": sorted(missing),
            "unknownDependencies": sorted(unknown),
            "openIncidents": sorted(incidents),
        }
        if action_identity != identity:
            if action.kind in ("claim", "retry", "review"):
                return self._hop(
                    action,
                    identity,
                    ROLE_SUPERVISOR,
                    self.cast.supervisor,
                    "blocked",
                    "context_stale",
                    {
                        **base,
                        "actionIdentity": list(action_identity),
                        "contextIdentity": list(identity),
                    },
                )
            warnings.append("action_identity_stale")

        if action.kind in ("claim", "retry"):
            if unknown:
                return self._hop(
                    action,
                    identity,
                    ROLE_SUPERVISOR,
                    self.cast.supervisor,
                    "blocked",
                    "unknown_dependency",
                    {**base, "warnings": sorted(warnings)},
                )
            role = ROLE_PEER if self.cast.implementers else ROLE_SUPERVISOR
            return self._hop(
                action,
                identity,
                role,
                self.dispatcher.owner,
                "ready",
                action.reason,
                {
                    **base,
                    "warnings": sorted(warnings),
                    "direct": self.cast.level == "S0",
                },
            )

        if action.kind in ("review", "handoff"):
            reviewer = self.binding.reviewer
            if reviewer is None:
                return self._hop(
                    action,
                    identity,
                    ROLE_SUPERVISOR,
                    self.cast.supervisor,
                    "blocked",
                    "no_independent_reviewer",
                    {**base, "warnings": sorted(warnings)},
                )
            try:
                writers = roles.attempt_writers(self.store, task.id)
            except StoreError:
                return self._hop(
                    action,
                    identity,
                    ROLE_SUPERVISOR,
                    self.cast.supervisor,
                    "blocked",
                    "task_unreadable",
                    {**base, "warnings": sorted(warnings)},
                )
            detail = {
                **base,
                "warnings": sorted(warnings),
                "reviewerRole": self.binding.reviewer_role,
                "writers": list(writers),
                "evidence": self._evidence_detail(tuple(current) + tuple(stale)),
            }
            if reviewer in writers:
                return self._hop(
                    action,
                    identity,
                    self.binding.reviewer_role,
                    reviewer,
                    "blocked",
                    "self_review",
                    detail,
                )
            if missing:
                return self._hop(
                    action,
                    identity,
                    self.binding.reviewer_role,
                    reviewer,
                    "waiting",
                    "missing_checks",
                    detail,
                )
            if stale:
                return self._hop(
                    action,
                    identity,
                    self.binding.reviewer_role,
                    reviewer,
                    "waiting",
                    "stale_evidence",
                    detail,
                )
            return self._hop(
                action,
                identity,
                self.binding.reviewer_role,
                reviewer,
                "ready",
                action.reason,
                detail,
            )

        if action.kind == "escalate":
            if self.cast.lead is None or action.reason in SUPERVISOR_REASONS:
                status = "ready"
                reason = action.reason
                if self.cast.human_gate and action.reason == "sensitive_task":
                    status = "waiting"
                    reason = "human_gate"
                return self._hop(
                    action,
                    identity,
                    ROLE_SUPERVISOR,
                    self.cast.supervisor,
                    status,
                    reason,
                    {
                        **base,
                        "warnings": sorted(warnings),
                        "human": self.cast.human,
                    },
                )
            summary = self._lead_summary(
                action,
                task,
                current,
                stale,
                missing,
                unknown,
                incidents,
            )
            request = LeadRequest(
                request_id=request_id_for(
                    self.context.project,
                    task.id,
                    identity,
                    self.context.fingerprint,
                    action.kind,
                    action.reason,
                    self.cast.supervisor,
                    self.cast.lead,
                    summary,
                ),
                project=self.context.project,
                task=task.id,
                identity=identity,
                context_fingerprint=self.context.fingerprint,
                action=action.kind,
                reason=action.reason,
                supervisor=self.cast.supervisor,
                lead=self.cast.lead,
                summary=summary,
            )
            detail = {
                **base,
                "warnings": sorted(warnings),
                "requestId": request.request_id,
            }
            if not self.lead.available:
                return self._hop(
                    action,
                    identity,
                    ROLE_LEAD,
                    self.cast.lead,
                    "waiting",
                    "lead_unavailable",
                    detail,
                    request=request,
                )
            try:
                ack = self.lead.request(request)
            except InvalidLeadAck:
                return self._hop(
                    action,
                    identity,
                    ROLE_LEAD,
                    self.cast.lead,
                    "blocked",
                    "lead_ack_rejected",
                    detail,
                    request=request,
                )
            except LeadTransportError as exc:
                return self._hop(
                    action,
                    identity,
                    ROLE_LEAD,
                    self.cast.lead,
                    "waiting",
                    "lead_error",
                    {**detail, "error": getattr(exc, "kind", type(exc).__name__)},
                    request=request,
                )
            if ack is None:
                return self._hop(
                    action,
                    identity,
                    ROLE_LEAD,
                    self.cast.lead,
                    "waiting",
                    "lead_unavailable",
                    detail,
                    request=request,
                )
            return self._hop(
                action,
                identity,
                ROLE_LEAD,
                self.cast.lead,
                "acknowledged",
                "lead_acknowledged",
                detail,
                request=request,
                ack=ack,
            )

        if action.kind in ("observe", "wait"):
            return self._hop(
                action,
                identity,
                ROLE_SUPERVISOR,
                self.cast.supervisor,
                "waiting",
                action.reason,
                {**base, "warnings": sorted(warnings)},
            )

        if action.kind == "idle":
            return self._hop(
                action,
                identity,
                ROLE_SUPERVISOR,
                self.cast.supervisor,
                "ready",
                action.reason,
                {**base, "warnings": sorted(warnings)},
            )

        return self._hop(
            action,
            identity,
            ROLE_SUPERVISOR,
            self.cast.supervisor,
            "blocked",
            "unsupported_action",
            {**base, "warnings": sorted(warnings)},
        )

    def _hop(
        self,
        action: dispatch.Action,
        identity: Identity,
        role: str,
        actor: str,
        status: str,
        reason: str,
        detail: Mapping,
        *,
        request: LeadRequest | None = None,
        ack: LeadAck | None = None,
    ) -> Hop:
        return Hop(
            action=action.kind,
            task=identity[1],
            project=identity[0],
            identity=identity,
            role=role,
            actor=actor,
            supervisor=self.cast.supervisor,
            status=status,
            reason=reason,
            context_fingerprint=self.context.fingerprint,
            detail=detail,
            request=request,
            ack=ack,
        )
