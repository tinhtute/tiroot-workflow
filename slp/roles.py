#!/usr/bin/env python3
"""SLP/1 phase 04: PStack role routing, escalation and independent review.

This module turns ``policy.route(level)`` into an enforceable cast and a set of
gated actions over the authoritative task store. It is local and stdlib only:
no thread start, no ``thread send``, no settle, no subprocess, no network, no
release and no production mutation.

The store already enforces single-writer claims, revision guards, per-attempt
ownership, acceptance gates and "no self-approval". This module adds what the
store cannot represent:

  * an S0-S4 cast with pairwise-distinct role holders;
  * role-gated claim, handoff, challenge, review, approval and acceptance;
  * a durable, append-only JSONL ledger for disputed premises, decisions,
    review outcomes, S3 affected-owner approvals and S4 human approvals;
  * challenge escalation that holds the task and never dispatches a job.

Acceptance is never a side effect. ``review``, ``challenge``,
``resolve_challenge`` and ``handoff`` never call ``store.accept``; only the
explicit ``RoleGate.accept`` does, and only after a current approved review,
current independent approvals and current evidence files.

The ledger is trusted local state, not a signed audit log. It is bound to a
task, attempt, build and level; a new attempt or build makes old approvals and
reviews stale. Evidence paths in approvals are syntax-checked here; their
contents are not hashed. ``accept`` re-stats check evidence through
``integration.verify_stored_evidence`` before the store's own acceptance gate.
"""

import json
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from . import integration, policy
from .store import (
    Conflict,
    GateFailure,
    HOLD_STATES,
    InvalidInput,
    STATES,
    Store,
    TERMINAL_STATES,
)

LEVELS = ("S0", "S1", "S2", "S3", "S4")
AGENT_ROLES = ("supervisor", "implementer", "qa", "lead", "independent-reviewer")
ROLE_NAMES = AGENT_ROLES + ("affected-owner", "human")
APPROVAL_ROLES = ("affected-owner", "human")
REVIEW_DECISIONS = ("APPROVED", "CHANGES_REQUIRED", "INCOMPLETE")
CHALLENGE_OUTCOMES = ("accepted", "rejected")
LEDGER_KINDS = ("approval", "challenge", "decision", "review")
LEDGER_VERSION = 1
MAX_RECORDS = 10000
MAX_LINE = 16 * 1024

_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_DRIVE_RE = re.compile(r"^[A-Za-z]:")


# --------------------------------------------------------------------------
# errors


class RoleDenied(GateFailure):
    """The actor does not hold a role that may perform the action."""

    code = "role_denied"

    def __init__(self, message, *, actor=None, action=None, level=None):
        super().__init__(message)
        self.actor = actor
        self.action = action
        self.level = level


class LedgerError(GateFailure):
    """The role ledger is missing, malformed or not safe to write."""

    code = "ledger_error"


# --------------------------------------------------------------------------
# validation helpers


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _text(value, field_name: str, limit: int) -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field_name} must be a string")
    text = value.strip()
    if not text:
        raise InvalidInput(f"{field_name} must not be empty")
    if len(text) > limit:
        raise InvalidInput(f"{field_name} is longer than {limit} characters")
    if _CONTROL.search(text):
        raise InvalidInput(f"{field_name} contains control characters")
    return text


def _actor(value, field_name: str = "actor") -> str:
    return _text(value, field_name, 128)


def _task_id(value, field_name: str = "task id") -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field_name} must be a string")
    if ".." in value or not _ID_RE.match(value):
        raise InvalidInput(f"invalid {field_name}: {value!r}")
    return value


def _relative(value, field_name: str = "evidence") -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field_name} must be a relative path string")
    text = value.strip()
    if not text:
        raise InvalidInput(f"{field_name} must not be empty")
    if len(text) > 512:
        raise InvalidInput(f"{field_name} is too long")
    if _CONTROL.search(text):
        raise InvalidInput(f"{field_name} contains control characters")
    if "\\" in text:
        raise InvalidInput(f"{field_name} must use '/' separators")
    if text.startswith("/") or _DRIVE_RE.match(text):
        raise InvalidInput(f"{field_name} must be relative: {text!r}")
    parts = PurePosixPath(text).parts
    if not parts or any(part == ".." for part in parts):
        raise InvalidInput(f"{field_name} must not traverse: {text!r}")
    return text


def _as_actors(value, field_name: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (str, bytes)):
        raise InvalidInput(f"{field_name} must be a list of actors")
    try:
        items = list(value)
    except TypeError:
        raise InvalidInput(f"{field_name} must be a list of actors") from None
    actors: list[str] = []
    for item in items:
        actors.append(_actor(item, field_name))
    return tuple(actors)


def _optional_actor(value, field_name: str):
    return None if value is None else _actor(value, field_name)


def _build(value):
    return None if value is None else _text(value, "build", 128)


def _note(value):
    return None if value is None else _text(value, "note", 1024)


# --------------------------------------------------------------------------
# cast


@dataclass(frozen=True)
class Cast:
    """Explicit role holders for one PStack level.

    Every role holder must be distinct. ``independent-reviewer`` is a separate
    person from all implementers and QA at S2+; at S1 QA is the reviewer. S4
    requires a separate human approver. A cast that carries a role the route
    does not grant is rejected rather than silently ignored.
    """

    level: str
    supervisor: str
    implementers: tuple[str, ...] = ()
    qa: str | None = None
    lead: str | None = None
    independent_reviewer: str | None = None
    affected_owners: tuple[str, ...] = ()
    human: str | None = None
    route: policy.Route = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        try:
            route = policy.route(self.level)
        except ValueError as exc:
            raise InvalidInput(str(exc)) from exc
        object.__setattr__(self, "route", route)

        roles = set(route.roles)
        unknown = roles - set(AGENT_ROLES) - {"affected-owners"}
        if unknown:
            raise InvalidInput(f"unsupported route roles: {sorted(unknown)}")

        supervisor = _actor(self.supervisor, "supervisor")
        implementers = _as_actors(self.implementers, "implementers")
        qa = _optional_actor(self.qa, "qa")
        lead = _optional_actor(self.lead, "lead")
        reviewer = _optional_actor(
            self.independent_reviewer, "independent_reviewer"
        )
        owners = _as_actors(self.affected_owners, "affected_owners")
        human = _optional_actor(self.human, "human")
        object.__setattr__(self, "supervisor", supervisor)
        object.__setattr__(self, "implementers", implementers)
        object.__setattr__(self, "qa", qa)
        object.__setattr__(self, "lead", lead)
        object.__setattr__(self, "independent_reviewer", reviewer)
        object.__setattr__(self, "affected_owners", owners)
        object.__setattr__(self, "human", human)

        if "implementer" in roles and not implementers:
            raise InvalidInput(f"{self.level} needs at least one implementer")
        if "implementer" not in roles and implementers:
            raise InvalidInput(f"implementers are not used at {self.level}")
        if "qa" in roles and not qa:
            raise InvalidInput(f"{self.level} needs a qa actor")
        if "qa" not in roles and qa is not None:
            raise InvalidInput(f"qa is not used at {self.level}")
        if "lead" in roles and not lead:
            raise InvalidInput(f"{self.level} needs a lead actor")
        if "lead" not in roles and lead is not None:
            raise InvalidInput(f"lead is not used at {self.level}")
        if "independent-reviewer" in roles and not reviewer:
            raise InvalidInput(f"{self.level} needs an independent reviewer")
        if "independent-reviewer" not in roles and reviewer is not None:
            raise InvalidInput(
                f"independent reviewer is not used at {self.level}"
            )
        if "affected-owners" in roles and not owners:
            raise InvalidInput(f"{self.level} needs at least one affected owner")
        if "affected-owners" not in roles and owners:
            raise InvalidInput(f"affected owners are not used at {self.level}")
        if route.human_gate and not human:
            raise InvalidInput(f"{self.level} needs an explicit human approver")
        if not route.human_gate and human is not None:
            raise InvalidInput(f"human approver is only used at S4")

        groups = (
            ("supervisor", (supervisor,)),
            ("implementer", implementers),
            ("qa", (qa,) if qa else ()),
            ("lead", (lead,) if lead else ()),
            ("independent-reviewer", (reviewer,) if reviewer else ()),
            ("affected-owner", owners),
            ("human", (human,) if human else ()),
        )
        seen: dict[str, str] = {}
        for role_name, actors in groups:
            for actor in actors:
                if actor in seen:
                    if seen[actor] == role_name:
                        raise InvalidInput(
                            f"duplicate {role_name} actor: {actor!r}"
                        )
                    raise InvalidInput(
                        f"actor {actor!r} holds both {seen[actor]!r} and "
                        f"{role_name!r}; roles need distinct people"
                    )
                seen[actor] = role_name

    @property
    def human_gate(self) -> bool:
        return self.route.human_gate

    @property
    def skills(self) -> tuple[str, ...]:
        return self.route.skills

    def actors_for(self, role_name: str) -> tuple[str, ...]:
        if role_name == "supervisor":
            return (self.supervisor,)
        if role_name == "implementer":
            return self.implementers
        if role_name == "qa":
            return (self.qa,) if self.qa else ()
        if role_name == "lead":
            return (self.lead,) if self.lead else ()
        if role_name == "independent-reviewer":
            return (self.independent_reviewer,) if self.independent_reviewer else ()
        if role_name in ("affected-owner", "affected-owners"):
            return self.affected_owners
        if role_name == "human":
            return (self.human,) if self.human else ()
        raise InvalidInput(f"unknown role {role_name!r}")

    def role_for(self, actor: str) -> str:
        actor_id = _actor(actor)
        for role_name in ROLE_NAMES:
            if actor_id in self.actors_for(role_name):
                return role_name
        raise RoleDenied(
            f"{actor_id!r} holds no role at {self.level}",
            actor=actor_id,
            level=self.level,
        )

    def allowed_roles(self, action: str) -> tuple[str, ...]:
        """Return the canonical route roles that may perform ``action``."""
        if not isinstance(action, str):
            raise InvalidInput("action must be a string")
        roles = set(self.route.roles)
        if action == "plan":
            allowed = ["supervisor"]
            if "lead" in roles:
                allowed.append("lead")
        elif action in ("claim", "verify", "handoff"):
            allowed = ["implementer"] if "implementer" in roles else []
        elif action == "challenge":
            allowed = list(self.route.roles)
            if self.route.human_gate:
                allowed.append("human")
        elif action in ("review", "accept"):
            if "independent-reviewer" in roles:
                allowed = ["independent-reviewer"]
            elif "qa" in roles:
                allowed = ["qa"]
            else:
                allowed = []
        elif action == "approve-affected":
            allowed = ["affected-owners"] if "affected-owners" in roles else []
        elif action == "approve-human":
            allowed = ["human"] if self.route.human_gate else []
        elif action == "decide-challenge":
            allowed = ["lead"] if "lead" in roles else ["supervisor"]
        else:
            raise InvalidInput(f"unknown action {action!r}")
        return tuple(dict.fromkeys(allowed))


# --------------------------------------------------------------------------
# ledger


def _present(root, relative: str) -> bool:
    if root is None:
        return False
    try:
        base = Path(root).resolve()
        target = (base / relative).resolve()
    except (OSError, ValueError):
        return False
    return target.is_relative_to(base) and target.is_file()


def _base_keys() -> tuple[str, ...]:
    return (
        "v",
        "kind",
        "task",
        "level",
        "attempt",
        "build",
        "actor",
        "role",
        "at",
        "note",
    )


def _allowed_keys(kind: str) -> tuple[str, ...]:
    extra = {
        "approval": ("evidence", "rollback"),
        "review": ("decision", "findings"),
        "challenge": (
            "challenge_id",
            "premise",
            "repro",
            "impact",
            "alternative",
            "prior_state",
        ),
        "decision": ("challenge_id", "outcome", "reason", "prior_state"),
    }[kind]
    return _base_keys() + extra


def _validate_entry(raw, where: str) -> dict:
    """Validate and normalize one ledger entry; reject unknown content."""
    if not isinstance(raw, dict):
        raise LedgerError(f"{where}: entry is not an object")
    try:
        version = raw.get("v")
        if type(version) is not int or version != LEDGER_VERSION:
            raise LedgerError(f"{where}: unsupported ledger version")
        kind = raw.get("kind")
        if kind not in LEDGER_KINDS:
            raise LedgerError(f"{where}: unknown entry kind {kind!r}")
        task = _task_id(raw.get("task"), "task")
        level = raw.get("level")
        if level not in LEVELS:
            raise LedgerError(f"{where}: invalid level {level!r}")
        route = policy.route(level)
        attempt = raw.get("attempt")
        if type(attempt) is not int or attempt < 1:
            raise LedgerError(f"{where}: attempt must be a positive integer")
        build = _build(raw.get("build"))
        actor = _actor(raw.get("actor"))
        role = raw.get("role")
        if role not in ROLE_NAMES:
            raise LedgerError(f"{where}: invalid role {role!r}")
        at = _text(raw.get("at"), "at", 64)
        note = _note(raw.get("note"))
        allowed_keys = set(_allowed_keys(kind))
        unknown_keys = set(raw) - allowed_keys
        if unknown_keys:
            raise LedgerError(
                f"{where}: unknown keys {sorted(unknown_keys)}"
            )

        base = {
            "v": LEDGER_VERSION,
            "kind": kind,
            "task": task,
            "level": level,
            "attempt": attempt,
            "build": build,
            "actor": actor,
            "role": role,
            "at": at,
            "note": note,
        }

        if kind == "approval":
            if role not in APPROVAL_ROLES:
                raise LedgerError(f"{where}: invalid approval role {role!r}")
            if role == "affected-owner" and "affected-owners" not in route.roles:
                raise LedgerError(f"{where}: affected-owner approval at {level}")
            if role == "human" and not route.human_gate:
                raise LedgerError(f"{where}: human approval at {level}")
            if not build:
                raise LedgerError(f"{where}: approval needs a build")
            evidence = _relative(raw.get("evidence"), "evidence")
            rollback = raw.get("rollback")
            rollback = (
                _relative(rollback, "rollback evidence")
                if rollback is not None
                else None
            )
            if role == "human" and not rollback:
                raise LedgerError(
                    f"{where}: human approval needs rollback rehearsal evidence"
                )
            base.update(
                {"evidence": evidence, "rollback": rollback}
            )
            return base

        if kind == "review":
            expected = (
                "independent-reviewer"
                if "independent-reviewer" in route.roles
                else ("qa" if "qa" in route.roles else None)
            )
            if role != expected:
                raise LedgerError(
                    f"{where}: review role {role!r} is not valid at {level}"
                )
            if not build:
                raise LedgerError(f"{where}: review needs a build")
            decision = raw.get("decision")
            if decision not in REVIEW_DECISIONS:
                raise LedgerError(f"{where}: invalid review decision {decision!r}")
            findings = raw.get("findings")
            if not isinstance(findings, list):
                raise LedgerError(f"{where}: review findings must be a list")
            seen: set[str] = set()
            finding_ids: list[str] = []
            for item in findings:
                finding_id = _task_id(item, "finding id")
                if finding_id in seen:
                    raise LedgerError(f"{where}: duplicate finding id")
                seen.add(finding_id)
                finding_ids.append(finding_id)
            base.update({"decision": decision, "findings": finding_ids})
            return base

        if kind == "challenge":
            allowed = set(route.roles)
            if route.human_gate:
                allowed.add("human")
            if "affected-owners" in allowed:
                allowed.add("affected-owner")
                allowed.discard("affected-owners")
            if role not in allowed:
                raise LedgerError(f"{where}: challenge role {role!r} at {level}")
            challenge_id = _task_id(raw.get("challenge_id"), "challenge id")
            premise = _text(raw.get("premise"), "premise", 800)
            repro = _text(raw.get("repro"), "repro", 1024)
            impact = _text(raw.get("impact"), "impact", 1024)
            alternative = _text(raw.get("alternative"), "alternative", 1024)
            prior_state = raw.get("prior_state")
            if prior_state not in STATES:
                raise LedgerError(f"{where}: invalid prior state {prior_state!r}")
            base.update(
                {
                    "challenge_id": challenge_id,
                    "premise": premise,
                    "repro": repro,
                    "impact": impact,
                    "alternative": alternative,
                    "prior_state": prior_state,
                }
            )
            return base

        expected = "lead" if "lead" in route.roles else "supervisor"
        if role != expected:
            raise LedgerError(f"{where}: decision role {role!r} at {level}")
        challenge_id = _task_id(raw.get("challenge_id"), "challenge id")
        outcome = raw.get("outcome")
        if outcome not in CHALLENGE_OUTCOMES:
            raise LedgerError(f"{where}: invalid outcome {outcome!r}")
        reason = _text(raw.get("reason"), "reason", 1024)
        prior_state = raw.get("prior_state")
        if prior_state is not None and prior_state not in STATES:
            raise LedgerError(f"{where}: invalid prior state {prior_state!r}")
        base.update(
            {
                "challenge_id": challenge_id,
                "outcome": outcome,
                "reason": reason,
            }
        )
        return base
    except InvalidInput as exc:
        raise LedgerError(f"{where}: {exc}") from exc


class RoleLedger:
    """Append-only JSONL ledger for role facts the task store cannot hold.

    The caller chooses the path; this module never writes to a default state
    directory. A missing ledger is empty; a malformed ledger fails closed. The
    ledger is read and appended locally, single host, with ``O_NOFOLLOW``.
    """

    def __init__(self, path):
        if not isinstance(path, (str, Path)):
            raise InvalidInput("ledger path must be a string or Path")
        if not str(path).strip():
            raise InvalidInput("ledger path must not be empty")
        self.path = Path(path)

    def entries(self) -> list[dict]:
        if self.path.is_symlink():
            raise LedgerError("role ledger must not be a symlink")
        if not self.path.exists():
            return []
        try:
            text = self.path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise LedgerError(f"role ledger is not readable: {exc}") from exc
        lines = text.splitlines()
        if len(lines) > MAX_RECORDS:
            raise LedgerError("role ledger has too many entries")
        out: list[dict] = []
        for index, line in enumerate(lines, 1):
            if not line.strip():
                continue
            if len(line) > MAX_LINE:
                raise LedgerError(f"role ledger line {index} is too long")
            try:
                raw = json.loads(line)
            except json.JSONDecodeError as exc:
                raise LedgerError(
                    f"role ledger line {index} is not JSON: {exc}"
                ) from exc
            out.append(_validate_entry(raw, f"line {index}"))
        return out

    def append(self, entry: dict) -> dict:
        normalized = _validate_entry(entry, "append")
        line = json.dumps(normalized, sort_keys=True)
        if len(line) > MAX_LINE:
            raise LedgerError("role ledger entry is too long")
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        except OSError as exc:
            raise LedgerError(f"role ledger directory is not writable: {exc}") from exc
        if self.path.is_symlink():
            raise LedgerError("role ledger must not be a symlink")
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        flags |= getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self.path, flags, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            raise LedgerError(f"role ledger is not writable: {exc}") from exc
        return normalized


# --------------------------------------------------------------------------
# helpers over stored history and ledger entries


def attempt_writers(store: Store, task_id: str) -> list[str]:
    """Actors treated as writers of the current attempt by the store.

    This mirrors the store's per-attempt ownership rows: the current claimer
    and the recipient of a handoff in this attempt. A handoff starts a fresh
    attempt, so the previous owner is not a writer of the new attempt.
    """
    task = store.get(task_id)
    writers: set[str] = {task.owner} if task.owner else set()
    for event in store.history(task.id):
        if event["attempt"] != task.attempt:
            continue
        if event["kind"] == "CLAIMED" and event["actor"]:
            writers.add(event["actor"])
        elif event["kind"] == "HANDOFF":
            detail = event["detail"] or {}
            to_owner = detail.get("to") if isinstance(detail, dict) else None
            if isinstance(to_owner, str) and to_owner:
                writers.add(to_owner)
    return sorted(writers)


def _entries_for(
    entries: list[dict],
    kind: str,
    task_id: str,
    attempt: int,
    build,
    level: str,
) -> list[dict]:
    return [
        entry
        for entry in entries
        if entry["kind"] == kind
        and entry["task"] == task_id
        and entry["attempt"] == attempt
        and entry["build"] == build
        and entry["level"] == level
    ]


def _open_challenges(
    entries: list[dict], task_id: str, attempt: int
) -> list[dict]:
    decided = {
        entry["challenge_id"]
        for entry in entries
        if entry["kind"] == "decision"
    }
    return [
        entry
        for entry in entries
        if entry["kind"] == "challenge"
        and entry["task"] == task_id
        and entry["attempt"] == attempt
        and entry["challenge_id"] not in decided
    ]


# --------------------------------------------------------------------------
# role gate


class RoleGate:
    """Enforce one cast over one store plus one durable role ledger."""

    def __init__(self, store: Store, cast: Cast, ledger: RoleLedger) -> None:
        if not isinstance(store, Store):
            raise InvalidInput("store must be a Store")
        if not isinstance(cast, Cast):
            raise InvalidInput("cast must be a Cast")
        if not isinstance(ledger, RoleLedger):
            raise InvalidInput("ledger must be a RoleLedger")
        self.store = store
        self.cast = cast
        self.ledger = ledger

    # -- routing -----------------------------------------------------------

    def require_action(self, actor, action: str) -> str:
        actor_id = _actor(actor)
        allowed = self.cast.allowed_roles(action)
        if not allowed:
            raise RoleDenied(
                f"action {action!r} is unavailable at {self.cast.level}",
                actor=actor_id,
                action=action,
                level=self.cast.level,
            )
        for role_name in allowed:
            if actor_id in self.cast.actors_for(role_name):
                return self.cast.role_for(actor_id)
        raise RoleDenied(
            f"{actor_id!r} may not {action} at {self.cast.level}; "
            f"allowed roles: {list(allowed)}",
            actor=actor_id,
            action=action,
            level=self.cast.level,
        )

    def assert_independent(self, task_id: str, actor) -> list[str]:
        actor_id = _actor(actor)
        task = self.store.get(task_id)
        writers = attempt_writers(self.store, task.id)
        if actor_id in writers:
            raise RoleDenied(
                f"no self-approval: {actor_id!r} wrote {task.id} in "
                f"attempt {task.attempt}",
                actor=actor_id,
                level=self.cast.level,
            )
        return writers

    def status(self, task_id: str) -> dict:
        """Read-only role facts; never changes or accepts anything."""
        task = self.store.get(task_id)
        entries = self.ledger.entries()
        reviews = (
            _entries_for(
                entries,
                "review",
                task.id,
                task.attempt,
                task.build,
                self.cast.level,
            )
            if task.build
            else []
        )
        approvals = (
            _entries_for(
                entries,
                "approval",
                task.id,
                task.attempt,
                task.build,
                self.cast.level,
            )
            if task.build
            else []
        )
        open_findings = [
            item
            for item in self.store.findings(task.id)
            if item["status"] == "OPEN"
        ]
        cast = {
            role_name: list(self.cast.actors_for(role_name))
            for role_name in ROLE_NAMES
            if self.cast.actors_for(role_name)
        }
        return {
            "task": task.id,
            "level": self.cast.level,
            "routeRoles": list(self.cast.route.roles),
            "skills": list(self.cast.skills),
            "humanGate": self.cast.human_gate,
            "cast": cast,
            "state": task.state,
            "owner": task.owner,
            "attempt": task.attempt,
            "build": task.build,
            "threadId": task.thread_id,
            "latestRunId": task.latest_run_id,
            "writers": attempt_writers(self.store, task.id),
            "reviews": reviews,
            "approvals": approvals,
            "openChallenges": _open_challenges(
                entries, task.id, task.attempt
            ),
            "openBlocking": [
                item["id"]
                for item in open_findings
                if item["verdict"] in ("blocker", "issue")
            ],
            "openNits": [
                item["id"] for item in open_findings if item["verdict"] == "nit"
            ],
            "acceptedBy": task.accepted_by,
            "accepted": task.accepted_by is not None,
        }

    # -- implementation and ownership -------------------------------------

    def claim(self, task_id: str, actor):
        actor_id = _actor(actor)
        self.require_action(actor_id, "claim")
        task = self.store.get(task_id)
        return self.store.claim(
            task.id, actor_id, expected_revision=task.revision
        )

    def handoff(self, task_id: str, actor, to_owner, *, reason: str):
        """Explicit ownership transfer to another cast implementer."""
        actor_id = _actor(actor)
        to_owner_id = _actor(to_owner, "to_owner")
        reason_text = _text(reason, "reason", 1024)
        self.require_action(actor_id, "handoff")
        self.require_action(to_owner_id, "claim")
        task = self.store.get(task_id)
        if task.owner != actor_id:
            raise RoleDenied(
                f"{task.id} is owned by {task.owner!r}, not {actor_id!r}",
                actor=actor_id,
                action="handoff",
                level=self.cast.level,
            )
        if to_owner_id == actor_id:
            raise RoleDenied(
                "handoff needs a different owner",
                actor=actor_id,
                action="handoff",
                level=self.cast.level,
            )
        return self.store.handoff(
            task.id,
            to_owner=to_owner_id,
            reason=reason_text,
            expected_revision=task.revision,
            actor=actor_id,
        )

    # -- challenge / escalation -------------------------------------------

    def challenge(
        self,
        task_id: str,
        actor,
        *,
        premise: str,
        repro: str,
        impact: str,
        alternative: str,
        note: str | None = None,
    ) -> dict:
        """Hold the task as ESCALATED; never start, send or dispatch a job."""
        actor_id = _actor(actor)
        role = self.require_action(actor_id, "challenge")
        premise_text = _text(premise, "premise", 800)
        repro_text = _text(repro, "repro", 1024)
        impact_text = _text(impact, "impact", 1024)
        alternative_text = _text(alternative, "alternative", 1024)
        note_text = _note(note)
        task = self.store.get(task_id)
        if task.state in TERMINAL_STATES or task.state in HOLD_STATES:
            raise Conflict(
                f"{task.id} is {task.state}; cannot challenge from here"
            )
        entries = self.ledger.entries()
        if _open_challenges(entries, task.id, task.attempt):
            raise Conflict(
                f"{task.id} already has an open challenge for "
                f"attempt {task.attempt}"
            )

        challenge_id = uuid.uuid4().hex
        reason = f"challenge {challenge_id[:12]}: {premise_text}"
        held = self.store.hold(
            task.id,
            "ESCALATED",
            reason=reason,
            expected_revision=task.revision,
            actor=actor_id,
        )
        entry = self.ledger.append(
            {
                "v": LEDGER_VERSION,
                "kind": "challenge",
                "at": _now(),
                "task": task.id,
                "level": self.cast.level,
                "attempt": task.attempt,
                "build": task.build,
                "actor": actor_id,
                "role": role,
                "challenge_id": challenge_id,
                "premise": premise_text,
                "repro": repro_text,
                "impact": impact_text,
                "alternative": alternative_text,
                "prior_state": task.state,
                "note": note_text,
            }
        )
        return {
            "task": task.id,
            "challenge_id": challenge_id,
            "level": self.cast.level,
            "actor": actor_id,
            "role": role,
            "premise": premise_text,
            "state": held.state,
            "resume_state": held.resume_state,
            "attempt": held.attempt,
            "build": held.build,
            "threadId": held.thread_id,
            "latestRunId": held.latest_run_id,
            "entry": entry,
            "accepted": False,
            "dispatched": False,
        }

    def resolve_challenge(
        self,
        task_id: str,
        actor,
        *,
        challenge_id: str,
        outcome: str,
        rationale: str,
    ) -> dict:
        """Record the lead's decision. Upheld challenges invalidate evidence."""
        actor_id = _actor(actor)
        role = self.require_action(actor_id, "decide-challenge")
        challenge_key = _task_id(challenge_id, "challenge id")
        if outcome not in CHALLENGE_OUTCOMES:
            raise InvalidInput(
                f"outcome must be one of {CHALLENGE_OUTCOMES}, not {outcome!r}"
            )
        rationale_text = _text(rationale, "rationale", 900)
        task = self.store.get(task_id)
        if task.state != "ESCALATED":
            raise Conflict(
                f"{task.id} is {task.state}; no challenge to resolve"
            )
        entries = self.ledger.entries()
        challenges = [
            entry
            for entry in entries
            if entry["kind"] == "challenge"
            and entry["challenge_id"] == challenge_key
            and entry["task"] == task.id
        ]
        if len(challenges) != 1:
            raise LedgerError(
                f"challenge {challenge_key!r} is not recorded for {task.id}"
            )
        challenge = challenges[0]
        if challenge["level"] != self.cast.level:
            raise Conflict("challenge was raised under another PStack level")
        if challenge["attempt"] != task.attempt:
            raise Conflict("challenge belongs to an older attempt")
        if any(
            entry["kind"] == "decision"
            and entry["challenge_id"] == challenge_key
            for entry in entries
        ):
            raise Conflict(f"challenge {challenge_key!r} is already decided")

        if outcome == "accepted":
            result = self.store.rework(
                task.id,
                reason=(
                    f"challenge {challenge_key[:12]} accepted: "
                    f"{rationale_text}"
                ),
                expected_revision=task.revision,
                actor=actor_id,
            )
        else:
            result = self.store.resume(
                task.id,
                expected_revision=task.revision,
                actor=actor_id,
            )
        entry = self.ledger.append(
            {
                "v": LEDGER_VERSION,
                "kind": "decision",
                "at": _now(),
                "task": task.id,
                "level": self.cast.level,
                "attempt": task.attempt,
                "build": task.build,
                "actor": actor_id,
                "role": role,
                "challenge_id": challenge_key,
                "outcome": outcome,
                "reason": rationale_text,
                "prior_state": task.state,
            }
        )
        return {
            "task": task.id,
            "challenge_id": challenge_key,
            "outcome": outcome,
            "actor": actor_id,
            "role": role,
            "state": result.state,
            "attempt": result.attempt,
            "build": result.build,
            "entry": entry,
            "accepted": False,
            "dispatched": False,
        }

    # -- approvals ---------------------------------------------------------

    def approve(
        self,
        task_id: str,
        actor,
        *,
        role: str,
        evidence: str,
        rollback: str | None = None,
        note: str | None = None,
    ) -> dict:
        """Record an S3 affected-owner approval or an S4 human approval.

        Approval is bound to the current task attempt and build. A handoff,
        rework or build change makes it stale. S4 human approval also requires
        rollback rehearsal evidence.
        """
        actor_id = _actor(actor)
        if role == "affected-owner":
            self.require_action(actor_id, "approve-affected")
        elif role == "human":
            self.require_action(actor_id, "approve-human")
        else:
            raise InvalidInput(
                "role must be 'affected-owner' or 'human'"
            )
        evidence_text = _relative(evidence, "evidence")
        rollback_text = (
            _relative(rollback, "rollback evidence")
            if rollback is not None
            else None
        )
        if role == "human" and rollback_text is None:
            raise InvalidInput(
                "S4 human approval needs rollback rehearsal evidence"
            )
        note_text = _note(note)
        task = self.store.get(task_id)
        if task.state not in ("VERIFYING", "REVIEWING"):
            raise Conflict(
                f"{task.id} is {task.state}; approvals need VERIFYING or "
                "REVIEWING"
            )
        if not task.build:
            raise GateFailure(f"{task.id} has no build; approval would be stale")
        self.assert_independent(task.id, actor_id)
        if self.store.evidence_root is not None:
            missing = [
                label
                for label, path in (
                    ("evidence", evidence_text),
                    ("rollback", rollback_text),
                )
                if path and not _present(self.store.evidence_root, path)
            ]
            if missing:
                raise GateFailure(
                    f"approval {missing} file is missing or outside the project"
                )
        entries = self.ledger.entries()
        duplicate = [
            entry
            for entry in _entries_for(
                entries,
                "approval",
                task.id,
                task.attempt,
                task.build,
                self.cast.level,
            )
            if entry["role"] == role and entry["actor"] == actor_id
        ]
        if duplicate:
            raise Conflict(
                f"{actor_id!r} already recorded a {role} approval for "
                f"{task.id}/a{task.attempt}/{task.build}"
            )
        entry = self.ledger.append(
            {
                "v": LEDGER_VERSION,
                "kind": "approval",
                "at": _now(),
                "task": task.id,
                "level": self.cast.level,
                "attempt": task.attempt,
                "build": task.build,
                "actor": actor_id,
                "role": role,
                "evidence": evidence_text,
                "rollback": rollback_text,
                "note": note_text,
            }
        )
        return {
            "task": task.id,
            "level": self.cast.level,
            "role": role,
            "actor": actor_id,
            "attempt": task.attempt,
            "build": task.build,
            "evidence": evidence_text,
            "rollback": rollback_text,
            "entry": entry,
            "accepted": False,
        }

    # -- independent review ------------------------------------------------

    def review(
        self,
        task_id: str,
        actor,
        findings=(),
        *,
        note: str | None = None,
    ) -> dict:
        """Record independent findings and a review decision; never accept."""
        actor_id = _actor(actor)
        role = self.require_action(actor_id, "review")
        note_text = _note(note)
        task = self.store.get(task_id)
        if task.state != "REVIEWING":
            raise Conflict(
                f"{task.id} is {task.state}; independent review needs REVIEWING"
            )
        if not task.build:
            raise GateFailure(f"{task.id} has no build; review would be stale")
        self.assert_independent(task.id, actor_id)
        # Read the ledger before the first store write: a malformed ledger must
        # not leave findings recorded without a review decision.
        self.ledger.entries()

        if isinstance(findings, (str, bytes)) or not isinstance(
            findings, (list, tuple)
        ):
            raise InvalidInput("findings must be a list of objects")
        existing = {item["id"] for item in self.store.findings(task.id)}
        normalized: list[dict] = []
        seen: set[str] = set()
        for index, item in enumerate(findings):
            if not isinstance(item, dict):
                raise InvalidInput(f"findings[{index}] must be an object")
            finding_id = _task_id(
                item.get("id"), f"findings[{index}].id"
            )
            if finding_id in existing:
                raise Conflict(f"finding already recorded: {finding_id}")
            if finding_id in seen:
                raise InvalidInput(f"duplicate finding id: {finding_id}")
            verdict = item.get("verdict")
            if verdict not in ("blocker", "issue", "nit"):
                raise InvalidInput(
                    f"findings[{index}].verdict must be blocker, issue or nit"
                )
            evidence = _relative(
                item.get("evidence"), f"findings[{index}].evidence"
            )
            owner = item.get("owner")
            owner = (
                _actor(owner, f"findings[{index}].owner")
                if owner is not None
                else None
            )
            next_step = item.get("next")
            next_step = (
                _text(next_step, f"findings[{index}].next", 1024)
                if next_step is not None
                else None
            )
            seen.add(finding_id)
            normalized.append(
                {
                    "id": finding_id,
                    "verdict": verdict,
                    "evidence": evidence,
                    "owner": owner,
                    "next": next_step,
                }
            )

        for item in normalized:
            self.store.record_finding(
                task.id,
                item["id"],
                verdict=item["verdict"],
                evidence=item["evidence"],
                expected_revision=self.store.get(task.id).revision,
                actor=actor_id,
                owner=item["owner"],
                next_step=item["next"],
            )

        task = self.store.get(task.id)
        if task.state != "REVIEWING":
            raise Conflict(
                f"{task.id} is {task.state}; review was invalidated while "
                "findings were being recorded"
            )
        snapshot = self.store.snapshot(task.id)
        required = list(snapshot["required_checks"])
        current = {
            item["name"]: item
            for item in snapshot["checks"]
            if item["attempt"] == task.attempt and item["build"] == task.build
        }
        missing = [name for name in required if name not in current]
        failing = [
            name
            for name in required
            if name in current and current[name]["verdict"] != "pass"
        ]
        evidence_missing = [
            name
            for name in required
            if name in current
            and self.store.evidence_root is not None
            and not _present(self.store.evidence_root, current[name]["evidence"])
        ]
        open_blocking = [
            item["id"]
            for item in self.store.findings(task.id)
            if item["status"] == "OPEN"
            and item["verdict"] in ("blocker", "issue")
        ]
        if open_blocking or failing or evidence_missing:
            decision = "CHANGES_REQUIRED"
        elif missing:
            decision = "INCOMPLETE"
        else:
            decision = "APPROVED"
        entry = self.ledger.append(
            {
                "v": LEDGER_VERSION,
                "kind": "review",
                "at": _now(),
                "task": task.id,
                "level": self.cast.level,
                "attempt": task.attempt,
                "build": task.build,
                "actor": actor_id,
                "role": role,
                "decision": decision,
                "findings": [item["id"] for item in normalized],
                "note": note_text,
            }
        )
        return {
            "task": task.id,
            "level": self.cast.level,
            "actor": actor_id,
            "role": role,
            "decision": decision,
            "state": task.state,
            "attempt": task.attempt,
            "build": task.build,
            "findings": [item["id"] for item in normalized],
            "openBlocking": open_blocking,
            "missing": missing,
            "failing": failing,
            "evidenceMissing": evidence_missing,
            "entry": entry,
            "accepted": False,
            "review_only": True,
        }

    # -- explicit acceptance ----------------------------------------------

    def _accept_project(self, project, allowed_projects):
        if self.store.evidence_root is not None:
            root = self.store.evidence_root
            if project is not None and Path(project).resolve() != root:
                raise RoleDenied(
                    "acceptance project must match the store evidence root",
                    level=self.cast.level,
                )
        elif project is not None:
            root = Path(project)
        else:
            raise RoleDenied(
                "acceptance needs an evidence root or an explicit project path",
                level=self.cast.level,
            )
        if allowed_projects is None:
            allowed = (root,)
        else:
            if isinstance(allowed_projects, (str, bytes)):
                raise InvalidInput("allowed_projects must be a list of paths")
            allowed = tuple(allowed_projects)
            if not allowed:
                raise InvalidInput("allowed_projects must not be empty")
        return root, allowed

    def accept(
        self,
        task_id: str,
        actor,
        *,
        note: str | None = None,
        project=None,
        allowed_projects=None,
    ):
        """One explicit, fully gated acceptance. No other path accepts."""
        actor_id = _actor(actor)
        self.require_action(actor_id, "accept")
        note_text = _note(note)
        task = self.store.get(task_id)
        if task.state != "REVIEWING":
            raise Conflict(
                f"{task.id} is {task.state}; acceptance needs REVIEWING"
            )
        if not task.build:
            raise GateFailure(f"{task.id} has no build")
        writers = self.assert_independent(task.id, actor_id)

        entries = self.ledger.entries()
        reviews = _entries_for(
            entries,
            "review",
            task.id,
            task.attempt,
            task.build,
            self.cast.level,
        )
        if not reviews:
            raise RoleDenied(
                "acceptance needs a current independent review record",
                actor=actor_id,
                action="accept",
                level=self.cast.level,
            )
        latest = reviews[-1]
        if latest["decision"] != "APPROVED":
            raise RoleDenied(
                f"latest review is {latest['decision']}; acceptance requires "
                "APPROVED",
                actor=actor_id,
                action="accept",
                level=self.cast.level,
            )
        if latest["actor"] != actor_id:
            raise RoleDenied(
                "acceptance must be by the reviewer who recorded the "
                "approving review",
                actor=actor_id,
                action="accept",
                level=self.cast.level,
            )

        approvals = _entries_for(
            entries,
            "approval",
            task.id,
            task.attempt,
            task.build,
            self.cast.level,
        )
        for entry in approvals:
            if entry["actor"] in writers:
                raise RoleDenied(
                    f"approval from a writer: {entry['actor']!r}",
                    actor=entry["actor"],
                    action="accept",
                    level=self.cast.level,
                )
            if (
                entry["role"] == "affected-owner"
                and entry["actor"] not in self.cast.affected_owners
            ):
                raise RoleDenied(
                    f"affected-owner approval from outside the cast: "
                    f"{entry['actor']!r}",
                    actor=entry["actor"],
                    action="accept",
                    level=self.cast.level,
                )
            if entry["role"] == "human" and entry["actor"] != self.cast.human:
                raise RoleDenied(
                    f"human approval from outside the cast: {entry['actor']!r}",
                    actor=entry["actor"],
                    action="accept",
                    level=self.cast.level,
                )

        if "affected-owners" in self.cast.route.roles:
            approved = {
                entry["actor"]
                for entry in approvals
                if entry["role"] == "affected-owner"
            }
            missing = sorted(set(self.cast.affected_owners) - approved)
            if missing:
                raise RoleDenied(
                    f"missing affected-owner approval: {missing}",
                    actor=actor_id,
                    action="accept",
                    level=self.cast.level,
                )
        if self.cast.human_gate:
            human_ok = [
                entry
                for entry in approvals
                if entry["role"] == "human"
                and entry["actor"] == self.cast.human
                and entry.get("rollback")
            ]
            if not human_ok:
                raise RoleDenied(
                    "S4 acceptance needs explicit human approval with "
                    "rollback rehearsal evidence",
                    actor=actor_id,
                    action="accept",
                    level=self.cast.level,
                )

        root, allowed = self._accept_project(project, allowed_projects)
        for entry in approvals:
            for label, path in (
                ("evidence", entry.get("evidence")),
                ("rollback", entry.get("rollback")),
            ):
                if path and not _present(root, path):
                    raise GateFailure(
                        f"approval {label} file is missing or outside the project"
                    )
        integration.verify_stored_evidence(
            self.store,
            task.id,
            project=root,
            allowed_projects=allowed,
        )
        return self.store.accept(
            task.id,
            by=actor_id,
            expected_revision=task.revision,
            note=note_text,
        )
