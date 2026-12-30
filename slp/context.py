#!/usr/bin/env python3
"""SLP v2.1: project-specific durable context rebuilt from persisted inputs.

Scope (``plans/slp-v2/context.md``): keep a project's durable memory - goals,
constraints, architecture, decisions, incidents and evidence pointers - in a
form that can be rebuilt after a restart from persisted data only, never from
process memory, and never by mixing projects or leaking secrets.

Properties this module guarantees:

  * **read only** - it never opens the task database for writing, never calls
    a mutating store method, never spawns a process, never uses the network
    and never reads the wall clock. ``from_store`` calls only
    ``Store.list_tasks`` and ``Store.snapshot``;
  * **restart safe** - :func:`build_context` (alias :func:`rebuild`) is a pure
    function of the supplied task snapshots, journal entries and (optionally)
    the evidence files below ``evidence_root``. No global cache is kept, so a
    fresh process rebuilds exactly the same document;
  * **project isolated** - every task and journal row must belong to the
    requested project. A row from another project raises
    :class:`ForeignProject` instead of being merged; references to task ids
    outside the project are reported, never followed;
  * **secret safe** - every free-text field is passed through
    :func:`redact` before it reaches a dataclass, a report or JSON. Secret
    values never survive redaction; only aggregate counters are kept;
  * **stale aware** - evidence is bound to the v1 identity tuple
    ``project, id, revision, attempt, thread_id, latest_run_id, build``.
    Evidence from another attempt, build, run/thread or a check newer than the
    task revision is listed as stale and excluded from ``current_evidence``.
    Required checks with no record at all are reported as missing.

The module also discovers project *reflection* state: goals and constraints
from tasks (scope, release flag, dependencies, required checks), incidents
from held tasks and open blocker/issue findings, and architecture/decisions/
project-level constraints/goals from an append-only journal document.

Journal (one JSON object; ``v`` is the document version)::

    {
      "v": 2,
      "project": "tiroot-workflow",
      "entries": [
        {"id": "D-1", "kind": "decision", "status": "accepted",
         "at": "2026-01-02T00:00:00+00:00",
         "text": "Keep acceptance read-only.",
         "refs": ["T-1"], "supersedes": "D-0",
         "evidence": [{"task": "T-1", "check": "unit",
                       "path": "proofs/unit.txt", "verdict": "pass",
                       "attempt": 2, "build": "b1", "revision": 3,
                       "thread_id": "mcp:...", "latest_run_id": "run:..."}]}
      ]
    }

``kind`` is one of ``goal``, ``constraint``, ``architecture``, ``decision``,
``incident``. Status vocabularies are per kind: goal/constraint/architecture
``active|superseded``, decision ``accepted|superseded``, incident
``open|resolved|superseded``. An entry named by another entry's ``supersedes``
is demoted to ``superseded``. Evidence facets are optional: only the facets an
entry declares are compared with the task's current identity.

The command line reads one such document (with a ``tasks`` list of
``Store.snapshot`` payloads) and prints a deterministic Markdown or JSON
report. It writes no file::

    python3 -m slp.context --input /tmp/context.json --root /tmp/evidence \
        [--project NAME] [--format markdown|json]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from .store import (
    BLOCKING_FINDING_VERDICTS,
    CHECK_VERDICTS,
    FINDING_VERDICTS,
    HOLD_STATES,
    STATES,
)

VERSION = 2
JOURNAL_VERSION = VERSION

#: Journal entry kinds.
KINDS = ("goal", "constraint", "architecture", "decision", "incident")

#: Allowed status per kind; the first value is the default.
KIND_STATUSES = {
    "goal": ("active", "superseded"),
    "constraint": ("active", "superseded"),
    "architecture": ("active", "superseded"),
    "decision": ("accepted", "superseded"),
    "incident": ("open", "resolved", "superseded"),
}

FINDING_STATUSES = ("OPEN", "RESOLVED", "SUPERSEDED", "REJECTED")

#: States in which required checks are meaningful even without a build.
CHECKED_STATES = frozenset(
    {"VERIFYING", "REVIEWING", "ACCEPTED", "RELEASED", "LIVE_VERIFIED", "DONE"}
)

#: Evidence freshness reasons. A pointer with any reason is not current.
STALE_ATTEMPT = "stale_attempt"
STALE_BUILD = "stale_build"
STALE_REVISION = "stale_revision"
STALE_THREAD = "stale_thread"
STALE_RUN = "stale_run"
FAILING = "failing"
UNSUPPORTED = "unsupported"
MISSING_EVIDENCE = "missing_evidence"
SYMLINK = "symlink"
UNKNOWN_TASK = "unknown_task"

REASONS = (
    FAILING,
    MISSING_EVIDENCE,
    STALE_ATTEMPT,
    STALE_BUILD,
    STALE_REVISION,
    STALE_RUN,
    STALE_THREAD,
    SYMLINK,
    UNKNOWN_TASK,
    UNSUPPORTED,
)

#: v1 identity tuple: project, id, revision, attempt, thread, run, build.
Identity = tuple[str, str, int, int, str | None, str | None, str | None]

MAX_TEXT = 2000
MAX_JOURNAL_BYTES = 4 * 1024 * 1024
MAX_EVIDENCE_BYTES = 64 * 1024 * 1024

_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


class ContextError(Exception):
    """Base class for durable-context errors."""


class InvalidContext(ContextError, ValueError):
    """Malformed task snapshot, journal entry, document or evidence root."""


class ForeignProject(InvalidContext):
    """A row belonged to a different project than the context being built."""

    def __init__(self, expected: str, rows: Iterable[str]) -> None:
        self.expected = expected
        self.rows = tuple(sorted(str(row) for row in rows))
        super().__init__(
            f"project isolation: expected {expected!r}, "
            f"found rows for another project: {', '.join(self.rows)}"
        )


# --------------------------------------------------------------------------
# redaction


_PEM = re.compile(
    r"-----BEGIN ([A-Z0-9 ]*PRIVATE KEY)-----.*?-----END \1-----",
    re.DOTALL,
)
_URL_CREDS = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*://)(?P<user>[^/\s:@]+):(?P<pw>[^/\s@]+)@"
)
_AUTH = re.compile(
    r"(?i)\b(authorization\s*[:=]\s*)(?:bearer|basic|token|digest)?\s*[^\s,;]+"
)
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+([A-Za-z0-9._~+/-]{8,}=*)")
_ASSIGN = re.compile(
    r"""(?ix)
    \b (?P<name>
        [a-z0-9_.\-]*
        (?: passphrase | password | passwd | secret | token
          | credential | api[_-]?key | access[_-]?key
          | private[_-]?key | client[_-]?key | auth )
        [a-z0-9_.\-]*
    )
    \b \s* (?P<sep>[:=]) \s*
    (?! \[REDACTED: )
    (?P<value> "[^"\n]*" | '[^'\n]*' | [^\s,;&]+ )
    """
)
_PREFIX = re.compile(
    r"\b(?:"
    r"sk-[A-Za-z0-9_-]{16,}"
    r"|gh[pousr]_[A-Za-z0-9]{20,}"
    r"|github_pat_[A-Za-z0-9_]{20,}"
    r"|xox[abprs]-[A-Za-z0-9-]{10,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[0-9A-Za-z_-]{35}"
    r"|eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"
    r")"
)


def _substitute(value, pattern, kind, counts, replacement):
    def replace_match(match):
        counts[kind] = counts.get(kind, 0) + 1
        return replacement(match)

    return pattern.sub(replace_match, value)


def redact(text: object) -> tuple[str, dict[str, int]]:
    """Return ``(clean_text, counts)`` with secret values replaced by markers.

    Conservative by design: anything that looks like a credential assignment,
    authorization header, bearer/basic token, URL userinfo, PEM private key or
    a well-known token prefix is replaced. The original value is never kept,
    not even truncated, and the returned counts carry no positions or values.
    Redaction is idempotent on the text (markers do not look like secrets).
    """
    counts: dict[str, int] = {}
    value = str(text)
    value = _substitute(
        value, _PEM, "private_key", counts, lambda m: "[REDACTED:private_key]"
    )
    value = _substitute(
        value,
        _URL_CREDS,
        "credentials",
        counts,
        lambda m: f"{m.group('scheme')}[REDACTED:credentials]@",
    )
    value = _substitute(
        value,
        _AUTH,
        "authorization",
        counts,
        lambda m: f"{m.group(1)}[REDACTED:authorization]",
    )
    value = _substitute(
        value,
        _BEARER,
        "token",
        counts,
        lambda m: f"{m.group(1)} [REDACTED:token]",
    )
    value = _substitute(
        value,
        _ASSIGN,
        "secret",
        counts,
        lambda m: f"{m.group('name')}{m.group('sep')}[REDACTED:secret]",
    )
    value = _substitute(
        value, _PREFIX, "token", counts, lambda m: "[REDACTED:token]"
    )
    return value, counts


class _Redactor:
    """Accumulate redaction counters across one context build."""

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}

    def text(self, value: object) -> str:
        clean, counts = redact(value)
        for kind, count in counts.items():
            self.counts[kind] = self.counts.get(kind, 0) + count
        return clean

    def summary(self) -> tuple[tuple[str, int], ...]:
        return tuple(sorted(self.counts.items()))


def _indent(text: str) -> str:
    """Keep multi-line durable text inside one Markdown list item."""
    return text.replace("\n", "\n  ")


def _plain(value):
    """Convert dataclass output to JSON-native lists/dicts, deterministically."""
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


# --------------------------------------------------------------------------
# validation helpers


def _require_text(
    value: object,
    field: str,
    *,
    limit: int = 256,
    multiline: bool = False,
) -> str:
    if not isinstance(value, str):
        raise InvalidContext(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidContext(f"{field} must not be empty")
    if len(text) > limit:
        raise InvalidContext(f"{field} is longer than {limit} characters")
    for character in text:
        if character == "\n" and multiline:
            continue
        if character == "\t" and multiline:
            continue
        if ord(character) < 32 or ord(character) == 127:
            raise InvalidContext(f"{field} contains control characters")
    return text


def _optional_text(value: object, field: str, *, limit: int = 256) -> str | None:
    if value is None:
        return None
    return _require_text(value, field, limit=limit)


def _require_int(value: object, field: str, *, minimum: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise InvalidContext(f"{field} must be an integer")
    if value < minimum:
        raise InvalidContext(f"{field} must be >= {minimum}")
    return value


def _require_bool(value: object, field: str) -> bool:
    if not isinstance(value, bool):
        raise InvalidContext(f"{field} must be a boolean")
    return value


def _require_project(value: object) -> str:
    project = _require_text(value, "project", limit=128)
    _, counts = redact(project)
    if counts:
        # A project key is an identifier, not display text: refuse instead of
        # publishing a redacted but mismatched key.
        raise InvalidContext("project name contains a credential-like value")
    return project


def _validate_id(value: object, field: str = "task id") -> str:
    if not isinstance(value, str) or not _ID_RE.match(value):
        raise InvalidContext(f"invalid {field}: {value!r}")
    return value


def _validate_name(value: object, field: str = "check name") -> str:
    if not isinstance(value, str) or not _NAME_RE.match(value):
        raise InvalidContext(f"invalid {field}: {value!r}")
    return value


def _validate_path(value: object) -> str:
    """Evidence must be a relative POSIX path that never traverses upward."""
    text = _require_text(value, "evidence path", limit=512)
    if "\\" in text:
        raise InvalidContext("evidence path must use '/' separators")
    if text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        raise InvalidContext(f"evidence path must be relative: {text!r}")
    parts = PurePosixPath(text).parts
    if not parts or any(part in ("..", "") for part in parts):
        raise InvalidContext(f"evidence path must not traverse: {text!r}")
    return text


def _normalise_at(value: object, field: str = "at") -> str:
    text = _require_text(value, field, limit=64)
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidContext(
            f"{field} must be an ISO-8601 timestamp: {value!r}"
        ) from exc
    if moment.tzinfo is None:
        raise InvalidContext(f"{field} must include a timezone")
    return moment.astimezone(timezone.utc).isoformat()


# --------------------------------------------------------------------------
# task snapshots


@dataclass(frozen=True)
class CheckView:
    """One stored check record from a ``Store.snapshot`` payload."""

    name: str
    verdict: str
    evidence: str
    attempt: int
    build: str | None
    revision: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _validate_name(self.name))
        if self.verdict not in CHECK_VERDICTS:
            raise InvalidContext(f"unknown check verdict: {self.verdict!r}")
        object.__setattr__(self, "evidence", _validate_path(self.evidence))
        object.__setattr__(self, "attempt", _require_int(self.attempt, "attempt"))
        object.__setattr__(
            self, "build", _optional_text(self.build, "build", limit=128)
        )
        object.__setattr__(
            self, "revision", _require_int(self.revision, "revision", minimum=0)
        )


@dataclass(frozen=True)
class FindingView:
    """One stored finding, reduced to what an incident needs."""

    id: str
    verdict: str
    status: str
    owner: str | None
    next_step: str | None
    attempt: int
    revision: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", _validate_id(self.id, "finding id"))
        if self.verdict not in FINDING_VERDICTS:
            raise InvalidContext(f"unknown finding verdict: {self.verdict!r}")
        if self.status not in FINDING_STATUSES:
            raise InvalidContext(f"unknown finding status: {self.status!r}")
        object.__setattr__(
            self, "owner", _optional_text(self.owner, "finding owner", limit=64)
        )
        object.__setattr__(
            self, "next_step", _optional_text(self.next_step, "next step", limit=512)
        )
        object.__setattr__(self, "attempt", _require_int(self.attempt, "attempt"))
        object.__setattr__(
            self, "revision", _require_int(self.revision, "revision", minimum=0)
        )


@dataclass(frozen=True)
class AssignmentView:
    """A stored thread/run binding, used to detect a same-attempt rebind."""

    revision: int
    attempt: int
    thread_id: str | None
    latest_run_id: str | None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "revision", _require_int(self.revision, "assignment revision")
        )
        object.__setattr__(
            self, "attempt", _require_int(self.attempt, "assignment attempt")
        )
        object.__setattr__(
            self,
            "thread_id",
            _optional_text(self.thread_id, "assignment thread id", limit=200),
        )
        object.__setattr__(
            self,
            "latest_run_id",
            _optional_text(self.latest_run_id, "assignment run id", limit=256),
        )


@dataclass(frozen=True)
class TaskView:
    """A validated, still-unredacted task snapshot."""

    id: str
    project: str
    goal: str
    scope: str
    state: str
    owner: str | None
    revision: int
    attempt: int
    priority: int
    build: str | None
    thread_id: str | None
    latest_run_id: str | None
    release_required: bool
    reason: str | None
    required_checks: tuple[str, ...] = ()
    checks: tuple[CheckView, ...] = ()
    findings: tuple[FindingView, ...] = ()
    dependencies: tuple[str, ...] = ()
    assignments: tuple[AssignmentView, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", _validate_id(self.id))
        object.__setattr__(self, "project", _require_project(self.project))
        object.__setattr__(self, "goal", _require_text(self.goal, "goal", limit=2048))
        object.__setattr__(
            self, "scope", _require_text(self.scope, "scope", limit=128)
        )
        if self.state not in STATES:
            raise InvalidContext(f"unknown task state: {self.state!r}")
        object.__setattr__(
            self, "owner", _optional_text(self.owner, "owner", limit=64)
        )
        object.__setattr__(
            self, "revision", _require_int(self.revision, "revision")
        )
        object.__setattr__(self, "attempt", _require_int(self.attempt, "attempt"))
        object.__setattr__(
            self, "priority", _require_int(self.priority, "priority", minimum=0)
        )
        object.__setattr__(
            self, "build", _optional_text(self.build, "build", limit=128)
        )
        object.__setattr__(
            self,
            "thread_id",
            _optional_text(self.thread_id, "thread id", limit=200),
        )
        object.__setattr__(
            self,
            "latest_run_id",
            _optional_text(self.latest_run_id, "run id", limit=256),
        )
        object.__setattr__(
            self,
            "release_required",
            _require_bool(self.release_required, "releaseRequired"),
        )
        object.__setattr__(
            self, "reason", _optional_text(self.reason, "reason", limit=512)
        )

        required = tuple(self.required_checks)
        checks = tuple(self.checks)
        findings = tuple(self.findings)
        dependencies = tuple(self.dependencies)
        assignments = tuple(self.assignments)
        for field, values in (("required check", required), ("dependency", dependencies)):
            if len(set(values)) != len(values):
                raise InvalidContext(f"{self.id}: duplicate {field} name")
        if any(not isinstance(name, str) for name in required):
            raise InvalidContext(f"{self.id}: required checks must be strings")
        for name in required:
            _validate_name(name)
        for dep in dependencies:
            _validate_id(dep, "dependency id")
        if not all(isinstance(check, CheckView) for check in checks):
            raise InvalidContext(f"{self.id}: checks must be CheckView values")
        if len({check.name for check in checks}) != len(checks):
            raise InvalidContext(f"{self.id}: duplicate check record")
        if not all(isinstance(finding, FindingView) for finding in findings):
            raise InvalidContext(f"{self.id}: findings must be FindingView values")
        if len({finding.id for finding in findings}) != len(findings):
            raise InvalidContext(f"{self.id}: duplicate finding id")
        if not all(
            isinstance(assignment, AssignmentView) for assignment in assignments
        ):
            raise InvalidContext(
                f"{self.id}: assignments must be AssignmentView values"
            )
        object.__setattr__(self, "required_checks", tuple(sorted(required)))
        object.__setattr__(self, "checks", tuple(sorted(checks, key=lambda c: c.name)))
        object.__setattr__(
            self, "findings", tuple(sorted(findings, key=lambda f: f.id))
        )
        object.__setattr__(
            self, "dependencies", tuple(sorted(dependencies))
        )
        object.__setattr__(
            self,
            "assignments",
            tuple(
                sorted(
                    assignments,
                    key=lambda a: (
                        a.attempt,
                        a.revision,
                        a.thread_id or "",
                        a.latest_run_id or "",
                    ),
                )
            ),
        )

    @property
    def identity(self) -> Identity:
        return identity(self)

    @classmethod
    def from_snapshot(cls, payload: Mapping) -> "TaskView":
        """Build a view from the mapping returned by ``Store.snapshot()``."""
        if not isinstance(payload, Mapping):
            raise InvalidContext("task snapshot must be a mapping")
        task = payload.get("task")
        if not isinstance(task, Mapping):
            raise InvalidContext("task snapshot must contain a 'task' mapping")
        try:
            required = payload.get("required_checks") or ()
            checks = payload.get("checks") or ()
            findings = payload.get("findings") or ()
            dependencies = payload.get("dependencies") or ()
            assignments = payload.get("assignments") or ()
            return cls(
                id=task["id"],
                project=task["project"],
                goal=task["goal"],
                scope=task["scope"],
                state=task["state"],
                owner=task.get("owner"),
                revision=task.get("revision", 1),
                attempt=task.get("attempt", 1),
                priority=task.get("priority", 0),
                build=task.get("build"),
                thread_id=task.get("thread_id"),
                latest_run_id=task.get("latest_run_id"),
                release_required=task.get(
                    "releaseRequired", task.get("release_required", False)
                ),
                reason=task.get("reason"),
                required_checks=tuple(required),
                checks=tuple(
                    CheckView(
                        name=check["name"],
                        verdict=check["verdict"],
                        evidence=check["evidence"],
                        attempt=check.get("attempt", 1),
                        build=check.get("build"),
                        revision=check.get("revision", 0),
                    )
                    for check in checks
                ),
                findings=tuple(
                    FindingView(
                        id=finding["id"],
                        verdict=finding["verdict"],
                        status=finding.get("status", "OPEN"),
                        owner=finding.get("owner"),
                        next_step=finding.get("next"),
                        attempt=finding.get("attempt", 1),
                        revision=finding.get("revision", 0),
                    )
                    for finding in findings
                ),
                dependencies=tuple(dependencies),
                assignments=tuple(
                    AssignmentView(
                        revision=assignment.get("revision", 1),
                        attempt=assignment.get("attempt", 1),
                        thread_id=assignment.get("threadId"),
                        latest_run_id=assignment.get("latestRunId"),
                    )
                    for assignment in assignments
                ),
            )
        except (KeyError, TypeError, AttributeError) as exc:
            raise InvalidContext(f"malformed task snapshot: {exc}") from exc


def identity(view: TaskView) -> Identity:
    """The v1 identity tuple: project, id, revision, attempt, thread, run, build."""
    return (
        view.project,
        view.id,
        view.revision,
        view.attempt,
        view.thread_id,
        view.latest_run_id,
        view.build,
    )


# --------------------------------------------------------------------------
# journal


@dataclass(frozen=True)
class PointerSpec:
    """An evidence pointer declared by a journal entry."""

    task: str
    check: str
    path: str
    verdict: str
    attempt: int | None = None
    build: str | None = None
    revision: int | None = None
    thread_id: str | None = None
    latest_run_id: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task", _validate_id(self.task))
        object.__setattr__(self, "check", _validate_name(self.check))
        object.__setattr__(self, "path", _validate_path(self.path))
        if self.verdict not in CHECK_VERDICTS:
            raise InvalidContext(f"unknown pointer verdict: {self.verdict!r}")
        if self.attempt is not None:
            object.__setattr__(
                self, "attempt", _require_int(self.attempt, "pointer attempt")
            )
        if self.revision is not None:
            object.__setattr__(
                self,
                "revision",
                _require_int(self.revision, "pointer revision", minimum=0),
            )
        object.__setattr__(
            self, "build", _optional_text(self.build, "pointer build", limit=128)
        )
        object.__setattr__(
            self,
            "thread_id",
            _optional_text(self.thread_id, "pointer thread id", limit=200),
        )
        object.__setattr__(
            self,
            "latest_run_id",
            _optional_text(self.latest_run_id, "pointer run id", limit=256),
        )

    @property
    def declared(self) -> tuple[str, ...]:
        facets = []
        for facet in (
            "attempt",
            "build",
            "revision",
            "thread_id",
            "latest_run_id",
        ):
            if getattr(self, facet) is not None:
                facets.append(facet)
        return tuple(facets)

    @classmethod
    def from_dict(cls, raw: Mapping) -> "PointerSpec":
        if not isinstance(raw, Mapping):
            raise InvalidContext("evidence pointer must be a mapping")
        try:
            return cls(
                task=raw["task"],
                check=raw["check"],
                path=raw["path"],
                verdict=raw.get("verdict", "pass"),
                attempt=raw.get("attempt"),
                build=raw.get("build"),
                revision=raw.get("revision"),
                thread_id=raw.get("thread_id", raw.get("threadId")),
                latest_run_id=raw.get("latest_run_id", raw.get("latestRunId")),
            )
        except KeyError as exc:
            raise InvalidContext(f"evidence pointer missing {exc}") from exc


@dataclass(frozen=True)
class Entry:
    """A validated journal entry (text is still raw; redacted when published)."""

    id: str
    kind: str
    at: str
    status: str
    text: str
    refs: tuple[str, ...] = ()
    supersedes: str | None = None
    evidence: tuple[PointerSpec, ...] = ()
    superseded_by: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", _validate_id(self.id, "journal entry id"))
        if self.kind not in KINDS:
            raise InvalidContext(f"unknown journal kind: {self.kind!r}")
        object.__setattr__(self, "at", _normalise_at(self.at))
        if self.status not in KIND_STATUSES[self.kind]:
            raise InvalidContext(
                f"status {self.status!r} is not valid for kind {self.kind!r}"
            )
        object.__setattr__(
            self, "text", _require_text(self.text, "journal text", limit=MAX_TEXT, multiline=True)
        )
        refs = tuple(self.refs)
        if len(set(refs)) != len(refs):
            raise InvalidContext(f"{self.id}: duplicate journal reference")
        for ref in refs:
            _validate_id(ref, "journal reference")
        object.__setattr__(self, "refs", refs)
        if self.supersedes is not None:
            object.__setattr__(
                self,
                "supersedes",
                _validate_id(self.supersedes, "supersedes id"),
            )
            if self.supersedes == self.id:
                raise InvalidContext(f"{self.id}: an entry cannot supersede itself")
        evidence = tuple(self.evidence)
        if not all(isinstance(spec, PointerSpec) for spec in evidence):
            raise InvalidContext(f"{self.id}: evidence must be PointerSpec values")
        object.__setattr__(self, "evidence", evidence)
        object.__setattr__(
            self,
            "superseded_by",
            tuple(sorted(str(entry) for entry in self.superseded_by)),
        )

    @classmethod
    def from_dict(cls, raw: Mapping, *, project: str) -> "Entry":
        if not isinstance(raw, Mapping):
            raise InvalidContext("journal entry must be a mapping")
        row_project = raw.get("project")
        if row_project is not None and _require_project(row_project) != project:
            raise ForeignProject(project, [str(raw.get("id", "<no id>"))])
        try:
            entry_id = raw["id"]
            kind = raw["kind"]
            at = raw["at"]
            text = raw["text"]
        except KeyError as exc:
            raise InvalidContext(f"journal entry missing {exc}") from exc
        default_status = KIND_STATUSES[kind][0] if kind in KIND_STATUSES else "active"
        status = raw.get("status", default_status)
        if not isinstance(status, str):
            raise InvalidContext(f"{entry_id}: status must be a string")
        refs = raw.get("refs") or ()
        evidence = raw.get("evidence") or ()
        if isinstance(refs, (str, bytes)) or not isinstance(refs, (list, tuple)):
            raise InvalidContext(f"{entry_id}: refs must be a list")
        if isinstance(evidence, (str, bytes)) or not isinstance(
            evidence, (list, tuple)
        ):
            raise InvalidContext(f"{entry_id}: evidence must be a list")
        return cls(
            id=entry_id,
            kind=kind,
            at=at,
            status=status,
            text=text,
            refs=tuple(refs),
            supersedes=raw.get("supersedes"),
            evidence=tuple(PointerSpec.from_dict(spec) for spec in evidence),
        )


def _collect_entries(journal: Iterable, project: str) -> list[Entry]:
    entries: list[Entry] = []
    for row in journal:
        if isinstance(row, Entry):
            entries.append(row)
        elif isinstance(row, Mapping):
            entries.append(Entry.from_dict(row, project=project))
        else:
            raise InvalidContext("journal entries must be mappings or Entry values")
    seen: dict[str, Entry] = {}
    for entry in entries:
        if entry.id in seen:
            raise InvalidContext(f"duplicate journal entry id: {entry.id}")
        seen[entry.id] = entry
    return entries


def _check_supersede_cycles(entries: dict[str, Entry]) -> None:
    finished: set[str] = set()
    for start in sorted(entries):
        path: list[str] = []
        cursor: str | None = start
        while cursor is not None and cursor in entries and cursor not in finished:
            if cursor in path:
                raise InvalidContext(
                    "supersedes cycle: " + " -> ".join(path + [cursor])
                )
            path.append(cursor)
            cursor = entries[cursor].supersedes
        finished.update(path)


def _resolve_entries(entries: list[Entry]) -> tuple[tuple[Entry, ...], tuple[tuple[str, str], ...]]:
    """Return entries with computed supersede state plus dangling supersedes."""
    index = {entry.id: entry for entry in entries}
    _check_supersede_cycles(index)
    superseders: dict[str, set[str]] = {}
    unknown: set[tuple[str, str]] = set()
    for entry in entries:
        if entry.supersedes is None:
            continue
        if entry.supersedes in index:
            superseders.setdefault(entry.supersedes, set()).add(entry.id)
        else:
            unknown.add((entry.id, entry.supersedes))
    resolved = []
    for entry in entries:
        by = tuple(sorted(superseders.get(entry.id, ())))
        status = "superseded" if by and entry.status != "superseded" else entry.status
        resolved.append(replace(entry, status=status, superseded_by=by))
    return tuple(resolved), tuple(sorted(unknown))


# --------------------------------------------------------------------------
# evidence pointers


@dataclass(frozen=True)
class EvidencePointer:
    """One bound evidence record, current only when ``stale`` is false."""

    task: str
    check: str
    path: str
    verdict: str
    attempt: int | None
    build: str | None
    revision: int | None
    thread_id: str | None
    latest_run_id: str | None
    declared: tuple[str, ...]
    source: str
    entry: str | None
    exists: bool | None
    size: int | None
    sha256: str | None
    stale: bool
    reasons: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "task", _validate_id(self.task))
        object.__setattr__(self, "check", _validate_name(self.check))
        object.__setattr__(self, "path", _validate_path(self.path))
        if self.verdict not in CHECK_VERDICTS:
            raise InvalidContext(f"unknown pointer verdict: {self.verdict!r}")
        if self.source not in ("store", "journal"):
            raise InvalidContext(f"unknown pointer source: {self.source!r}")
        if self.entry is not None:
            object.__setattr__(self, "entry", _validate_id(self.entry, "entry id"))
        object.__setattr__(self, "declared", tuple(sorted(self.declared)))
        object.__setattr__(self, "reasons", tuple(sorted(self.reasons)))
        if set(self.reasons) - set(REASONS):
            raise InvalidContext(f"unknown evidence reason: {self.reasons!r}")
        if self.stale != bool(self.reasons):
            raise InvalidContext("evidence pointer stale flag must match its reasons")


def _verify_file(root: Path, relative: str):
    """Walk ``relative`` below ``root`` without following any symlink."""
    current = root
    info = None
    for part in PurePosixPath(relative).parts:
        current = current / part
        try:
            info = os.lstat(current)
        except FileNotFoundError:
            return False, None, None, (MISSING_EVIDENCE,)
        except OSError:
            return False, None, None, (UNSUPPORTED,)
        if stat.S_ISLNK(info.st_mode):
            return False, None, None, (SYMLINK,)
    if info is None or not stat.S_ISREG(info.st_mode):
        return False, None, None, (UNSUPPORTED,)
    if info.st_size == 0:
        return True, 0, None, (UNSUPPORTED,)
    if info.st_size > MAX_EVIDENCE_BYTES:
        return True, info.st_size, None, ()
    try:
        descriptor = os.open(
            current, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        )
    except OSError:
        return True, info.st_size, None, (UNSUPPORTED,)
    digest = hashlib.sha256()
    try:
        with os.fdopen(descriptor, "rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
    except OSError:
        return True, info.st_size, None, (UNSUPPORTED,)
    return True, info.st_size, digest.hexdigest(), ()


def _rebind_reasons(view: TaskView, attempt: int, revision: int) -> set[str]:
    """Detect a same-attempt thread/run rebind recorded after the check."""
    reasons: set[str] = set()
    for assignment in view.assignments:
        if assignment.attempt != attempt or assignment.revision <= revision:
            continue
        if not assignment.thread_id:
            continue
        if assignment.thread_id != view.thread_id:
            reasons.add(STALE_THREAD)
        if assignment.latest_run_id != view.latest_run_id:
            reasons.add(STALE_RUN)
    return reasons


def _pointer(
    view: TaskView,
    *,
    check: str,
    path: str,
    verdict: str,
    attempt: int | None,
    build: str | None,
    revision: int | None,
    thread_id: str | None,
    latest_run_id: str | None,
    declared: tuple[str, ...],
    root: Path | None,
    source: str,
    entry: str | None,
) -> EvidencePointer:
    reasons: set[str] = set()
    declared = tuple(sorted(set(declared)))
    if "attempt" in declared and attempt != view.attempt:
        reasons.add(STALE_ATTEMPT)
    if "build" in declared and (build or None) != (view.build or None):
        reasons.add(STALE_BUILD)
    if "revision" in declared and revision is not None and revision > view.revision:
        reasons.add(STALE_REVISION)
    if "thread_id" in declared and thread_id != view.thread_id:
        reasons.add(STALE_THREAD)
    if "latest_run_id" in declared and latest_run_id != view.latest_run_id:
        reasons.add(STALE_RUN)
    if verdict != "pass":
        reasons.add(FAILING)
    if attempt is not None and revision is not None:
        reasons |= _rebind_reasons(view, attempt, revision)

    exists: bool | None = None
    size: int | None = None
    digest: str | None = None
    if root is not None:
        exists, size, digest, file_reasons = _verify_file(root, path)
        reasons |= set(file_reasons)

    return EvidencePointer(
        task=view.id,
        check=check,
        path=path,
        verdict=verdict,
        attempt=attempt,
        build=build,
        revision=revision,
        thread_id=thread_id,
        latest_run_id=latest_run_id,
        declared=declared,
        source=source,
        entry=entry,
        exists=exists,
        size=size,
        sha256=digest,
        stale=bool(reasons),
        reasons=tuple(reasons),
    )


def _orphan_pointer(spec: PointerSpec, entry: str) -> EvidencePointer:
    reasons = [UNKNOWN_TASK]
    if spec.verdict != "pass":
        reasons.append(FAILING)
    return EvidencePointer(
        task=spec.task,
        check=spec.check,
        path=spec.path,
        verdict=spec.verdict,
        attempt=spec.attempt,
        build=spec.build,
        revision=spec.revision,
        thread_id=spec.thread_id,
        latest_run_id=spec.latest_run_id,
        declared=spec.declared,
        source="journal",
        entry=entry,
        exists=None,
        size=None,
        sha256=None,
        stale=True,
        reasons=tuple(reasons),
    )


# --------------------------------------------------------------------------
# published document values


@dataclass(frozen=True)
class Goal:
    id: str
    text: str
    status: str
    source: str
    task: str | None = None
    state: str | None = None
    scope: str | None = None
    owner: str | None = None
    revision: int | None = None
    attempt: int | None = None
    at: str | None = None


@dataclass(frozen=True)
class Constraint:
    kind: str
    text: str
    source: str
    task: str | None = None
    id: str | None = None
    status: str | None = None


@dataclass(frozen=True)
class Record:
    """A published architecture or decision entry."""

    id: str
    kind: str
    at: str
    status: str
    text: str
    refs: tuple[str, ...] = ()
    supersedes: str | None = None
    superseded_by: tuple[str, ...] = ()


@dataclass(frozen=True)
class Incident:
    id: str
    kind: str
    status: str
    source: str
    text: str
    task: str | None = None
    owner: str | None = None
    next_step: str | None = None
    at: str | None = None


@dataclass(frozen=True)
class MissingCheck:
    task: str
    check: str


@dataclass(frozen=True)
class TaskSummary:
    id: str
    state: str
    scope: str
    owner: str | None
    revision: int
    attempt: int
    thread_id: str | None
    latest_run_id: str | None
    build: str | None
    release_required: bool
    priority: int


# --------------------------------------------------------------------------
# build


def _views(tasks: Iterable, project: str) -> list[TaskView]:
    views: list[TaskView] = []
    foreign: list[str] = []
    for item in tasks:
        view = item if isinstance(item, TaskView) else TaskView.from_snapshot(item)
        if view.project != project:
            foreign.append(view.id)
            continue
        views.append(view)
    if foreign:
        raise ForeignProject(project, foreign)
    seen: set[str] = set()
    for view in views:
        if view.id in seen:
            raise InvalidContext(f"duplicate task id in snapshot: {view.id}")
        seen.add(view.id)
    return sorted(views, key=lambda view: view.id)


def _evidence_root(evidence_root: object) -> Path | None:
    if evidence_root is None:
        return None
    root = Path(evidence_root)
    try:
        info = os.stat(root)
    except OSError as exc:
        raise InvalidContext(f"evidence root is not readable: {root}") from exc
    if not stat.S_ISDIR(info.st_mode):
        raise InvalidContext(f"evidence root must be a directory: {root}")
    return root


def _missing_checks(views: Iterable[TaskView]) -> tuple[MissingCheck, ...]:
    missing: list[MissingCheck] = []
    for view in views:
        needs_checks = view.build is not None or view.state in CHECKED_STATES
        if not needs_checks:
            continue
        recorded = {check.name for check in view.checks}
        for name in view.required_checks:
            if name not in recorded:
                missing.append(MissingCheck(view.id, name))
    return tuple(sorted(missing, key=lambda item: (item.task, item.check)))


@dataclass(frozen=True)
class ProjectContext:
    """A complete, deterministic, redacted, read-only project context."""

    project: str
    tasks: tuple[TaskSummary, ...]
    goals: tuple[Goal, ...]
    constraints: tuple[Constraint, ...]
    architecture: tuple[Record, ...]
    decisions: tuple[Record, ...]
    incidents: tuple[Incident, ...]
    evidence: tuple[EvidencePointer, ...]
    missing_checks: tuple[MissingCheck, ...]
    unknown_dependencies: tuple[tuple[str, str], ...]
    unknown_references: tuple[tuple[str, str], ...]
    unknown_supersedes: tuple[tuple[str, str], ...]
    redactions: tuple[tuple[str, int], ...]
    version: int = VERSION

    @property
    def current_evidence(self) -> tuple[EvidencePointer, ...]:
        return tuple(pointer for pointer in self.evidence if not pointer.stale)

    @property
    def stale_evidence(self) -> tuple[EvidencePointer, ...]:
        return tuple(pointer for pointer in self.evidence if pointer.stale)

    @property
    def fingerprint(self) -> str:
        canonical = json.dumps(
            self._body(), sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def _body(self) -> dict:
        return _plain(
            {
                "v": self.version,
                "project": self.project,
                "tasks": [asdict(task) for task in self.tasks],
                "goals": [asdict(goal) for goal in self.goals],
                "constraints": [asdict(item) for item in self.constraints],
                "architecture": [asdict(item) for item in self.architecture],
                "decisions": [asdict(item) for item in self.decisions],
                "incidents": [asdict(item) for item in self.incidents],
                "evidence": [asdict(pointer) for pointer in self.evidence],
                "missing_checks": [asdict(item) for item in self.missing_checks],
                "unknown_dependencies": [list(pair) for pair in self.unknown_dependencies],
                "unknown_references": [list(pair) for pair in self.unknown_references],
                "unknown_supersedes": [list(pair) for pair in self.unknown_supersedes],
                "redactions": dict(self.redactions),
            }
        )

    def to_dict(self) -> dict:
        document = self._body()
        document["fingerprint"] = self.fingerprint
        return document

    # -- rendering ---------------------------------------------------------

    def render(self) -> str:
        lines: list[str] = [
            f"# Project context - {self.project}",
            "",
            f"- version: {self.version}",
            f"- fingerprint: {self.fingerprint}",
            f"- tasks: {len(self.tasks)}",
            (
                f"- evidence: {len(self.current_evidence)} current, "
                f"{len(self.stale_evidence)} stale"
            ),
            "",
        ]

        lines.append("## Goals")
        if self.goals:
            for goal in self.goals:
                if goal.source == "task":
                    detail = (
                        f"{goal.state}, scope {goal.scope}, owner {goal.owner or '-'}, "
                        f"attempt {goal.attempt}, rev {goal.revision}"
                    )
                    lines.append(f"- [{goal.id}] {_indent(goal.text)} ({detail})")
                else:
                    lines.append(
                        f"- [{goal.id}] {_indent(goal.text)} "
                        f"({goal.status}, {goal.at})"
                    )
        else:
            lines.append("- (none recorded)")
        lines.append("")

        lines.append("## Constraints")
        if self.constraints:
            for item in self.constraints:
                owner = f" {item.task or item.id}" if (item.task or item.id) else ""
                suffix = f" ({item.status})" if item.status else ""
                lines.append(
                    f"- [{item.kind}]{owner}: {_indent(item.text)}{suffix}"
                )
        else:
            lines.append("- (none recorded)")
        lines.append("")

        lines.extend(self._render_records("Architecture", self.architecture))
        lines.extend(self._render_records("Decisions", self.decisions))

        lines.append("## Incidents")
        if self.incidents:
            for incident in self.incidents:
                task = f", task {incident.task}" if incident.task else ""
                owner = f", owner {incident.owner}" if incident.owner else ""
                at = f", {incident.at}" if incident.at else ""
                detail = f"{incident.kind}, {incident.status}{task}{owner}{at}"
                lines.append(
                    f"- [{incident.source}] {incident.id} ({detail}): "
                    f"{_indent(incident.text)}"
                )
        else:
            lines.append("- (none recorded)")
        lines.append("")

        lines.append("## Evidence (current)")
        current = self.current_evidence
        if current:
            for pointer in current:
                lines.append(self._render_pointer(pointer))
        else:
            lines.append("- (none current)")
        lines.append("")

        lines.append("## Evidence (stale, excluded)")
        stale = self.stale_evidence
        if stale:
            for pointer in stale:
                lines.append(
                    f"- {pointer.task}/{pointer.check} "
                    f"[{', '.join(pointer.reasons)}] - {pointer.path}"
                )
        else:
            lines.append("- (none stale)")
        lines.append("")

        lines.append("## Missing checks")
        if self.missing_checks:
            for item in self.missing_checks:
                lines.append(f"- {item.task}: {item.check}")
        else:
            lines.append("- (none)")
        lines.append("")

        lines.append("## Integrity")
        notes = []
        for task, dep in self.unknown_dependencies:
            notes.append(f"- unknown dependency: {task} -> {dep}")
        for entry, ref in self.unknown_references:
            notes.append(f"- unknown reference: {entry} -> {ref}")
        for entry, target in self.unknown_supersedes:
            notes.append(f"- unknown supersedes: {entry} -> {target}")
        for kind, count in self.redactions:
            notes.append(f"- redacted {kind}: {count}")
        lines.extend(notes or ["- clean"])
        lines.append("")
        return "\n".join(lines)

    def _render_records(self, title: str, records: tuple[Record, ...]) -> list[str]:
        lines = [f"## {title}"]
        if not records:
            lines.append("- (none recorded)")
        else:
            for record in records:
                lines.append(
                    f"- [{record.id}] {_indent(record.text)} "
                    f"({record.kind}, {record.status}, {record.at})"
                )
                if record.refs:
                    lines.append(f"  refs: {', '.join(record.refs)}")
                if record.supersedes:
                    lines.append(f"  supersedes: {record.supersedes}")
                if record.superseded_by:
                    lines.append(f"  superseded by: {', '.join(record.superseded_by)}")
        lines.append("")
        return lines

    @staticmethod
    def _render_pointer(pointer: EvidencePointer) -> str:
        build = pointer.build if pointer.build is not None else "-"
        attempt = pointer.attempt if pointer.attempt is not None else "-"
        revision = pointer.revision if pointer.revision is not None else "-"
        detail = f"attempt={attempt} build={build} rev={revision}"
        if pointer.sha256:
            proof = f"sha256 {pointer.sha256}, {pointer.size} B"
        elif pointer.exists is False:
            proof = "file missing"
        elif pointer.size is not None:
            proof = f"{pointer.size} B"
        else:
            proof = "unverified file"
        entry = f" [{pointer.entry}]" if pointer.entry else ""
        return (
            f"- {pointer.task}/{pointer.check} {pointer.verdict} {detail}{entry} - "
            f"{pointer.path} ({proof})"
        )


def build_context(
    project: object,
    *,
    tasks: Iterable = (),
    journal: Iterable = (),
    evidence_root: object = None,
) -> ProjectContext:
    """Rebuild one project's durable context from persisted inputs.

    ``tasks`` are ``Store.snapshot`` payloads (or ``TaskView`` values);
    ``journal`` is a list of journal entry mappings (or ``Entry`` values).
    ``evidence_root`` enables file existence, size and SHA-256 verification.
    The function is pure: no cache, no write, no clock, no network.
    """
    project = _require_project(project)
    views = _views(tasks, project)
    root = _evidence_root(evidence_root)
    entries, unknown_supersedes = _resolve_entries(_collect_entries(journal, project))
    entries = tuple(sorted(entries, key=lambda entry: (entry.kind, entry.at, entry.id)))
    index = {view.id: view for view in views}
    redactor = _Redactor()
    # Redact each task text field exactly once: the same value may be
    # published in a goal, a constraint and a task summary.
    texts = {
        view.id: {
            "goal": redactor.text(view.goal),
            "scope": redactor.text(view.scope),
            "owner": redactor.text(view.owner) if view.owner else None,
            "reason": redactor.text(view.reason) if view.reason else None,
        }
        for view in views
    }

    goals: list[Goal] = []
    for entry in entries:
        if entry.kind == "goal":
            goals.append(
                Goal(
                    id=entry.id,
                    text=redactor.text(entry.text),
                    status=entry.status,
                    source="journal",
                    at=entry.at,
                )
            )
    for view in views:
        goals.append(
            Goal(
                id=view.id,
                task=view.id,
                text=texts[view.id]["goal"],
                status=view.state,
                source="task",
                state=view.state,
                scope=texts[view.id]["scope"],
                owner=texts[view.id]["owner"],
                revision=view.revision,
                attempt=view.attempt,
            )
        )
    goals.sort(key=lambda goal: (goal.source, goal.id))

    constraints: list[Constraint] = []
    for entry in entries:
        if entry.kind == "constraint":
            constraints.append(
                Constraint(
                    kind="constraint",
                    text=redactor.text(entry.text),
                    source="journal",
                    id=entry.id,
                    status=entry.status,
                )
            )
    for view in views:
        constraints.append(
            Constraint(
                kind="scope",
                text=f"scope {texts[view.id]['scope']}",
                source="task",
                task=view.id,
            )
        )
        if view.release_required:
            constraints.append(
                Constraint(
                    kind="release",
                    text="release required before DONE",
                    source="task",
                    task=view.id,
                )
            )
        for dep in view.dependencies:
            note = (
                f"depends on {dep} ({index[dep].state})"
                if dep in index
                else f"depends on {dep} (unknown)"
            )
            constraints.append(
                Constraint(kind="dependency", text=note, source="task", task=view.id)
            )
        for name in view.required_checks:
            constraints.append(
                Constraint(
                    kind="check",
                    text=f"requires check {name}",
                    source="task",
                    task=view.id,
                )
            )
    constraints.sort(
        key=lambda item: (item.kind, item.task or item.id or "", item.text)
    )

    def _record(entry: Entry) -> Record:
        return Record(
            id=entry.id,
            kind=entry.kind,
            at=entry.at,
            status=entry.status,
            text=redactor.text(entry.text),
            refs=entry.refs,
            supersedes=entry.supersedes,
            superseded_by=entry.superseded_by,
        )

    architecture = tuple(
        _record(entry) for entry in entries if entry.kind == "architecture"
    )
    decisions = tuple(
        _record(entry) for entry in entries if entry.kind == "decision"
    )

    incidents: list[Incident] = []
    for entry in entries:
        if entry.kind == "incident":
            incidents.append(
                Incident(
                    id=entry.id,
                    kind="incident",
                    status=entry.status,
                    source="journal",
                    text=redactor.text(entry.text),
                    at=entry.at,
                )
            )
    for view in views:
        if view.state in HOLD_STATES:
            incidents.append(
                Incident(
                    id=view.id,
                    kind=view.state.lower(),
                    status="open",
                    source="task",
                    text=texts[view.id]["reason"] or f"task is {view.state}",
                    task=view.id,
                )
            )
        for finding in view.findings:
            if finding.status != "OPEN":
                continue
            if finding.verdict not in BLOCKING_FINDING_VERDICTS:
                continue
            summary = (
                redactor.text(finding.next_step)
                if finding.next_step
                else f"{finding.verdict} finding"
            )
            incidents.append(
                Incident(
                    id=finding.id,
                    kind=finding.verdict,
                    status="open",
                    source="finding",
                    text=summary,
                    task=view.id,
                    owner=redactor.text(finding.owner) if finding.owner else None,
                    next_step=summary if finding.next_step else None,
                )
            )
    incidents.sort(key=lambda item: (item.source, item.task or item.id, item.id))

    pointers: list[EvidencePointer] = []
    for view in views:
        for check in view.checks:
            pointers.append(
                _pointer(
                    view,
                    check=check.name,
                    path=check.evidence,
                    verdict=check.verdict,
                    attempt=check.attempt,
                    build=check.build,
                    revision=check.revision,
                    thread_id=view.thread_id,
                    latest_run_id=view.latest_run_id,
                    declared=("attempt", "build", "revision"),
                    root=root,
                    source="store",
                    entry=None,
                )
            )
    unknown_references: set[tuple[str, str]] = set()
    for entry in entries:
        for reference in entry.refs:
            if reference not in index:
                unknown_references.add((entry.id, reference))
        for spec in entry.evidence:
            view = index.get(spec.task)
            if view is None:
                unknown_references.add((entry.id, spec.task))
                pointers.append(_orphan_pointer(spec, entry.id))
                continue
            pointers.append(
                _pointer(
                    view,
                    check=spec.check,
                    path=spec.path,
                    verdict=spec.verdict,
                    attempt=spec.attempt,
                    build=spec.build,
                    revision=spec.revision,
                    thread_id=spec.thread_id,
                    latest_run_id=spec.latest_run_id,
                    declared=spec.declared,
                    root=root,
                    source="journal",
                    entry=entry.id,
                )
            )
    pointers.sort(
        key=lambda pointer: (
            pointer.task,
            pointer.check,
            pointer.path,
            pointer.entry or "",
        )
    )

    unknown_dependencies = tuple(
        sorted(
            (view.id, dep) for view in views for dep in view.dependencies if dep not in index
        )
    )

    tasks_summary = tuple(
        TaskSummary(
            id=view.id,
            state=view.state,
            scope=texts[view.id]["scope"],
            owner=texts[view.id]["owner"],
            revision=view.revision,
            attempt=view.attempt,
            thread_id=view.thread_id,
            latest_run_id=view.latest_run_id,
            build=view.build,
            release_required=view.release_required,
            priority=view.priority,
        )
        for view in views
    )

    return ProjectContext(
        project=project,
        tasks=tasks_summary,
        goals=tuple(goals),
        constraints=tuple(constraints),
        architecture=architecture,
        decisions=decisions,
        incidents=tuple(incidents),
        evidence=tuple(pointers),
        missing_checks=_missing_checks(views),
        unknown_dependencies=unknown_dependencies,
        unknown_references=tuple(sorted(unknown_references)),
        unknown_supersedes=unknown_supersedes,
        redactions=redactor.summary(),
    )


def rebuild(
    project: object,
    *,
    tasks: Iterable = (),
    journal: Iterable = (),
    evidence_root: object = None,
) -> ProjectContext:
    """Rebuild the context after a restart; identical to :func:`build_context`.

    The alias exists so callers can be explicit that nothing from process
    memory is reused: every call is a fresh derivation from persisted inputs.
    """
    return build_context(
        project, tasks=tasks, journal=journal, evidence_root=evidence_root
    )


def from_store(
    store,
    project: object,
    *,
    journal: Iterable = (),
    evidence_root: object = None,
) -> ProjectContext:
    """Read a project's tasks through the read-only store API, then rebuild.

    Only ``Store.list_tasks(project=...)`` and ``Store.snapshot(id)`` are
    called. Nothing is written, claimed, accepted or dispatched.
    """
    project = _require_project(project)
    tasks = []
    for task in store.list_tasks(project=project):
        snapshot = store.snapshot(task.id)
        tasks.append(snapshot)
    return build_context(
        project, tasks=tasks, journal=journal, evidence_root=evidence_root
    )


# --------------------------------------------------------------------------
# document input / CLI


def load_document(path: object) -> dict:
    """Read one JSON context document; regular files only, bounded size."""
    source = Path(path)
    try:
        info = os.lstat(source)
    except OSError as exc:
        raise InvalidContext(f"cannot read input document: {source}") from exc
    if stat.S_ISLNK(info.st_mode):
        raise InvalidContext("input document must not be a symlink")
    if not stat.S_ISREG(info.st_mode):
        raise InvalidContext("input document must be a regular file")
    if info.st_size > MAX_JOURNAL_BYTES:
        raise InvalidContext(
            f"input document is larger than {MAX_JOURNAL_BYTES} bytes"
        )
    try:
        with open(source, "rb") as handle:
            data = handle.read(MAX_JOURNAL_BYTES + 1)
    except OSError as exc:
        raise InvalidContext(f"cannot read input document: {source}") from exc
    if len(data) > MAX_JOURNAL_BYTES:
        raise InvalidContext(
            f"input document is larger than {MAX_JOURNAL_BYTES} bytes"
        )
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidContext("input document is not valid UTF-8") from exc
    try:
        document = json.loads(text)
    except json.JSONDecodeError as exc:
        raise InvalidContext(
            f"input document is not JSON: {exc.msg} at line {exc.lineno}"
        ) from exc
    if not isinstance(document, Mapping):
        raise InvalidContext("input document must be a JSON object")
    return dict(document)


def context_from_document(
    document: Mapping, *, evidence_root: object = None
) -> ProjectContext:
    """Build a context from one parsed document ``{v, project, tasks, entries}``."""
    if not isinstance(document, Mapping):
        raise InvalidContext("context document must be a mapping")
    version = document.get("v")
    if not isinstance(version, int) or isinstance(version, bool):
        raise InvalidContext("context document must declare an integer version")
    if version != JOURNAL_VERSION:
        raise InvalidContext(f"unsupported context document version: {version}")
    project = _require_project(document.get("project"))
    tasks = document.get("tasks") or ()
    entries = document.get("entries") or ()
    if isinstance(tasks, (str, bytes)) or not isinstance(tasks, (list, tuple)):
        raise InvalidContext("context document tasks must be a list")
    if isinstance(entries, (str, bytes)) or not isinstance(entries, (list, tuple)):
        raise InvalidContext("context document entries must be a list")
    return build_context(
        project, tasks=tasks, journal=entries, evidence_root=evidence_root
    )


def main(argv: list[str] | None = None) -> int:
    """Dry-run CLI: read one document, print Markdown or JSON, write nothing."""
    parser = argparse.ArgumentParser(
        prog="python3 -m slp.context",
        description="Rebuild a project's durable SLP context (read-only).",
    )
    parser.add_argument("--input", required=True, help="JSON context document")
    parser.add_argument(
        "--root", default=None, help="evidence root for file verification"
    )
    parser.add_argument(
        "--project", default=None, help="expected project (must match the document)"
    )
    parser.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        help="output format (default: markdown)",
    )
    args = parser.parse_args(argv)

    try:
        document = load_document(args.input)
        document_project = _require_project(document.get("project"))
        if args.project is not None:
            expected = _require_project(args.project)
            if expected != document_project:
                raise InvalidContext(
                    f"document project {document_project!r} does not match "
                    f"--project {expected!r}"
                )
        context = context_from_document(document, evidence_root=args.root)
    except (ContextError, OSError) as exc:
        print(f"context: {exc}", file=sys.stderr)
        return 2

    if args.format == "json":
        print(json.dumps(context.to_dict(), indent=2, sort_keys=True))
    else:
        print(context.render(), end="")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
