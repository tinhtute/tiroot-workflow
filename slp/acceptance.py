#!/usr/bin/env python3
"""SLP v2.0: independent acceptance evidence gate (read-only).

This module evaluates one acceptance *bundle* and returns a report. It never
opens the task database, never mutates a task, never spawns a process, never
uses the network and never reads the wall clock. The only side effect is
reading evidence files below ``evidence_root``.

What is checked (all against one expected identity tuple):

  * identity: project, task id, revision, attempt, thread id, latest run id
    and build, compared with the persisted task snapshot *and* the read-only
    T3 observation supplied by the adapter;
  * state: only REVIEWING may be accepted; DONE/ACCEPTED are refused;
  * checks: every required check must be recorded exactly once for the
    current attempt and build, with a supported verdict and a readable,
    regular evidence file. A check recorded *after* the review revision
    (``revision > expected.revision``) is a mismatch; an older revision in
    the same attempt is accepted because ``Store.submit_review`` bumps the
    task revision after the checks were recorded;
  * evidence: relative POSIX paths only, never absolute or traversing, never
    a symlink (including a symlinked parent), never a directory or empty
    file; each accepted file is hashed for the audit report;
  * review: an explicit independent review document bound to the current
    identity, with its own evidence artifact, that is not written by a
    writer/owner of this attempt (no self review);
  * findings: any OPEN blocker/issue still blocks acceptance.

Rejections are reported with stable reason codes: ``missing``, ``stale``,
``symlink``, ``mismatch``, ``unsupported``, ``self_review``, ``failed``,
``blocking_findings``, ``not_ready``.

The gate never recommends DONE. The only state it can recommend is
``ACCEPTED``; the actual transition remains an explicit caller action. This
module is deliberately independent of ``slp.store`` (same vocabulary, no
import) so the gate cannot reuse the store's decision or write through it.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

VERSION = 2

#: v1 state vocabulary, reused verbatim (see slp/store.py).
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

#: The only state this gate may recommend. DONE is a separate human action.
TARGET_STATE = "ACCEPTED"
#: States the gate refuses to advance from and never emits.
FORBIDDEN_STATES = ("DONE",)

CHECK_VERDICTS = ("pass", "fail")
REVIEW_VERDICTS = ("pass", "fail")
FINDING_VERDICTS = ("blocker", "issue", "nit")
OPEN_BLOCKING_FINDINGS = ("blocker", "issue")
FINDING_STATUSES = ("OPEN", "RESOLVED", "REJECTED", "SUPERSEDED")

IDENTITY_FIELDS = (
    "project",
    "id",
    "revision",
    "attempt",
    "thread_id",
    "latest_run_id",
    "build",
)
#: Fields whose mismatch means the evidence is from an older epoch.
STALE_FIELDS = frozenset({"revision", "attempt", "latest_run_id", "build"})

REASON_CODES = (
    "missing",
    "stale",
    "symlink",
    "mismatch",
    "unsupported",
    "self_review",
    "failed",
    "blocking_findings",
    "not_ready",
)

MAX_EVIDENCE_BYTES = 64 * 1024 * 1024
_CHUNK = 1024 * 1024
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


# --------------------------------------------------------------------------
# errors


class GateError(Exception):
    """The bundle cannot be evaluated at all (caller/programming error)."""

    code = "gate_error"


class InvalidInput(GateError, ValueError):
    code = "invalid_input"


class Unsupported(GateError):
    code = "unsupported"


# --------------------------------------------------------------------------
# values


@dataclass(frozen=True)
class Identity:
    """The exact epoch an acceptance decision is allowed to cover."""

    project: str
    id: str
    revision: int
    attempt: int
    thread_id: str
    latest_run_id: str
    build: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _text(self.project, "project", 128))
        task_id = _text(self.id, "task id", 128)
        if not _ID_RE.match(task_id):
            raise InvalidInput(f"invalid task id: {task_id!r}")
        object.__setattr__(self, "id", task_id)
        object.__setattr__(self, "revision", _positive_int(self.revision, "revision"))
        object.__setattr__(self, "attempt", _positive_int(self.attempt, "attempt"))
        object.__setattr__(self, "thread_id", _text(self.thread_id, "thread id", 256))
        object.__setattr__(
            self, "latest_run_id", _text(self.latest_run_id, "run id", 256)
        )
        object.__setattr__(self, "build", _text(self.build, "build", 128))

    def to_dict(self) -> dict:
        return {field: getattr(self, field) for field in IDENTITY_FIELDS}


@dataclass(frozen=True)
class Reason:
    code: str
    subject: str
    detail: str

    def to_dict(self) -> dict:
        return {"code": self.code, "subject": self.subject, "detail": self.detail}


@dataclass(frozen=True)
class Artifact:
    """An independently inspected evidence file."""

    subject: str
    path: str
    size: int
    sha256: str

    def to_dict(self) -> dict:
        return {
            "subject": self.subject,
            "path": self.path,
            "size": self.size,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class Report:
    identity: Identity
    reasons: tuple[Reason, ...]
    verified_checks: tuple[str, ...]
    artifacts: tuple[Artifact, ...]

    @property
    def accepted(self) -> bool:
        return not self.reasons

    @property
    def recommended_state(self) -> str | None:
        """``ACCEPTED`` or ``None``. Never ``DONE``."""
        return TARGET_STATE if self.accepted else None

    def to_dict(self) -> dict:
        return {
            "v": VERSION,
            "identity": self.identity.to_dict(),
            "accepted": self.accepted,
            "recommended_state": self.recommended_state,
            "reasons": [reason.to_dict() for reason in self.reasons],
            "verified_checks": list(self.verified_checks),
            "artifacts": [artifact.to_dict() for artifact in self.artifacts],
        }


# --------------------------------------------------------------------------
# validation helpers


def _text(value: object, field: str, limit: int) -> str:
    if not isinstance(value, str):
        raise InvalidInput(f"{field} must be a string")
    text = value.strip()
    if not text:
        raise InvalidInput(f"{field} must not be empty")
    if len(text) > limit:
        raise InvalidInput(f"{field} is longer than {limit} characters")
    if _has_control(text):
        raise InvalidInput(f"{field} contains control characters")
    return text


def _positive_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidInput(f"{field} must be an integer")
    if value < 1:
        raise InvalidInput(f"{field} must be >= 1")
    return value


def _has_control(text: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in text)


def _short(value: object, limit: int = 120) -> str:
    text = repr(value)
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _relative_evidence(value: object) -> PurePosixPath:
    if not isinstance(value, str):
        raise Unsupported("evidence must be a relative POSIX path")
    text = value.strip()
    if not text:
        raise Unsupported("evidence path must not be empty")
    if len(text) > 512:
        raise Unsupported("evidence path is too long")
    if _has_control(text):
        raise Unsupported("evidence path contains control characters")
    if "\\" in text:
        raise Unsupported("evidence path must use '/' separators")
    if text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        raise Unsupported(f"evidence path must be relative: {text!r}")
    path = PurePosixPath(text)
    if not path.parts or any(part in ("..", "") for part in path.parts):
        raise Unsupported(f"evidence path must not traverse: {text!r}")
    return path


def _root(value: str | Path) -> Path:
    try:
        root = Path(value).resolve()
    except OSError as exc:  # pragma: no cover - defensive
        raise InvalidInput(f"evidence root is not usable: {exc}") from exc
    if not root.is_dir():
        raise InvalidInput(f"evidence root is not a directory: {root}")
    return root


def _add(reasons: list[Reason], code: str, subject: str, detail: str) -> None:
    reasons.append(Reason(code, subject, detail))


# --------------------------------------------------------------------------
# artifact inspection


def _artifact(
    root: Path, evidence: object, subject: str, reasons: list[Reason]
) -> Artifact | None:
    """Verify one relative evidence path without following any symlink."""
    try:
        relative = _relative_evidence(evidence)
    except Unsupported as exc:
        _add(reasons, "unsupported", subject, str(exc))
        return None

    target = root
    parts = relative.parts
    for index, part in enumerate(parts):
        target = target / part
        try:
            info = os.lstat(target)
        except FileNotFoundError:
            _add(reasons, "missing", subject, f"evidence missing: {relative}")
            return None
        except OSError as exc:
            _add(
                reasons,
                "unsupported",
                subject,
                f"evidence is not inspectable: {exc.strerror or exc}",
            )
            return None
        if stat.S_ISLNK(info.st_mode):
            _add(
                reasons,
                "symlink",
                subject,
                f"symbolic link in evidence path at {part!r}",
            )
            return None
        if index < len(parts) - 1:
            if not stat.S_ISDIR(info.st_mode):
                _add(
                    reasons,
                    "unsupported",
                    subject,
                    f"evidence parent is not a directory: {part!r}",
                )
                return None
            continue
        if not stat.S_ISREG(info.st_mode):
            _add(reasons, "unsupported", subject, "evidence is not a regular file")
            return None
        if info.st_size == 0:
            _add(reasons, "missing", subject, "evidence file is empty")
            return None
        if info.st_size > MAX_EVIDENCE_BYTES:
            _add(reasons, "unsupported", subject, "evidence file is too large")
            return None
        digest = _sha256(target, subject, reasons)
        if digest is None:
            return None
        return Artifact(subject, str(relative), info.st_size, digest)
    return None  # pragma: no cover - relative paths always have parts


def _sha256(path: Path, subject: str, reasons: list[Reason]) -> str | None:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(_CHUNK), b""):
                digest.update(chunk)
    except OSError as exc:
        _add(
            reasons,
            "unsupported",
            subject,
            f"evidence is unreadable: {exc.strerror or exc}",
        )
        return None
    return digest.hexdigest()


# --------------------------------------------------------------------------
# identity comparison


def _compare_identity(
    expected: Identity,
    document: Mapping,
    subject: str,
    reasons: list[Reason],
) -> None:
    for field in IDENTITY_FIELDS:
        wanted = getattr(expected, field)
        if field not in document or document[field] is None:
            _add(reasons, "missing", f"{subject}.{field}", "field is missing")
            continue
        observed = document[field]
        if isinstance(wanted, int):
            if isinstance(observed, bool) or not isinstance(observed, int):
                _add(
                    reasons,
                    "unsupported",
                    f"{subject}.{field}",
                    f"not an integer: {_short(observed)}",
                )
                continue
            if observed < 1:
                _add(
                    reasons,
                    "unsupported",
                    f"{subject}.{field}",
                    f"not a positive integer: {observed!r}",
                )
                continue
            if observed != wanted:
                _add(
                    reasons,
                    "stale",
                    f"{subject}.{field}",
                    f"expected {wanted!r}, observed {observed!r}",
                )
            continue
        if not isinstance(observed, str) or not observed.strip():
            _add(
                reasons,
                "unsupported",
                f"{subject}.{field}",
                f"not a non-empty string: {_short(observed)}",
            )
            continue
        if _has_control(observed):
            _add(
                reasons,
                "unsupported",
                f"{subject}.{field}",
                "value contains control characters",
            )
            continue
        if observed != wanted:
            code = "stale" if field in STALE_FIELDS else "mismatch"
            _add(
                reasons,
                code,
                f"{subject}.{field}",
                f"expected {wanted!r}, observed {_short(observed)}",
            )


# --------------------------------------------------------------------------
# gate input


def _writers(value: Iterable[str] | None, owner: object, reasons: list[Reason]) -> set[str]:
    if value is None:
        value = ()
    if isinstance(value, (str, bytes)):
        raise InvalidInput("writers must be an iterable of names")
    names: set[str] = set()
    for entry in value:
        names.add(_text(entry, "writer", 128))
    if owner is not None:
        if not isinstance(owner, str) or not owner.strip():
            _add(reasons, "unsupported", "task.owner", "owner is malformed")
        elif _has_control(owner):
            _add(reasons, "unsupported", "task.owner", "owner has control characters")
        else:
            names.add(owner.strip())
    return names


def _findings(document: Mapping, reasons: list[Reason]) -> None:
    entries = document.get("findings", [])
    if not isinstance(entries, list):
        raise InvalidInput("task findings must be a list")
    for index, entry in enumerate(entries):
        subject = f"finding[{index}]"
        if not isinstance(entry, Mapping):
            raise InvalidInput(f"{subject} must be an object")
        finding_id = entry.get("id")
        verdict = entry.get("verdict")
        status = entry.get("status")
        if not isinstance(finding_id, str) or not finding_id.strip():
            _add(reasons, "missing", f"{subject}.id", "finding id is missing")
        else:
            subject = f"finding:{finding_id.strip()}"
        if verdict not in FINDING_VERDICTS:
            _add(
                reasons,
                "unsupported",
                f"{subject}.verdict",
                f"unsupported finding verdict: {_short(verdict)}",
            )
            continue
        if status not in FINDING_STATUSES:
            _add(
                reasons,
                "unsupported",
                f"{subject}.status",
                f"unsupported finding status: {_short(status)}",
            )
            continue
        if status == "OPEN" and verdict in OPEN_BLOCKING_FINDINGS:
            _add(
                reasons,
                "blocking_findings",
                subject,
                f"open {verdict} finding blocks acceptance",
            )


def _checks(
    expected: Identity,
    document: Mapping,
    root: Path,
    reasons: list[Reason],
    artifacts: list[Artifact],
) -> tuple[str, ...]:
    required = document.get("required_checks")
    if not isinstance(required, list):
        raise InvalidInput("task required_checks must be a list")
    names: list[str] = []
    for entry in required:
        if not isinstance(entry, str) or not _NAME_RE.match(entry):
            raise InvalidInput(f"invalid required check name: {entry!r}")
        names.append(entry)
    duplicates = sorted({name for name in names if names.count(name) > 1})
    for name in duplicates:
        _add(reasons, "mismatch", f"check:{name}", "duplicate required check")
    names = list(dict.fromkeys(names))
    if not names:
        _add(reasons, "missing", "checks", "no required checks are defined")

    records = document.get("checks")
    if not isinstance(records, list):
        raise InvalidInput("task checks must be a list")
    index: dict[str, Mapping] = {}
    for entry in records:
        if not isinstance(entry, Mapping):
            raise InvalidInput("check record must be an object")
        name = entry.get("name")
        if not isinstance(name, str) or not _NAME_RE.match(name):
            raise InvalidInput(f"invalid recorded check name: {name!r}")
        if name in index:
            _add(reasons, "mismatch", f"check:{name}", "duplicate check record")
            continue
        index[name] = entry

    verified: list[str] = []
    for name in names:
        subject = f"check:{name}"
        record = index.get(name)
        if record is None:
            _add(reasons, "missing", subject, "required check is not recorded")
            continue
        current = True
        with_current = record.get("revision")
        if isinstance(with_current, bool) or not isinstance(with_current, int):
            _add(reasons, "unsupported", f"{subject}.revision", "not an integer")
            current = False
        elif with_current < 1:
            _add(
                reasons,
                "unsupported",
                f"{subject}.revision",
                f"not a positive revision: {with_current!r}",
            )
            current = False
        elif with_current > expected.revision:
            _add(
                reasons,
                "mismatch",
                f"{subject}.revision",
                f"check revision {with_current} is newer than task revision "
                f"{expected.revision}",
            )
            current = False
        for field in ("attempt", "build"):
            wanted = getattr(expected, field)
            observed = record.get(field)
            if observed is None:
                _add(
                    reasons,
                    "stale",
                    f"{subject}.{field}",
                    "check does not record the current epoch",
                )
                current = False
            elif observed != wanted:
                _add(
                    reasons,
                    "stale",
                    f"{subject}.{field}",
                    f"expected {wanted!r}, observed {_short(observed)}",
                )
                current = False
        verdict = record.get("verdict")
        if verdict not in CHECK_VERDICTS:
            _add(
                reasons,
                "unsupported",
                f"{subject}.verdict",
                f"unsupported check verdict: {_short(verdict)}",
            )
        elif verdict != "pass":
            _add(reasons, "failed", subject, "check verdict is not pass")
            current = False
        artifact = _artifact(root, record.get("evidence"), subject, reasons)
        if artifact is not None:
            artifacts.append(artifact)
        if current and verdict == "pass" and artifact is not None:
            verified.append(name)
    return tuple(sorted(verified))


def _review(
    expected: Identity,
    review: Mapping | None,
    writers: set[str],
    root: Path,
    reasons: list[Reason],
    artifacts: list[Artifact],
) -> None:
    if review is None:
        _add(reasons, "missing", "review", "no independent review was submitted")
        return
    if not isinstance(review, Mapping):
        raise InvalidInput("review must be an object")
    version = review.get("v", VERSION)
    if version != VERSION:
        _add(
            reasons,
            "unsupported",
            "review.v",
            f"unsupported review version: {_short(version)}",
        )
        return
    _compare_identity(expected, review, "review", reasons)

    reviewer = review.get("reviewer")
    if not isinstance(reviewer, str) or not reviewer.strip():
        _add(reasons, "missing", "review.reviewer", "reviewer is missing")
    else:
        reviewer = reviewer.strip()
        if _has_control(reviewer) or len(reviewer) > 128:
            _add(reasons, "unsupported", "review.reviewer", "reviewer is malformed")
        elif reviewer in writers:
            _add(
                reasons,
                "self_review",
                "review.reviewer",
                f"{reviewer!r} wrote this attempt; independent review required",
            )

    verdict = review.get("verdict")
    if verdict not in REVIEW_VERDICTS:
        _add(
            reasons,
            "unsupported",
            "review.verdict",
            f"unsupported review verdict: {_short(verdict)}",
        )
    elif verdict != "pass":
        _add(reasons, "failed", "review.verdict", "reviewer did not pass the work")

    artifact = _artifact(root, review.get("evidence"), "review.evidence", reasons)
    if artifact is not None:
        artifacts.append(artifact)


# --------------------------------------------------------------------------
# public API


def evaluate(
    expected: Identity,
    *,
    task: Mapping,
    observed: Mapping,
    review: Mapping | None,
    writers: Iterable[str] | None,
    evidence_root: str | Path,
) -> Report:
    """Evaluate one acceptance bundle without writing anything.

    ``task`` is a ``Store.snapshot()`` document (``task``, ``required_checks``,
    ``checks`` and ``findings`` keys). ``observed`` is the adapter-bound,
    read-only T3 observation for the same thread, never peer text. ``writers``
    must come from authoritative ownership rows for the current attempt.
    """
    if not isinstance(expected, Identity):
        raise InvalidInput("expected must be an acceptance.Identity")
    if not isinstance(task, Mapping):
        raise InvalidInput("task must be a Store.snapshot() object")
    core = task.get("task")
    if not isinstance(core, Mapping):
        raise InvalidInput("task document must contain a 'task' object")
    if not isinstance(observed, Mapping):
        raise InvalidInput("observed must be a thread/run identity object")

    root = _root(evidence_root)
    reasons: list[Reason] = []
    artifacts: list[Artifact] = []

    _compare_identity(expected, core, "task", reasons)
    _compare_identity(expected, observed, "observed", reasons)

    state = core.get("state")
    if not isinstance(state, str):
        _add(reasons, "unsupported", "task.state", "state is missing or malformed")
    elif state not in STATES:
        _add(
            reasons,
            "unsupported",
            "task.state",
            f"unsupported state: {_short(state)}",
        )
    elif state != "REVIEWING":
        _add(
            reasons,
            "not_ready",
            "task.state",
            f"acceptance requires REVIEWING, task is {state}",
        )

    owners = _writers(writers, core.get("owner"), reasons)
    if not owners:
        _add(
            reasons,
            "unsupported",
            "writers",
            "no writers are known; independence cannot be proven",
        )

    verified = _checks(expected, task, root, reasons, artifacts)
    _review(expected, review, owners, root, reasons, artifacts)
    _findings(task, reasons)

    unique_reasons = tuple(
        sorted(set(reasons), key=lambda item: (item.code, item.subject, item.detail))
    )
    unique_artifacts = tuple(
        sorted(set(artifacts), key=lambda item: (item.subject, item.path))
    )
    return Report(expected, unique_reasons, verified, unique_artifacts)


__all__ = [
    "Artifact",
    "GateError",
    "Identity",
    "InvalidInput",
    "Reason",
    "Report",
    "STATES",
    "TARGET_STATE",
    "Unsupported",
    "VERSION",
    "evaluate",
]
