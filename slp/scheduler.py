#!/usr/bin/env python3
"""SLP/2 scheduler: pure DAG ready-selection decisions over store snapshots.

Scope (plans/slp-v2/scheduler.md): given a read-only snapshot of the
authoritative task store, decide which READY task (if any) may be dispatched
next. This module only *decides*:

  * no store writes, no T3 calls, no subprocess, no network, no clock
  * no claim, dispatch, retry, acceptance or release: callers still perform
    those steps through ``slp/store.py`` and the phase 03 adapter

The snapshot model reuses the v1 states and identity tuple
``project, id, revision, attempt, thread_id, latest_run_id, build``. A task
never becomes dispatchable from this module alone; it only leaves the set of
candidates.

Detection rules:

  * **cycles** - strongly connected dependency paths, canonicalised so the
    smallest task id is first; a task in a cycle is never selected
  * **unknown dependencies** - an edge to a task missing from the snapshot is
    a broken/incomplete snapshot and blocks the dependent
  * **stale acceptance** - a task in ACCEPTED/RELEASED/LIVE_VERIFIED whose
    stored checks no longer match its current attempt/build, whose acceptance
    or release actor is missing, or which still has open blocking findings;
    such a task does not satisfy its dependents. Check *revision* is ignored:
    acceptance bumps the task revision after the checks were recorded
  * **busy slots** - v1 allows one writer per ``project`` + ``scope``; a slot
    held by an IMPLEMENTING task is busy for the whole plan
  * **scope conflicts** - when several READY candidates want the same slot,
    the first in stable order wins and the rest are skipped
  * **stable priority** - the store order ``priority DESC, created_at, id``,
    independent of snapshot iteration order

Import style: relative, because ``slp`` is a namespace package and this
module is always loaded as ``slp.scheduler``. It performs no import-time I/O.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .store import (
    ACCEPTANCE_STATES,
    BLOCKING_FINDING_VERDICTS,
    CHECK_VERDICTS,
    DEP_SATISFIED,
    FINDING_VERDICTS,
    STATES,
    WRITER_STATES,
)

#: The only state from which this module may select work.
READY = "READY"

#: Rejection codes for a READY task that is not selected.
CYCLE = "cycle"
UNKNOWN_DEPENDENCY = "unknown_dependency"
UNRESOLVED_DEPENDENCY = "unresolved_dependency"
STALE_ACCEPTANCE = "stale_acceptance"
BUSY_SLOT = "busy_slot"
SCOPE_CONFLICT = "scope_conflict"

REASONS = (
    CYCLE,
    UNKNOWN_DEPENDENCY,
    UNRESOLVED_DEPENDENCY,
    STALE_ACCEPTANCE,
    BUSY_SLOT,
    SCOPE_CONFLICT,
)

#: Reasons an acceptance is considered stale.
MISSING_BUILD = "missing_build"
MISSING_ACCEPTANCE = "missing_acceptance"
MISSING_CHECKS = "missing_checks"
STALE_ATTEMPT = "stale_attempt"
STALE_BUILD = "stale_build"
FAILING_CHECK = "failing_check"
OPEN_FINDINGS = "open_findings"
MISSING_RELEASE = "missing_release"
MISSING_LIVE_PROOF = "missing_live_proof"

STALE_REASONS = (
    MISSING_BUILD,
    MISSING_ACCEPTANCE,
    MISSING_CHECKS,
    STALE_ATTEMPT,
    STALE_BUILD,
    FAILING_CHECK,
    OPEN_FINDINGS,
    MISSING_RELEASE,
    MISSING_LIVE_PROOF,
)

#: Check the store records on LIVE_VERIFIED; never in ``required_checks``.
LIVE_CHECK = "__live__"

FINDING_STATUSES = ("OPEN", "RESOLVED", "SUPERSEDED", "REJECTED")

#: Identity tuple reused from the v1 contract.
Identity = tuple[str, str, int, int, str | None, str | None, str | None]


class InvalidSnapshot(ValueError):
    """A node, check or snapshot is malformed; no decision can be made."""


# --------------------------------------------------------------------------
# normalisation helpers


def _text(value: object, field: str, *, optional: bool = False):
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise InvalidSnapshot(f"{field} must be a string")
    if not value.strip():
        raise InvalidSnapshot(f"{field} must not be empty")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise InvalidSnapshot(f"{field} contains control characters")
    return value


def _integer(value: object, field: str, *, minimum: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise InvalidSnapshot(f"{field} must be an integer")
    if value < minimum:
        raise InvalidSnapshot(f"{field} must be >= {minimum}")
    return value


@dataclass(frozen=True)
class CheckRecord:
    """One stored check: the evidence a review or acceptance relies on."""

    name: str
    verdict: str
    attempt: int = 1
    build: str | None = None
    revision: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _text(self.name, "check name"))
        if self.verdict not in CHECK_VERDICTS:
            raise InvalidSnapshot(f"unknown check verdict: {self.verdict!r}")
        object.__setattr__(self, "attempt", _integer(self.attempt, "attempt"))
        object.__setattr__(
            self, "build", _text(self.build, "check build", optional=True)
        )
        object.__setattr__(
            self, "revision", _integer(self.revision, "check revision", minimum=0)
        )


@dataclass(frozen=True)
class FindingRecord:
    """One stored finding; only open blockers/issues invalidate acceptance."""

    id: str
    verdict: str
    status: str = "OPEN"

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", _text(self.id, "finding id"))
        if self.verdict not in FINDING_VERDICTS:
            raise InvalidSnapshot(f"unknown finding verdict: {self.verdict!r}")
        if self.status not in FINDING_STATUSES:
            raise InvalidSnapshot(f"unknown finding status: {self.status!r}")

    @property
    def blocking(self) -> bool:
        return (
            self.status == "OPEN"
            and self.verdict in BLOCKING_FINDING_VERDICTS
        )


@dataclass(frozen=True)
class TaskNode:
    """A frozen, validated task view. Built from a store snapshot or a fake."""

    id: str
    project: str
    scope: str
    state: str
    priority: int = 0
    revision: int = 1
    attempt: int = 1
    created_at: str = ""
    thread_id: str | None = None
    latest_run_id: str | None = None
    build: str | None = None
    dependencies: tuple[str, ...] = ()
    required_checks: tuple[str, ...] = ()
    checks: tuple[CheckRecord, ...] = ()
    findings: tuple[FindingRecord, ...] = ()
    accepted_by: str | None = None
    accepted_at: str | None = None
    release_by: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "id", _text(self.id, "task id"))
        object.__setattr__(self, "project", _text(self.project, "project"))
        object.__setattr__(self, "scope", _text(self.scope, "scope"))
        if self.state not in STATES:
            raise InvalidSnapshot(f"unknown task state: {self.state!r}")
        object.__setattr__(
            self, "priority", _integer(self.priority, "priority", minimum=0)
        )
        object.__setattr__(self, "revision", _integer(self.revision, "revision"))
        object.__setattr__(self, "attempt", _integer(self.attempt, "attempt"))
        if not isinstance(self.created_at, str):
            raise InvalidSnapshot("created_at must be a string")
        for field in ("thread_id", "latest_run_id", "build", "accepted_at"):
            value = getattr(self, field)
            if value is not None and not isinstance(value, str):
                raise InvalidSnapshot(f"{field} must be a string or None")
        for field in ("accepted_by", "release_by"):
            value = getattr(self, field)
            if value is not None and not isinstance(value, str):
                raise InvalidSnapshot(f"{field} must be a string or None")

        dependencies = tuple(self.dependencies)
        required = tuple(self.required_checks)
        checks = tuple(self.checks)
        findings = tuple(self.findings)
        for field, values in (
            ("dependency", dependencies),
            ("required check", required),
        ):
            if len(set(values)) != len(values):
                raise InvalidSnapshot(f"{self.id}: duplicate {field} name")
        if any(not isinstance(dep, str) or not dep for dep in dependencies):
            raise InvalidSnapshot(f"{self.id}: dependency ids must be strings")
        if len({check.name for check in checks}) != len(checks):
            raise InvalidSnapshot(f"{self.id}: duplicate check record")
        if len({finding.id for finding in findings}) != len(findings):
            raise InvalidSnapshot(f"{self.id}: duplicate finding id")
        if not all(isinstance(check, CheckRecord) for check in checks):
            raise InvalidSnapshot(f"{self.id}: checks must be CheckRecord values")
        if not all(isinstance(finding, FindingRecord) for finding in findings):
            raise InvalidSnapshot(
                f"{self.id}: findings must be FindingRecord values"
            )
        # A self-dependency is kept, not rejected: plan() reports it as a cycle.
        object.__setattr__(self, "dependencies", dependencies)
        object.__setattr__(self, "required_checks", required)
        object.__setattr__(self, "checks", checks)
        object.__setattr__(self, "findings", findings)

    @property
    def slot(self) -> tuple[str, str]:
        """The v1 write slot: one writer per project + scope."""
        return (self.project, self.scope)

    @property
    def identity(self) -> Identity:
        return identity(self)

    @classmethod
    def from_store_snapshot(cls, payload: Mapping) -> "TaskNode":
        """Build a node from the dict returned by ``Store.snapshot()``."""
        if not isinstance(payload, Mapping) or not isinstance(
            payload.get("task"), Mapping
        ):
            raise InvalidSnapshot("store snapshot must contain a task mapping")
        task = payload["task"]
        try:
            checks = payload.get("checks") or ()
            findings = payload.get("findings") or ()
            node = cls(
                id=task["id"],
                project=task["project"],
                scope=task["scope"],
                state=task["state"],
                priority=task.get("priority", 0),
                revision=task.get("revision", 1),
                attempt=task.get("attempt", 1),
                created_at=task.get("created_at") or "",
                thread_id=task.get("thread_id"),
                latest_run_id=task.get("latest_run_id"),
                build=task.get("build"),
                dependencies=tuple(payload.get("dependencies") or ()),
                required_checks=tuple(payload.get("required_checks") or ()),
                checks=tuple(
                    CheckRecord(
                        name=check["name"],
                        verdict=check["verdict"],
                        attempt=check["attempt"],
                        build=check["build"],
                        revision=check.get("revision", 0),
                    )
                    for check in checks
                ),
                findings=tuple(
                    FindingRecord(
                        id=finding["id"],
                        verdict=finding["verdict"],
                        status=finding["status"],
                    )
                    for finding in findings
                ),
                accepted_by=task.get("accepted_by"),
                accepted_at=task.get("accepted_at"),
                release_by=task.get("release_by"),
            )
        except (KeyError, TypeError) as exc:
            raise InvalidSnapshot(f"malformed store snapshot: {exc}") from exc
        return node


class Snapshot:
    """Immutable set of task nodes read from one store state."""

    __slots__ = ("_nodes", "_index")

    def __init__(self, nodes: Iterable[TaskNode] = ()) -> None:
        items = tuple(nodes)
        if not all(isinstance(node, TaskNode) for node in items):
            raise InvalidSnapshot("snapshot nodes must be TaskNode values")
        index: dict[str, TaskNode] = {}
        for node in items:
            if node.id in index:
                raise InvalidSnapshot(f"duplicate task id: {node.id}")
            index[node.id] = node
        self._nodes = tuple(sorted(items, key=lambda node: node.id))
        self._index = MappingProxyType(index)

    @property
    def nodes(self) -> tuple[TaskNode, ...]:
        return self._nodes

    @property
    def by_id(self) -> Mapping[str, TaskNode]:
        return self._index

    def get(self, task_id: str, default=None):
        return self._index.get(task_id, default)

    def __getitem__(self, task_id: str) -> TaskNode:
        return self._index[task_id]

    def __contains__(self, task_id: object) -> bool:
        return task_id in self._index

    def __iter__(self):
        return iter(self._nodes)

    def __len__(self) -> int:
        return len(self._nodes)

    def __repr__(self) -> str:
        return f"Snapshot(nodes={[node.id for node in self._nodes]!r})"


# --------------------------------------------------------------------------
# decisions


@dataclass(frozen=True)
class StaleAcceptance:
    """An acceptance whose stored proof is no longer current."""

    task: str
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class Rejection:
    """Why a READY candidate was not selected."""

    task: str
    code: str
    related: tuple[str, ...] = ()


@dataclass(frozen=True)
class BusySlot:
    """A project+scope slot already held by an IMPLEMENTING task."""

    project: str
    scope: str
    tasks: tuple[str, ...]


@dataclass(frozen=True)
class Selection:
    """A task chosen now, with the v1 identity needed to dispatch it."""

    task: str
    slot: tuple[str, str]
    identity: Identity


@dataclass(frozen=True)
class Plan:
    """The complete, deterministic scheduler decision for one snapshot."""

    selections: tuple[Selection, ...] = ()
    skipped: tuple[Rejection, ...] = ()
    busy_slots: tuple[BusySlot, ...] = ()
    cycles: tuple[tuple[str, ...], ...] = ()
    unknown_dependencies: tuple[tuple[str, str], ...] = ()
    stale_acceptances: tuple[StaleAcceptance, ...] = ()

    @property
    def selected(self) -> tuple[str, ...]:
        return tuple(selection.task for selection in self.selections)

    def is_selected(self, task_id: str) -> bool:
        return any(selection.task == task_id for selection in self.selections)

    def rejections(self, task_id: str) -> tuple[Rejection, ...]:
        return tuple(item for item in self.skipped if item.task == task_id)

    def selected_identities(self) -> tuple[Identity, ...]:
        return tuple(selection.identity for selection in self.selections)


def identity(node: TaskNode) -> Identity:
    """The v1 identity tuple: project, id, revision, attempt, thread, run, build."""
    return (
        node.project,
        node.id,
        node.revision,
        node.attempt,
        node.thread_id,
        node.latest_run_id,
        node.build,
    )


def stable_key(node: TaskNode) -> tuple[int, str, str]:
    """Store-compatible order: higher priority, older creation, then id."""
    return (-node.priority, node.created_at, node.id)


def stale_reasons(node: TaskNode) -> tuple[str, ...]:
    """Return sorted stale-acceptance reasons; empty means still current.

    Only ACCEPTED/RELEASED/LIVE_VERIFIED are checked. DONE is terminal in v1
    and can no longer be reworked, so its acceptance is treated as final.
    A check recorded at an older *revision* is fine: acceptance itself bumps
    the task revision after the checks were stored. Attempt and build are the
    identity facets that must match.
    """
    if node.state not in ACCEPTANCE_STATES:
        return ()
    reasons: set[str] = set()
    if not node.build:
        reasons.add(MISSING_BUILD)
    if not node.accepted_by or not node.accepted_at:
        reasons.add(MISSING_ACCEPTANCE)

    by_name = {check.name: check for check in node.checks}
    current = [by_name.get(name) for name in node.required_checks]
    if not node.required_checks or any(check is None for check in current):
        reasons.add(MISSING_CHECKS)
    else:
        present = [check for check in current if check is not None]
        if any(check.attempt != node.attempt for check in present):
            reasons.add(STALE_ATTEMPT)
        if any((check.build or None) != (node.build or None) for check in present):
            reasons.add(STALE_BUILD)
        if any(check.verdict != "pass" for check in present):
            reasons.add(FAILING_CHECK)

    if any(finding.blocking for finding in node.findings):
        reasons.add(OPEN_FINDINGS)
    if node.state in ("RELEASED", "LIVE_VERIFIED") and not node.release_by:
        reasons.add(MISSING_RELEASE)
    if node.state == "LIVE_VERIFIED":
        live = by_name.get(LIVE_CHECK)
        if (
            live is None
            or live.verdict != "pass"
            or live.attempt != node.attempt
            or (live.build or None) != (node.build or None)
        ):
            reasons.add(MISSING_LIVE_PROOF)
    return tuple(sorted(reasons))


def _canonical_cycle(cycle: Iterable[str]) -> tuple[str, ...]:
    seq = list(cycle)
    start = seq.index(min(seq))
    return tuple(seq[start:] + seq[:start])


def find_cycles(snapshot: Snapshot) -> tuple[tuple[str, ...], ...]:
    """Return canonical cycles, deterministic and deduplicated.

    Edges point from a task to its dependencies. Unknown dependencies are not
    part of a cycle (there is no node to revisit); they are reported
    separately. Iterative DFS keeps deep DAGs off the recursion limit.
    """
    graph = {
        node.id: tuple(sorted(node.dependencies)) for node in snapshot.nodes
    }
    color = {task_id: 0 for task_id in graph}
    found: set[tuple[str, ...]] = set()

    for root in sorted(graph):
        if color[root] != 0:
            continue
        color[root] = 1
        path = [root]
        position = {root: 0}
        stack: list[tuple[str, int]] = [(root, 0)]
        while stack:
            task_id, index = stack[-1]
            deps = graph[task_id]
            if index >= len(deps):
                stack.pop()
                color[task_id] = 2
                position.pop(task_id, None)
                path.pop()
                continue
            stack[-1] = (task_id, index + 1)
            dep = deps[index]
            if dep not in color:
                continue  # unknown dependency, reported elsewhere
            if color[dep] == 0:
                color[dep] = 1
                path.append(dep)
                position[dep] = len(path) - 1
                stack.append((dep, 0))
            elif color[dep] == 1:
                found.add(_canonical_cycle(path[position[dep]:]))
    return tuple(sorted(found))


def unknown_dependencies(snapshot: Snapshot) -> tuple[tuple[str, str], ...]:
    """Edges to task ids missing from the snapshot, sorted."""
    pairs = [
        (node.id, dep)
        for node in snapshot.nodes
        for dep in node.dependencies
        if dep not in snapshot
    ]
    return tuple(sorted(pairs))


def analyze(snapshot: Snapshot) -> dict:
    """Pure diagnostics; no selection. Useful to phase 03/retro reporting."""
    stale = tuple(
        StaleAcceptance(node.id, reasons)
        for node in snapshot.nodes
        if (reasons := stale_reasons(node))
    )
    busy = tuple(
        BusySlot(slot[0], slot[1], tuple(sorted(task_ids)))
        for slot, task_ids in sorted(_busy_slots(snapshot).items())
    )
    return {
        "cycles": find_cycles(snapshot),
        "unknown_dependencies": unknown_dependencies(snapshot),
        "stale_acceptances": stale,
        "busy_slots": busy,
        "ready": tuple(
            node.id
            for node in sorted(snapshot.nodes, key=stable_key)
            if node.state == READY
        ),
    }


def _busy_slots(snapshot: Snapshot) -> dict[tuple[str, str], list[str]]:
    busy: dict[tuple[str, str], list[str]] = {}
    for node in snapshot.nodes:
        if node.state in WRITER_STATES:
            busy.setdefault(node.slot, []).append(node.id)
    return busy


def plan(snapshot: Snapshot) -> Plan:
    """Decide the next dispatchable READY tasks. Pure: no I/O, no mutation.

    Precedence for a READY candidate: cycle, unknown dependency, unresolved
    dependency, stale acceptance of a dependency, busy slot, scope conflict.
    At most one task per project+scope slot is selected. Selection order is
    ``stable_key``; ``skipped`` follows the same order.
    """
    if not isinstance(snapshot, Snapshot):
        raise InvalidSnapshot("plan() requires a Snapshot")

    cycles = find_cycles(snapshot)
    cycle_members = {task_id for cycle in cycles for task_id in cycle}
    unknown = unknown_dependencies(snapshot)
    unknown_by_task: dict[str, list[str]] = {}
    for task_id, dep in unknown:
        unknown_by_task.setdefault(task_id, []).append(dep)

    stale = tuple(
        StaleAcceptance(node.id, reasons)
        for node in snapshot.nodes
        if (reasons := stale_reasons(node))
    )
    stale_ids = {item.task for item in stale}
    busy = _busy_slots(snapshot)

    selections: list[Selection] = []
    skipped: list[Rejection] = []
    slot_winner: dict[tuple[str, str], str] = {}

    for node in sorted(snapshot.nodes, key=stable_key):
        if node.state != READY:
            continue
        if node.id in cycle_members:
            skipped.append(Rejection(node.id, CYCLE))
            continue
        missing = tuple(sorted(unknown_by_task.get(node.id, ())))
        if missing:
            skipped.append(Rejection(node.id, UNKNOWN_DEPENDENCY, missing))
            continue
        unresolved = tuple(
            sorted(
                dep
                for dep in node.dependencies
                if snapshot[dep].state not in DEP_SATISFIED
            )
        )
        if unresolved:
            skipped.append(
                Rejection(node.id, UNRESOLVED_DEPENDENCY, unresolved)
            )
            continue
        stale_deps = tuple(
            sorted(dep for dep in node.dependencies if dep in stale_ids)
        )
        if stale_deps:
            skipped.append(Rejection(node.id, STALE_ACCEPTANCE, stale_deps))
            continue
        occupants = tuple(sorted(busy.get(node.slot, ())))
        if occupants:
            skipped.append(Rejection(node.id, BUSY_SLOT, occupants))
            continue
        if node.slot in slot_winner:
            skipped.append(
                Rejection(node.id, SCOPE_CONFLICT, (slot_winner[node.slot],))
            )
            continue
        slot_winner[node.slot] = node.id
        selections.append(Selection(node.id, node.slot, identity(node)))

    return Plan(
        selections=tuple(selections),
        skipped=tuple(skipped),
        busy_slots=tuple(
            BusySlot(slot[0], slot[1], tuple(sorted(task_ids)))
            for slot, task_ids in sorted(busy.items())
        ),
        cycles=cycles,
        unknown_dependencies=unknown,
        stale_acceptances=stale,
    )


def snapshot_from_store(store, *, project: str | None = None) -> Snapshot:
    """Read a snapshot from a ``slp.store.Store``; performs reads only."""
    nodes = [
        TaskNode.from_store_snapshot(store.snapshot(task.id))
        for task in store.list_tasks(project=project)
    ]
    return Snapshot(nodes)


def plan_from_store(store, *, project: str | None = None) -> Plan:
    """Convenience: read-only snapshot plus pure ``plan``. Never claims."""
    return plan(snapshot_from_store(store, project=project))
