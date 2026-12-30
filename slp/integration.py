"""Reusable controller integration for persisted SLP task assignments.

This is the glue between the authoritative task store (``slp/store.py``), the
local T3 adapter (``slp/t3.py``) and the pure decisions in ``slp/policy.py``.
It only handles assignments that are already persisted and already started:

  * no thread start, no ``thread send``, no settle, no retry
  * no acceptance, release or DONE transition
  * no subprocess, network, service, credential or live-T3 access

The store is authoritative for task state and evidence; T3 is authoritative
for thread/run identity; policy only produces a decision for the caller.

Guarantees:

  * A binding is accepted only when the confirmed store assignment, the
    observed T3 thread (``thread list`` row plus ``thread show`` detail) and,
    when supplied, the adapter journal agree on project, thread, run, revision,
    attempt and build.
  * Evidence is validated by the adapter (relative path, inside the project
    root, existing file) and again by the store (relative path, evidence root)
    before anything is recorded.
  * Stale attempts, stale builds, changed runs and closed findings are
    rejected; nothing is inferred or repaired.
  * Supersession takes an explicit subset of open findings proven by a reply;
    only that subset changes and the rest keep blocking acceptance.
  * An ambiguous start is reconciled with read-only ``list``/``show`` calls.
    The same assignment key is never prepared or started again here.
  * A fully proven task stops at REVIEWING; acceptance remains an explicit,
    independent reviewer action outside this module.
"""

from dataclasses import dataclass
from pathlib import Path

from . import t3
from .policy import Run, verdict as policy_verdict
from .store import Conflict, InvalidInput, StaleRevision, Store, Task

#: States in which stored evidence can still be current.
ACTIVE_STATES = ("IMPLEMENTING", "VERIFYING", "REVIEWING")
#: Findings that block acceptance even after a review has started.
BLOCKING_FINDINGS = ("blocker", "issue")


class ProofRejected(Exception):
    """The observation, proof or reconciliation is not current or not ours."""

    code = "proof_rejected"


@dataclass(frozen=True)
class Binding:
    """A verified store/T3 binding for exactly one assignment epoch."""

    project: str  #: canonical project path
    project_id: str  #: T3 projectId observed for that path
    thread: str
    run: str
    revision: int  #: revision of the persisted request/assignment
    attempt: int
    build: str

    def policy_run(self) -> Run:
        return Run(self.project_id, self.thread, self.run, self.revision, self.build)


@dataclass(frozen=True)
class VerifiedReply:
    binding: Binding
    reply: dict
    snapshot: dict
    thread: dict


# --------------------------------------------------------------------------
# small validation helpers


def _observation(value) -> tuple[dict, list[dict] | None]:
    """Accept a ``thread show`` payload or a normalized thread row."""
    messages = None
    if isinstance(value, dict) and "thread" in value:
        raw_messages = value.get("messages")
        if raw_messages is not None:
            if not isinstance(raw_messages, list):
                raise ProofRejected("observed messages must be a list")
            messages = []
            for item in raw_messages:
                if not isinstance(item, dict):
                    raise ProofRejected("observed message is not an object")
                role = item.get("role")
                text = item.get("text")
                if not isinstance(role, str) or not isinstance(text, str):
                    raise ProofRejected("observed message is malformed")
                messages.append({"role": role, "text": text})
        value = value["thread"]
    return t3.parse_thread(value, "observed thread"), messages


def _labels(values) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise InvalidInput("constraints must be a list of strings")
    labels: list[str] = []
    for value in values or ():
        if not isinstance(value, str):
            raise InvalidInput("constraints entries must be strings")
        text = value.strip()
        if not text or len(text) > 80:
            raise InvalidInput("constraints entries must be 1-80 characters")
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
            raise InvalidInput("constraints entries must be single-line")
        labels.append(text)
    if len(labels) > 20:
        raise InvalidInput("constraints has too many entries")
    return tuple(labels)


def _request(task: Task, project: Path, revision: int, attempt: int,
             checks, constraints=()) -> t3.Assignment:
    return t3.Assignment(
        project=project,
        task=task.id,
        revision=revision,
        attempt=attempt,
        scope=task.scope,
        goal=task.goal,
        checks=tuple(checks),
        constraints=_labels(constraints),
    )


def _confirmed(store: Store, task: Task):
    assignments = store.assignments(task.id)
    if any(item.attempt > task.attempt for item in assignments):
        raise ProofRejected(
            f"a newer attempt ({max(item.attempt for item in assignments)}) "
            f"exists for {task.id}"
        )
    matches = [
        item
        for item in assignments
        if item.state == "confirmed"
        and item.attempt == task.attempt
        and item.revision <= task.revision
    ]
    if len(matches) != 1:
        raise ProofRejected(
            f"expected one confirmed assignment for attempt {task.attempt}, "
            f"found {len(matches)}"
        )
    assignment = matches[0]
    if (assignment.thread_id, assignment.latest_run_id) != (
        task.thread_id,
        task.latest_run_id,
    ):
        raise ProofRejected("confirmed assignment and task disagree on thread/run")
    return assignment


def _verify_entry(
    entry: dict, task: Task, assignment, project: Path, required_checks
) -> None:
    if not isinstance(entry, dict):
        raise ProofRejected("journal entry is not an object")
    if entry.get("task") != task.id:
        raise ProofRejected("journal entry belongs to another task")
    if (entry.get("revision"), entry.get("attempt")) != (
        assignment.revision,
        assignment.attempt,
    ):
        raise ProofRejected("journal revision/attempt does not match the assignment")
    if entry.get("state") != "started":
        raise ProofRejected(
            f"journal entry is {entry.get('state')!r}, not started"
        )
    if (entry.get("threadId"), entry.get("latestRunId")) != (
        task.thread_id,
        task.latest_run_id,
    ):
        raise ProofRejected("journal thread/run does not match the task")
    raw_project = entry.get("project")
    if (
        not isinstance(raw_project, str)
        or not Path(raw_project).is_absolute()
        or Path(raw_project).resolve() != project
    ):
        raise ProofRejected("journal project does not match the allowlisted project")
    if entry.get("build") is not None and entry["build"] != task.build:
        raise ProofRejected("stale journal build")
    try:
        request = t3.assignment_from_entry(entry)
    except (t3.SlpError, KeyError, TypeError, ValueError) as exc:
        raise ProofRejected(f"journal request is not usable: {exc}") from exc
    if request.project.resolve() != project:
        raise ProofRejected("journal project does not match the allowlisted project")
    if (request.task, request.revision, request.attempt) != (
        task.id,
        assignment.revision,
        assignment.attempt,
    ):
        raise ProofRejected("journal request does not match the assignment")
    if (request.scope, request.goal) != (task.scope, task.goal):
        raise ProofRejected("journal scope/goal does not match the persisted task")
    if tuple(request.checks) != tuple(required_checks):
        raise ProofRejected("journal checks do not match the persisted task")
    if entry.get("request") != request.message():
        raise ProofRejected("journal request is not canonical for the task")


def _verify(
    store: Store,
    task_id: str,
    *,
    project,
    thread,
    project_id: str | None = None,
    listed=None,
    run: str | None = None,
    entry: dict | None = None,
    allowed_projects=None,
):
    task = store.get(task_id)
    if task.state not in ACTIVE_STATES:
        raise ProofRejected(
            f"{task_id} is {task.state}; only current evidence can be verified"
        )
    if not task.thread_id or not task.latest_run_id:
        raise ProofRejected(f"{task_id} has no persisted thread/run")
    if not task.build:
        raise ProofRejected(f"{task_id} has no build; proofs would be stale")

    root = t3.resolve_project(project, allowed=allowed_projects)
    parsed, _messages = _observation(thread)
    if parsed["threadId"] != task.thread_id:
        raise ProofRejected("observed thread is not the task's thread")
    if not parsed["latestRunId"] or parsed["latestRunId"] != task.latest_run_id:
        raise ProofRejected("observed run is not the task's latest run")
    if run is not None and run != task.latest_run_id:
        raise ProofRejected("expected run does not match the persisted run")

    expected_project_id = project_id
    if listed is not None:
        row, _ = _observation(listed)
        if row["threadId"] != parsed["threadId"]:
            raise ProofRejected("list and show disagree on the thread")
        if row["latestRunId"] != parsed["latestRunId"]:
            raise ProofRejected("list and show disagree on the latest run")
        if not row["projectId"]:
            raise ProofRejected("thread list row has no projectId")
        if project_id is not None and row["projectId"] != project_id:
            raise ProofRejected("list row belongs to another project")
        expected_project_id = row["projectId"]
    if not expected_project_id:
        raise ProofRejected("projectId is required to verify the project")
    if parsed["projectId"] != expected_project_id:
        raise ProofRejected("observed thread belongs to another project")

    assignment = _confirmed(store, task)
    snapshot = store.snapshot(task_id)
    if entry is not None:
        _verify_entry(
            entry, task, assignment, root, snapshot["required_checks"]
        )

    binding = Binding(
        project=str(root),
        project_id=expected_project_id,
        thread=task.thread_id,
        run=task.latest_run_id,
        revision=assignment.revision,
        attempt=task.attempt,
        build=task.build,
    )
    return task, assignment, parsed, binding, snapshot


# --------------------------------------------------------------------------
# assignment preparation and binding (no dispatch)


def prepare_run(
    store: Store,
    task_id: str,
    *,
    actor: str,
    project,
    constraints=(),
    allowed_projects=None,
):
    """Persist a pending assignment and build the request; never starts it.

    The returned revision/attempt are the ones the caller must put on the T3
    request. ``t3.assign`` (phase 02) is still the only code allowed to start
    a thread, and it is deliberately never imported or invoked here.
    """
    root = t3.resolve_project(project, allowed=allowed_projects)
    constraints = _labels(constraints)
    task = store.get(task_id)
    assignment = store.prepare_assignment(
        task_id, expected_revision=task.revision, actor=actor
    )
    request = _request(
        task,
        root,
        assignment.revision,
        assignment.attempt,
        store.snapshot(task_id)["required_checks"],
        constraints,
    )
    return assignment, request


def bind_confirmed(
    store: Store,
    task_id: str,
    *,
    project,
    thread,
    revision: int,
    attempt: int,
    actor: str,
    project_id: str | None = None,
    run: str | None = None,
    constraints=(),
    allowed_projects=None,
) -> Task:
    """Verify a CLI-confirmed start, then bind its exact thread and run.

    ``thread`` is the ``t3.show_thread`` payload (preferred, because its first
    user message is compared with the prepared request) or a normalized thread
    row. ``constraints`` must be the same labels used by ``prepare_run``.
    """
    task = store.get(task_id)
    if (task.revision, task.attempt) != (revision, attempt):
        raise StaleRevision(task_id, revision, task.revision)
    if task.thread_id or task.latest_run_id:
        raise ProofRejected(f"{task_id} already has a bound run")
    root = t3.resolve_project(project, allowed=allowed_projects)

    parsed, messages = _observation(thread)
    if not parsed["latestRunId"]:
        raise ProofRejected("confirmed thread has no latestRunId")
    if run is not None and parsed["latestRunId"] != run:
        raise ProofRejected("confirmed run does not match the requested run")
    if not parsed["projectId"]:
        raise ProofRejected("confirmed thread has no projectId")
    if project_id is not None and parsed["projectId"] != project_id:
        raise ProofRejected("confirmed thread belongs to another project")

    assignments = [
        item
        for item in store.assignments(task_id)
        if (item.revision, item.attempt) == (revision, attempt)
    ]
    if len(assignments) != 1 or assignments[0].state != "pending":
        raise ProofRejected(
            f"no pending assignment {task_id}/r{revision}/a{attempt} to bind"
        )

    request = _request(
        task,
        root,
        revision,
        attempt,
        store.snapshot(task_id)["required_checks"],
        constraints,
    )
    if messages is not None:
        first_user = next(
            (item for item in messages if item["role"] == "user"), None
        )
        if first_user is None or first_user["text"].strip() != request.message():
            raise ProofRejected(
                "thread does not carry the exact assignment request"
            )

    return store.bind_run(
        task_id,
        revision=revision,
        attempt=attempt,
        thread_id=parsed["threadId"],
        latest_run_id=parsed["latestRunId"],
        actor=actor,
    )


# --------------------------------------------------------------------------
# observation and reply verification


def verify_observation(
    store: Store,
    task_id: str,
    *,
    project,
    thread,
    project_id: str | None = None,
    listed=None,
    run: str | None = None,
    entry: dict | None = None,
    allowed_projects=None,
) -> Binding:
    """Verify project/thread/run/revision/attempt/build for one assignment."""
    _task, _assignment, _thread, binding, _snapshot = _verify(
        store,
        task_id,
        project=project,
        thread=thread,
        project_id=project_id,
        listed=listed,
        run=run,
        entry=entry,
        allowed_projects=allowed_projects,
    )
    return binding


def verify_reply(
    store: Store,
    task_id: str,
    payload,
    *,
    project,
    thread,
    project_id: str | None = None,
    listed=None,
    run: str | None = None,
    entry: dict | None = None,
    allowed_projects=None,
) -> VerifiedReply:
    """Bind and validate a peer reply without writing anything.

    The reply must be structurally valid, match the persisted revision,
    attempt, build and task, and cite existing evidence inside the project.
    Only COMPLETED threads can produce a reviewable reply.
    """
    task, _assignment, parsed, binding, snapshot = _verify(
        store,
        task_id,
        project=project,
        thread=thread,
        project_id=project_id,
        listed=listed,
        run=run,
        entry=entry,
        allowed_projects=allowed_projects,
    )
    if parsed["status"] != "completed":
        raise ProofRejected(
            f"thread is {parsed['status']!r}, not completed"
        )
    if parsed["waitingForInput"]:
        raise ProofRejected("thread is waiting for input")

    request = _request(
        task,
        Path(binding.project),
        binding.revision,
        binding.attempt,
        snapshot["required_checks"],
    )
    reply = t3.validate_reply(
        payload,
        request,
        expect_build=binding.build,
        project_root=Path(binding.project),
    )
    if (
        reply["task"],
        reply["revision"],
        reply["attempt"],
        reply["build"],
    ) != (task.id, binding.revision, binding.attempt, binding.build):
        raise ProofRejected(
            "validated reply does not match the persisted assignment"
        )
    return VerifiedReply(
        binding=binding, reply=reply, snapshot=snapshot, thread=parsed
    )


# --------------------------------------------------------------------------
# evidence application (capped at REVIEWING)


def _open_findings(store: Store, task_id: str) -> dict[str, dict]:
    return {
        item["id"]: item
        for item in store.findings(task_id)
        if item["status"] == "OPEN"
    }


def _blocking(store: Store, task_id: str) -> list[str]:
    return [
        item["id"]
        for item in store.findings(task_id)
        if item["status"] == "OPEN" and item["verdict"] in BLOCKING_FINDINGS
    ]


def supersede_verified(
    store: Store,
    task_id: str,
    finding_ids,
    *,
    evidence: str,
    actor: str,
    expected_revision: int,
) -> dict:
    """Supersede only the explicitly listed, independently proven findings.

    The caller owns the proof: ``apply_reply`` derives this subset from a
    ``pass`` finding in a validated reply. This wrapper never infers, expands
    or silently drops an id; the store is all-or-nothing.
    """
    if not isinstance(finding_ids, (list, tuple)) or not finding_ids:
        raise InvalidInput("finding_ids must be a non-empty list")
    ids = list(dict.fromkeys(finding_ids))
    result = store.supersede_findings(
        task_id,
        ids,
        evidence=evidence,
        expected_revision=expected_revision,
        actor=actor,
    )
    open_findings = _open_findings(store, task_id)
    return {
        "superseded": result["superseded"],
        "evidence": result["evidence"],
        "remaining_open": sorted(open_findings),
        "open_blocking": [
            item_id
            for item_id, item in open_findings.items()
            if item["verdict"] in BLOCKING_FINDINGS
        ],
    }


def _evidence_present(project: Path, relative: str) -> bool:
    root = project.resolve()
    target = (root / relative).resolve()
    if not target.is_relative_to(root):
        return False
    return target.is_file()


def verify_stored_evidence(
    store: Store, task_id: str, *, project, allowed_projects=None
) -> dict:
    """Re-stat the current attempt/build evidence before review or acceptance.

    Recording a check validates the file once; this catches a proof that was
    deleted or replaced after it was recorded. Checks from an older attempt or
    build are already ignored by the store and are not reported as current.
    """
    root = t3.resolve_project(project, allowed=allowed_projects)
    task = store.get(task_id)
    if not task.build:
        raise ProofRejected(f"{task_id} has no build")
    snapshot = store.snapshot(task_id)
    current = [
        item
        for item in snapshot["checks"]
        if item["attempt"] == task.attempt and item["build"] == task.build
    ]
    missing = [
        item["name"]
        for item in current
        if not _evidence_present(root, item["evidence"])
    ]
    if missing:
        raise ProofRejected(
            f"stored evidence is missing or outside the project: {sorted(missing)}"
        )
    return {
        "checks": sorted(item["name"] for item in current),
        "build": task.build,
        "attempt": task.attempt,
    }


def apply_reply(
    store: Store,
    task_id: str,
    payload,
    *,
    project,
    thread,
    actor: str,
    project_id: str | None = None,
    listed=None,
    run: str | None = None,
    entry: dict | None = None,
    allowed_projects=None,
    supersede=(),
    supersede_evidence: str | None = None,
) -> dict:
    """Record verified evidence for a completed reply; never accept.

    ``thread`` is a ``t3.show_thread`` payload or a normalized thread row.
    ``result`` replies record pass/fail check evidence. Any other finding id
    must be an existing open finding; a ``pass`` proof supersedes it only when
    the id is explicitly named in ``supersede``. ``challenge`` and ``blocked``
    replies are reported without writing anything.
    """
    verified = verify_reply(
        store,
        task_id,
        payload,
        project=project,
        thread=thread,
        project_id=project_id,
        listed=listed,
        run=run,
        entry=entry,
        allowed_projects=allowed_projects,
    )
    binding = verified.binding
    reply = verified.reply
    snapshot = verified.snapshot
    task = store.get(task_id)

    if reply["kind"] != "result":
        decision = "ESCALATED" if reply["kind"] == "challenge" else "BLOCKED"
        return {
            "task": task_id,
            "threadId": binding.thread,
            "latestRunId": binding.run,
            "revision": binding.revision,
            "attempt": binding.attempt,
            "build": binding.build,
            "applied": False,
            "decision": decision,
            "state": task.state,
            "recorded_checks": [],
            "superseded": [],
            "open_blocking": _blocking(store, task_id),
            "acceptance_ready": False,
            "review_only": True,
            "accepted": False,
        }

    if task.state != "VERIFYING":
        raise Conflict(
            f"{task_id} is {task.state}; start_verification before applying proofs"
        )

    required = list(snapshot["required_checks"])
    required_set = set(required)
    findings_by_id = {item["id"]: item for item in snapshot["findings"]}
    check_findings = [
        item for item in reply["findings"] if item["id"] in required_set
    ]
    extra_findings = [
        item for item in reply["findings"] if item["id"] not in required_set
    ]

    # Validate everything before the first write.
    for item in check_findings:
        if item["verdict"] not in ("pass", "fail"):
            raise ProofRejected(
                f"check {item['id']} is {item['verdict']!r}; "
                "only pass/fail results can be applied"
            )
    unknown = [item["id"] for item in extra_findings if item["id"] not in findings_by_id]
    if unknown:
        raise ProofRejected(f"unknown finding ids in reply: {sorted(unknown)}")
    closed = [
        item["id"]
        for item in extra_findings
        if findings_by_id[item["id"]]["status"] != "OPEN"
    ]
    if closed:
        raise ProofRejected(
            f"reply cites closed findings as fresh proof: {sorted(closed)}"
        )

    supersede_ids = (
        list(dict.fromkeys(supersede))
        if isinstance(supersede, (list, tuple))
        else None
    )
    if supersede_ids is None:
        raise InvalidInput("supersede must be a list of finding ids")
    if supersede_ids:
        proven = {
            item["id"] for item in extra_findings if item["verdict"] == "pass"
        }
        not_proven = [item_id for item_id in supersede_ids if item_id not in proven]
        if not_proven:
            raise ProofRejected(
                f"supersede needs a pass proof in this reply: {sorted(not_proven)}"
            )
        open_ids = set(_open_findings(store, task_id))
        not_open = [item_id for item_id in supersede_ids if item_id not in open_ids]
        if not_open:
            raise ProofRejected(
                f"only open findings may be superseded: {sorted(not_open)}"
            )
        if supersede_evidence is None:
            proofs = {
                item["evidence"]
                for item in extra_findings
                if item["id"] in set(supersede_ids)
            }
            if len(proofs) != 1:
                raise InvalidInput(
                    "supersede_evidence is required when proofs differ"
                )
            supersede_evidence = proofs.pop()

    recorded: list[str] = []
    for item in check_findings:
        store.record_check(
            task_id,
            item["id"],
            verdict=item["verdict"],
            evidence=item["evidence"],
            expected_revision=store.get(task_id).revision,
            actor=actor,
            build=binding.build,
        )
        recorded.append(item["id"])

    superseded: list[str] = []
    if supersede_ids:
        result = supersede_verified(
            store,
            task_id,
            supersede_ids,
            evidence=supersede_evidence,
            actor=actor,
            expected_revision=store.get(task_id).revision,
        )
        superseded = result["superseded"]

    task = store.get(task_id)
    snapshot = store.snapshot(task_id)
    current = {
        item["name"]: item
        for item in snapshot["checks"]
        if item["attempt"] == task.attempt and item["build"] == task.build
    }
    verified_checks = {
        name: ("PASS" if item["verdict"] == "pass" else "FAIL")
        for name, item in current.items()
        if name in required_set
    }
    verify_stored_evidence(
        store, task_id, project=binding.project, allowed_projects=allowed_projects
    )
    decision = policy_verdict(
        binding.policy_run(),
        Run(
            verified.thread["projectId"],
            verified.thread["threadId"],
            verified.thread["latestRunId"],
            binding.revision,
            binding.build,
        ),
        verified.thread["status"],
        required_set,
        verified_checks,
    )

    if decision == "REVIEWING":
        task = store.submit_review(
            task_id, expected_revision=task.revision, actor=actor
        )

    open_blocking = _blocking(store, task_id)
    missing = sorted(name for name in required if name not in current)
    failing = sorted(
        name for name in required
        if name in current and current[name]["verdict"] != "pass"
    )
    acceptance_ready = (
        task.state == "REVIEWING"
        and bool(task.build)
        and bool(required)
        and not missing
        and not failing
        and not open_blocking
    )
    return {
        "task": task_id,
        "threadId": binding.thread,
        "latestRunId": binding.run,
        "revision": binding.revision,
        "attempt": binding.attempt,
        "build": binding.build,
        "applied": True,
        "decision": decision,
        "state": task.state,
        "recorded_checks": recorded,
        "superseded": superseded,
        "missing": missing,
        "failing": failing,
        "open_blocking": open_blocking,
        "acceptance_ready": acceptance_ready,
        "review_only": True,
        "accepted": False,
    }


# --------------------------------------------------------------------------
# ambiguous start: reconcile, never retry


def mark_ambiguous(
    store: Store,
    task_id: str,
    *,
    revision: int,
    attempt: int,
    note: str,
    actor: str,
):
    """Mark a pending assignment unknown before any read-only reconciliation."""
    task = store.get(task_id)
    if (task.revision, task.attempt) != (revision, attempt):
        raise StaleRevision(task_id, revision, task.revision)
    return store.mark_assignment_unknown(
        task_id,
        revision=revision,
        attempt=attempt,
        note=note,
        actor=actor,
    )


def reconcile_ambiguous(
    store: Store,
    task_id: str,
    *,
    project,
    project_id: str,
    journal: t3.Journal,
    actor: str,
    apply: bool = False,
    runner=t3.run_t3,
    timeout: float = t3.DEFAULT_TIMEOUT,
    allowed_projects=None,
) -> dict:
    """Resolve one ambiguous start with read-only list/show; never retry it.

    The store assignment must already be ``unknown`` (see ``mark_ambiguous``).
    Exactly one matching thread confirms the run; no match fails the
    assignment; more than one match stays unknown for a human. Nothing is
    started, sent or prepared, with or without ``apply``.
    """
    task = store.get(task_id)
    unknowns = [
        item for item in store.assignments(task_id) if item.state == "unknown"
    ]
    if len(unknowns) != 1:
        raise Conflict(
            f"{task_id} has {len(unknowns)} unknown assignments; "
            "nothing unambiguous to reconcile"
        )
    assignment = unknowns[0]
    if (task.revision, task.attempt) != (
        assignment.revision,
        assignment.attempt,
    ):
        raise StaleRevision(task_id, assignment.revision, task.revision)

    root = t3.resolve_project(project, allowed=allowed_projects)
    candidates = [
        item
        for item in journal.load()
        if item.get("project") == str(root)
        and item.get("task") == task.id
        and (item.get("revision"), item.get("attempt"))
        == (assignment.revision, assignment.attempt)
    ]
    if len(candidates) != 1:
        raise ProofRejected(
            f"expected one journal entry for {task_id}/r{assignment.revision}"
            f"/a{assignment.attempt}, found {len(candidates)}; refusing to "
            "reconcile blindly"
        )
    entry = candidates[0]
    if entry.get("state") not in ("pending", "unconfirmed"):
        raise Conflict(
            f"journal entry is {entry.get('state')!r}; nothing to reconcile"
        )
    request = t3.assignment_from_entry(entry)
    if request.project.resolve() != root:
        raise ProofRejected("journal project does not match the allowlisted project")
    if (request.task, request.revision, request.attempt) != (
        task.id,
        assignment.revision,
        assignment.attempt,
    ):
        raise ProofRejected("journal request does not match the assignment")
    if (request.scope, request.goal) != (task.scope, task.goal):
        raise ProofRejected("journal scope/goal does not match the persisted task")
    if tuple(request.checks) != tuple(
        store.snapshot(task_id)["required_checks"]
    ):
        raise ProofRejected("journal checks do not match the persisted task")
    if entry.get("request") != request.message():
        raise ProofRejected("journal request is not canonical")
    if entry.get("build") is not None and entry["build"] != task.build:
        raise ProofRejected("stale journal build")

    report = t3.reconcile(
        request,
        apply=False,
        timeout=timeout,
        journal=journal,
        runner=runner,
    )

    if report["result"] == "absent":
        if apply:
            journal.update(
                entry["key"],
                state="absent",
                reason="reconcile found no matching thread",
            )
            store.resolve_assignment(
                task_id,
                revision=assignment.revision,
                attempt=assignment.attempt,
                outcome="failed",
                actor=actor,
                note="ambiguous start: no thread matched",
            )
        return {
            "task": task_id,
            "result": "absent",
            "applied": apply,
            "revision": assignment.revision,
            "attempt": assignment.attempt,
        }

    observed = t3.show_thread(
        report["threadId"], messages=2, runner=runner, timeout=timeout
    )
    thread = observed["thread"]
    if thread["threadId"] != report["threadId"]:
        raise ProofRejected("reconciled thread changed during verification")
    if thread["latestRunId"] != report["latestRunId"]:
        raise ProofRejected("reconciled run changed during verification")
    if not thread["projectId"] or thread["projectId"] != project_id:
        raise ProofRejected("reconciled thread belongs to another project")
    first_user = next(
        (item["text"] for item in observed["messages"] if item["role"] == "user"),
        None,
    )
    if first_user is None or first_user.strip() != request.message():
        raise ProofRejected("reconciled thread does not carry the request")

    if apply:
        journal.update(
            entry["key"],
            state="started",
            threadId=thread["threadId"],
            latestRunId=thread["latestRunId"],
            reason="reconciled from the exact request message",
        )
        store.resolve_assignment(
            task_id,
            revision=assignment.revision,
            attempt=assignment.attempt,
            outcome="confirmed",
            actor=actor,
            thread_id=thread["threadId"],
            latest_run_id=thread["latestRunId"],
            note="ambiguous start reconciled",
        )

    return {
        "task": task_id,
        "result": "found",
        "applied": apply,
        "revision": assignment.revision,
        "attempt": assignment.attempt,
        "threadId": thread["threadId"],
        "latestRunId": thread["latestRunId"],
        "projectId": thread["projectId"],
        "status": thread["status"],
    }
