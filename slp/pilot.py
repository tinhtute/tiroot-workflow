#!/usr/bin/env python3
"""SLP/2 pilot: bounded, offline, end-to-end acceptance of the v2 modules.

The pilot is a *wire*, not a new controller. It drives the reviewed modules in
one temporary root with a fake T3 transport and a fixed clock:

    store -> scheduler/dispatch -> fake transport -> recovery -> restart
          -> acceptance gate -> explicit store acceptance -> DAG unlock
          -> independent review of the dependent task -> explicit close
          -> monitor replay/notification dedup -> retro

It never calls ``t3``, opens a socket, spawns a process or writes the
repository's ``state/``. The CLI creates its own temporary root by default and
deletes it afterwards. ``--root`` keeps an explicit isolated directory; a root
inside this repository or a non-empty directory is refused.

The fake transport is the only adapter passed to ``Dispatcher``. The dispatch
opt-in environment variable is scoped to the few ``tick(apply=True)`` calls and
restored afterwards; it is not a live-mode switch for this module because the
transport cannot reach T3.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import shutil
import sys
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import acceptance, context, dispatch, handoff, monitor, recovery, retro, roles
from .store import DependencyError, GateFailure, Store

VERSION = 1
PROJECT = "tiroot-workflow"
TASK_A = "PILOT-A"
TASK_B = "PILOT-B"
BATCH = "pilot-e2e-1"
T0 = datetime(2024, 5, 1, 12, 0, 0, tzinfo=timezone.utc)
REPO_ROOT = Path(__file__).resolve().parents[1]
MAX_REPORT_CHARS = 64 * 1024
FAKE_THREAD = "mcp:pilot-{task}-r{revision}a{attempt}"
FAKE_RUN = "run:pilot-{task}-r{revision}a{attempt}"


class PilotError(Exception):
    """A pilot stage failed closed; the stage is never skipped."""

    def __init__(self, stage: str, reason: str) -> None:
        super().__init__(f"{stage}: {reason}")
        self.stage = stage
        self.reason = reason


class InvalidRoot(PilotError):
    """The requested root is unsafe to use for isolated pilot state."""


class _Clock:
    def __init__(self, moment: datetime = T0) -> None:
        self.moment = moment

    def __call__(self) -> datetime:
        return self.moment

    def advance(self, seconds: float) -> datetime:
        self.moment = self.moment + timedelta(seconds=seconds)
        return self.moment

    def iso(self) -> str:
        return self.moment.isoformat()


class _FakeTransport:
    """Deterministic in-process transport; it never runs a command."""

    provider = "pi"

    def __init__(self) -> None:
        self.starts: list[tuple[object, dict]] = []
        self.reconciles: list[tuple[object, bool]] = []

    def start(self, assignment, *, execute: bool) -> dict:
        if not execute:
            raise AssertionError("the pilot only starts with an explicit apply")
        payload = {
            "mode": "execute",
            "threadId": FAKE_THREAD.format(
                task=str(assignment.task).lower(),
                revision=assignment.revision,
                attempt=assignment.attempt,
            ),
            "latestRunId": FAKE_RUN.format(
                task=str(assignment.task).lower(),
                revision=assignment.revision,
                attempt=assignment.attempt,
            ),
            "status": "running",
            "project": str(assignment.project),
        }
        self.starts.append((assignment, dict(payload)))
        return dict(payload)

    def reconcile(self, assignment, *, apply: bool) -> dict:
        self.reconciles.append((assignment, apply))
        return {"result": "absent"}


@contextmanager
def _offline_opt_in() -> Iterator[None]:
    """Scope ``SLP_T3_PILOT=1`` to the fake-transport apply calls only."""
    previous = os.environ.get("SLP_T3_PILOT")
    os.environ["SLP_T3_PILOT"] = "1"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop("SLP_T3_PILOT", None)
        else:
            os.environ["SLP_T3_PILOT"] = previous


class _Recorder:
    def __init__(self) -> None:
        self.stages: list[dict] = []
        self.checks: list[dict] = []
        self.counts: dict[str, int | bool | None] = {}
        self.current = "start"

    def stage(self, name: str, **detail: object) -> None:
        self.current = name
        self.stages.append({"name": name, "status": "pass", "detail": detail})

    def require(self, condition: object, reason: str) -> None:
        if not condition:
            raise PilotError(self.current, reason)

    def check(self, name: str, condition: object = True, detail: str = "") -> None:
        if not condition:
            raise PilotError(self.current, name)
        self.checks.append(
            {"name": name, "pass": True, "detail": detail[:512]}
        )


def _prepare_root(root: str | Path | None, keep: bool) -> tuple[Path, bool, bool]:
    """Return ``(path, temporary, keep)`` after validating an explicit root."""
    if root is None:
        return Path(tempfile.mkdtemp(prefix="slp-pilot-")), True, bool(keep)
    candidate = Path(root).expanduser()
    if candidate.is_symlink():
        raise InvalidRoot("root", "root must not be a symlink")
    resolved = candidate.resolve()
    if resolved == REPO_ROOT or REPO_ROOT in resolved.parents:
        raise InvalidRoot("root", "root must be outside the repository")
    if resolved.exists():
        if not resolved.is_dir():
            raise InvalidRoot("root", "root is not a directory")
        if any(resolved.iterdir()):
            raise InvalidRoot("root", "root must be empty")
    else:
        resolved.mkdir(parents=True, mode=0o700)
    return resolved, False, True


def _dispatcher(store: Store, root: Path, clock: _Clock, adapter: _FakeTransport):
    return dispatch.Dispatcher(
        store,
        owner="peer",
        project=PROJECT,
        state_dir=root / "journal",
        adapter=adapter,
        project_paths={PROJECT: REPO_ROOT},
        clock=clock,
        evidence_root=root,
        max_actions=1,
    )


def _cast() -> roles.Cast:
    return roles.Cast(
        "S2",
        supervisor="sup",
        implementers=("peer",),
        qa="qa",
        lead="harison",
        independent_reviewer="rev",
    )


def _context(store: Store, root: Path):
    return context.from_store(
        store, PROJECT, journal=(), evidence_root=root
    )


def _route(store: Store, dispatcher, root: Path, clock: _Clock):
    coordinator = handoff.HandoffCoordinator(
        store, dispatcher, _context(store, root), _cast()
    )
    return coordinator.route()


def _frame(store: Store, clock: _Clock, frames: list[dict]) -> None:
    frames.append(
        {
            "seq": len(frames) + 1,
            "at": clock.iso(),
            "tasks": [store.snapshot(TASK_A), store.snapshot(TASK_B)],
        }
    )


def _observation(
    task: Mapping,
    *,
    clock: _Clock,
    status: str = "failed",
    failure: recovery.Failure | None = None,
    sensitive: bool = False,
):
    return recovery.Observation.from_task(
        task,
        launch_state="confirmed",
        thread_status=status,
        last_progress_at=clock(),
        failure=failure,
        sensitive=sensitive,
    )


def _review_document(identity: acceptance.Identity) -> dict:
    return {
        **identity.to_dict(),
        "v": 2,
        "reviewer": "rev",
        "verdict": "pass",
        "evidence": "proofs/review.txt",
    }


def _alert_event(notification: monitor.Notification) -> retro.Event | None:
    """Map one existing-notifier task state notification to a retro alert.

    ``batch_final`` has no task and is deliberately not turned into a
    per-task retrospective event. No text from the notifier is interpreted as
    a command; only its validated structured payload is copied.
    """
    if notification.kind != "task_state" or notification.task is None:
        return None
    payload = notification.payload
    identity = (
        PROJECT,
        notification.task,
        payload["revision"],
        payload["attempt"],
        payload.get("threadId"),
        payload.get("latestRunId"),
        payload.get("build"),
    )
    return retro.Event(
        project=PROJECT,
        task=notification.task,
        at=notification.at,
        kind="alert",
        identity=identity,
        id=hashlib.sha256(notification.key.encode("utf-8")).hexdigest(),
        # The notifier's seq is a frame position shared by every task, not a
        # per-task delivery sequence. Leaving it out avoids inventing gaps;
        # the notifier's explicit ``missed`` list remains authoritative.
        stream=notification.batch,
        from_state=payload.get("from"),
        to_state=payload.get("to"),
        missed=tuple(payload.get("missed") or ()),
        alert_key=notification.key,
    )


def _event_identity(task: Mapping) -> tuple:
    return (
        PROJECT,
        task["id"],
        task["revision"],
        task["attempt"],
        task.get("thread_id"),
        task.get("latest_run_id"),
        task.get("build"),
    )


def _retro_events(
    frames: list[dict],
    route_events: list[retro.Event],
    notifications: tuple[monitor.Notification, ...],
) -> list[retro.Event]:
    events = list(route_events)
    for frame in frames:
        for wrapper in frame["tasks"]:
            task = wrapper["task"]
            events.append(
                retro.Event(
                    project=PROJECT,
                    task=task["id"],
                    at=frame["at"],
                    kind="state",
                    identity=_event_identity(task),
                    id=(
                        f"pilot-state-{task['id']}-{task['revision']}-"
                        f"{task['attempt']}-{task['state']}"
                    ),
                    to_state=task["state"],
                )
            )
            for check in wrapper["checks"]:
                events.append(
                    retro.Event(
                        project=PROJECT,
                        task=task["id"],
                        at=frame["at"],
                        kind="check",
                        identity=(
                            PROJECT,
                            task["id"],
                            check["revision"],
                            check["attempt"],
                            task.get("thread_id"),
                            task.get("latest_run_id"),
                            check.get("build"),
                        ),
                        id=(
                            f"pilot-check-{task['id']}-{check['name']}-"
                            f"{check['revision']}-{check['attempt']}"
                        ),
                        check=check["name"],
                        verdict=check["verdict"],
                        evidence=(check["evidence"],),
                    )
                )
    for notification in notifications:
        event = _alert_event(notification)
        if event is not None:
            events.append(event)
    return events


def _scenario(root: Path, recorder: _Recorder) -> dict:
    proofs = root / "proofs"
    proofs.mkdir()
    clock = _Clock()
    transport = _FakeTransport()
    store = Store(root / "pilot.sqlite3", evidence_root=root)
    frames: list[dict] = []
    route_events: list[retro.Event] = []
    first_a = None
    gate_rejections: dict[str, int] = {
        "self_review": 0,
        "missing_review": 0,
        "stale_review": 0,
        "symlink_evidence": 0,
    }

    def dispatcher():
        return _dispatcher(store, root, clock, transport)

    def route():
        return _route(store, dispatcher(), root, clock)

    def remember(report) -> None:
        route_events.extend(
            retro.from_handoff(report, observed_at=clock())
        )

    try:
        recorder.stage(
            "dag",
            project=PROJECT,
            task_a=TASK_A,
            task_b=TASK_B,
        )
        store.create_task(
            TASK_A,
            project=PROJECT,
            goal="Pilot DAG root task",
            scope="core",
            checks=("unit",),
        )
        store.create_task(
            TASK_B,
            project=PROJECT,
            goal="Pilot DAG dependent task",
            scope="verify",
            checks=("unit",),
            dependencies=(TASK_A,),
        )
        store.mark_ready(
            TASK_A,
            expected_revision=store.plan(
                TASK_A, expected_revision=1, actor="lead"
            ).revision,
            actor="lead",
        )
        store.plan(TASK_B, expected_revision=1, actor="lead")
        recorder.require(store.get(TASK_A).state == "READY", "A is not READY")
        recorder.require(
            store.get(TASK_B).state == "PLANNED", "B is not PLANNED"
        )
        blocked = False
        try:
            store.mark_ready(
                TASK_B, expected_revision=store.get(TASK_B).revision, actor="lead"
            )
        except DependencyError:
            blocked = True
        recorder.require(blocked, "B was ready before its dependency")
        plan = dispatcher().plan()
        recorder.require(
            [(item.kind, item.task_id) for item in plan.actions]
            == [("claim", TASK_A)],
            "the DAG did not select only the root task",
        )
        remember(route())
        _frame(store, clock, frames)
        recorder.check("dag_dependency_blocks_dependent")
        recorder.check("dag_only_root_task_selected")
        recorder.counts["dag_tasks"] = 2

        recorder.stage("dispatch-start", task=TASK_A)
        started = None
        with _offline_opt_in():
            tick = dispatcher().tick(apply=True)
        started = tick.results[0] if tick.results else None
        recorder.require(
            started is not None and started.outcome == "started",
            "the fake transport did not confirm the first start",
        )
        recorder.require(
            store.get(TASK_A).state == "IMPLEMENTING",
            "the store did not enter IMPLEMENTING",
        )
        recorder.require(len(transport.starts) == 1, "not exactly one start")
        first_a = store.get(TASK_A)
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("dispatch_first_start_confirmed")
        recorder.check("dispatch_intent_bound")
        recorder.counts["starts"] = len(transport.starts)

        recorder.stage("failure-backoff", task=TASK_A)
        task = store.snapshot(TASK_A)["task"]
        unconfirmed = _observation(
            task,
            clock=clock,
            failure=recovery.Failure(
                "runner_error", "transient", False, run_id=task["latest_run_id"]
            ),
        )
        decision = recovery.decide(unconfirmed, now=clock())
        recorder.require(
            decision.action == "escalate"
            and decision.reason == "unconfirmed_failure",
            "an unconfirmed failure was not escalated",
        )
        sensitive = _observation(
            task,
            clock=clock,
            failure=recovery.Failure(
                "runner_error", "transient", True, run_id=task["latest_run_id"]
            ),
            sensitive=True,
        )
        decision = recovery.decide(sensitive, now=clock())
        recorder.require(
            decision.action == "escalate"
            and decision.reason == "sensitive_task",
            "a sensitive failure was not escalated",
        )
        failed = _observation(
            task,
            clock=clock,
            failure=recovery.Failure(
                "runner_error", "transient", True, run_id=task["latest_run_id"]
            ),
        )
        starts_before = len(transport.starts)
        with _offline_opt_in():
            tick = dispatcher().tick(apply=True, observations={TASK_A: failed})
        result = tick.results[0] if tick.results else None
        recorder.require(
            result is not None and result.outcome == "deferred",
            "the transient failure was not deferred for backoff",
        )
        recorder.require(
            len(transport.starts) == starts_before,
            "a retry started before its backoff",
        )
        recorder.require(
            store.get(TASK_A).attempt == 1,
            "the deferred retry already advanced the attempt",
        )
        journal = dispatcher().journal.load().active()
        recorder.require(
            len(journal) == 1 and journal[0]["state"] == "deferred",
            "the retry intent was not durable",
        )
        remember(route())
        recorder.check("failure_unconfirmed_escalated")
        recorder.check("failure_sensitive_escalated")
        recorder.check("retry_deferred_before_start")
        recorder.check("retry_intent_durable")
        recorder.counts["failure_escalations"] = 2
        recorder.counts["retry_deferred"] = 1

        recorder.stage("restart")
        before_context = _context(store, root).to_dict()
        before_route = route().to_dict()
        store.close()
        store = Store(root / "pilot.sqlite3", evidence_root=root)
        after_context = _context(store, root).to_dict()
        recorder.require(
            after_context == before_context,
            "the project context changed across a store restart",
        )
        after_route = route()
        recorder.require(
            after_route.to_dict() == before_route,
            "the handoff route changed across a store restart",
        )
        remember(after_route)
        journal = dispatcher().journal.load().active()
        recorder.require(
            len(journal) == 1 and journal[0]["state"] == "deferred",
            "the deferred intent did not survive the restart",
        )
        recorder.check("context_stable_across_restart")
        recorder.check("handoff_route_stable_across_restart")
        recorder.check("retry_intent_survived_restart")
        recorder.counts["context_stable"] = True
        recorder.counts["intents_after_restart"] = len(journal)

        recorder.stage("retry-resume", task=TASK_A)
        clock.advance(60)
        task = store.snapshot(TASK_A)["task"]
        failed = _observation(
            task,
            clock=clock,
            failure=recovery.Failure(
                "runner_error", "transient", True, run_id=task["latest_run_id"]
            ),
        )
        with _offline_opt_in():
            tick = dispatcher().tick(apply=True, observations={TASK_A: failed})
        result = tick.results[0] if tick.results else None
        recorder.require(
            result is not None and result.outcome == "started",
            "the deferred retry did not resume after backoff",
        )
        recorder.require(
            store.get(TASK_A).attempt == 2,
            "the retry did not advance to attempt 2",
        )
        recorder.require(
            len(transport.starts) == 2,
            "the retry started more than once",
        )
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("retry_resumed_after_backoff")
        recorder.check("retry_advanced_to_attempt_two")
        recorder.counts["retry_resumed"] = 1

        recorder.stage("acceptance", task=TASK_A)
        (proofs / "unit.txt").write_text("pilot unit proof\n", encoding="utf-8")
        (proofs / "review.txt").write_text(
            "pilot independent review\n", encoding="utf-8"
        )
        link = proofs / "review-link.txt"
        link.symlink_to(proofs / "review.txt")
        current = store.get(TASK_A)
        current = store.set_build(
            TASK_A,
            "pilot-build-a2",
            expected_revision=current.revision,
            actor="peer",
        )
        current = store.record_check(
            TASK_A,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=current.revision,
            actor="peer",
        )
        # Deliberately skip start_verification: the notifier must report the
        # missed VERIFYING step from the actual store transition.
        current = store.submit_review(
            TASK_A, expected_revision=current.revision, actor="peer"
        )
        clock.advance(5)
        _frame(store, clock, frames)
        snapshot = store.snapshot(TASK_A)
        identity = acceptance.Identity(
            snapshot["task"]["project"],
            snapshot["task"]["id"],
            snapshot["task"]["revision"],
            snapshot["task"]["attempt"],
            snapshot["task"]["thread_id"],
            snapshot["task"]["latest_run_id"],
            snapshot["task"]["build"],
        )
        writers = roles.attempt_writers(store, TASK_A)
        self_review = {**_review_document(identity), "reviewer": "peer"}
        report = acceptance.evaluate(
            identity,
            task=snapshot,
            observed=identity.to_dict(),
            review=self_review,
            writers=writers,
            evidence_root=root,
        )
        recorder.require(
            not report.accepted
            and any(item.code == "self_review" for item in report.reasons),
            "the gate accepted a self review",
        )
        gate_rejections["self_review"] += 1
        report = acceptance.evaluate(
            identity,
            task=snapshot,
            observed=identity.to_dict(),
            review=None,
            writers=writers,
            evidence_root=root,
        )
        recorder.require(
            not report.accepted
            and any(item.code == "missing" for item in report.reasons),
            "the gate accepted a missing review",
        )
        gate_rejections["missing_review"] += 1
        stale_review = {
            **_review_document(identity),
            "revision": first_a.revision,
            "attempt": first_a.attempt,
            "thread_id": first_a.thread_id,
            "latest_run_id": first_a.latest_run_id,
            "build": first_a.build or "pilot-build-a1",
        }
        report = acceptance.evaluate(
            identity,
            task=snapshot,
            observed=identity.to_dict(),
            review=stale_review,
            writers=writers,
            evidence_root=root,
        )
        recorder.require(
            not report.accepted
            and any(
                item.code == "stale" and item.subject.startswith("review.")
                for item in report.reasons
            ),
            "the gate accepted a stale review identity",
        )
        gate_rejections["stale_review"] += 1
        symlink_review = {
            **_review_document(identity),
            "evidence": "proofs/review-link.txt",
        }
        report = acceptance.evaluate(
            identity,
            task=snapshot,
            observed=identity.to_dict(),
            review=symlink_review,
            writers=writers,
            evidence_root=root,
        )
        recorder.require(
            not report.accepted
            and any(item.code == "symlink" for item in report.reasons),
            "the gate accepted a symlinked review proof",
        )
        gate_rejections["symlink_evidence"] += 1
        valid = _review_document(identity)
        report = dispatcher().review(
            TASK_A,
            observed=identity.to_dict(),
            review=valid,
            writers=writers,
            evidence_root=root,
        )
        recorder.require(report.accepted, "the independent gate rejected valid work")
        recorder.require(
            report.recommended_state == "ACCEPTED",
            "the gate recommended a state other than ACCEPTED",
        )
        recorder.require(
            store.get(TASK_A).state == "REVIEWING",
            "the advisory gate mutated the store",
        )
        refused = False
        try:
            store.accept(
                TASK_A,
                by="peer",
                expected_revision=snapshot["task"]["revision"],
            )
        except GateFailure:
            refused = True
        recorder.require(refused, "the store accepted a writer as reviewer")
        review_route = route()
        review_hops = [
            hop
            for hop in review_route.hops
            if hop.action == "review" and hop.task == TASK_A
        ]
        recorder.require(
            len(review_hops) == 1
            and review_hops[0].role == "independent-reviewer"
            and review_hops[0].actor == "rev"
            and review_hops[0].status == "ready",
            "handoff did not route the review to the independent reviewer",
        )
        remember(review_route)
        accepted = store.accept(
            TASK_A,
            by="rev",
            expected_revision=snapshot["task"]["revision"],
        )
        recorder.require(
            accepted.state == "ACCEPTED" and accepted.accepted_by == "rev",
            "the independent acceptance was not recorded",
        )
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("independent_review_routed")
        recorder.check("self_review_rejected", gate_rejections["self_review"] == 1)
        recorder.check("missing_review_rejected", gate_rejections["missing_review"] == 1)
        recorder.check("stale_review_rejected", gate_rejections["stale_review"] == 1)
        recorder.check(
            "symlink_evidence_rejected", gate_rejections["symlink_evidence"] == 1
        )
        recorder.check("gate_accepts_independent_bundle")
        recorder.check("store_refuses_self_acceptance")
        recorder.check("acceptance_recommends_accepted_only")
        recorder.counts["gate_rejections"] = sum(gate_rejections.values())
        recorder.counts["acceptance"] = 1

        recorder.stage("dag-unlock", task=TASK_B)
        promoted = store.promote_dependents(TASK_A, actor="lead")
        recorder.require(
            promoted == [TASK_B], "the accepted root did not unlock its dependent"
        )
        recorder.require(store.get(TASK_B).state == "READY", "B is not READY")
        plan = dispatcher().plan()
        recorder.require(
            [(item.kind, item.task_id) for item in plan.actions]
            == [("claim", TASK_B)],
            "the unlocked dependent was not selected",
        )
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("accepted_root_unlocked_dependent")
        recorder.counts["dag_unlocked"] = 1

        recorder.stage("second-run", task=TASK_B)
        with _offline_opt_in():
            tick = dispatcher().tick(apply=True)
        result = tick.results[0] if tick.results else None
        recorder.require(
            result is not None and result.outcome == "started",
            "the dependent task did not start",
        )
        recorder.require(len(transport.starts) == 3, "unexpected start count")
        clock.advance(5)
        _frame(store, clock, frames)
        current = store.get(TASK_B)
        current = store.set_build(
            TASK_B,
            "pilot-build-b1",
            expected_revision=current.revision,
            actor="peer",
        )
        current = store.start_verification(
            TASK_B, expected_revision=current.revision, actor="peer"
        )
        clock.advance(5)
        _frame(store, clock, frames)
        current = store.record_check(
            TASK_B,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=current.revision,
            actor="peer",
        )
        current = store.submit_review(
            TASK_B, expected_revision=current.revision, actor="peer"
        )
        clock.advance(5)
        _frame(store, clock, frames)
        snapshot_b = store.snapshot(TASK_B)
        identity_b = acceptance.Identity(
            snapshot_b["task"]["project"],
            snapshot_b["task"]["id"],
            snapshot_b["task"]["revision"],
            snapshot_b["task"]["attempt"],
            snapshot_b["task"]["thread_id"],
            snapshot_b["task"]["latest_run_id"],
            snapshot_b["task"]["build"],
        )
        report_b = dispatcher().review(
            TASK_B,
            observed=identity_b.to_dict(),
            review=_review_document(identity_b),
            writers=roles.attempt_writers(store, TASK_B),
            evidence_root=root,
        )
        recorder.require(report_b.accepted, "the gate rejected the dependent task")
        accepted_b = store.accept(
            TASK_B,
            by="rev",
            expected_revision=snapshot_b["task"]["revision"],
        )
        recorder.require(accepted_b.state == "ACCEPTED", "B was not accepted")
        clock.advance(5)
        _frame(store, clock, frames)
        done_b = store.finish_local(
            TASK_B, by="lead", expected_revision=accepted_b.revision
        )
        recorder.require(done_b.state == "DONE", "B was not explicitly closed")
        remember(route())
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("dependent_task_independently_accepted")
        recorder.check("dependent_task_explicitly_closed")
        recorder.counts["acceptance"] = 2
        recorder.counts["starts"] = len(transport.starts)

        recorder.stage("close", task=TASK_A)
        a = store.get(TASK_A)
        recorder.require(a.state == "ACCEPTED", "A closed before explicit close")
        done_a = store.finish_local(
            TASK_A, by="lead", expected_revision=a.revision
        )
        recorder.require(done_a.state == "DONE", "A was not explicitly closed")
        clock.advance(5)
        _frame(store, clock, frames)
        recorder.check("no_auto_done")
        recorder.check("both_tasks_explicitly_closed")
        recorder.counts["explicit_closes"] = 2
        recorder.counts["auto_done"] = 0

        recorder.stage("notifier")
        document = monitor.parse_document(
            {"v": 1, "batch": BATCH, "frames": frames}
        )
        state_path = root / "monitor-notify.json"
        first = monitor.replay_persisted(document, state_path)
        second = monitor.replay_persisted(document, state_path)
        notifications = first.notifications
        task_notifications = tuple(
            item for item in notifications if item.kind == "task_state"
        )
        final = tuple(
            item for item in notifications if item.kind == "batch_final"
        )
        recorder.require(len(final) == 1, "the final notification was not emitted once")
        recorder.require(
            final[0].payload.get("outcome") == "done",
            "the final notification outcome is not done",
        )
        recorder.require(
            second.notifications == (),
            "a repeated notifier replay emitted notifications",
        )
        notifier_retro = monitor.retro(document)
        recorder.require(
            notifier_retro.get("outcome") == "final"
            and notifier_retro.get("final_blocked_by") == [],
            "the existing notifier retrospective is not final",
        )
        recorder.require(
            len(task_notifications) >= 2,
            "the notifier emitted too few task notifications",
        )
        recorder.check("notifier_final_emitted_once")
        recorder.check("notifier_replay_deduplicated")
        recorder.check("existing_notifier_retro_compatible")
        recorder.counts["notifications"] = len(notifications)
        recorder.counts["notification_duplicates"] = len(second.notifications)
        recorder.counts["notifier_task_states"] = len(task_notifications)

        recorder.stage("retro")
        events = _retro_events(frames, route_events, notifications)
        retrospective = retro.retro(events, project=PROJECT)
        repeated = retro.retro(events + events, project=PROJECT)
        recorder.require(
            repeated.events["unique"] == retrospective.events["unique"],
            "retro dedup changed the unique event count",
        )
        recorder.require(
            repeated.events["duplicates"] > retrospective.events["duplicates"],
            "retro did not deduplicate repeated observations",
        )
        a_retro = retrospective.task(TASK_A)
        b_retro = retrospective.task(TASK_B)
        recorder.require(
            a_retro is not None and a_retro.attempts == (1, 2),
            "retro did not observe A's attempt advance",
        )
        recorder.require(
            b_retro is not None and b_retro.attempts == (1,),
            "retro observed a false attempt for B",
        )
        recorder.require(len(retrospective.rework) == 1, "rework was not derived")
        recorder.require(
            len(retrospective.missed) == 1,
            "the missed notifier state was not derived exactly once",
        )
        recorder.require(
            all(not item.applied and not item.automatic for item in retrospective.proposals),
            "a skill proposal was marked applied",
        )
        recorder.require(
            bool(retrospective.proposals), "no evidence-backed proposal was derived"
        )
        payload = retrospective.to_dict()
        recorder.require(
            json.loads(json.dumps(payload)) == payload,
            "the retro report is not JSON-native",
        )
        recorder.require(
            "recommended_state" not in payload,
            "retro emitted an acceptance decision",
        )
        recorder.check("retro_deduplicates_repeated_events")
        recorder.check("retro_rework_derived")
        recorder.check("retro_missed_alert_derived_once")
        recorder.check("retro_proposals_not_applied")
        recorder.check("retro_report_is_json_native")
        recorder.counts["events_received"] = retrospective.events["received"]
        recorder.counts["events_unique"] = retrospective.events["unique"]
        recorder.counts["event_duplicates"] = retrospective.events["duplicates"]
        recorder.counts["rework"] = len(retrospective.rework)
        recorder.counts["missed_alerts"] = len(retrospective.missed)
        recorder.counts["proposals"] = len(retrospective.proposals)
        recorder.counts["proposals_applied"] = sum(
            1 for item in retrospective.proposals if item.applied
        )

        recorder.stage("guards")
        threads = [payload["threadId"] for _, payload in transport.starts]
        runs = [payload["latestRunId"] for _, payload in transport.starts]
        recorder.require(
            len(set(threads)) == len(threads) == 3,
            "a duplicate thread was started",
        )
        recorder.require(
            len(set(runs)) == len(runs) == 3,
            "a duplicate run was started",
        )
        journal = dispatcher().journal.load()
        recorder.require(
            journal.active() == (), "an intent is still open after the pilot"
        )
        recorder.require(
            store.get(TASK_A).state == "DONE"
            and store.get(TASK_B).state == "DONE",
            "the pilot did not finish in DONE",
        )
        recorder.require(
            store.get(TASK_A).accepted_by == "rev"
            and store.get(TASK_B).accepted_by == "rev",
            "acceptance was not independent",
        )
        recorder.check("no_duplicate_starts")
        recorder.check("no_open_intents")
        recorder.check("both_tasks_done")
        recorder.check("independent_acceptance_recorded")
        recorder.counts["starts"] = len(transport.starts)
        recorder.counts["duplicate_starts"] = 0
        recorder.counts["open_intents"] = len(journal.active())

        payload = {
            "v": VERSION,
            "project": PROJECT,
            "batch": BATCH,
            "mode": "offline-fake-transport",
            "verdict": "PASS",
            "stages": recorder.stages,
            "checks": recorder.checks,
            "counts": dict(sorted(recorder.counts.items())),
            "retro": {
                "tasks": [item.id for item in retrospective.tasks],
                "rework": len(retrospective.rework),
                "missed": len(retrospective.missed),
                "proposals": [
                    {
                        "task": item.task,
                        "phase": item.phase,
                        "to_level": item.to_level,
                        "skills": list(item.skills),
                        "applied": item.applied,
                        "automatic": item.automatic,
                    }
                    for item in retrospective.proposals
                ],
            },
        }
        payload["counts"] = dict(sorted(recorder.counts.items()))
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        recorder.require(
            len(encoded) <= MAX_REPORT_CHARS,
            "the pilot report exceeded its bounded size",
        )
        return payload
    finally:
        try:
            store.close()
        except Exception:
            pass


@dataclass(frozen=True)
class PilotReport:
    """The immutable result of one isolated pilot run."""

    payload: Mapping
    root: Path | None = field(default=None, repr=False, compare=False)
    temporary: bool = field(default=False, repr=False, compare=False)

    @property
    def verdict(self) -> str:
        return str(self.payload.get("verdict"))

    def to_dict(self) -> dict:
        return copy.deepcopy(dict(self.payload))

    def render(self) -> str:
        counts = self.payload.get("counts", {})
        lines = [
            f"SLP v2 pilot: {self.verdict} (isolated, offline, fake transport)",
            f"project: {self.payload.get('project')}  batch: {self.payload.get('batch')}",
            f"stages: {len(self.payload.get('stages', ()))}  "
            f"checks: {len(self.payload.get('checks', ()))}",
            "counts: "
            + "  ".join(f"{key}={counts[key]}" for key in sorted(counts)),
        ]
        if self.root is not None:
            lines.append(f"root: {self.root}")
        return "\n".join(lines)


def run_pilot(
    root: str | Path | None = None, *, keep: bool = False
) -> PilotReport:
    """Run the complete pilot with a fake transport in an isolated root.

    No argument reaches a real T3 process. ``root=None`` creates a temporary
    directory and removes it unless ``keep`` is true. An explicit root must be
    empty, outside the repository and not a symlink; it is kept.
    """
    path, temporary, retained = _prepare_root(root, keep)
    recorder = _Recorder()
    completed = False
    try:
        payload = _scenario(path, recorder)
        completed = True
    finally:
        if temporary and (not retained or not completed):
            shutil.rmtree(path, ignore_errors=True)
    return PilotReport(
        payload=payload,
        root=path if (not temporary or retained) else None,
        temporary=temporary,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="slp/pilot.py",
        description=(
            "Bounded offline SLP/2 pilot: fake transport, temporary state, "
            "no t3, no network and no live dispatch."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="run the isolated end-to-end pilot")
    run.add_argument(
        "--root",
        default=None,
        help="empty isolated directory to use and keep (default: temporary)",
    )
    run.add_argument(
        "--keep",
        action="store_true",
        help="keep the default temporary root and print its path",
    )
    run.add_argument("--json", dest="json_out", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)
    try:
        report = run_pilot(args.root, keep=args.keep)
    except PilotError as exc:
        print(f"error[{exc.stage}]: {exc.reason}", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"error[io]: {exc}", file=sys.stderr)
        return 2
    if args.json_out:
        print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    else:
        print(report.render())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
