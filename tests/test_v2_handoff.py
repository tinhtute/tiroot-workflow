#!/usr/bin/env python3
"""Tests for slp/handoff.py: context, dispatch plan and cast routing.

Stdlib only. Every store is a temporary SQLite file, every proof lives below a
temporary root and the lead is a local fake transport. Nothing here touches
live state, cron, profiles, T3, the network or a real dispatch.
"""

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from slp import context, dispatch, handoff, recovery, roles
from slp.store import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = REPO_ROOT / "slp" / "handoff.py"
PROJECT = "tiroot-workflow"
TASK = "DEMO-1"
SECOND = "DEMO-2"
THREAD = "thread-1"
RUN = "run-1"
AT = "2024-05-01T12:00:00+00:00"
T0 = datetime(2024, 5, 1, 12, 0, 0, tzinfo=timezone.utc)


class Clock:
    def __init__(self, moment=T0):
        self.moment = moment

    def __call__(self):
        return self.moment

    def advance(self, seconds):
        self.moment = self.moment + timedelta(seconds=seconds)
        return self.moment


class FakeAdapter:
    """A transport that must never be reached by the handoff layer."""

    def __init__(self):
        self.starts = []
        self.reconciles = []

    def start(self, assignment, *, execute):
        self.starts.append((assignment, execute))
        raise AssertionError("handoff must not start a run")

    def reconcile(self, assignment, *, apply):
        self.reconciles.append((assignment, apply))
        raise AssertionError("handoff must not reconcile")


class FakeLeadTransport:
    """Records requests and returns a mapping, an exception or a callable."""

    def __init__(self, response=None):
        self.requests = []
        self.response = response

    def __call__(self, request):
        self.requests.append(request)
        if isinstance(self.response, Exception):
            raise self.response
        if callable(self.response):
            return self.response(request)
        return self.response


def ack_payload(request, **overrides):
    payload = {
        "v": 1,
        "request_id": request["request_id"],
        "project": request["project"],
        "task": request["task"],
        "identity": list(request["identity"]),
        "context_fingerprint": request["context_fingerprint"],
        "lead": request["lead"],
        "at": AT,
        "note": "acknowledged",
    }
    payload.update(overrides)
    return payload


def journal_entry(entry_id="D-1", kind="decision", **extra):
    payload = {
        "id": entry_id,
        "kind": kind,
        "status": "accepted" if kind == "decision" else "active",
        "at": AT,
        "text": f"{kind} note",
        "refs": [],
    }
    payload.update(extra)
    return payload


class HandoffCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)
        self.journal_dir = self.root / "journal"
        self.proofs = self.root / "proofs"
        self.proofs.mkdir()
        self.clock = Clock()

    # -- fixtures ----------------------------------------------------------

    def proof(self, name="unit"):
        path = self.proofs / f"{name}.txt"
        if not path.exists():
            path.write_text(f"evidence {name}\n", encoding="utf-8")
        return f"proofs/{name}.txt"

    def make_ready(self, task_id=TASK, *, scope="core", checks=("unit",), priority=0):
        self.store.create_task(
            task_id,
            project=PROJECT,
            goal="do the work",
            scope=scope,
            checks=checks,
            priority=priority,
        )
        task = self.store.plan(task_id, expected_revision=1, actor="lead")
        return self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )

    def make_claimed(
        self, task_id=TASK, *, scope="core", owner="peer", checks=("unit",)
    ):
        task = self.make_ready(task_id, scope=scope, checks=checks)
        return self.store.claim(task_id, owner, expected_revision=task.revision)

    def make_inflight(
        self,
        task_id=TASK,
        *,
        scope="core",
        thread=THREAD,
        run=RUN,
        owner="peer",
        checks=("unit",),
    ):
        task = self.make_claimed(
            task_id, scope=scope, owner=owner, checks=checks
        )
        assignment = self.store.prepare_assignment(
            task_id, expected_revision=task.revision, actor=owner
        )
        return self.store.bind_run(
            task_id,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=thread,
            latest_run_id=run,
            actor=owner,
        )

    def make_reviewing(
        self,
        task_id=TASK,
        *,
        checks=("unit",),
        recorded=("unit",),
        owner="peer",
        findings=(),
    ):
        for name in checks:
            self.proof(name)
        self.proof("review")
        task = self.make_inflight(task_id, owner=owner, checks=checks)
        task = self.store.set_build(
            task_id, "b1", expected_revision=task.revision, actor=owner
        )
        for name in recorded:
            task = self.store.record_check(
                task_id,
                name,
                verdict="pass",
                evidence=self.proof(name),
                expected_revision=task.revision,
                actor=owner,
            )
        task = self.store.start_verification(
            task_id, expected_revision=task.revision, actor=owner
        )
        for finding_id in findings:
            self.store.record_finding(
                task_id,
                finding_id,
                verdict="blocker",
                evidence=self.proof("review"),
                expected_revision=task.revision,
                actor=owner,
                owner=owner,
                next_step="fix it",
            )
            task = self.store.get(task_id)
        return self.store.submit_review(
            task_id, expected_revision=task.revision, actor=owner
        )

    def make_context(self, *, tasks=None, journal=()):
        if tasks is None:
            return context.from_store(
                self.store, PROJECT, journal=journal, evidence_root=self.root
            )
        return context.rebuild(
            PROJECT, tasks=tasks, journal=journal, evidence_root=self.root
        )

    def cast_s0(self):
        return roles.Cast("S0", supervisor="sup")

    def cast_s1(self):
        return roles.Cast(
            "S1", supervisor="sup", implementers=("peer",), qa="qa"
        )

    def cast_s2(self, *, implementers=("peer",), reviewer="rev"):
        return roles.Cast(
            "S2",
            supervisor="sup",
            implementers=implementers,
            qa="qa",
            lead="harison",
            independent_reviewer=reviewer,
        )

    def cast_s4(self):
        return roles.Cast(
            "S4",
            supervisor="sup",
            implementers=("peer",),
            qa="qa",
            lead="harison",
            independent_reviewer="rev",
            affected_owners=("owner",),
            human="human",
        )

    def dispatcher(
        self,
        owner="peer",
        *,
        project=PROJECT,
        project_paths=None,
        adapter=None,
        clock=None,
    ):
        paths = {PROJECT: REPO_ROOT} if project_paths is None else project_paths
        return dispatch.Dispatcher(
            self.store,
            owner=owner,
            project=project,
            state_dir=self.journal_dir,
            adapter=adapter or FakeAdapter(),
            project_paths=paths,
            clock=clock or self.clock,
            evidence_root=self.root,
        )

    def coordinator(
        self,
        *,
        cast=None,
        dispatcher=None,
        project_context=None,
        lead=None,
    ):
        return handoff.HandoffCoordinator(
            self.store,
            dispatcher or self.dispatcher(),
            project_context or self.make_context(),
            cast or self.cast_s2(),
            lead=lead,
        )

    def stalled_observation(self, task_id=TASK):
        task = self.store.snapshot(task_id)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="running",
            waiting_for_input=False,
            last_progress_at=T0 - timedelta(seconds=1200),
            failure=None,
            sensitive=False,
        )

    def running_observation(self):
        task = self.store.snapshot(TASK)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="running",
            waiting_for_input=False,
            last_progress_at=T0,
            failure=None,
            sensitive=False,
        )

    def completed_observation(self):
        task = self.store.snapshot(TASK)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="completed",
            waiting_for_input=False,
            last_progress_at=T0,
            failure=None,
            sensitive=False,
        )

    def failed_observation(self, *, sensitive=False):
        task = self.store.snapshot(TASK)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="failed",
            last_progress_at=T0,
            failure=recovery.Failure(
                "runner_error", "transient", True, run_id=task["latest_run_id"]
            ),
            sensitive=sensitive,
        )

    def waiting_observation(self):
        task = self.store.snapshot(TASK)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="running",
            waiting_for_input=True,
            last_progress_at=T0,
            failure=None,
            sensitive=False,
        )

    def stalled_route(self, *, lead=None, cast=None):
        self.make_inflight()
        coordinator = self.coordinator(
            cast=cast or self.cast_s2(),
            project_context=self.make_context(),
            lead=lead,
        )
        return coordinator.route(observations={TASK: self.stalled_observation()})


class BindTests(HandoffCase):
    def test_requires_a_store(self):
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.HandoffCoordinator(
                object(), self.dispatcher(), self.make_context(), self.cast_s2()
            )

    def test_requires_a_dispatcher(self):
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.HandoffCoordinator(
                self.store, object(), self.make_context(), self.cast_s2()
            )

    def test_requires_a_context(self):
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.HandoffCoordinator(
                self.store, self.dispatcher(), object(), self.cast_s2()
            )

    def test_requires_a_cast(self):
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.HandoffCoordinator(
                self.store, self.dispatcher(), self.make_context(), object()
            )

    def test_project_filter_must_equal_context_project(self):
        with self.assertRaises(handoff.ProjectMismatch):
            self.coordinator(dispatcher=self.dispatcher(project="other-project"))

    def test_project_filter_cannot_be_omitted(self):
        with self.assertRaises(handoff.ProjectMismatch):
            self.coordinator(dispatcher=self.dispatcher(project=None))

    def test_store_must_be_the_dispatcher_store(self):
        other = Store(self.root / "other.sqlite3", evidence_root=self.root)
        self.addCleanup(other.close)
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.HandoffCoordinator(
                other,
                self.dispatcher(),
                self.make_context(),
                self.cast_s2(),
            )

    def test_owner_must_be_a_cast_peer(self):
        with self.assertRaises(handoff.CastMismatch):
            self.coordinator(dispatcher=self.dispatcher(owner="other"))

    def test_owner_may_be_any_implementer(self):
        self.make_ready()
        cast = self.cast_s2(implementers=("peer", "peer2"))
        coordinator = self.coordinator(
            cast=cast, dispatcher=self.dispatcher(owner="peer2")
        )
        report = coordinator.route()
        self.assertEqual(report.hops[0].actor, "peer2")
        self.assertEqual(report.cast.peer_role, "implementer")

    def test_s0_owner_must_be_the_supervisor(self):
        with self.assertRaises(handoff.CastMismatch):
            self.coordinator(cast=self.cast_s0(), dispatcher=self.dispatcher())

    def test_s0_supervisor_routes_directly(self):
        self.make_ready()
        report = self.coordinator(
            cast=self.cast_s0(), dispatcher=self.dispatcher(owner="sup")
        ).route()
        hop = report.hops[0]
        self.assertEqual((hop.role, hop.actor), ("supervisor", "sup"))
        self.assertTrue(hop.detail["direct"])
        self.assertEqual(report.cast.peer_role, "supervisor")

    def test_lead_adapter_name_must_match_the_cast(self):
        lead = handoff.HarisonLeadAdapter(name="other")
        with self.assertRaises(handoff.CastMismatch):
            self.coordinator(cast=self.cast_s2(), lead=lead)

    def test_lead_adapter_is_rejected_without_a_lead_role(self):
        with self.assertRaises(handoff.CastMismatch):
            self.coordinator(
                cast=self.cast_s1(), lead=handoff.HarisonLeadAdapter()
            )

    def test_default_harison_is_disconnected(self):
        coordinator = self.coordinator(cast=self.cast_s2())
        self.assertIsInstance(coordinator.lead, handoff.HarisonLeadAdapter)
        self.assertEqual(coordinator.lead.name, "harison")
        self.assertFalse(coordinator.lead.available)
        report = coordinator.route()
        self.assertEqual(report.lead, "harison")
        self.assertFalse(report.lead_available)

    def test_binding_names_every_explicit_role(self):
        coordinator = self.coordinator(cast=self.cast_s2())
        self.assertEqual(coordinator.binding.supervisor, "sup")
        self.assertEqual(coordinator.binding.peer, "peer")
        self.assertEqual(coordinator.binding.peer_role, "implementer")
        self.assertEqual(coordinator.binding.reviewer, "rev")
        self.assertEqual(coordinator.binding.reviewer_role, "independent-reviewer")
        self.assertEqual(coordinator.binding.lead, "harison")
        self.assertIsNone(coordinator.binding.human)
        self.assertEqual(
            coordinator.binding.skills, coordinator.cast.skills
        )

    def test_s1_binding_uses_qa_as_reviewer(self):
        binding = self.coordinator(cast=self.cast_s1()).binding
        self.assertEqual(binding.reviewer, "qa")
        self.assertEqual(binding.reviewer_role, "qa")
        self.assertIsNone(binding.lead)

    def test_s4_binding_names_the_human(self):
        binding = self.coordinator(cast=self.cast_s4()).binding
        self.assertEqual(binding.human, "human")
        self.assertEqual(binding.level, "S4")

    def test_binding_rejects_an_unknown_level(self):
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.CastBinding(
                level="X9",
                supervisor="sup",
                peer="peer",
                peer_role="implementer",
                reviewer="rev",
                reviewer_role="independent-reviewer",
                lead="harison",
                human=None,
            )

    def test_construction_does_not_touch_the_store(self):
        task = self.make_ready()
        before = self.store.snapshot(task.id)
        events = len(self.store.history(task.id))
        self.coordinator(cast=self.cast_s2())
        self.assertEqual(self.store.snapshot(task.id), before)
        self.assertEqual(len(self.store.history(task.id)), events)


class RouteTests(HandoffCase):
    def test_ready_task_routes_to_the_peer(self):
        task = self.make_ready()
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(len(report.hops), 1)
        hop = report.hops[0]
        self.assertEqual(
            (hop.action, hop.status, hop.reason),
            ("claim", "ready", "ready"),
        )
        self.assertEqual((hop.role, hop.actor), ("peer", "peer"))
        self.assertEqual(
            hop.identity,
            (PROJECT, TASK, task.revision, task.attempt, None, None, None),
        )
        self.assertEqual(hop.detail["state"], "READY")
        self.assertEqual(hop.detail["scope"], "core")
        self.assertEqual(hop.detail["goal"], "do the work")
        self.assertIn("scope core", hop.detail["constraints"])
        self.assertEqual(report.counts["ready"], 1)

    def test_empty_project_has_no_routes(self):
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(report.hops, ())
        self.assertEqual(
            report.counts,
            {"ready": 0, "acknowledged": 0, "waiting": 0, "blocked": 0},
        )
        self.assertIn("No dispatch action", report.render())

    def test_reviewing_task_routes_to_independent_reviewer(self):
        self.make_reviewing()
        report = self.coordinator(cast=self.cast_s2()).route()
        hop = report.hops[0]
        self.assertEqual(hop.action, "review")
        self.assertEqual((hop.role, hop.actor), ("independent-reviewer", "rev"))
        self.assertEqual(hop.status, "ready")
        self.assertEqual(hop.detail["writers"], ["peer"])
        self.assertEqual(hop.detail["evidence"][0]["check"], "unit")
        self.assertEqual(hop.detail["evidence"][0]["verdict"], "pass")

    def test_s1_review_routes_to_qa(self):
        self.make_reviewing()
        report = self.coordinator(cast=self.cast_s1()).route()
        hop = report.hops[0]
        self.assertEqual((hop.role, hop.actor), ("qa", "qa"))

    def test_s0_review_is_blocked_without_a_reviewer(self):
        self.make_reviewing(owner="sup")
        report = self.coordinator(
            cast=self.cast_s0(), dispatcher=self.dispatcher(owner="sup")
        ).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "blocked")
        self.assertEqual(hop.reason, "no_independent_reviewer")
        self.assertEqual((hop.role, hop.actor), ("supervisor", "sup"))

    def test_completed_run_routes_to_review(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s2()).route(
            observations={TASK: self.completed_observation()}
        )
        hop = report.hops[0]
        self.assertEqual(hop.action, "handoff")
        self.assertEqual(hop.reason, "completed")
        self.assertEqual((hop.role, hop.actor), ("independent-reviewer", "rev"))
        self.assertEqual(hop.status, "ready")

    def test_stalled_run_waits_for_an_unavailable_lead(self):
        report = self.stalled_route()
        hop = report.hops[0]
        self.assertEqual(
            (hop.action, hop.role, hop.actor),
            ("escalate", "lead", "harison"),
        )
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "lead_unavailable")
        self.assertIsNotNone(hop.request)
        self.assertIsNone(hop.ack)
        self.assertEqual(hop.request.identity, hop.identity)
        self.assertEqual(
            hop.request.summary["context"]["fingerprint"],
            report.context_fingerprint,
        )
        self.assertEqual(report.waiting, (hop,))

    def test_valid_ack_makes_the_lead_route_acknowledged(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request, note="lead sees it")
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        hop = report.hops[0]
        self.assertEqual(hop.status, "acknowledged")
        self.assertEqual(hop.reason, "lead_acknowledged")
        self.assertEqual(hop.ack.note, "lead sees it")
        self.assertEqual(hop.ack.request_id, hop.request_id)
        self.assertEqual(report.acknowledged, (hop,))
        self.assertEqual(report.counts["acknowledged"], 1)

    def test_sensitive_escalation_stays_with_the_supervisor(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s2()).route(
            observations={TASK: self.failed_observation(sensitive=True)}
        )
        hop = report.hops[0]
        self.assertEqual(hop.reason, "sensitive_task")
        self.assertEqual((hop.role, hop.actor), ("supervisor", "sup"))
        self.assertEqual(hop.status, "ready")
        self.assertIsNone(hop.request)

    def test_waiting_input_stays_with_the_supervisor(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s2()).route(
            observations={TASK: self.waiting_observation()}
        )
        hop = report.hops[0]
        self.assertEqual(hop.reason, "waiting_input")
        self.assertEqual((hop.role, hop.actor), ("supervisor", "sup"))

    def test_s4_sensitive_route_waits_for_the_human_gate(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s4()).route(
            observations={TASK: self.failed_observation(sensitive=True)}
        )
        hop = report.hops[0]
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "human_gate")
        self.assertEqual(hop.detail["human"], "human")
        self.assertEqual(hop.actor, "sup")

    def test_unobserved_inflight_task_routes_to_the_supervisor(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s2()).route()
        hop = report.hops[0]
        self.assertEqual(hop.action, "observe")
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "unobserved")
        self.assertEqual((hop.role, hop.actor), ("supervisor", "sup"))

    def test_running_observation_waits_with_the_supervisor(self):
        self.make_inflight()
        report = self.coordinator(cast=self.cast_s2()).route(
            observations={TASK: self.running_observation()}
        )
        hop = report.hops[0]
        self.assertEqual(hop.action, "wait")
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "progressing")

    def test_review_with_missing_checks_waits(self):
        self.make_reviewing(checks=("unit", "extra"), recorded=("unit",))
        report = self.coordinator(cast=self.cast_s2()).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "missing_checks")
        self.assertEqual(hop.detail["missingChecks"], ["extra"])

    def test_review_with_stale_evidence_waits(self):
        self.make_reviewing()
        journal = [
            journal_entry(
                evidence=[
                    {
                        "task": TASK,
                        "check": "unit",
                        "path": "proofs/unit.txt",
                        "verdict": "pass",
                        "attempt": 1,
                        "build": "old-build",
                        "revision": 2,
                    }
                ]
            )
        ]
        report = self.coordinator(
            cast=self.cast_s2(), project_context=self.make_context(journal=journal)
        ).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "stale_evidence")
        self.assertGreaterEqual(hop.detail["staleEvidence"], 1)

    def test_self_review_is_blocked(self):
        self.make_reviewing(owner="rev")
        report = self.coordinator(cast=self.cast_s2()).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "blocked")
        self.assertEqual(hop.reason, "self_review")
        self.assertEqual(hop.detail["writers"], ["rev"])

    def test_claim_with_unknown_context_dependency_is_blocked(self):
        self.make_ready()
        snapshot = self.store.snapshot(TASK)
        snapshot["dependencies"] = ["MISSING"]
        report = self.coordinator(
            cast=self.cast_s2(),
            project_context=self.make_context(tasks=[snapshot]),
        ).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "blocked")
        self.assertEqual(hop.reason, "unknown_dependency")
        self.assertEqual(hop.detail["unknownDependencies"], ["MISSING"])

    def test_missing_context_task_is_blocked(self):
        self.make_ready(TASK, scope="core")
        self.make_ready(SECOND, scope="other")
        snapshot = self.store.snapshot(TASK)
        report = self.coordinator(
            cast=self.cast_s2(),
            project_context=self.make_context(tasks=[snapshot]),
        ).route()
        reasons = {(hop.action, hop.task, hop.reason) for hop in report.hops}
        self.assertIn(("claim", SECOND, "context_missing"), reasons)
        self.assertTrue(report.blocked)

    def test_stale_context_identity_blocks_a_claim(self):
        self.store.create_task(
            TASK, project=PROJECT, goal="work", scope="core", checks=("unit",)
        )
        planned = self.store.plan(TASK, expected_revision=1, actor="lead")
        project_context = self.make_context()
        ready = self.store.mark_ready(
            TASK, expected_revision=planned.revision, actor="lead"
        )
        report = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        ).route()
        hop = report.hops[0]
        self.assertEqual(hop.status, "blocked")
        self.assertEqual(hop.reason, "context_stale")
        self.assertEqual(hop.identity[2], planned.revision)
        self.assertEqual(hop.detail["actionIdentity"][2], ready.revision)

    def test_stale_action_identity_on_escalation_is_a_warning(self):
        self.make_inflight()
        project_context = self.make_context()
        dispatcher = self.dispatcher(clock=self.clock)
        action = dispatch.Action(
            kind="escalate",
            reason="stalled_run",
            task_id=TASK,
            project=PROJECT,
            identity=(PROJECT, TASK, 1, 1, None, None, None),
        )
        plan = dispatch.PlanReport(actions=(action,))
        coordinator = handoff.HandoffCoordinator(
            self.store, dispatcher, project_context, self.cast_s2()
        )
        with mock.patch.object(dispatcher, "plan", return_value=plan):
            report = coordinator.route()
        hop = report.hops[0]
        self.assertEqual(hop.identity[:2], (PROJECT, TASK))
        self.assertIn("action_identity_stale", hop.detail["warnings"])
        self.assertTrue(
            any(
                warning["code"] == "hop_warning"
                and warning["detail"] == "action_identity_stale"
                for warning in report.warnings
            )
        )
        self.assertEqual(hop.status, "waiting")

    def test_foreign_action_project_is_rejected(self):
        self.make_ready()
        action = dispatch.Action(
            kind="claim",
            reason="ready",
            task_id=TASK,
            project="other-project",
            identity=("other-project", TASK, 1, 1, None, None, None),
        )
        plan = dispatch.PlanReport(actions=(action,))
        coordinator = self.coordinator(cast=self.cast_s2())
        with mock.patch.object(coordinator.dispatcher, "plan", return_value=plan):
            with self.assertRaises(handoff.ForeignAction):
                coordinator.route()

    def test_duplicate_action_is_rejected(self):
        task = self.make_ready()
        identity = (PROJECT, TASK, task.revision, task.attempt, None, None, None)
        action = dispatch.Action(
            kind="claim",
            reason="ready",
            task_id=TASK,
            project=PROJECT,
            identity=identity,
        )
        plan = dispatch.PlanReport(actions=(action, action))
        coordinator = self.coordinator(cast=self.cast_s2())
        with mock.patch.object(coordinator.dispatcher, "plan", return_value=plan):
            with self.assertRaises(handoff.DuplicateAction):
                coordinator.route()

    def test_future_action_kind_is_blocked(self):
        task = self.make_ready()
        identity = (PROJECT, TASK, task.revision, task.attempt, None, None, None)
        action = SimpleNamespace(
            kind="future-action",
            reason="future_reason",
            task_id=TASK,
            project=PROJECT,
            identity=identity,
        )
        plan = dispatch.PlanReport(actions=(action,))
        coordinator = self.coordinator(cast=self.cast_s2())
        with mock.patch.object(coordinator.dispatcher, "plan", return_value=plan):
            report = coordinator.route()
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "unsupported_action")

    def test_route_is_deterministic(self):
        self.make_reviewing()
        coordinator = self.coordinator(cast=self.cast_s2())
        first = coordinator.route().to_dict()
        second = coordinator.route().to_dict()
        self.assertEqual(first, second)

    def test_route_does_not_mutate_the_store(self):
        task = self.make_reviewing()
        before = self.store.snapshot(task.id)
        events = len(self.store.history(task.id))
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(self.store.snapshot(task.id), before)
        self.assertEqual(len(self.store.history(task.id)), events)
        self.assertFalse(self.journal_dir.exists())
        self.assertEqual(report.counts["ready"], 1)

    def test_route_never_calls_tick_or_reconcile(self):
        self.make_reviewing()
        dispatcher = self.dispatcher()
        coordinator = handoff.HandoffCoordinator(
            self.store, dispatcher, self.make_context(), self.cast_s2()
        )
        with mock.patch.object(
            dispatcher, "tick", side_effect=AssertionError("tick")
        ), mock.patch.object(
            dispatcher, "reconcile", side_effect=AssertionError("reconcile")
        ):
            coordinator.route()

    def test_route_never_calls_the_adapter(self):
        self.make_ready()
        adapter = FakeAdapter()
        coordinator = self.coordinator(
            cast=self.cast_s2(), dispatcher=self.dispatcher(adapter=adapter)
        )
        coordinator.route()
        self.assertEqual(adapter.starts, [])
        self.assertEqual(adapter.reconciles, [])

    def test_report_is_json_native_and_has_no_launch_argv(self):
        self.make_ready()
        report = self.coordinator(cast=self.cast_s2()).route()
        payload = report.to_dict()
        text = json.dumps(payload, sort_keys=True)
        self.assertIn(PROJECT, text)
        self.assertNotIn("--local", text)
        self.assertNotIn("thread start", text)
        self.assertNotIn("assignment", text)
        self.assertNotIn("argv", text)

    def test_report_render_names_supervisor_lead_and_route(self):
        self.make_ready()
        text = self.coordinator(cast=self.cast_s2()).route().render()
        self.assertIn("supervisor: sup", text)
        self.assertIn("lead: harison", text)
        self.assertIn("claim", text)
        self.assertIn("peer", text)

    def test_scope_conflict_is_reported_in_diagnostics(self):
        self.make_ready(TASK, scope="core")
        self.make_ready(SECOND, scope="core")
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(len(report.hops), 1)
        self.assertEqual(len(report.diagnostics["skipped"]), 1)
        self.assertTrue(
            any(
                warning["code"] == "plan_skipped"
                for warning in report.warnings
            )
        )


class ContextRouteTests(HandoffCase):
    def test_lead_summary_carries_goals_constraints_decisions_and_incident(self):
        self.make_inflight()
        task = self.store.set_build(
            TASK,
            "b1",
            expected_revision=self.store.get(TASK).revision,
            actor="peer",
        )
        task = self.store.start_verification(
            TASK, expected_revision=task.revision, actor="peer"
        )
        task = self.store.record_finding(
            TASK,
            "F-1",
            verdict="blocker",
            evidence=self.proof("review"),
            expected_revision=task.revision,
            actor="peer",
            owner="peer",
            next_step="fix it",
        )
        task = self.store.get(TASK)
        journal = [
            journal_entry("G-1", "goal", text="ship the durable route"),
            journal_entry("C-1", "constraint", text="no live dispatch"),
            journal_entry("D-1", "decision", text="lead decides integration"),
        ]
        project_context = self.make_context(journal=journal)
        coordinator = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        )
        report = coordinator.route(
            observations={TASK: self.stalled_observation()}
        )
        summary = report.hops[0].request.summary
        self.assertEqual(summary["context"]["fingerprint"], project_context.fingerprint)
        self.assertEqual(
            [item["id"] for item in summary["context"]["journalGoals"]], ["G-1"]
        )
        self.assertIn(
            "constraint",
            [item["kind"] for item in summary["context"]["constraints"]],
        )
        self.assertEqual(
            [item["id"] for item in summary["context"]["decisions"]], ["D-1"]
        )
        self.assertEqual(
            [item["id"] for item in summary["context"]["incidents"]], ["F-1"]
        )
        self.assertEqual(summary["state"], "VERIFYING")
        self.assertEqual(summary["owner"], "peer")
        self.assertEqual(summary["openIncidents"], ["F-1"])
        self.assertEqual(task.state, "VERIFYING")

    def test_lead_summary_does_not_leak_redacted_secrets(self):
        self.make_inflight()
        journal = [
            journal_entry("G-1", "goal", text="token=supersecret"),
            journal_entry("C-1", "constraint", text="password: hunter2"),
            journal_entry("D-1", "decision", text="api_key=abcdef123456"),
        ]
        project_context = self.make_context(journal=journal)
        report = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        ).route(observations={TASK: self.stalled_observation()})
        text = json.dumps(report.to_dict(), sort_keys=True)
        self.assertNotIn("supersecret", text)
        self.assertNotIn("hunter2", text)
        self.assertNotIn("abcdef123456", text)
        self.assertIn("[REDACTED:", text)

    def test_evidence_detail_is_current(self):
        self.make_reviewing()
        report = self.coordinator(cast=self.cast_s2()).route()
        evidence = report.hops[0].detail["evidence"]
        self.assertEqual(
            {(item["check"], item["stale"]) for item in evidence},
            {("unit", False)},
        )
        self.assertEqual(evidence[0]["path"], "proofs/unit.txt")

    def test_open_incident_is_listed_on_review(self):
        self.make_reviewing(findings=("F-1",))
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(report.hops[0].detail["openIncidents"], ["F-1"])

    def test_context_unknown_dependency_is_a_warning(self):
        self.make_ready()
        snapshot = self.store.snapshot(TASK)
        snapshot["dependencies"] = ["MISSING"]
        report = self.coordinator(
            cast=self.cast_s2(),
            project_context=self.make_context(tasks=[snapshot]),
        ).route()
        self.assertTrue(
            any(
                warning["code"] == "context_unknown_dependency"
                for warning in report.warnings
            )
        )

    def test_context_unknown_reference_is_a_warning(self):
        report = self.coordinator(
            cast=self.cast_s2(),
            project_context=self.make_context(
                journal=[journal_entry("D-1", refs=["MISSING"])]
            ),
        ).route()
        self.assertTrue(
            any(
                warning["code"] == "context_unknown_reference"
                for warning in report.warnings
            )
        )

    def test_context_redaction_is_aggregated_not_leaked(self):
        project_context = self.make_context(
            journal=[journal_entry("G-1", "goal", text="token=supersecret")]
        )
        report = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        ).route()
        text = json.dumps(report.to_dict(), sort_keys=True)
        self.assertNotIn("supersecret", text)
        self.assertTrue(
            any(
                warning["code"] == "context_redacted"
                for warning in report.warnings
            )
        )

    def test_task_goal_is_redacted_in_every_hop(self):
        self.store.create_task(
            TASK,
            project=PROJECT,
            goal="token=supersecret",
            scope="core",
            checks=("unit",),
        )
        task = self.store.plan(TASK, expected_revision=1, actor="lead")
        self.store.mark_ready(
            TASK, expected_revision=task.revision, actor="lead"
        )
        report = self.coordinator(cast=self.cast_s2()).route()
        text = json.dumps(report.to_dict(), sort_keys=True)
        self.assertNotIn("supersecret", text)
        self.assertIn("[REDACTED:", report.hops[0].detail["goal"])

    def test_superseded_decisions_are_not_sent_to_the_lead(self):
        self.make_inflight()
        journal = [
            journal_entry("D-1", "decision", text="old decision"),
            journal_entry(
                "D-2", "decision", text="new decision", supersedes="D-1"
            ),
        ]
        project_context = self.make_context(journal=journal)
        report = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        ).route(observations={TASK: self.stalled_observation()})
        decisions = report.hops[0].request.summary["context"]["decisions"]
        self.assertEqual([item["id"] for item in decisions], ["D-2"])

    def test_rebuilt_context_produces_an_identical_report(self):
        self.make_reviewing()
        snapshot = self.store.snapshot(TASK)
        first_context = self.make_context(tasks=[snapshot])
        second_context = self.make_context(tasks=[snapshot])
        first = self.coordinator(
            cast=self.cast_s2(), project_context=first_context
        ).route()
        second = self.coordinator(
            cast=self.cast_s2(), project_context=second_context
        ).route()
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(first.context_fingerprint, second.context_fingerprint)

    def test_report_carries_the_context_version_and_fingerprint(self):
        self.make_ready()
        project_context = self.make_context()
        report = self.coordinator(
            cast=self.cast_s2(), project_context=project_context
        ).route()
        self.assertEqual(report.context_version, project_context.version)
        self.assertEqual(report.context_fingerprint, project_context.fingerprint)
        self.assertEqual(
            report.hops[0].context_fingerprint, project_context.fingerprint
        )


class LeadTests(HandoffCase):
    def make_request(self, **overrides):
        values = {
            "project": PROJECT,
            "task": TASK,
            "identity": (PROJECT, TASK, 4, 1, THREAD, RUN, "b1"),
            "context_fingerprint": "a" * 64,
            "action": "escalate",
            "reason": "stalled_run",
            "supervisor": "sup",
            "lead": "harison",
            "summary": {"v": 1, "context": {"fingerprint": "a" * 64}},
        }
        values.update(overrides)
        values["request_id"] = handoff.request_id_for(
            values["project"],
            values["task"],
            values["identity"],
            values["context_fingerprint"],
            values["action"],
            values["reason"],
            values["supervisor"],
            values["lead"],
            values["summary"],
        )
        return handoff.LeadRequest(**values)

    def make_ack(self, request, **overrides):
        values = {
            "request_id": request.request_id,
            "project": request.project,
            "task": request.task,
            "identity": request.identity,
            "context_fingerprint": request.context_fingerprint,
            "lead": request.lead,
            "at": AT,
            "note": "ok",
        }
        values.update(overrides)
        return handoff.LeadAck(**values)

    def test_request_id_is_deterministic(self):
        first = self.make_request()
        second = self.make_request()
        third = self.make_request(reason="permanent_failure")
        self.assertEqual(first.request_id, second.request_id)
        self.assertNotEqual(first.request_id, third.request_id)

    def test_request_rejects_a_tampered_id(self):
        request = self.make_request()
        with self.assertRaises(handoff.InvalidHandoff):
            handoff.LeadRequest(
                request_id="b" * 64,
                project=request.project,
                task=request.task,
                identity=request.identity,
                context_fingerprint=request.context_fingerprint,
                action=request.action,
                reason=request.reason,
                supervisor=request.supervisor,
                lead=request.lead,
                summary=request.summary,
            )

    def test_request_requires_json_native_summary(self):
        with self.assertRaises(handoff.InvalidHandoff):
            self.make_request(summary={"bad": object()})

    def test_request_identity_must_match_project_and_task(self):
        with self.assertRaises(handoff.InvalidHandoff):
            self.make_request(identity=("other", TASK, 4, 1, THREAD, RUN, "b1"))

    def test_adapter_refuses_a_foreign_lead_request(self):
        request = self.make_request(lead="other")
        adapter = handoff.HarisonLeadAdapter(lambda payload: ack_payload(payload))
        with self.assertRaises(handoff.InvalidHandoff):
            adapter.request(request)

    def test_ack_round_trip(self):
        request = self.make_request()
        ack = self.make_ack(request)
        self.assertEqual(handoff.LeadAck.from_dict(ack.to_dict()), ack)
        self.assertTrue(ack.matches(request))
        self.assertFalse(ack.matches(self.make_request(reason="other")))

    def test_ack_requires_a_timezone(self):
        request = self.make_request()
        with self.assertRaises(handoff.InvalidLeadAck):
            handoff.LeadAck.from_dict(
                {
                    "request_id": request.request_id,
                    "project": request.project,
                    "task": request.task,
                    "identity": request.identity,
                    "context_fingerprint": request.context_fingerprint,
                    "lead": request.lead,
                    "at": "2024-05-01T12:00:00",
                }
            )

    def test_ack_rejects_unknown_fields(self):
        request = self.make_request()
        payload = self.make_ack(request).to_dict()
        payload["unexpected"] = True
        with self.assertRaises(handoff.InvalidLeadAck):
            handoff.LeadAck.from_dict(payload)

    def test_ack_rejects_missing_fields(self):
        request = self.make_request()
        payload = self.make_ack(request).to_dict()
        payload.pop("context_fingerprint")
        with self.assertRaises(handoff.InvalidLeadAck):
            handoff.LeadAck.from_dict(payload)

    def test_ack_rejects_a_wrong_version(self):
        request = self.make_request()
        payload = self.make_ack(request).to_dict()
        payload["v"] = 2
        with self.assertRaises(handoff.InvalidLeadAck):
            handoff.LeadAck.from_dict(payload)

    def test_ack_rejects_non_string_fields(self):
        request = self.make_request()
        payload = self.make_ack(request).to_dict()
        payload[1] = "unexpected"
        with self.assertRaises(handoff.InvalidLeadAck):
            handoff.LeadAck.from_dict(payload)

    def test_ack_note_is_redacted(self):
        request = self.make_request()
        ack = self.make_ack(request, note="token=supersecret")
        self.assertNotIn("supersecret", ack.note)
        self.assertIn("[REDACTED:", ack.note)

    def test_ack_wrong_request_id_is_blocked(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request, request_id="b" * 64)
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        hop = report.hops[0]
        self.assertEqual(hop.status, "blocked")
        self.assertEqual(hop.reason, "lead_ack_rejected")

    def test_ack_wrong_identity_is_blocked(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(
                request, identity=(PROJECT, TASK, 1, 1, None, None, None)
            )
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "lead_ack_rejected")

    def test_ack_wrong_fingerprint_is_blocked(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request, context_fingerprint="b" * 64)
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "lead_ack_rejected")

    def test_ack_wrong_lead_is_blocked(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request, lead="someone-else")
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "lead_ack_rejected")

    def test_ack_naive_time_is_blocked(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request, at="2024-05-01T12:00:00")
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "lead_ack_rejected")

    def test_ack_non_mapping_is_blocked(self):
        transport = FakeLeadTransport(lambda request: "ok")
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        self.assertEqual(report.hops[0].status, "blocked")
        self.assertEqual(report.hops[0].reason, "lead_ack_rejected")

    def test_transport_unavailable_waits(self):
        transport = FakeLeadTransport(handoff.LeadUnavailable())
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        hop = report.hops[0]
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "lead_unavailable")

    def test_transport_error_waits_without_leaking_the_message(self):
        transport = FakeLeadTransport(RuntimeError("secret details"))
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        hop = report.hops[0]
        self.assertEqual(hop.status, "waiting")
        self.assertEqual(hop.reason, "lead_error")
        self.assertEqual(hop.detail["error"], "RuntimeError")
        self.assertNotIn("secret details", json.dumps(report.to_dict()))

    def test_lead_can_become_available_later(self):
        responses = [None, "ack"]

        def respond(request):
            return None if responses.pop(0) is None else ack_payload(request)

        transport = FakeLeadTransport(respond)
        lead = handoff.HarisonLeadAdapter(transport)
        self.make_inflight()
        coordinator = self.coordinator(
            cast=self.cast_s2(), project_context=self.make_context(), lead=lead
        )
        observation = {TASK: self.stalled_observation()}
        first = coordinator.route(observations=observation)
        second = coordinator.route(observations=observation)
        self.assertEqual(first.hops[0].status, "waiting")
        self.assertEqual(second.hops[0].status, "acknowledged")

    def test_lead_request_payload_is_bound_to_context(self):
        transport = FakeLeadTransport(
            lambda request: ack_payload(request)
        )
        report = self.stalled_route(lead=handoff.HarisonLeadAdapter(transport))
        request = transport.requests[0]
        self.assertEqual(request["project"], PROJECT)
        self.assertEqual(request["task"], TASK)
        self.assertEqual(len(request["identity"]), 7)
        self.assertEqual(
            request["context_fingerprint"], report.context_fingerprint
        )
        self.assertEqual(request["lead"], "harison")
        self.assertEqual(request["supervisor"], "sup")
        self.assertIn("context", request["summary"])

    def test_sensitive_route_has_no_lead_request(self):
        self.make_inflight()
        transport = FakeLeadTransport(lambda request: ack_payload(request))
        report = self.coordinator(
            cast=self.cast_s2(), lead=handoff.HarisonLeadAdapter(transport)
        ).route(
            observations={TASK: self.failed_observation(sensitive=True)}
        )
        self.assertIsNone(report.hops[0].request)
        self.assertEqual(transport.requests, [])


class GuardTests(HandoffCase):
    SOURCE = MODULE.read_text(encoding="utf-8")

    def test_no_side_effect_imports_or_calls(self):
        for token in (
            "import sqlite3",
            "import subprocess",
            "import socket",
            "import urllib",
            "import requests",
            "Popen",
            "os.system",
            "os.remove",
            "shutil",
            "datetime.now",
            "time.time",
            "random.",
            "from . import t3",
            "import t3",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_no_dispatch_acceptance_or_write_calls(self):
        for token in (
            ".tick(",
            ".reconcile(",
            ".accept(",
            ".finish_local(",
            ".release(",
            ".claim(",
            ".prepare_assignment(",
            ".bind_run(",
            ".start(",
            ".send(",
            ".settle(",
            ".rework(",
            ".mark_ready(",
            "open(",
            ".write_text(",
            ".mkdir(",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_no_acceptance_or_done_state(self):
        self.assertNotIn("ACCEPTED", self.SOURCE)
        self.assertNotIn("recommended_state", self.SOURCE)
        self.assertNotIn("DONE", self.SOURCE)

    def test_public_api_is_present(self):
        for name in (
            "HandoffCoordinator",
            "HarisonLeadAdapter",
            "LeadPort",
            "LeadRequest",
            "LeadAck",
            "HandoffReport",
            "Hop",
            "CastBinding",
            "request_id_for",
        ):
            self.assertTrue(hasattr(handoff, name), name)

    def test_coordinator_exposes_no_mutation_or_dispatch_method(self):
        coordinator = self.coordinator(cast=self.cast_s2())
        for name in (
            "accept",
            "approve",
            "claim",
            "dispatch",
            "finish",
            "reconcile",
            "release",
            "start",
            "tick",
        ):
            self.assertFalse(hasattr(coordinator, name), name)

    def test_report_has_no_recommended_state(self):
        report = self.coordinator(cast=self.cast_s2()).route()
        self.assertFalse(hasattr(report, "recommended_state"))
        self.assertNotIn("recommended_state", report.to_dict())
        self.assertNotIn("accepted", report.to_dict())

    def test_handoff_does_not_change_the_cast(self):
        cast = self.cast_s2()
        before = (
            cast.level,
            cast.supervisor,
            cast.implementers,
            cast.qa,
            cast.lead,
            cast.independent_reviewer,
            cast.human,
        )
        self.coordinator(cast=cast).route()
        after = (
            cast.level,
            cast.supervisor,
            cast.implementers,
            cast.qa,
            cast.lead,
            cast.independent_reviewer,
            cast.human,
        )
        self.assertEqual(before, after)

    def test_lead_request_and_ack_are_the_only_transport(self):
        self.make_inflight()
        transport = FakeLeadTransport(lambda request: ack_payload(request))
        adapter = FakeAdapter()
        report = self.coordinator(
            cast=self.cast_s2(),
            dispatcher=self.dispatcher(adapter=adapter),
            lead=handoff.HarisonLeadAdapter(transport),
        ).route(observations={TASK: self.stalled_observation()})
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(adapter.reconciles, [])
        self.assertEqual(report.hops[0].status, "acknowledged")


class IsolationTests(HandoffCase):
    def test_ready_review_lead_end_to_end_is_isolated(self):
        task = self.make_ready()
        first = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(first.hops[0].status, "ready")
        self.assertEqual(self.store.get(TASK).state, "READY")

        task = self.store.claim(TASK, "peer", expected_revision=task.revision)
        assignment = self.store.prepare_assignment(
            TASK, expected_revision=task.revision, actor="peer"
        )
        task = self.store.bind_run(
            TASK,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=THREAD,
            latest_run_id=RUN,
            actor="peer",
        )
        task = self.store.set_build(
            TASK, "b1", expected_revision=task.revision, actor="peer"
        )
        task = self.store.record_check(
            TASK,
            "unit",
            verdict="pass",
            evidence=self.proof("unit"),
            expected_revision=task.revision,
            actor="peer",
        )
        task = self.store.submit_review(
            TASK, expected_revision=task.revision, actor="peer"
        )
        second = self.coordinator(cast=self.cast_s2()).route()
        self.assertEqual(second.hops[0].status, "ready")
        self.assertEqual(second.hops[0].role, "independent-reviewer")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

        self.make_inflight(
            SECOND, scope="other", thread="thread-2", run="run-2"
        )
        transport = FakeLeadTransport(lambda request: ack_payload(request))
        third = self.coordinator(
            cast=self.cast_s2(), lead=handoff.HarisonLeadAdapter(transport)
        ).route(observations={SECOND: self.stalled_observation(SECOND)})
        second_hop = next(hop for hop in third.hops if hop.task == SECOND)
        self.assertEqual(second_hop.status, "acknowledged")
        self.assertEqual(second_hop.role, "lead")
        review_hop = next(hop for hop in third.hops if hop.task == TASK)
        self.assertEqual(review_hop.action, "review")
        final = self.store.get(TASK)
        self.assertEqual(final.state, "REVIEWING")
        self.assertIsNone(final.accepted_by)
        self.assertFalse(self.journal_dir.exists())

    def test_route_after_a_store_restart_is_identical(self):
        self.make_reviewing()
        first = self.coordinator(cast=self.cast_s2()).route().to_dict()
        self.store.close()
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)
        second = self.coordinator(cast=self.cast_s2()).route().to_dict()
        self.assertEqual(first, second)

    def test_temporary_state_only(self):
        self.make_ready()
        before = set(self.root.iterdir())
        report = self.coordinator(cast=self.cast_s2()).route()
        after = set(self.root.iterdir())
        self.assertEqual(before, after)
        self.assertFalse(self.journal_dir.exists())
        self.assertTrue(report.hops)

    def test_repeated_routes_are_idempotent(self):
        self.make_reviewing()
        coordinator = self.coordinator(cast=self.cast_s2())
        first = coordinator.route()
        second = coordinator.route()
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")


if __name__ == "__main__":
    unittest.main()
