#!/usr/bin/env python3
"""Tests for slp/dispatch.py: atomic claims, durable intents, reconciliation.

Stdlib only. Every test uses a temporary SQLite store, a temporary journal and
a fake T3 transport; no live `t3` call, no cron/profile/infrastructure change
and no write to the repository's `state/` directory. Live execution is gated
behind a patched ``SLP_T3_PILOT`` and a fake adapter, never a real start.
"""

import contextlib
import copy
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from slp import dispatch, recovery
from slp.dispatch import (
    EXIT_BLOCKED,
    EXIT_OK,
    EXIT_OPT_IN,
    Blocked,
    Dispatcher,
    IntentJournal,
    InvalidJournal,
    OptInRequired,
    ProjectRejected,
    ReconcileRequired,
)
from slp.store import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2024, 5, 1, 12, 0, 0, tzinfo=timezone.utc)
PROJECT = "tiroot-workflow"
MODULE = REPO_ROOT / "slp" / "dispatch.py"


@contextlib.contextmanager
def pilot(enabled=True):
    value = "1" if enabled else "0"
    with mock.patch.dict(os.environ, {"SLP_T3_PILOT": value}):
        yield


class Clock:
    def __init__(self, moment=T0):
        self.moment = moment

    def __call__(self):
        return self.moment

    def advance(self, seconds):
        self.moment = self.moment + timedelta(seconds=seconds)
        return self.moment


class FakeAdapter:
    """Deterministic stand-in for the local T3 CLI adapter."""

    provider = "pi"

    def __init__(self, *, start_error=None, start_payload=None, reconcile_payload=None):
        self.starts = []
        self.reconciles = []
        self.start_error = start_error
        self.start_payload = start_payload
        self.reconcile_payload = reconcile_payload or {"result": "absent"}

    def start(self, assignment, *, execute):
        self.starts.append((assignment, execute))
        if self.start_error is not None:
            raise self.start_error
        if self.start_payload is not None:
            payload = (
                self.start_payload(assignment, len(self.starts))
                if callable(self.start_payload)
                else dict(self.start_payload)
            )
        else:
            payload = {
                "mode": "execute",
                "threadId": f"thread-r{assignment.revision}a{assignment.attempt}",
                "latestRunId": f"run-r{assignment.revision}a{assignment.attempt}",
                "status": "running",
            }
        payload.setdefault("project", str(assignment.project))
        return payload

    def reconcile(self, assignment, *, apply):
        self.reconciles.append((assignment, apply))
        if isinstance(self.reconcile_payload, Exception):
            raise self.reconcile_payload
        return dict(self.reconcile_payload)


class DispatchCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)
        self.journal_dir = self.root / "journal"

    # -- fixtures ----------------------------------------------------------

    def make_ready(
        self,
        task_id="DEMO-1",
        *,
        project=PROJECT,
        scope="core",
        checks=("unit",),
        priority=0,
    ):
        self.store.create_task(
            task_id,
            project=project,
            goal="do the work",
            scope=scope,
            checks=checks,
            priority=priority,
        )
        task = self.store.plan(task_id, expected_revision=1, actor="lead")
        return self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )

    def make_claimed(self, task_id="DEMO-1", *, scope="core", owner="worker"):
        task = self.make_ready(task_id, scope=scope)
        return self.store.claim(
            task_id, owner, expected_revision=task.revision
        )

    def make_inflight(
        self,
        task_id="DEMO-1",
        *,
        scope="core",
        thread="thread-1",
        run="run-1",
        owner="worker",
    ):
        task = self.make_claimed(task_id, scope=scope, owner=owner)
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

    def make_reviewing(self, task_id="DEMO-1", *, reviewer="reviewer"):
        (self.root / "proofs").mkdir(exist_ok=True)
        for name in ("unit.txt", "review.txt"):
            path = self.root / "proofs" / name
            if not path.exists():
                path.write_text(f"evidence {name}\n", encoding="utf-8")
        task = self.make_inflight(task_id, thread="thread-1", run="run-1")
        task = self.store.set_build(
            task_id, "b1", expected_revision=task.revision, actor="worker"
        )
        task = self.store.record_check(
            task_id,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=task.revision,
            actor="worker",
        )
        return self.store.submit_review(
            task_id, expected_revision=task.revision, actor="worker"
        )

    def dispatcher(self, adapter=None, *, clock=None, max_actions=5, **kwargs):
        return Dispatcher(
            self.store,
            owner="dispatcher",
            state_dir=self.journal_dir,
            adapter=adapter or FakeAdapter(),
            project_paths={PROJECT: REPO_ROOT},
            clock=clock or Clock(),
            evidence_root=self.root,
            max_actions=max_actions,
            **kwargs,
        )

    def journal(self):
        return IntentJournal(self.journal_dir)

    def observation(
        self,
        task_id="DEMO-1",
        *,
        status="running",
        launch="confirmed",
        failure=None,
        waiting=False,
        sensitive=False,
        progress=T0,
        thread=None,
        run=None,
    ):
        task = self.store.snapshot(task_id)["task"]
        return recovery.Observation.from_task(
            task,
            launch_state=launch,
            thread_status=status if launch == "confirmed" else None,
            waiting_for_input=waiting,
            last_progress_at=progress if launch == "confirmed" else None,
            failure=failure,
            sensitive=sensitive,
        )

    def failed_observation(self, task_id="DEMO-1", *, run=None, sensitive=False):
        task = self.store.snapshot(task_id)["task"]
        run_id = run or task["latest_run_id"]
        return recovery.Observation.from_task(
            task,
            launch_state="confirmed",
            thread_status="failed",
            last_progress_at=T0,
            failure=recovery.Failure(
                "runner_error", "transient", True, run_id=run_id
            ),
            sensitive=sensitive,
        )


class JournalTests(DispatchCase):
    def test_empty_journal_reads_without_creating_state(self):
        journal = self.journal()
        self.assertEqual(journal.load().intents, ())
        self.assertFalse(self.journal_dir.exists())

    def test_record_and_reload_intent(self):
        journal = self.journal()
        task = self.make_ready()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
            thread_id=None,
            latest_run_id=None,
            build=None,
        )
        loaded = journal.load()
        self.assertEqual(len(loaded.intents), 1)
        self.assertEqual(loaded.intents[0]["key"], entry["key"])
        self.assertEqual(loaded.active()[0]["state"], "claiming")

    def test_journal_file_and_directory_are_private(self):
        journal = self.journal()
        task = self.make_ready()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        self.assertEqual(journal.path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(journal.dir.stat().st_mode & 0o777, 0o700)
        self.assertFalse((journal.dir / "dispatch.json.tmp").exists())

    def test_second_active_intent_is_refused(self):
        journal = self.journal()
        task = self.make_ready()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        with self.assertRaises(Blocked):
            journal.record_intent(
                project=task.project,
                task_id=task.id,
                revision=task.revision,
                attempt=task.attempt,
                action="claim",
                state="claiming",
                at=T0,
            )

    def test_illegal_transition_is_refused(self):
        journal = self.journal()
        task = self.make_ready()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        with self.assertRaises(InvalidJournal):
            journal.update_intent(entry["key"], state="bound", at=T0)

    def test_prepared_intent_requires_assignment_identity(self):
        journal = self.journal()
        task = self.make_ready()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        with self.assertRaises(InvalidJournal):
            journal.update_intent(entry["key"], state="prepared", at=T0)

    def test_malformed_json_fails_closed(self):
        self.journal_dir.mkdir()
        (self.journal_dir / "dispatch.json").write_text("{not json", encoding="utf-8")
        with self.assertRaises(InvalidJournal):
            self.journal().load()

    def test_wrong_version_fails_closed(self):
        self.journal_dir.mkdir()
        (self.journal_dir / "dispatch.json").write_text(
            json.dumps({"v": 99, "intents": [], "ledgers": []}), encoding="utf-8"
        )
        with self.assertRaises(InvalidJournal):
            self.journal().load()

    def test_tampered_key_fails_closed(self):
        journal = self.journal()
        task = self.make_ready()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        payload = json.loads(journal.path.read_text(encoding="utf-8"))
        payload["intents"][0]["key"] = "b" * 64
        journal.path.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(InvalidJournal):
            journal.load()

    def test_journal_symlink_is_refused_for_writes(self):
        target = self.root / "elsewhere"
        target.mkdir()
        self.journal_dir.symlink_to(target, target_is_directory=True)
        task = self.make_ready()
        with self.assertRaises(InvalidJournal):
            self.journal().record_intent(
                project=task.project,
                task_id=task.id,
                revision=task.revision,
                attempt=task.attempt,
                action="claim",
                state="claiming",
                at=T0,
            )

    def test_journal_file_symlink_is_refused_on_read(self):
        self.journal_dir.mkdir()
        target = self.root / "real.json"
        target.write_text(
            json.dumps({"v": 1, "intents": [], "ledgers": []}), encoding="utf-8"
        )
        (self.journal_dir / "dispatch.json").symlink_to(target)
        with self.assertRaises(InvalidJournal):
            self.journal().load()

    def test_naive_timestamp_is_refused(self):
        journal = self.journal()
        task = self.make_ready()
        with self.assertRaises(Blocked):
            journal.record_intent(
                project=task.project,
                task_id=task.id,
                revision=task.revision,
                attempt=task.attempt,
                action="claim",
                state="claiming",
                at=datetime(2024, 5, 1, 12, 0, 0),
            )

    def test_record_retry_writes_ledger_and_intent_atomically(self):
        journal = self.journal()
        task = self.make_inflight()
        observation = self.failed_observation()
        decision = recovery.decide(observation, now=T0)
        self.assertTrue(decision.is_retry())
        ledger = recovery.Ledger(
            task_id=task.id, project=task.project
        ).after(decision)
        entry = journal.record_retry(decision, ledger)
        state = journal.load()
        self.assertEqual(state.intents[0]["key"], entry["key"])
        self.assertEqual(state.active()[0]["reason"], decision.reason)
        restored = state.ledger(task.project, task.id)
        self.assertEqual(restored.retries_used, 1)
        self.assertEqual(restored.retried_runs, (task.latest_run_id,))
        self.assertFalse((journal.dir / "dispatch.json.tmp").exists())

    def test_ledger_cannot_move_backwards(self):
        journal = self.journal()
        task = self.make_inflight()
        decision = recovery.decide(self.failed_observation(), now=T0)
        ledger = recovery.Ledger(task.id, task.project).after(decision)
        journal.record_retry(decision, ledger)
        smaller = recovery.Ledger(task.id, task.project)
        with self.assertRaises(Blocked):
            journal.record_retry(decision, smaller)

    def test_ledger_record_validation_on_load(self):
        journal = self.journal()
        task = self.make_inflight()
        decision = recovery.decide(self.failed_observation(), now=T0)
        ledger = recovery.Ledger(task.id, task.project).after(decision)
        journal.record_retry(decision, ledger)
        payload = json.loads(journal.path.read_text(encoding="utf-8"))
        payload["ledgers"][0]["retried_runs"] = []
        journal.path.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(InvalidJournal):
            journal.load()

    def test_rejected_claim_can_be_replanned(self):
        journal = self.journal()
        task = self.make_ready()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        journal.update_intent(entry["key"], state="rejected", at=T0, reason="busy_slot")
        again = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        state = journal.load()
        self.assertEqual(len(state.intents), 1)
        self.assertEqual(state.intents[0]["key"], again["key"])
        self.assertEqual(state.active()[0]["state"], "claiming")

    def test_duplicate_ledger_records_fail_closed(self):
        journal = self.journal()
        task = self.make_inflight()
        decision = recovery.decide(self.failed_observation(), now=T0)
        ledger = recovery.Ledger(task.id, task.project).after(decision)
        journal.record_retry(decision, ledger)
        payload = json.loads(journal.path.read_text(encoding="utf-8"))
        payload["ledgers"].append(copy.deepcopy(payload["ledgers"][0]))
        journal.path.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(InvalidJournal):
            journal.load()


class PlanTests(DispatchCase):
    def test_empty_store_plans_nothing(self):
        report = self.dispatcher().plan()
        self.assertEqual(report.actions, ())
        self.assertEqual(report.to_dict()["actions"], [])

    def test_ready_task_is_a_claim_with_identity_and_argv(self):
        task = self.make_ready()
        report = self.dispatcher().plan()
        self.assertEqual([action.kind for action in report.actions], ["claim"])
        action = report.actions[0]
        self.assertEqual(
            action.identity,
            (PROJECT, task.id, task.revision, task.attempt, None, None, None),
        )
        self.assertIn("--provider", action.argv)
        self.assertEqual(action.argv[action.argv.index("--provider") + 1], "pi")
        self.assertEqual(action.argv[action.argv.index("--model") + 1], "default")
        self.assertIn("--local", action.argv)
        self.assertEqual(action.assignment["checks"], ["unit"])

    def test_plan_does_not_mutate_or_call_the_adapter(self):
        self.make_ready()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        before = self.store.snapshot("DEMO-1")
        history = len(self.store.history("DEMO-1"))
        report = dispatcher.plan()
        after = self.store.snapshot("DEMO-1")
        self.assertEqual(before, after)
        self.assertEqual(len(self.store.history("DEMO-1")), history)
        self.assertEqual(adapter.starts, [])
        self.assertFalse(self.journal_dir.exists())
        self.assertEqual([a.kind for a in report.actions], ["claim"])

    def test_plan_is_deterministic(self):
        self.make_ready("DEMO-1", scope="a")
        self.make_ready("DEMO-2", scope="b")
        dispatcher = self.dispatcher()
        self.assertEqual(dispatcher.plan().to_dict(), dispatcher.plan().to_dict())

    def test_busy_slot_is_reported_and_not_claimed(self):
        self.make_ready("DEMO-1", scope="core")
        self.make_inflight("DEMO-0", scope="core")
        report = self.dispatcher().plan()
        self.assertFalse(any(a.kind == "claim" for a in report.actions))
        self.assertIn(
            {"task": "DEMO-1", "reason": "busy_slot", "detail": ["DEMO-0"]},
            [dict(item) for item in report.skipped],
        )

    def test_unmapped_project_is_fail_closed(self):
        self.make_ready()
        dispatcher = Dispatcher(
            self.store,
            owner="dispatcher",
            state_dir=self.journal_dir,
            adapter=FakeAdapter(),
            project_paths={},
        )
        report = dispatcher.plan()
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "project_rejected")
        with pilot():
            result = dispatcher.tick(apply=True)
        self.assertEqual(result.results[0].outcome, "noted")
        self.assertEqual(self.store.get("DEMO-1").state, "READY")

    def test_non_allowlisted_path_is_fail_closed(self):
        self.make_ready()
        outside = self.root / "outside"
        outside.mkdir()
        dispatcher = Dispatcher(
            self.store,
            owner="dispatcher",
            state_dir=self.journal_dir,
            adapter=FakeAdapter(),
            project_paths={PROJECT: outside},
        )
        report = dispatcher.plan()
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertIn(report.actions[0].reason, ("project_rejected", "blocked"))

    def test_adapter_request_grammar_is_fail_closed(self):
        self.store.create_task(
            "demo-1", project=PROJECT, goal="lowercase id", scope="core", checks=("unit",)
        )
        task = self.store.plan("demo-1", expected_revision=1, actor="lead")
        self.store.mark_ready(
            "demo-1", expected_revision=task.revision, actor="lead"
        )
        adapter = FakeAdapter()
        report = self.dispatcher(adapter).plan()
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "usage")
        with pilot():
            tick = self.dispatcher(adapter).tick(apply=True)
        self.assertEqual(tick.results[0].outcome, "noted")
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.store.get("demo-1").state, "READY")

    def test_active_intent_blocks_a_new_claim(self):
        task = self.make_ready()
        journal = self.journal()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        report = self.dispatcher().plan()
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "reconcile_required")

    def test_deferred_intent_plans_a_retry(self):
        task = self.make_ready()
        journal = self.journal()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="retry",
            state="deferred",
            at=T0,
            not_before=T0 + timedelta(seconds=60),
            thread_id="thread-0",
            latest_run_id="run-0",
            reason="transient_failure",
        )
        report = self.dispatcher().plan()
        self.assertEqual([a.kind for a in report.actions], ["retry"])
        self.assertEqual(report.actions[0].reason, "retry_deferred")

    def test_unobserved_inflight_task_asks_for_observation(self):
        self.make_inflight()
        report = self.dispatcher().plan()
        self.assertEqual([a.kind for a in report.actions], ["observe"])
        self.assertEqual(report.actions[0].reason, "unobserved")

    def test_running_observation_waits(self):
        self.make_inflight()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.observation()}
        )
        self.assertEqual([a.kind for a in report.actions], ["wait"])

    def test_stalled_observation_escalates(self):
        self.make_inflight()
        stale = T0 - timedelta(seconds=1200)
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.observation(progress=stale)}
        )
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "stalled_run")

    def test_completed_observation_hands_off(self):
        self.make_inflight()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.observation(status="completed")}
        )
        self.assertEqual([a.kind for a in report.actions], ["handoff"])

    def test_waiting_observation_escalates(self):
        self.make_inflight()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.observation(waiting=True)}
        )
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "waiting_input")

    def test_transient_failure_plans_a_retry(self):
        self.make_inflight()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.failed_observation()}
        )
        self.assertEqual([a.kind for a in report.actions], ["retry"])
        self.assertIn("DEMO-1", report.decisions)

    def test_sensitive_failure_escalates(self):
        self.make_inflight()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.failed_observation(sensitive=True)}
        )
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "sensitive_task")

    def test_unknown_launch_escalates(self):
        self.make_claimed()
        report = self.dispatcher().plan(
            observations={"DEMO-1": self.observation(launch="pending")}
        )
        self.assertEqual([a.kind for a in report.actions], ["escalate"])
        self.assertEqual(report.actions[0].reason, "unknown_launch")

    def test_stale_observation_identity_is_refused(self):
        task = self.make_inflight()
        observation = self.observation()
        stale = recovery.Observation.from_task(
            {**self.store.snapshot(task.id)["task"], "revision": task.revision - 1},
            launch_state="confirmed",
            thread_status="running",
            last_progress_at=T0,
        )
        with self.assertRaises(Blocked):
            self.dispatcher().plan(observations={"DEMO-1": stale})
        with self.assertRaises(Blocked):
            self.dispatcher().plan(observations={"UNKNOWN": observation})

    def test_reviewing_task_plans_an_independent_review(self):
        self.make_reviewing()
        report = self.dispatcher().plan()
        self.assertEqual([a.kind for a in report.actions], ["review"])
        self.assertEqual(report.actions[0].reason, "independent_review_required")


class ExecuteTests(DispatchCase):
    def test_claim_start_bind_happy_path(self):
        task = self.make_ready()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(apply=True)
        self.assertEqual([r.outcome for r in report.results], ["started"])
        self.assertEqual(len(adapter.starts), 1)
        started = self.store.get(task.id)
        self.assertEqual(started.state, "IMPLEMENTING")
        self.assertEqual(started.owner, "dispatcher")
        self.assertEqual(
            (started.thread_id, started.latest_run_id),
            (
                f"thread-r{started.revision}a{started.attempt}",
                f"run-r{started.revision}a{started.attempt}",
            ),
        )
        assignments = self.store.assignments(task.id)
        self.assertEqual([a.state for a in assignments], ["confirmed"])
        self.assertEqual(self.journal().load().active(), ())
        states = [entry["state"] for entry in self.journal().load().intents]
        self.assertEqual(
            states, ["claiming", "prepared", "starting", "started", "bound"]
        )

    def test_dry_run_performs_no_write_or_transport(self):
        task = self.make_ready()
        adapter = FakeAdapter()
        before = self.store.snapshot(task.id)
        history = len(self.store.history(task.id))
        with pilot():
            report = self.dispatcher(adapter).tick(apply=False)
        self.assertEqual(report.mode, "dry-run")
        self.assertEqual(report.results, ())
        self.assertEqual(self.store.snapshot(task.id), before)
        self.assertEqual(len(self.store.history(task.id)), history)
        self.assertEqual(adapter.starts, [])
        self.assertFalse(self.journal_dir.exists())

    def test_execute_without_opt_in_is_refused(self):
        self.make_ready()
        adapter = FakeAdapter()
        with pilot(False):
            with self.assertRaises(OptInRequired):
                self.dispatcher(adapter).tick(apply=True)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.store.get("DEMO-1").state, "READY")
        self.assertFalse(self.journal_dir.exists())

    def test_stale_claim_is_rejected_without_transport(self):
        task = self.make_ready()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        action = dispatcher.plan().actions[0]
        self.store.claim(task.id, "other", expected_revision=task.revision)
        with pilot():
            with self.assertRaises(Blocked):
                dispatcher._claim_and_start(action)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.journal().load().intents, ())

    def test_second_tick_does_not_start_twice(self):
        self.make_ready()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            dispatcher.tick(apply=True)
            second = dispatcher.tick(apply=True)
        self.assertEqual(len(adapter.starts), 1)
        self.assertEqual([a.kind for a in second.plan.actions], ["observe"])
        self.assertEqual(
            [(r.outcome, r.action) for r in second.results],
            [("noted", "observe")],
        )

    def test_ambiguous_start_is_not_retried(self):
        self.make_ready()
        adapter = FakeAdapter(
            start_error=dispatch.t3.SlpError(
                "ambiguous", "start timed out", dispatch.t3.EXIT_AMBIGUOUS
            )
        )
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(apply=True)
            with self.assertRaises(ReconcileRequired):
                dispatcher.tick(apply=True)
        self.assertEqual(report.results[0].outcome, "blocked")
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")
        self.assertEqual(
            [a.state for a in self.store.assignments("DEMO-1")], ["pending"]
        )
        self.assertEqual(len(adapter.starts), 1)

    def test_duplicate_start_marks_the_assignment_unknown(self):
        self.make_ready()
        adapter = FakeAdapter(
            start_error=dispatch.t3.SlpError(
                "duplicate_live", "thread already exists", dispatch.t3.EXIT_DUPLICATE
            )
        )
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(apply=True)
        self.assertEqual(report.results[0].reason, "duplicate_live")
        self.assertEqual(
            [a.state for a in self.store.assignments("DEMO-1")], ["unknown"]
        )
        self.assertEqual(self.journal().load().intents[-1]["state"], "failed")

    def test_unconfirmed_start_leaves_an_ambiguous_intent(self):
        self.make_ready()
        adapter = FakeAdapter(
            start_payload={
                "mode": "execute",
                "threadId": "thread-1",
                "latestRunId": None,
            }
        )
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(apply=True)
        self.assertEqual(report.results[0].outcome, "blocked")
        self.assertEqual(report.results[0].reason, "unconfirmed_start")
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")
        self.assertEqual(self.store.get("DEMO-1").thread_id, None)

    def test_adapter_cannot_return_another_project(self):
        self.make_ready()
        adapter = FakeAdapter(
            start_payload={
                "mode": "execute",
                "threadId": "thread-1",
                "latestRunId": "run-1",
                "project": "/tmp/elsewhere",
            }
        )
        with pilot():
            report = self.dispatcher(adapter).tick(apply=True)
        self.assertEqual(report.results[0].outcome, "blocked")
        self.assertEqual(report.results[0].reason, "unconfirmed_start")
        self.assertEqual(self.store.get("DEMO-1").thread_id, None)

    def test_provider_and_model_gate_is_pi_default_only(self):
        assignment = dispatch.t3.Assignment(
            project=REPO_ROOT,
            task="DEMO-1",
            revision=1,
            attempt=1,
            scope="core",
            goal="do the work",
        )
        base = ["t3", "thread", "start", "--local", "--provider", "pi", "--model", "default"]
        with mock.patch.object(dispatch.t3, "start_argv", return_value=base):
            Dispatcher._require_pi(assignment)
        with mock.patch.object(
            dispatch.t3,
            "start_argv",
            return_value=[*base[:-1], "other-model"],
        ):
            with self.assertRaises(Blocked):
                Dispatcher._require_pi(assignment)
        with mock.patch.object(
            dispatch.t3,
            "start_argv",
            return_value=["t3", "thread", "start", "--local", "--provider", "other", "--model", "default"],
        ):
            with self.assertRaises(Blocked):
                Dispatcher._require_pi(assignment)
        with mock.patch.object(
            dispatch.t3,
            "start_argv",
            return_value=["t3", "thread", "start", "--provider", "pi", "--model", "default"],
        ):
            with self.assertRaises(Blocked):
                Dispatcher._require_pi(assignment)

    def test_max_actions_bounds_one_tick(self):
        self.make_ready("DEMO-1", scope="a")
        self.make_ready("DEMO-2", scope="b")
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter, max_actions=1)
        with pilot():
            report = dispatcher.tick(apply=True)
        self.assertEqual(len(adapter.starts), 1)
        self.assertEqual(sum(1 for r in report.results if r.outcome == "started"), 1)
        states = sorted(
            (self.store.get("DEMO-1").state, self.store.get("DEMO-2").state)
        )
        self.assertEqual(states, ["IMPLEMENTING", "READY"])

    def test_claim_revision_guard_is_documented_in_store(self):
        task = self.make_ready()
        with self.assertRaises(TypeError):
            self.store.claim(task.id, "dispatcher")  # expected_revision is required
        self.assertEqual(self.store.get(task.id).state, "READY")


class RetryTests(DispatchCase):
    def test_retry_is_deferred_and_budget_persisted_before_start(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            report = dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
        self.assertEqual(report.results[0].outcome, "deferred")
        self.assertEqual(adapter.starts, [])
        ledger = self.journal().load().ledger(PROJECT, "DEMO-1")
        self.assertEqual(ledger.retries_used, 1)
        self.assertEqual(self.journal().load().active()[0]["state"], "deferred")

    def test_retry_waits_for_its_backoff(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(1)
            early = dispatcher.tick(apply=True)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(early.results[0].reason, "retry_deferred")
        self.assertEqual(self.journal().load().active()[0]["state"], "deferred")

    def test_retry_starts_once_after_backoff(self):
        task = self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            report = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.failed_observation()},
            )
        self.assertEqual([r.outcome for r in report.results], ["started"])
        self.assertEqual(len(adapter.starts), 1)
        updated = self.store.get(task.id)
        self.assertEqual(updated.attempt, 2)
        self.assertEqual(
            (updated.thread_id, updated.latest_run_id),
            (
                f"thread-r{updated.revision}a{updated.attempt}",
                f"run-r{updated.revision}a{updated.attempt}",
            ),
        )
        self.assertEqual(self.journal().load().active(), ())

    def test_two_retries_then_escalation_never_a_third_start(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.failed_observation()},
            )
            first = self.store.get("DEMO-1")
            second_obs = self.failed_observation(run=first.latest_run_id)
            dispatcher.tick(apply=True, observations={"DEMO-1": second_obs})
            clock.advance(241)
            dispatcher.tick(apply=True, observations={"DEMO-1": second_obs})
            third = self.store.get("DEMO-1")
            third_obs = self.failed_observation(run=third.latest_run_id)
            report = dispatcher.tick(apply=True, observations={"DEMO-1": third_obs})
        self.assertEqual(len(adapter.starts), 2)
        self.assertEqual(report.results[0].outcome, "noted")
        self.assertEqual(report.results[0].reason, "retries_exhausted")
        ledger = self.journal().load().ledger(PROJECT, "DEMO-1")
        self.assertEqual(ledger.retries_used, 2)
        self.assertEqual(len(ledger.retried_runs), 2)
        self.assertEqual(self.journal().load().active(), ())

    def test_sensitive_failure_never_starts(self):
        self.make_inflight()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(
                apply=True,
                observations={
                    "DEMO-1": self.failed_observation(sensitive=True)
                },
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "sensitive_task")
        self.assertEqual(self.journal().load().ledger(PROJECT, "DEMO-1"), None)

    def test_unknown_launch_never_starts(self):
        self.make_claimed()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.observation(launch="pending")},
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "unknown_launch")

    def test_completed_run_is_a_handoff_not_a_retry(self):
        self.make_inflight()
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.observation(status="completed")},
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].outcome, "noted")
        self.assertEqual(report.results[0].action, "handoff")

    def test_retry_with_changed_run_escalates_instead_of_starting(self):
        task = self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            # Simulate an operator starting a different run in the meantime.
            current = self.store.get(task.id)
            assignment = self.store.prepare_assignment(
                task.id, expected_revision=current.revision, actor="worker"
            )
            self.store.bind_run(
                task.id,
                revision=assignment.revision,
                attempt=assignment.attempt,
                thread_id="thread-9",
                latest_run_id="run-9",
                actor="worker",
            )
            clock.advance(61)
            report = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.failed_observation(run="run-9")},
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "retry_identity_changed")
        self.assertEqual(self.journal().load().intents[-1]["state"], "escalated")

    def test_retry_requires_a_fresh_failed_observation(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            report = dispatcher.tick(apply=True)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "retry_unobserved")
        self.assertEqual(self.journal().load().active()[0]["state"], "deferred")

    def test_retry_does_not_start_a_recovered_run(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            report = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.observation(status="completed")},
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "retry_not_failed")
        self.assertEqual(self.journal().load().intents[-1]["state"], "escalated")

    def test_retry_does_not_start_an_unconfirmed_failure(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            unconfirmed = self.observation(
                status="failed",
                failure=recovery.Failure(
                    "maybe", "transient", False, run_id="run-1"
                ),
            )
            report = dispatcher.tick(
                apply=True, observations={"DEMO-1": unconfirmed}
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "retry_not_confirmed")
        self.assertEqual(self.journal().load().intents[-1]["state"], "escalated")

    def test_retry_does_not_start_a_now_sensitive_task(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            report = dispatcher.tick(
                apply=True,
                observations={
                    "DEMO-1": self.failed_observation(sensitive=True)
                },
            )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(report.results[0].reason, "sensitive_task")

    def test_lowered_retry_budget_is_honoured(self):
        self.make_inflight()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(
            adapter, clock=clock, policy=recovery.Policy(max_retries=1)
        )
        with pilot():
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.failed_observation()},
            )
            first = self.store.get("DEMO-1")
            report = dispatcher.tick(
                apply=True,
                observations={
                    "DEMO-1": self.failed_observation(run=first.latest_run_id)
                },
            )
        self.assertEqual(len(adapter.starts), 1)
        self.assertEqual(report.results[0].reason, "retries_exhausted")


class ReconcileTests(DispatchCase):
    def _pending_intent(self, *, state="prepared", action="claim"):
        task = self.make_claimed()
        assignment = self.store.prepare_assignment(
            task.id, expected_revision=task.revision, actor="worker"
        )
        journal = self.journal()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action=action,
            state="claiming" if action == "claim" else "deferred",
            at=T0,
            not_before=T0 + timedelta(seconds=60) if action == "retry" else None,
            thread_id=None,
            latest_run_id=None,
        )
        values = {
            "request_sha256": "a" * 64,
            "assignment_revision": assignment.revision,
            "assignment_attempt": assignment.attempt,
        }
        if state != "claiming":
            entry = journal.update_intent(
                entry["key"], state="prepared", at=T0, **values
            )
        if state in ("starting", "started"):
            entry = journal.update_intent(entry["key"], state="starting", at=T0)
        if state == "started":
            entry = journal.update_intent(
                entry["key"],
                state="started",
                at=T0,
                thread_id="thread-9",
                latest_run_id="run-9",
            )
        if state == "ambiguous":
            entry = journal.update_intent(
                entry["key"], state="ambiguous", at=T0, reason="timeout"
            )
        return task, assignment, journal, entry

    def test_dry_run_reconcile_has_no_side_effects(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(reconcile_payload={"result": "found",
                                                 "threadId": "thread-9",
                                                 "latestRunId": "run-9"})
        report = self.dispatcher(adapter).reconcile()
        self.assertFalse(report.applied)
        self.assertEqual(adapter.reconciles, [])
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["pending"]
        )
        self.assertEqual(self.store.get(task.id).thread_id, None)

    def test_verify_is_read_only(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(reconcile_payload={"result": "found",
                                                 "threadId": "thread-9",
                                                 "latestRunId": "run-9"})
        report = self.dispatcher(adapter).reconcile(verify=True)
        self.assertEqual([(f.action, f.reason) for f in report.findings],
                         [("bind", "reconcile_found")])
        self.assertEqual([a.state for a in self.store.assignments(task.id)], ["pending"])
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")

    def test_deferred_retry_is_not_confused_by_the_old_confirmed_run(self):
        task = self.make_inflight()
        journal = self.journal()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="retry",
            state="deferred",
            at=T0,
            not_before=T0 + timedelta(seconds=60),
            thread_id=task.thread_id,
            latest_run_id=task.latest_run_id,
            reason="transient_failure",
        )
        report = self.dispatcher(FakeAdapter()).reconcile()
        self.assertEqual([(f.action, f.reason) for f in report.findings],
                         [("noted", "retry_deferred")])
        self.assertEqual(self.journal().load().active()[0]["state"], "deferred")

    def test_started_intent_with_foreign_binding_escalates(self):
        task = self.make_inflight()
        journal = self.journal()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        entry = journal.update_intent(
            entry["key"],
            state="prepared",
            at=T0,
            request_sha256="a" * 64,
            assignment_revision=task.revision,
            assignment_attempt=task.attempt,
        )
        entry = journal.update_intent(entry["key"], state="starting", at=T0)
        transcript = journal.update_intent(
            entry["key"],
            state="started",
            at=T0,
            thread_id="thread-foreign",
            latest_run_id="run-foreign",
        )
        dispatcher = self.dispatcher(FakeAdapter())
        report = dispatcher.reconcile()
        self.assertEqual(report.findings[0].reason, "binding_mismatch")
        with pilot():
            dispatcher.reconcile(apply=True)
        self.assertEqual(self.journal().load().intents[-1]["state"], "escalated")

    def test_started_intent_without_binding_is_bound(self):
        task, assignment, journal, entry = self._pending_intent(state="started")
        adapter = FakeAdapter()
        dispatcher = self.dispatcher(adapter)
        with pilot():
            report = dispatcher.reconcile(apply=True)
        self.assertEqual([(f.action, f.reason) for f in report.findings],
                         [("bound", "start_confirmed")])
        self.assertEqual(self.store.get(task.id).thread_id, "thread-9")
        self.assertEqual(self.store.get(task.id).latest_run_id, "run-9")
        self.assertEqual(self.journal().load().active(), ())
        self.assertEqual(adapter.starts, [])
        self.assertEqual(adapter.reconciles, [])

    def test_ambiguous_pending_intent_found_is_bound(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(
            reconcile_payload={
                "result": "found",
                "threadId": "thread-9",
                "latestRunId": "run-9",
            }
        )
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "reconcile_found")
        self.assertEqual(self.store.get(task.id).thread_id, "thread-9")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["confirmed"]
        )
        self.assertEqual(self.journal().load().active(), ())
        self.assertEqual(adapter.starts, [])

    def test_ambiguous_pending_intent_absent_is_failed(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(reconcile_payload={"result": "absent"})
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "reconcile_absent")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["failed"]
        )
        self.assertEqual(self.journal().load().active(), ())
        self.assertEqual(self.store.get(task.id).state, "IMPLEMENTING")
        self.assertEqual(adapter.starts, [])

    def test_ambiguous_reconcile_stays_unknown(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(reconcile_payload={"result": "ambiguous"})
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "ambiguous_reconcile")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["unknown"]
        )
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")
        self.assertEqual(adapter.starts, [])

    def test_prepared_without_a_transport_journal_is_marked_unknown(self):
        task, assignment, journal, entry = self._pending_intent(state="prepared")
        adapter = FakeAdapter(
            reconcile_payload=dispatch.t3.SlpError(
                "missing", "no pending assignment to reconcile"
            )
        )
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "reconcile_unverified")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["unknown"]
        )
        self.assertEqual(self.journal().load().active()[0]["state"], "ambiguous")
        self.assertEqual(adapter.starts, [])

    def test_unclaimed_pending_assignment_is_never_bound(self):
        task = self.make_claimed()
        # An assignment prepared by another flow, with no dispatch intent.
        self.store.prepare_assignment(
            task.id, expected_revision=task.revision, actor="other", note="manual"
        )
        journal = self.journal()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        adapter = FakeAdapter(
            reconcile_payload={
                "result": "found",
                "threadId": "thread-9",
                "latestRunId": "run-9",
            }
        )
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "unclaimed_assignment")
        self.assertEqual(self.store.get(task.id).thread_id, None)
        self.assertEqual(adapter.reconciles, [])
        self.assertEqual(journal.load().intents[-1]["state"], "escalated")

    def test_claiming_without_assignment_escalates(self):
        task = self.make_claimed()
        journal = self.journal()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        adapter = FakeAdapter()
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "claimed_without_assignment")
        self.assertEqual(self.journal().load().intents[-1]["state"], "escalated")
        self.assertEqual(self.store.get(task.id).state, "IMPLEMENTING")
        self.assertEqual(adapter.starts, [])

    def test_already_bound_run_is_resolved(self):
        task = self.make_inflight()
        journal = self.journal()
        entry = journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        entry = journal.update_intent(
            entry["key"],
            state="prepared",
            at=T0,
            request_sha256="a" * 64,
            assignment_revision=task.revision,
            assignment_attempt=task.attempt,
        )
        entry = journal.update_intent(entry["key"], state="starting", at=T0)
        entry = journal.update_intent(
            entry["key"],
            state="started",
            at=T0,
            thread_id="thread-1",
            latest_run_id="run-1",
        )
        with pilot():
            report = self.dispatcher(FakeAdapter()).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "already_bound")
        self.assertEqual(self.journal().load().active(), ())

    def test_orphan_assignment_is_marked_unknown(self):
        task = self.make_claimed()
        self.store.prepare_assignment(
            task.id, expected_revision=task.revision, actor="worker"
        )
        adapter = FakeAdapter()
        with pilot():
            report = self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(report.findings[0].reason, "orphan_assignment")
        self.assertEqual(
            [a.state for a in self.store.assignments(task.id)], ["unknown"]
        )
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.journal().load().intents, ())

    def test_reconcile_requires_opt_in_for_apply(self):
        self._pending_intent(state="ambiguous")
        with pilot(False):
            with self.assertRaises(OptInRequired):
                self.dispatcher(FakeAdapter()).reconcile(apply=True)

    def test_reconcile_never_claims_or_starts_ready_work(self):
        self.make_ready("DEMO-2", scope="other")
        adapter = FakeAdapter()
        with pilot():
            self.dispatcher(adapter).reconcile(apply=True)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.store.get("DEMO-2").state, "READY")

    def test_reconcile_is_idempotent_after_apply(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        adapter = FakeAdapter(
            reconcile_payload={
                "result": "found",
                "threadId": "thread-9",
                "latestRunId": "run-9",
            }
        )
        dispatcher = self.dispatcher(adapter)
        with pilot():
            dispatcher.reconcile(apply=True)
            again = dispatcher.reconcile(apply=True)
        self.assertEqual(again.findings, ())

    def test_corrupt_intent_identity_escalates(self):
        task, assignment, journal, entry = self._pending_intent(state="ambiguous")
        # An intent whose task moved to another project must never bind.
        self.store.create_task(
            "DEMO-9", project="demo", goal="foreign", scope="foreign", checks=("unit",)
        )
        payload = json.loads(journal.path.read_text(encoding="utf-8"))
        payload["intents"][-1]["project"] = "demo"
        journal.path.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(InvalidJournal):
            self.dispatcher(FakeAdapter()).reconcile()


class ReviewTests(DispatchCase):
    def _bundle(self):
        task = self.make_reviewing()
        core = self.store.snapshot(task.id)["task"]
        identity = {
            "project": core["project"],
            "id": core["id"],
            "revision": core["revision"],
            "attempt": core["attempt"],
            "thread_id": core["thread_id"],
            "latest_run_id": core["latest_run_id"],
            "build": core["build"],
        }
        review = {
            **identity,
            "v": 2,
            "reviewer": "reviewer",
            "verdict": "pass",
            "evidence": "proofs/review.txt",
        }
        return task, identity, review

    def test_acceptance_is_recommended_but_never_applied(self):
        task, identity, review = self._bundle()
        dispatcher = self.dispatcher()
        report = dispatcher.review(
            task.id, observed=identity, review=review, writers=("dispatcher",)
        )
        self.assertTrue(report.accepted, report.reasons)
        self.assertEqual(report.recommended_state, "ACCEPTED")
        self.assertNotEqual(report.recommended_state, "DONE")
        self.assertEqual(self.store.get(task.id).state, "REVIEWING")

    def test_self_review_is_rejected(self):
        task, identity, review = self._bundle()
        report = self.dispatcher().review(
            task.id,
            observed=identity,
            review=review,
            writers=("worker", "reviewer"),
        )
        self.assertFalse(report.accepted)
        self.assertIn("self_review", {reason.code for reason in report.reasons})
        self.assertEqual(self.store.get(task.id).state, "REVIEWING")

    def test_stale_observation_is_rejected(self):
        task, identity, review = self._bundle()
        stale = {**identity, "revision": identity["revision"] - 1}
        report = self.dispatcher().review(
            task.id, observed=stale, review=review, writers=("worker",)
        )
        self.assertFalse(report.accepted)
        self.assertEqual(self.store.get(task.id).state, "REVIEWING")

    def test_missing_evidence_root_is_blocked(self):
        task, identity, review = self._bundle()
        dispatcher = Dispatcher(
            self.store,
            owner="dispatcher",
            state_dir=self.journal_dir,
            adapter=FakeAdapter(),
            project_paths={PROJECT: REPO_ROOT},
        )
        with self.assertRaises(Blocked):
            dispatcher.review(
                task.id, observed=identity, review=review, writers=("worker",)
            )

    def test_unbound_task_cannot_be_reviewed(self):
        self.make_claimed()
        with self.assertRaises(Blocked):
            self.dispatcher().review(
                "DEMO-1", observed={}, review=None, writers=()
            )


class GateAndPurityTests(DispatchCase):
    def test_source_has_no_second_launcher_or_acceptance_path(self):
        source = MODULE.read_text(encoding="utf-8")
        for token in (
            "sqlite3",
            "subprocess",
            "socket",
            "urllib",
            "requests",
            "Popen",
            "os.system",
            ".accept(",
            ".finish_local(",
            ".release(",
            "thread send",
        ):
            with self.subTest(token=token):
                self.assertNotIn(token, source)

    def test_module_uses_the_v1_identity_and_never_done(self):
        source = MODULE.read_text(encoding="utf-8")
        self.assertIn("recovery", source)
        self.assertIn("scheduler", source)
        self.assertIn("acceptance", source)
        self.assertIn("t3", source)
        self.assertNotIn("recommended_state = \"DONE\"", source)

    def test_no_journal_is_created_by_plan(self):
        self.make_ready()
        self.dispatcher().plan()
        self.assertFalse(self.journal_dir.exists())

    def test_tick_apply_with_blocking_intent_requires_reconcile(self):
        task = self.make_ready()
        journal = self.journal()
        journal.record_intent(
            project=task.project,
            task_id=task.id,
            revision=task.revision,
            attempt=task.attempt,
            action="claim",
            state="claiming",
            at=T0,
        )
        adapter = FakeAdapter()
        with pilot():
            with self.assertRaises(ReconcileRequired):
                self.dispatcher(adapter).tick(apply=True)
        self.assertEqual(adapter.starts, [])
        self.assertEqual(self.store.get(task.id).state, "READY")

    def test_execute_requires_an_owner(self):
        with self.assertRaises(Blocked):
            Dispatcher(
                self.store,
                owner="",
                state_dir=self.journal_dir,
                adapter=FakeAdapter(),
                project_paths={PROJECT: REPO_ROOT},
            )

    def test_default_adapter_is_the_pi_pinned_t3_adapter(self):
        adapter = dispatch.T3Adapter()
        self.assertEqual(adapter.provider, "pi")

    def test_project_resolution_rejects_unmapped_and_outside(self):
        self.make_ready()
        dispatcher = self.dispatcher()
        self.assertEqual(dispatcher._resolve_project(PROJECT), REPO_ROOT)
        with self.assertRaises(ProjectRejected):
            dispatcher._resolve_project("unknown")
        outside = self.root / "outside"
        outside.mkdir()
        with self.assertRaises(ProjectRejected):
            Dispatcher(
                self.store,
                owner="dispatcher",
                state_dir=self.journal_dir,
                adapter=FakeAdapter(),
                project_paths={PROJECT: outside},
            )._resolve_project(PROJECT)

    def test_store_is_not_mutated_by_a_dry_run_tick(self):
        task = self.make_ready()
        before = self.store.snapshot(task.id)
        events = len(self.store.history(task.id))
        with pilot():
            self.dispatcher().tick(apply=False)
        self.assertEqual(self.store.snapshot(task.id), before)
        self.assertEqual(len(self.store.history(task.id)), events)


class EndToEndTests(DispatchCase):
    def test_claim_retry_completion_and_advisory_acceptance(self):
        (self.root / "proofs").mkdir(exist_ok=True)
        (self.root / "proofs" / "unit.txt").write_text("ok\n", encoding="utf-8")
        (self.root / "proofs" / "review.txt").write_text("reviewed\n", encoding="utf-8")
        self.make_ready()
        adapter = FakeAdapter()
        clock = Clock()
        dispatcher = self.dispatcher(adapter, clock=clock)
        with pilot():
            first = dispatcher.tick(apply=True)
            self.assertEqual(first.results[0].outcome, "started")
            dispatcher.tick(
                apply=True, observations={"DEMO-1": self.failed_observation()}
            )
            clock.advance(61)
            second = dispatcher.tick(
                apply=True,
                observations={"DEMO-1": self.failed_observation()},
            )
            self.assertEqual(second.results[0].outcome, "started")
            completed = self.observation(status="completed")
            third = dispatcher.tick(
                apply=True, observations={"DEMO-1": completed}
            )
        self.assertEqual(third.results[0].action, "handoff")
        self.assertEqual(len(adapter.starts), 2)
        task = self.store.get("DEMO-1")
        self.assertEqual(task.attempt, 2)
        task = self.store.set_build(
            task.id, "b1", expected_revision=task.revision, actor="dispatcher"
        )
        task = self.store.record_check(
            task.id,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=task.revision,
            actor="dispatcher",
        )
        task = self.store.submit_review(
            task.id, expected_revision=task.revision, actor="dispatcher"
        )
        core = self.store.snapshot(task.id)["task"]
        identity = {
            "project": core["project"],
            "id": core["id"],
            "revision": core["revision"],
            "attempt": core["attempt"],
            "thread_id": core["thread_id"],
            "latest_run_id": core["latest_run_id"],
            "build": core["build"],
        }
        review = {
            **identity,
            "v": 2,
            "reviewer": "reviewer",
            "verdict": "pass",
            "evidence": "proofs/review.txt",
        }
        report = dispatcher.review(
            task.id, observed=identity, review=review, writers=("dispatcher",)
        )
        self.assertTrue(report.accepted, report.reasons)
        self.assertEqual(report.recommended_state, "ACCEPTED")
        self.assertEqual(self.store.get(task.id).state, "REVIEWING")
        self.assertEqual(len(adapter.starts), 2)


class CliTests(DispatchCase):
    def _args(self, *extra):
        return [
            *extra,
            "--store",
            str(self.store.path),
            "--project-path",
            f"{PROJECT}={REPO_ROOT}",
            "--state-dir",
            str(self.journal_dir),
            "--json",
        ]

    def test_plan_cli_is_read_only_and_json(self):
        task = self.make_ready()
        before = self.store.snapshot(task.id)
        rc = dispatch.main(["plan", *self._args()])
        self.assertEqual(rc, EXIT_OK)
        self.assertEqual(self.store.snapshot(task.id), before)
        self.assertFalse(self.journal_dir.exists())

    def test_run_cli_defaults_to_dry_run(self):
        task = self.make_ready()
        with pilot():
            rc = dispatch.main(
                ["run", "--owner", "dispatcher", *self._args()]
            )
        self.assertEqual(rc, EXIT_OK)
        self.assertEqual(self.store.get(task.id).state, "READY")
        self.assertFalse(self.journal_dir.exists())

    def test_run_cli_requires_opt_in(self):
        self.make_ready()
        with pilot(False):
            rc = dispatch.main(
                ["run", "--owner", "dispatcher", "--execute", *self._args()]
            )
        self.assertEqual(rc, EXIT_OPT_IN)
        self.assertEqual(self.store.get("DEMO-1").state, "READY")

    def test_reconcile_cli_is_a_dry_run(self):
        rc = dispatch.main(["reconcile", "--owner", "dispatcher", *self._args()])
        self.assertEqual(rc, EXIT_OK)
        self.assertFalse(self.journal_dir.exists())

    def test_reconcile_cli_execute_requires_opt_in(self):
        with pilot(False):
            rc = dispatch.main(
                [
                    "reconcile",
                    "--owner",
                    "dispatcher",
                    "--execute",
                    *self._args(),
                ]
            )
        self.assertEqual(rc, EXIT_OPT_IN)

    def test_missing_store_is_blocked(self):
        missing = self.root / "missing.sqlite3"
        rc = dispatch.main(
            [
                "plan",
                "--store",
                str(missing),
                "--state-dir",
                str(self.journal_dir),
                "--json",
            ]
        )
        self.assertEqual(rc, EXIT_BLOCKED)
        self.assertFalse(missing.exists())

    def test_bad_project_path_argument_exits_two(self):
        rc = dispatch.main(
            [
                "plan",
                "--store",
                str(self.store.path),
                "--project-path",
                "not-a-mapping",
            ]
        )
        self.assertEqual(rc, 2)


if __name__ == "__main__":
    unittest.main()
