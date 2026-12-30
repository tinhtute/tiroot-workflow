#!/usr/bin/env python3
"""Tests for slp/integration.py. Stdlib only, isolated temp store and journal.

No live T3 call, no dispatch, no send: the adapter's list/show are replaced by
an in-process fake runner that only records argv and returns JSON.
"""

import datetime as dt
import hashlib
import json
import re
import tempfile
import unittest
from pathlib import Path

from slp import integration, t3
from slp.store import (
    Conflict,
    DuplicateAssignment,
    GateFailure,
    InvalidInput,
    StaleRevision,
    Store,
)

TASK = "DEMO-1"
THREAD = "mcp:11111111-2222-3333-4444-555555555555"
RUN = "run:thread:mcp%3A11111111-2222-3333-4444-555555555555:ordinal:1"
PROJECT_ID = "proj-1"
BUILD = "build-1"
MODULE = Path(__file__).resolve().parents[1] / "slp" / "integration.py"


def iso(offset=0.0):
    value = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=offset)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class IntegrationCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.project = self.root / "tiroot-workflow"
        (self.project / "proofs").mkdir(parents=True)
        for name in ("ack.txt", "tests.txt", "fix.txt"):
            (self.project / "proofs" / name).write_text("ok", encoding="utf-8")
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.project)
        self.addCleanup(self.store.close)
        self.journal = t3.Journal(self.root / "journal")
        self.allowed = (self.project,)

    # -- fixtures ----------------------------------------------------------

    def claimed(self, *, owner="pi", checks=("ack", "tests")):
        task = self.store.create_task(
            TASK,
            project="tiroot-workflow",
            goal="Verify T3 integration",
            scope="demo",
            checks=checks,
        )
        task = self.store.plan(TASK, expected_revision=task.revision, actor="lead")
        task = self.store.mark_ready(
            TASK, expected_revision=task.revision, actor="lead"
        )
        return self.store.claim(TASK, owner, expected_revision=task.revision)

    def prepared(self, *, owner="pi", checks=("ack", "tests")):
        self.claimed(owner=owner, checks=checks)
        assignment, request = integration.prepare_run(
            self.store,
            TASK,
            actor=owner,
            project=self.project,
            allowed_projects=self.allowed,
        )
        self.journal.add_pending(request)
        self.assignment = assignment
        self.request = request
        return assignment, request

    def bound(self, *, owner="pi", checks=("ack", "tests"), build=BUILD):
        assignment, request = self.prepared(owner=owner, checks=checks)
        self.store.bind_run(
            TASK,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=THREAD,
            latest_run_id=RUN,
            actor=owner,
        )
        self.store.set_build(
            TASK, build, expected_revision=self.store.get(TASK).revision, actor=owner
        )
        self.store.start_verification(
            TASK, expected_revision=self.store.get(TASK).revision, actor=owner
        )
        self.journal.update(
            request.key(), state="started", threadId=THREAD, latestRunId=RUN
        )
        self.owner = owner
        return assignment, request

    def thread(self, **overrides):
        row = {
            "threadId": THREAD,
            "projectId": PROJECT_ID,
            "title": f"SLP/1 {TASK} r1 a1",
            "status": "completed",
            "latestRunId": RUN,
            "waitingForInput": False,
            "settled": False,
            "createdAt": iso(10),
            "updatedAt": iso(0),
        }
        row.update(overrides)
        return row

    def show(self, thread=None, messages="default"):
        if messages == "default":
            messages = [
                {"role": "user", "text": self.request.message(), "runId": RUN}
            ]
        return {"thread": thread or self.thread(), "messages": messages, "error": None}

    def entry(self):
        return self.journal.find(self.request.key())

    def observed(self, **overrides):
        kwargs = {
            "project": self.project,
            "thread": self.show(),
            "listed": self.thread(),
            "project_id": PROJECT_ID,
            "entry": self.entry(),
            "allowed_projects": self.allowed,
        }
        kwargs.update(overrides)
        return kwargs

    def finding(self, finding_id, verdict="pass", evidence="proofs/ack.txt",
                owner="pi"):
        return {
            "id": finding_id,
            "verdict": verdict,
            "evidence": evidence,
            "owner": owner,
            "next": "continue",
        }

    def reply(self, findings=None, **overrides):
        payload = {
            "v": 1,
            "kind": "result",
            "task": TASK,
            "revision": self.assignment.revision,
            "attempt": self.assignment.attempt,
            "build": BUILD,
            "findings": findings
            if findings is not None
            else [self.finding("ack"), self.finding("tests")],
        }
        payload.update(overrides)
        return payload

    def apply(self, payload=None, **kwargs):
        options = self.observed()
        options.update(kwargs.pop("observe", {}))
        return integration.apply_reply(
            self.store,
            TASK,
            payload if payload is not None else self.reply(),
            actor=kwargs.pop("actor", self.owner),
            **options,
            **kwargs,
        )

    def record(self, finding_id, verdict="blocker", actor="qa"):
        return self.store.record_finding(
            TASK,
            finding_id,
            verdict=verdict,
            evidence="proofs/fix.txt",
            expected_revision=self.store.get(TASK).revision,
            actor=actor,
            owner="pi",
            next_step="fix it",
        )

    def accept(self, actor="reviewer"):
        return self.store.accept(
            TASK, by=actor, expected_revision=self.store.get(TASK).revision
        )


class PrepareBindTest(IntegrationCase):
    def test_prepare_persists_pending_without_starting_anything(self):
        self.claimed()
        assignment, request = integration.prepare_run(
            self.store,
            TASK,
            actor="pi",
            project=self.project,
            constraints=["no edits"],
            allowed_projects=self.allowed,
        )
        task = self.store.get(TASK)
        self.assertEqual(assignment.state, "pending")
        self.assertEqual((assignment.revision, assignment.attempt),
                         (task.revision, task.attempt))
        self.assertIsNone(task.thread_id)
        self.assertIsNone(task.latest_run_id)
        self.assertIsNone(assignment.thread_id)
        body = json.loads(request.message())
        self.assertEqual(body["task"], TASK)
        self.assertEqual(body["revision"], assignment.revision)
        self.assertEqual(body["attempt"], assignment.attempt)
        self.assertEqual(body["checks"], ["ack", "tests"])
        self.assertEqual(body["constraints"], ["no edits"])
        self.assertEqual(self.journal.load(), [])

    def test_prepare_rejects_scalar_constraints_before_state(self):
        self.claimed()
        with self.assertRaises(InvalidInput):
            integration.prepare_run(
                self.store,
                TASK,
                actor="pi",
                project=self.project,
                constraints="no edits",
                allowed_projects=self.allowed,
            )
        self.assertEqual(self.store.assignments(TASK), [])

    def test_prepare_refuses_a_second_pending_assignment(self):
        self.prepared()
        with self.assertRaises(DuplicateAssignment):
            integration.prepare_run(
                self.store,
                TASK,
                actor="pi",
                project=self.project,
                allowed_projects=self.allowed,
            )

    def test_prepare_rejects_project_outside_allowlist_before_state(self):
        self.claimed()
        with self.assertRaises(t3.SlpError) as ctx:
            integration.prepare_run(
                self.store,
                TASK,
                actor="pi",
                project=self.root,
                allowed_projects=self.allowed,
            )
        self.assertEqual(ctx.exception.kind, "project_rejected")
        self.assertEqual(self.store.assignments(TASK), [])
        self.assertEqual(self.store.get(TASK).state, "IMPLEMENTING")

    def test_bind_confirmed_binds_exact_thread_and_run(self):
        assignment, request = self.prepared()
        task = integration.bind_confirmed(
            self.store,
            TASK,
            project=self.project,
            project_id=PROJECT_ID,
            thread=self.show(),
            revision=assignment.revision,
            attempt=assignment.attempt,
            actor="pi",
            allowed_projects=self.allowed,
        )
        self.assertEqual((task.thread_id, task.latest_run_id), (THREAD, RUN))
        confirmed = self.store.assignments(TASK)[0]
        self.assertEqual(confirmed.state, "confirmed")
        self.assertEqual((confirmed.thread_id, confirmed.latest_run_id),
                         (THREAD, RUN))

    def test_bind_uses_the_prepared_constraints_for_the_request_message(self):
        self.claimed()
        assignment, request = integration.prepare_run(
            self.store,
            TASK,
            actor="pi",
            project=self.project,
            constraints=["no edits"],
            allowed_projects=self.allowed,
        )
        self.assignment, self.request = assignment, request
        base = dict(
            project=self.project,
            project_id=PROJECT_ID,
            run=RUN,
            thread=self.show(),
            revision=assignment.revision,
            attempt=assignment.attempt,
            actor="pi",
            allowed_projects=self.allowed,
        )
        with self.assertRaises(integration.ProofRejected):
            integration.bind_confirmed(self.store, TASK, **base)
        task = integration.bind_confirmed(
            self.store, TASK, constraints=["no edits"], **base
        )
        self.assertEqual(task.thread_id, THREAD)

    def test_bind_rejects_wrong_project_run_and_message(self):
        assignment, request = self.prepared()
        base = dict(
            project=self.project,
            project_id=PROJECT_ID,
            run=RUN,
            revision=assignment.revision,
            attempt=assignment.attempt,
            actor="pi",
            allowed_projects=self.allowed,
        )
        for bad in (
            dict(thread=self.show(thread=self.thread(projectId="other"))),
            dict(thread=self.show(thread=self.thread(latestRunId="run:other"))),
            dict(thread=self.show(messages=[
                {"role": "user", "text": "prepared by someone else", "runId": RUN}
            ])),
        ):
            with self.assertRaises(integration.ProofRejected):
                integration.bind_confirmed(self.store, TASK, **base, **bad)
        self.assertEqual(self.store.assignments(TASK)[0].state, "pending")
        self.assertIsNone(self.store.get(TASK).thread_id)

    def test_bind_rejects_stale_revision_and_missing_pending(self):
        assignment, request = self.prepared()
        with self.assertRaises(StaleRevision):
            integration.bind_confirmed(
                self.store,
                TASK,
                project=self.project,
                thread=self.show(),
                revision=assignment.revision + 1,
                attempt=assignment.attempt,
                actor="pi",
                allowed_projects=self.allowed,
            )
        other = "DEMO-2"
        self.store.create_task(
            other, project="tiroot-workflow", goal="second", scope="other",
            checks=["ack"],
        )
        task = self.store.plan(
            other, expected_revision=self.store.get(other).revision, actor="lead"
        )
        task = self.store.mark_ready(
            other, expected_revision=task.revision, actor="lead"
        )
        task = self.store.claim(other, "pi", expected_revision=task.revision)
        with self.assertRaises(integration.ProofRejected):
            integration.bind_confirmed(
                self.store,
                other,
                project=self.project,
                thread=self.show(),
                revision=task.revision,
                attempt=task.attempt,
                actor="pi",
                allowed_projects=self.allowed,
            )

    def test_new_run_after_acceptance_bumps_attempt_and_clears_acceptance(self):
        self.bound()
        self.apply()
        accepted = self.accept()
        self.assertEqual(accepted.state, "ACCEPTED")
        assignment, request = integration.prepare_run(
            self.store,
            TASK,
            actor="pi",
            project=self.project,
            allowed_projects=self.allowed,
        )
        task = self.store.get(TASK)
        self.assertEqual(task.state, "IMPLEMENTING")
        self.assertEqual(task.attempt, 2)
        self.assertEqual(assignment.attempt, 2)
        self.assertGreater(assignment.revision, self.assignment.revision)
        self.assertIsNone(task.accepted_by)
        self.assertIsNone(task.accepted_at)


class VerifyTest(IntegrationCase):
    def test_binding_uses_the_assignment_epoch_not_the_current_revision(self):
        assignment, request = self.bound()
        binding = integration.verify_observation(
            self.store, TASK, **self.observed()
        )
        current = self.store.get(TASK)
        self.assertGreater(current.revision, assignment.revision)
        self.assertEqual(binding.revision, assignment.revision)
        self.assertEqual(binding.attempt, current.attempt)
        self.assertEqual(binding.project, str(self.project.resolve()))
        self.assertEqual(binding.project_id, PROJECT_ID)
        self.assertEqual((binding.thread, binding.run), (THREAD, RUN))
        self.assertEqual(binding.build, BUILD)
        self.assertEqual(binding.policy_run().thread, THREAD)

    def test_rejects_wrong_project_thread_run_and_list_agreement(self):
        self.bound()
        cases = [
            dict(thread=self.show(thread=self.thread(projectId="other"))),
            dict(thread=self.show(thread=self.thread(threadId="mcp:other"))),
            dict(thread=self.show(thread=self.thread(latestRunId="run:other"))),
            dict(listed=self.thread(projectId="other")),
            dict(listed=self.thread(latestRunId="run:other")),
            dict(project_id="other"),
        ]
        for case in cases:
            with self.assertRaises(integration.ProofRejected):
                integration.verify_observation(
                    self.store, TASK, **self.observed(**case)
                )

    def test_rejects_stale_journal_entries(self):
        self.bound()
        entry = self.entry()
        cases = [
            dict(entry, state="pending"),
            dict(entry, build="old-build"),
            dict(entry, threadId="mcp:other"),
            dict(entry, latestRunId="run:other"),
            dict(entry, project=str(self.root)),
            dict(entry, revision=entry["revision"] + 1),
        ]
        for case in cases:
            with self.assertRaises(integration.ProofRejected):
                integration.verify_observation(
                    self.store, TASK, **self.observed(entry=case)
                )

    def test_rejects_journal_requests_that_do_not_match_the_task(self):
        self.bound()
        base = self.entry()
        for change in (
            {"goal": "a different goal"},
            {"scope": "other"},
            {"checks": ["ack"]},
            {"task": "DEMO-2"},
            {"revision": 99},
            {"attempt": 99},
        ):
            request = dict(json.loads(base["request"]))
            request.update(change)
            text = json.dumps(request, sort_keys=True, separators=(",", ":"))
            forged = dict(
                base,
                request=text,
                request_sha256=hashlib.sha256(text.encode()).hexdigest(),
            )
            with self.assertRaises(integration.ProofRejected):
                integration.verify_observation(
                    self.store, TASK, **self.observed(entry=forged)
                )

    def test_rejects_unbound_tasks(self):
        self.claimed()
        with self.assertRaises(integration.ProofRejected):
            integration.verify_observation(
                self.store,
                TASK,
                project=self.project,
                thread=self.thread(),
                project_id=PROJECT_ID,
                allowed_projects=self.allowed,
            )

    def test_rejects_accepted_tasks(self):
        self.bound()
        self.apply()
        self.accept()
        with self.assertRaises(integration.ProofRejected):
            integration.verify_observation(
                self.store, TASK, **self.observed()
            )

    def test_rejects_a_newer_attempt(self):
        self.bound()
        self.store.handoff(
            TASK,
            to_owner="pi2",
            reason="take over",
            expected_revision=self.store.get(TASK).revision,
            actor="pi",
        )
        with self.assertRaises(integration.ProofRejected):
            integration.verify_observation(
                self.store, TASK, **self.observed()
            )


class ReplyApplyTest(IntegrationCase):
    def test_valid_reply_records_checks_and_stops_at_review(self):
        assignment, request = self.bound()
        result = self.apply()
        self.assertTrue(result["applied"])
        self.assertEqual(result["decision"], "REVIEWING")
        self.assertEqual(result["state"], "REVIEWING")
        self.assertEqual(sorted(result["recorded_checks"]), ["ack", "tests"])
        self.assertEqual(result["revision"], assignment.revision)
        self.assertEqual(result["build"], BUILD)
        self.assertTrue(result["review_only"])
        self.assertFalse(result["accepted"])
        self.assertTrue(result["acceptance_ready"])
        task = self.store.get(TASK)
        self.assertEqual(task.state, "REVIEWING")
        self.assertIsNone(task.accepted_by)

    def test_stale_revision_attempt_or_build_is_rejected(self):
        self.bound()
        current = self.store.get(TASK)
        cases = [
            dict(revision=self.assignment.revision - 1),
            dict(revision=self.assignment.revision + 1),
            dict(revision=current.revision),
            dict(attempt=self.assignment.attempt + 1),
            dict(build="old-build"),
        ]
        for case in cases:
            with self.assertRaises(t3.SlpError):
                self.apply(self.reply(**case))
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

    def test_missing_or_unsafe_evidence_is_rejected(self):
        self.bound()
        for evidence in ("proofs/nope.txt", "../outside.txt", "/etc/passwd",
                         "proofs\\ack.txt"):
            payload = self.reply([
                self.finding("ack", evidence=evidence),
                self.finding("tests"),
            ])
            with self.assertRaises(t3.SlpError):
                self.apply(payload)
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

    def test_incomplete_or_failing_proofs_never_reach_review(self):
        self.bound()
        partial = self.apply(self.reply([self.finding("ack")]))
        self.assertEqual((partial["decision"], partial["state"]),
                         ("VERIFYING", "VERIFYING"))
        self.assertEqual(partial["missing"], ["tests"])

        failing = self.apply(
            self.reply([self.finding("ack"), self.finding("tests", "fail")])
        )
        self.assertEqual((failing["decision"], failing["state"]),
                         ("REWORK", "VERIFYING"))
        self.assertEqual(failing["failing"], ["tests"])
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")

        with self.assertRaises(integration.ProofRejected):
            self.apply(
                self.reply([self.finding("ack", "unverified"), self.finding("tests")])
            )

    def test_reply_requires_a_completed_idle_thread(self):
        self.bound()
        for thread in (
            self.thread(status="running"),
            self.thread(waitingForInput=True),
        ):
            with self.assertRaises(integration.ProofRejected):
                self.apply(observe={"thread": self.show(thread=thread),
                                    "listed": thread})

    def test_unknown_and_closed_findings_are_rejected_before_writes(self):
        self.bound()
        with self.assertRaises(integration.ProofRejected):
            self.apply(self.reply([
                self.finding("ack"),
                self.finding("tests"),
                self.finding("F-9"),
            ]))
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

        self.record("F-1")
        self.store.resolve_finding(
            TASK,
            "F-1",
            status="RESOLVED",
            note="fixed earlier",
            expected_revision=self.store.get(TASK).revision,
            actor="qa",
        )
        with self.assertRaises(integration.ProofRejected):
            self.apply(self.reply([
                self.finding("ack"),
                self.finding("tests"),
                self.finding("F-1"),
            ]))
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

    def test_challenge_and_blocked_replies_do_not_write(self):
        self.bound()
        for kind, decision in (("challenge", "ESCALATED"),
                               ("blocked", "BLOCKED")):
            payload = self.reply(kind=kind)
            result = self.apply(payload)
            self.assertFalse(result["applied"])
            self.assertEqual(result["decision"], decision)
            self.assertEqual(result["state"], "VERIFYING")
            self.assertEqual(result["recorded_checks"], [])
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")

    def test_rework_invalidates_an_old_reply(self):
        self.bound()
        payload = self.reply()
        self.store.rework(
            TASK,
            reason="new attempt",
            expected_revision=self.store.get(TASK).revision,
            actor="lead",
        )
        with self.assertRaises(integration.ProofRejected):
            self.apply(payload)
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

    def test_handoff_invalidates_an_old_reply(self):
        self.bound()
        payload = self.reply()
        self.store.handoff(
            TASK,
            to_owner="pi2",
            reason="take over",
            expected_revision=self.store.get(TASK).revision,
            actor="pi",
        )
        with self.assertRaises(integration.ProofRejected):
            self.apply(payload)
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])

    def test_deleted_stored_evidence_blocks_review(self):
        self.bound()
        old = self.project / "proofs" / "old.txt"
        old.write_text("ok", encoding="utf-8")
        self.store.record_check(
            TASK,
            "ack",
            verdict="pass",
            evidence="proofs/old.txt",
            expected_revision=self.store.get(TASK).revision,
            actor="pi",
            build=BUILD,
        )
        old.unlink()
        with self.assertRaises(integration.ProofRejected):
            integration.verify_stored_evidence(
                self.store, TASK, project=self.project,
                allowed_projects=self.allowed,
            )
        with self.assertRaises(integration.ProofRejected):
            self.apply(self.reply([self.finding("tests")]))
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")

    def test_replayed_reply_after_review_is_refused(self):
        self.bound()
        payload = self.reply()
        self.apply(payload)
        with self.assertRaises(Conflict):
            self.apply(payload)


class SupersedeTest(IntegrationCase):
    def test_partial_supersession_leaves_the_rest_blocking(self):
        self.bound()
        self.record("F-1", "blocker")
        self.record("F-2", "issue")
        self.record("F-3", "nit")
        payload = self.reply([
            self.finding("ack"),
            self.finding("tests"),
            self.finding("F-1", evidence="proofs/fix.txt"),
            self.finding("F-2", evidence="proofs/fix.txt"),
        ])
        result = self.apply(
            payload,
            supersede=("F-1",),
            supersede_evidence="proofs/fix.txt",
        )
        self.assertEqual(result["superseded"], ["F-1"])
        self.assertEqual(result["open_blocking"], ["F-2"])
        self.assertFalse(result["acceptance_ready"])
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")
        with self.assertRaises(GateFailure):
            self.accept()

        rest = integration.supersede_verified(
            self.store,
            TASK,
            ["F-2"],
            evidence="proofs/fix.txt",
            actor="qa",
            expected_revision=self.store.get(TASK).revision,
        )
        self.assertEqual(rest["open_blocking"], [])
        self.assertEqual(rest["remaining_open"], ["F-3"])
        self.assertEqual(self.accept().state, "ACCEPTED")

    def test_supersede_requires_a_pass_proof_and_open_ids(self):
        self.bound()
        self.record("F-1", "blocker")
        wrong = self.reply([
            self.finding("ack"),
            self.finding("tests"),
            self.finding("F-1", "fail", evidence="proofs/fix.txt"),
        ])
        with self.assertRaises(integration.ProofRejected):
            self.apply(
                wrong,
                supersede=("F-1",),
                supersede_evidence="proofs/fix.txt",
            )
        self.assertEqual(self.store.snapshot(TASK)["checks"], [])
        self.assertEqual(self.store.findings(TASK)[0]["status"], "OPEN")

        good = self.reply([
            self.finding("ack"),
            self.finding("tests"),
            self.finding("F-1", evidence="proofs/fix.txt"),
        ])
        with self.assertRaises(integration.ProofRejected):
            self.apply(
                good,
                supersede=("F-9",),
                supersede_evidence="proofs/fix.txt",
            )
        self.assertEqual(self.store.findings(TASK)[0]["status"], "OPEN")

    def test_supersede_is_all_or_nothing_and_needs_evidence(self):
        self.bound()
        self.record("F-1", "blocker")
        self.record("F-2", "issue")
        with self.assertRaises(GateFailure):
            integration.supersede_verified(
                self.store,
                TASK,
                ["F-1", "F-9"],
                evidence="proofs/fix.txt",
                actor="qa",
                expected_revision=self.store.get(TASK).revision,
            )
        self.assertEqual(
            [item["status"] for item in self.store.findings(TASK)],
            ["OPEN", "OPEN"],
        )
        with self.assertRaises(GateFailure):
            integration.supersede_verified(
                self.store,
                TASK,
                ["F-1"],
                evidence="proofs/nope.txt",
                actor="qa",
                expected_revision=self.store.get(TASK).revision,
            )
        with self.assertRaises(InvalidInput):
            integration.supersede_verified(
                self.store,
                TASK,
                [],
                evidence="proofs/fix.txt",
                actor="qa",
                expected_revision=self.store.get(TASK).revision,
            )
        with self.assertRaises(InvalidInput):
            integration.supersede_verified(
                self.store,
                TASK,
                "F-1",
                evidence="proofs/fix.txt",
                actor="qa",
                expected_revision=self.store.get(TASK).revision,
            )


class FakeRunner:
    """In-process replacement for ``t3 run_t3``: list/show only, no start."""

    def __init__(self, threads, messages=None):
        self.threads = list(threads)
        self.messages = messages or {}
        self.calls = []

    def __call__(self, args, timeout):
        self.calls.append(list(args))
        if args[:2] == ["thread", "list"]:
            return t3.CliResult("ok", 0, json.dumps(self.threads), "")
        if args[:2] == ["thread", "show"] and len(args) >= 3:
            thread_id = args[2]
            thread = next(
                (item for item in self.threads if item["threadId"] == thread_id),
                None,
            )
            if thread is None:
                return t3.CliResult("ok", 1, "", "missing")
            payload = {
                "thread": thread,
                "messages": self.messages.get(thread_id, []),
                "error": None,
            }
            return t3.CliResult("ok", 0, json.dumps(payload), "")
        return t3.CliResult("ok", 2, "", "unexpected command")

    def commands(self):
        return [call[:2] for call in self.calls]


class ReconcileTest(IntegrationCase):
    def ambiguous(self):
        self.claimed()
        assignment, request = integration.prepare_run(
            self.store,
            TASK,
            actor="pi",
            project=self.project,
            allowed_projects=self.allowed,
        )
        self.journal.add_pending(request)
        integration.mark_ambiguous(
            self.store,
            TASK,
            revision=assignment.revision,
            attempt=assignment.attempt,
            note="start timed out",
            actor="pi",
        )
        self.assignment = assignment
        self.request = request
        return assignment, request

    def matched(self, request):
        return [
            {"role": "user", "text": request.message(), "runId": RUN}
        ]

    def reconcile(self, runner, **kwargs):
        return integration.reconcile_ambiguous(
            self.store,
            TASK,
            project=self.project,
            project_id=PROJECT_ID,
            journal=self.journal,
            actor="lead",
            runner=runner,
            allowed_projects=self.allowed,
            **kwargs,
        )

    def test_found_confirms_with_read_only_calls_and_no_retry(self):
        assignment, request = self.ambiguous()
        runner = FakeRunner(
            [self.thread()], {THREAD: self.matched(request)}
        )
        result = self.reconcile(runner, apply=True)
        self.assertEqual(result["result"], "found")
        self.assertTrue(result["applied"])
        self.assertEqual(result["threadId"], THREAD)
        self.assertEqual(result["latestRunId"], RUN)
        task = self.store.get(TASK)
        self.assertEqual((task.thread_id, task.latest_run_id), (THREAD, RUN))
        confirmed = self.store.assignments(TASK)[0]
        self.assertEqual(confirmed.state, "confirmed")
        self.assertEqual(self.entry()["state"], "started")
        self.assertTrue(all(cmd == ["thread", "list"] or cmd == ["thread", "show"]
                            for cmd in runner.commands()))
        self.assertNotIn(["thread", "start"], runner.commands())

        calls = len(runner.calls)
        with self.assertRaises(Conflict):
            self.reconcile(runner, apply=True)
        self.assertEqual(len(runner.calls), calls)

    def test_absent_fails_and_the_same_key_is_never_retried(self):
        assignment, request = self.ambiguous()
        runner = FakeRunner([])
        result = self.reconcile(runner, apply=True)
        self.assertEqual(result["result"], "absent")
        self.assertTrue(result["applied"])
        self.assertEqual(self.store.assignments(TASK)[0].state, "failed")
        self.assertEqual(self.entry()["state"], "absent")
        with self.assertRaises(DuplicateAssignment):
            integration.prepare_run(
                self.store,
                TASK,
                actor="pi",
                project=self.project,
                allowed_projects=self.allowed,
            )
        self.assertNotIn(["thread", "start"], runner.commands())

        # Only an explicit new attempt may run again.
        task = self.store.rework(
            TASK,
            reason="retry after absent",
            expected_revision=self.store.get(TASK).revision,
            actor="lead",
        )
        task = self.store.claim(TASK, "pi", expected_revision=task.revision)
        new_assignment, new_request = integration.prepare_run(
            self.store,
            TASK,
            actor="pi",
            project=self.project,
            allowed_projects=self.allowed,
        )
        self.assertEqual(new_assignment.attempt, 2)
        self.assertNotEqual(new_request.key(), request.key())

    def test_multiple_matches_stay_unknown(self):
        assignment, request = self.ambiguous()
        second = "mcp:22222222-2222-3333-4444-555555555555"
        runner = FakeRunner(
            [self.thread(), self.thread(threadId=second, latestRunId="run:two")],
            {
                THREAD: self.matched(request),
                second: self.matched(request),
            },
        )
        with self.assertRaises(t3.SlpError) as ctx:
            self.reconcile(runner, apply=True)
        self.assertEqual(ctx.exception.kind, "ambiguous")
        self.assertEqual(self.store.assignments(TASK)[0].state, "unknown")
        self.assertEqual(self.entry()["state"], "pending")
        self.assertNotIn(["thread", "start"], runner.commands())

    def test_reconcile_verifies_project_and_request_before_writing(self):
        assignment, request = self.ambiguous()
        wrong_project = FakeRunner(
            [self.thread(projectId="other")], {THREAD: self.matched(request)}
        )
        with self.assertRaises(integration.ProofRejected):
            self.reconcile(wrong_project, apply=True)
        self.assertEqual(self.store.assignments(TASK)[0].state, "unknown")
        self.assertEqual(self.entry()["state"], "pending")

        # A thread without the exact request is not ours: reconcile is absent.
        wrong_message = FakeRunner(
            [self.thread()],
            {THREAD: [{"role": "user", "text": "another request", "runId": RUN}]},
        )
        result = self.reconcile(wrong_message, apply=True)
        self.assertEqual(result["result"], "absent")
        self.assertEqual(self.store.assignments(TASK)[0].state, "failed")
        self.assertEqual(self.entry()["state"], "absent")

    def test_message_tampering_between_report_and_verify_is_rejected(self):
        assignment, request = self.ambiguous()
        runner = FakeRunner([self.thread()], {THREAD: self.matched(request)})
        original = runner.__call__
        seen = {"shows": 0}

        def tampered(args, timeout):
            if args[:2] == ["thread", "show"]:
                seen["shows"] += 1
                if seen["shows"] > 1:
                    runner.messages[THREAD] = [
                        {"role": "user", "text": "tampered", "runId": RUN}
                    ]
            return original(args, timeout)

        with self.assertRaises(integration.ProofRejected):
            self.reconcile(tampered, apply=True)
        self.assertEqual(self.store.assignments(TASK)[0].state, "unknown")
        self.assertEqual(self.entry()["state"], "pending")

    def test_report_only_apply_false_writes_nothing(self):
        assignment, request = self.ambiguous()
        runner = FakeRunner([self.thread()], {THREAD: self.matched(request)})
        result = self.reconcile(runner, apply=False)
        self.assertEqual(result["result"], "found")
        self.assertFalse(result["applied"])
        self.assertEqual(self.store.assignments(TASK)[0].state, "unknown")
        self.assertEqual(self.entry()["state"], "pending")
        self.assertIsNone(self.store.get(TASK).thread_id)

    def test_requires_one_unknown_assignment(self):
        self.prepared()
        runner = FakeRunner([])
        with self.assertRaises(Conflict):
            self.reconcile(runner)
        self.assertEqual(runner.calls, [])

    def test_reconcile_refuses_a_stale_store_epoch(self):
        assignment, request = self.ambiguous()
        self.store.set_build(
            TASK,
            BUILD,
            expected_revision=self.store.get(TASK).revision,
            actor="pi",
        )
        runner = FakeRunner([])
        with self.assertRaises(StaleRevision):
            self.reconcile(runner)
        self.assertEqual(runner.calls, [])
        self.assertEqual(self.store.assignments(TASK)[0].state, "unknown")

    def test_requires_a_matching_journal_entry(self):
        assignment, request = self.ambiguous()
        empty = t3.Journal(self.root / "other-journal")
        with self.assertRaises(integration.ProofRejected):
            integration.reconcile_ambiguous(
                self.store,
                TASK,
                project=self.project,
                project_id=PROJECT_ID,
                journal=empty,
                actor="lead",
                runner=FakeRunner([]),
                allowed_projects=self.allowed,
            )

        self.journal.update(request.key(), state="absent", reason="already gone")
        with self.assertRaises(Conflict):
            self.reconcile(FakeRunner([]))

    def test_mark_ambiguous_requires_the_exact_epoch(self):
        assignment, request = self.prepared()
        with self.assertRaises(StaleRevision):
            integration.mark_ambiguous(
                self.store,
                TASK,
                revision=assignment.revision + 1,
                attempt=assignment.attempt,
                note="wrong key",
                actor="pi",
            )
        self.assertEqual(self.store.assignments(TASK)[0].state, "pending")
        unknown = integration.mark_ambiguous(
            self.store,
            TASK,
            revision=assignment.revision,
            attempt=assignment.attempt,
            note="timeout",
            actor="pi",
        )
        self.assertEqual(unknown.state, "unknown")


class StaticSafetyTest(unittest.TestCase):
    def setUp(self):
        self.source = MODULE.read_text(encoding="utf-8")

    def test_no_process_network_or_shell_capability(self):
        for token in (
            "import subprocess", "subprocess.", "os.system", "shell=True",
            "import socket", "import http", "import urllib", "import requests",
            "eval(", "exec(", "SLP_T3_PILOT",
        ):
            self.assertNotIn(token, self.source)

    def test_no_dispatch_send_or_settle_path(self):
        for token in (
            "start_argv(", '"start"', '"send"', '"settle"', "t3.assign(",
            '"interrupt"', '"archive"', '"delete"',
        ):
            self.assertNotIn(token, self.source)

    def test_never_accepts_or_closes_a_task(self):
        for token in (".accept(", "finish_local", "finish_release", "release("):
            self.assertNotIn(token, self.source)

    def test_only_store_t3_and_policy_imports(self):
        imports = re.findall(r"^(?:from|import) .*$", self.source, re.MULTILINE)
        self.assertTrue(imports)
        for line in imports:
            self.assertRegex(
                line,
                r"^(from dataclasses|from pathlib|from \. import t3|"
                r"from \.policy|from \.store)",
            )


if __name__ == "__main__":
    unittest.main()
