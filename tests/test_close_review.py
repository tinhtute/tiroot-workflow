#!/usr/bin/env python3
"""Tests for slp/close_review.py: durable independent-review closeout queue.

Stdlib only. Every SQLite database, evidence tree and timestamp lives under a
temporary directory or is supplied by the test. Nothing here touches live
state, cron, profiles, T3, the network, Telegram or a deployment, and no test
performs an acceptance/DONE transition on a real task.
"""

import copy
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp import acceptance
from slp.store import Store
from slp.close_review import (
    EVENT_FIELDS,
    EVENT_KINDS,
    PASSED,
    PENDING,
    REWORK,
    STALE,
    DuplicateConflict,
    InvalidEvent,
    InvalidTransition,
    ReviewMismatch,
    ReviewQueue,
    SelfReview,
    StaleEvidence,
    UnknownRequest,
    parse_event,
)

PROJECT = "tiroot-workflow"
BATCH = "batch-2026-12-30"
TASK = "T-1"
REV = 7
ATTEMPT = 1
THREAD = "mcp:11111111-2222-3333-4444-555555555555"
RUN = "run:thread:mcp%3A11111111-2222-3333-4444-555555555555:ordinal:3"
BUILD = "build-42"
T0 = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
_DEFAULT = object()


def stamp(seconds=0):
    return (T0 + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def event(**overrides):
    payload = {
        "project": PROJECT,
        "batch_id": BATCH,
        "revision": REV,
        "task_id": TASK,
        "thread_id": THREAD,
        "run_id": RUN,
        "build": BUILD,
        "kind": "completion",
        "at": stamp(),
    }
    payload.update(overrides)
    return payload


class ReviewQueueCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "proofs").mkdir()
        for name in ("unit.txt", "review.txt"):
            (self.root / "proofs" / name).write_text(
                f"evidence for {name}\n", encoding="utf-8"
            )
        self.db = self.root / "review.sqlite3"
        self.queue = ReviewQueue(self.db)
        self.addCleanup(self.queue.close)

        identity = acceptance.Identity(
            PROJECT, TASK, REV, ATTEMPT, THREAD, RUN, BUILD
        )
        self.identity = identity
        self.snapshot = {
            "task": {**identity.to_dict(), "state": "REVIEWING", "owner": "pi"},
            "required_checks": ["unit"],
            "checks": [
                {
                    "name": "unit",
                    "verdict": "pass",
                    "evidence": "proofs/unit.txt",
                    "revision": REV - 1,
                    "attempt": ATTEMPT,
                    "build": BUILD,
                }
            ],
            "findings": [],
        }
        self.observed = identity.to_dict()
        self.review = {
            **identity.to_dict(),
            "v": 2,
            "reviewer": "rev",
            "verdict": "pass",
            "evidence": "proofs/review.txt",
        }

    # -- helpers -----------------------------------------------------------

    def submit(self, *, event_payload=None, snapshot=_DEFAULT, **kwargs):
        payload = event() if event_payload is None else event_payload
        return self.queue.submit_completion(
            payload,
            writer=kwargs.pop("writer", "pi"),
            reviewer=kwargs.pop("reviewer", "rev"),
            snapshot=self.snapshot if snapshot is _DEFAULT else snapshot,
            **kwargs,
        )

    def complete(self, *, request=None, review=None, **kwargs):
        payload = event() if request is None else request
        return self.queue.complete_review(
            payload,
            reviewer=kwargs.pop("reviewer", "rev"),
            review=self.review if review is None else review,
            task=kwargs.pop("task", self.snapshot),
            observed=kwargs.pop("observed", self.observed),
            writers=kwargs.pop("writers", ("pi",)),
            evidence_root=self.root,
            now=kwargs.pop("now", stamp(60)),
            **kwargs,
        )

    def events(self):
        return self.queue.events()

    def kinds(self):
        return [item["kind"] for item in self.events()]

    # -- completion -> durable queue --------------------------------------

    def test_completion_is_durable_and_emits_one_requested_event(self):
        request = self.submit()
        self.assertEqual(request.status, PENDING)
        self.assertEqual(request.key, (PROJECT, BATCH, REV, TASK))
        self.assertEqual(request.reviewer, "rev")
        self.assertEqual(request.attempt, ATTEMPT)
        self.assertEqual(self.kinds(), ["review_requested"])
        emitted = self.events()[0]
        self.assertEqual(tuple(emitted), EVENT_FIELDS)
        self.assertEqual(emitted["kind"], "review_requested")
        self.assertEqual(emitted["at"], stamp())

        self.queue.close()
        with ReviewQueue(self.db) as reopened:
            restored = reopened.get(event())
            self.assertEqual(restored, request)
            self.assertEqual([e["kind"] for e in reopened.events()], ["review_requested"])
            self.assertEqual(reopened.pending(), (request,))

    def test_duplicate_completion_is_idempotent(self):
        first = self.submit()
        second = self.submit()
        self.assertEqual(first, second)
        self.assertEqual(len(self.queue), 1)
        self.assertEqual(self.kinds(), ["review_requested"])

    def test_duplicate_with_changed_evidence_fails_closed(self):
        self.submit()
        with self.assertRaises(DuplicateConflict):
            self.submit(event_payload=event(build="build-99"), snapshot=None)
        self.assertEqual(len(self.queue), 1)
        self.assertEqual(self.kinds(), ["review_requested"])

    def test_duplicate_with_changed_reviewer_fails_closed(self):
        self.submit()
        with self.assertRaises(DuplicateConflict):
            self.submit(reviewer="other")
        self.assertEqual(len(self.queue), 1)

    def test_self_review_is_rejected_before_queueing(self):
        with self.assertRaises(SelfReview):
            self.submit(reviewer="pi")
        self.assertEqual(len(self.queue), 0)
        self.assertEqual(self.events(), ())

    def test_stale_completion_never_enters_the_queue(self):
        with self.assertRaises(StaleEvidence):
            self.submit(event_payload=event(revision=REV - 1))
        with self.assertRaises(StaleEvidence):
            self.submit(event_payload=event(build="old-build"))
        with self.assertRaises(StaleEvidence):
            self.submit(observed={**self.observed, "build": "old-build"})
        self.assertEqual(len(self.queue), 0)
        self.assertEqual(self.events(), ())

    def test_camel_case_observation_is_accepted_for_preflight(self):
        observed = {
            "project": PROJECT,
            "taskId": TASK,
            "revision": REV,
            "threadId": THREAD,
            "latestRunId": RUN,
            "build": BUILD,
        }
        request = self.submit(observed=observed, snapshot=None)
        self.assertEqual(request.status, PENDING)

    def test_attempt_is_inferred_from_snapshot_or_must_match(self):
        snapshot = copy.deepcopy(self.snapshot)
        snapshot["task"]["attempt"] = 3
        request = self.submit(event_payload=event(), snapshot=snapshot)
        self.assertEqual(request.attempt, 3)
        with self.assertRaises(StaleEvidence):
            self.submit(event_payload=event(), snapshot=snapshot, attempt=2)

    def test_batch_and_revision_isolate_identical_task_ids(self):
        self.submit()
        self.submit(event_payload=event(batch_id="batch-other"), snapshot=None)
        self.submit(event_payload=event(revision=REV + 1), snapshot=None)
        self.assertEqual(len(self.queue), 3)
        self.assertEqual(self.kinds(), ["review_requested"] * 3)

    # -- independent review through the existing acceptance gate ----------

    def test_independent_pass_records_review_only(self):
        self.submit()
        outcome = self.complete()
        self.assertTrue(outcome.passed, outcome.reasons)
        self.assertEqual(outcome.status, PASSED)
        self.assertEqual(outcome.event["kind"], "review_passed")
        self.assertEqual(outcome.reasons, ())
        self.assertIsNotNone(outcome.report)
        self.assertEqual(outcome.report.recommended_state, "ACCEPTED")
        self.assertEqual(self.kinds(), ["review_requested", "review_passed"])
        self.assertNotIn("ACCEPTED", self.kinds())
        self.assertNotIn("DONE", self.kinds())
        self.assertEqual(outcome.request.completed_at, stamp(60))

    def test_duplicate_pass_completion_is_idempotent(self):
        self.submit()
        first = self.complete()
        second = self.complete()
        self.assertTrue(first.passed)
        self.assertTrue(second.passed)
        self.assertTrue(second.duplicate)
        self.assertIsNone(second.event)
        self.assertEqual(self.kinds(), ["review_requested", "review_passed"])

    def test_failed_review_requests_rework(self):
        self.submit()
        review = {**self.review, "verdict": "fail"}
        outcome = self.complete(review=review)
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.status, REWORK)
        self.assertEqual(outcome.event["kind"], "rework_required")
        self.assertIn("failed:review.verdict", outcome.reasons)
        self.assertEqual(outcome.request.reason, "failed:review.verdict")

    def test_missing_evidence_requests_rework_not_a_pass(self):
        (self.root / "proofs" / "unit.txt").unlink()
        self.submit()
        outcome = self.complete()
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.status, REWORK)
        self.assertIn("missing:check:unit", outcome.reasons)
        self.assertEqual(outcome.event["kind"], "rework_required")

    def test_blocking_finding_requests_rework(self):
        task = copy.deepcopy(self.snapshot)
        task["findings"] = [
            {"id": "F-1", "verdict": "blocker", "status": "OPEN"}
        ]
        self.submit()
        outcome = self.complete(task=task)
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.status, REWORK)
        self.assertIn("blocking_findings:finding:F-1", outcome.reasons)

    def test_stale_review_document_records_stale_evidence(self):
        self.submit()
        review = {**self.review, "build": "old-build"}
        outcome = self.complete(review=review)
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.status, STALE)
        self.assertEqual(outcome.event["kind"], "stale_evidence")
        self.assertIn("stale:review.build", outcome.reasons)

    def test_stale_task_snapshot_records_stale_evidence(self):
        task = copy.deepcopy(self.snapshot)
        task["task"]["build"] = "old-build"
        self.submit()
        outcome = self.complete(task=task)
        self.assertEqual(outcome.status, STALE)
        self.assertEqual(outcome.event["kind"], "stale_evidence")
        self.assertIn("stale:task.build", outcome.reasons)

    def test_writer_cannot_become_reviewer_at_completion(self):
        self.submit()
        review = {**self.review, "reviewer": "pi"}
        with self.assertRaises(SelfReview):
            self.complete(reviewer="pi", review=review)
        self.assertEqual(self.queue.get(event()).status, PENDING)
        self.assertEqual(self.kinds(), ["review_requested"])

    def test_other_writer_of_attempt_cannot_review(self):
        self.submit()
        with self.assertRaises(SelfReview):
            self.complete(writers=("pi", "rev"))
        self.assertEqual(self.queue.get(event()).status, PENDING)

    def test_unbound_reviewer_is_rejected(self):
        self.submit()
        review = {**self.review, "reviewer": "other"}
        with self.assertRaises(ReviewMismatch):
            self.complete(reviewer="other", review=review)
        self.assertEqual(self.queue.get(event()).status, PENDING)

    def test_review_document_must_name_the_acting_reviewer(self):
        self.submit()
        with self.assertRaises(ReviewMismatch):
            self.complete(review={**self.review, "reviewer": "other"})
        self.assertEqual(self.queue.get(event()).status, PENDING)

    def test_real_store_snapshot_passes_existing_gate(self):
        store = Store(self.root / "store.sqlite3", evidence_root=self.root)
        self.addCleanup(store.close)
        task = store.create_task(
            TASK,
            project=PROJECT,
            goal="Independent closeout review",
            scope="demo",
            checks=("unit",),
        )
        task = store.plan(TASK, expected_revision=task.revision, actor="lead")
        task = store.mark_ready(TASK, expected_revision=task.revision, actor="lead")
        task = store.claim(TASK, "pi", expected_revision=task.revision)
        assignment = store.prepare_assignment(
            TASK, expected_revision=task.revision, actor="pi"
        )
        task = store.bind_run(
            TASK,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=THREAD,
            latest_run_id=RUN,
            actor="pi",
        )
        task = store.set_build(
            TASK, BUILD, expected_revision=task.revision, actor="pi"
        )
        task = store.start_verification(
            TASK, expected_revision=task.revision, actor="pi"
        )
        task = store.record_check(
            TASK,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=task.revision,
            actor="pi",
        )
        task = store.submit_review(
            TASK, expected_revision=task.revision, actor="pi"
        )
        self.assertEqual(task.state, "REVIEWING")

        snapshot = store.snapshot(TASK)
        core = snapshot["task"]
        completion = event(
            revision=core["revision"],
            thread_id=core["thread_id"],
            run_id=core["latest_run_id"],
            build=core["build"],
        )
        identity = acceptance.Identity(
            core["project"],
            core["id"],
            core["revision"],
            core["attempt"],
            core["thread_id"],
            core["latest_run_id"],
            core["build"],
        )
        review = {
            **identity.to_dict(),
            "v": 2,
            "reviewer": "rev",
            "verdict": "pass",
            "evidence": "proofs/review.txt",
        }
        request = self.queue.submit_completion(
            completion, writer="pi", reviewer="rev", snapshot=snapshot
        )
        self.assertEqual(request.revision, core["revision"])
        outcome = self.queue.complete_review(
            completion,
            reviewer="rev",
            review=review,
            task=snapshot,
            observed=identity.to_dict(),
            writers=("pi",),
            evidence_root=self.root,
            now=stamp(60),
        )
        self.assertTrue(outcome.passed, outcome.reasons)
        self.assertEqual(outcome.report.recommended_state, "ACCEPTED")
        self.assertEqual(self.kinds(), ["review_requested", "review_passed"])

    # -- watchdog ----------------------------------------------------------

    def test_watchdog_waits_ten_minutes_then_surfaces_once(self):
        self.submit()
        self.assertEqual(self.queue.watchdog(now=stamp(599)), ())
        self.assertEqual(self.kinds(), ["review_requested"])

        emitted = self.queue.watchdog(now=stamp(600))
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0]["kind"], "review_missing")
        self.assertEqual(emitted[0]["at"], stamp(600))
        self.assertEqual(tuple(emitted[0]), EVENT_FIELDS)
        self.assertEqual(self.kinds(), ["review_requested", "review_missing"])
        self.assertEqual(self.queue.get(event()).watchdog_at, stamp(600))

        self.assertEqual(self.queue.watchdog(now=stamp(900)), ())
        self.assertEqual(self.kinds(), ["review_requested", "review_missing"])

    def test_watchdog_skips_settled_requests(self):
        self.submit()
        self.assertTrue(self.complete(now=stamp(60)).passed)
        self.assertEqual(self.queue.watchdog(now=stamp(900)), ())
        self.assertEqual(self.kinds(), ["review_requested", "review_passed"])

    def test_watchdog_survives_restart(self):
        self.submit()
        self.queue.close()
        with ReviewQueue(self.db) as reopened:
            emitted = reopened.watchdog(now=stamp(600))
            self.assertEqual(len(emitted), 1)
            self.assertEqual(emitted[0]["kind"], "review_missing")
            self.assertEqual(reopened.get(event()).watchdog_at, stamp(600))

    def test_watchdog_can_target_one_request(self):
        self.submit()
        self.submit(
            event_payload=event(task_id="T-2", thread_id="thread-2"),
            snapshot=None,
        )
        emitted = self.queue.watchdog(
            now=stamp(600), request=event(task_id="T-2", thread_id="thread-2")
        )
        self.assertEqual([item["task_id"] for item in emitted], ["T-2"])
        self.assertEqual(self.queue.get(event()).watchdog_at, None)
        self.assertEqual(self.kinds(), ["review_requested"] * 2 + ["review_missing"])

    # -- explicit rework / stale ------------------------------------------

    def test_explicit_rework_cannot_then_pass(self):
        self.submit()
        outcome = self.queue.rework(event(), reason="attempt invalid", now=stamp(30))
        self.assertEqual(outcome.status, REWORK)
        self.assertEqual(outcome.event["kind"], "rework_required")
        with self.assertRaises(InvalidTransition):
            self.complete(now=stamp(60))
        self.assertEqual(self.kinds(), ["review_requested", "rework_required"])

    def test_explicit_stale_cannot_then_pass(self):
        self.submit()
        outcome = self.queue.mark_stale(
            event(), reason="wrong build", now=stamp(30)
        )
        self.assertEqual(outcome.status, STALE)
        self.assertEqual(outcome.event["kind"], "stale_evidence")
        with self.assertRaises(InvalidTransition):
            self.complete(now=stamp(60))

    def test_unknown_request_is_not_created_by_lookup(self):
        with self.assertRaises(UnknownRequest):
            self.queue.get(event())
        with self.assertRaises(UnknownRequest):
            self.queue.complete_review(
                event(),
                reviewer="rev",
                review=self.review,
                task=self.snapshot,
                observed=self.observed,
                writers=("pi",),
                evidence_root=self.root,
            )

    # -- event validation --------------------------------------------------

    def test_event_validation_is_fail_closed(self):
        missing = event()
        del missing["run_id"]
        with self.assertRaises(InvalidEvent):
            parse_event(missing)
        with self.assertRaises(InvalidEvent):
            parse_event(event(at="2026-12-30T12:00:00"))
        with self.assertRaises(InvalidEvent):
            parse_event(event(revision=0))
        with self.assertRaises(InvalidEvent):
            parse_event(event(revision=True))
        with self.assertRaises(InvalidEvent):
            parse_event(event(task_id="../escape"))
        with self.assertRaises(InvalidEvent):
            self.submit(event_payload=event(kind="state"))

    def test_non_utc_timestamp_is_normalised(self):
        parsed = parse_event(event(at="2026-12-30T19:00:00+07:00"))
        self.assertEqual(parsed["at"], "2026-12-30T12:00:00Z")
        self.assertEqual(tuple(parsed), EVENT_FIELDS)

    def test_emitted_events_are_always_canonical_and_small(self):
        self.submit()
        self.complete(now=stamp(60))
        for item in self.events():
            self.assertEqual(tuple(item), EVENT_FIELDS)
            self.assertIn(item["kind"], EVENT_KINDS)
        self.assertNotIn("DONE", EVENT_KINDS)
        self.assertNotIn("ACCEPTED", EVENT_KINDS)

    # -- explicit no self-accept surface ----------------------------------

    def test_queue_has_no_accept_or_done_operation(self):
        for forbidden in ("accept", "finish", "done", "release", "deploy"):
            self.assertFalse(hasattr(ReviewQueue, forbidden))
        self.assertNotIn("ACCEPTED", EVENT_KINDS)
        self.assertNotIn("DONE", EVENT_KINDS)


if __name__ == "__main__":
    unittest.main()
