#!/usr/bin/env python3
"""Tests for slp/close_batch.py: durable batch manifest and review queue.

Every database lives in a temporary directory. No test opens a socket, runs a
subprocess, calls ``t3``, reads the repository's ``state/`` directory or
touches a live task store.
"""

import ast
import json
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp import close_batch
from slp.close_batch import (
    BATCH_COMPLETE,
    BATCH_OPEN,
    EVENT_BATCH_COMPLETED,
    EVENT_BATCH_OPENED,
    EVENT_KEYS,
    EVENT_JOB_CLAIMED,
    EVENT_JOB_COMPLETED,
    EVENT_JOB_FAILED,
    EVENT_JOB_RECOVERED,
    EVENT_JOB_RETRIED,
    EVENT_MEMBERSHIP_EXTRA,
    EVENT_MEMBERSHIP_MISMATCH,
    FINAL_BLOCKED,
    FINAL_COMPLETE,
    FINAL_INCOMPLETE,
    JOB_CLAIMED,
    JOB_DONE,
    JOB_FAILED,
    JOB_PENDING,
    BatchConflict,
    BatchStore,
    ForeignProject,
    IdentityMismatch,
    InvalidBatch,
    InvalidTransition,
    Member,
    ObservedMember,
    RetriesExhausted,
    StaleClaim,
    UnknownBatch,
    UnknownJob,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = REPO_ROOT / "slp" / "close_batch.py"
PROJECT = "tiroot-workflow"
BATCH = "closeout-2026-12-30"
REV = 1
SUITE = "tests/test_closeout_suite.py"
UTC = timezone.utc


class FakeClock:
    """Deterministic timezone-aware clock shared by stores in one test."""

    def __init__(self, moment=None):
        self.moment = moment or datetime(2026, 12, 30, 10, 0, 0, tzinfo=UTC)

    def __call__(self):
        return self.moment

    def advance(self, seconds=1):
        self.moment = self.moment + timedelta(seconds=seconds)
        return self.moment


def members(count=8, *, prefix="T", build="build-1"):
    return tuple(
        Member(
            task_id=f"{prefix}{index:02d}",
            thread_id=f"thread-{prefix.lower()}{index:02d}",
            run_id=f"run-{prefix.lower()}{index:02d}",
            build=build,
        )
        for index in range(1, count + 1)
    )


def observed_for(items, *, extra=0):
    result = [
        ObservedMember(
            task_id=item.task_id,
            thread_id=item.thread_id,
            run_id=item.run_id,
            build=item.build,
        )
        for item in items
    ]
    result.extend(
        ObservedMember(
            task_id=None,
            thread_id=f"repo-thread-{index:02d}",
            run_id=f"repo-run-{index:02d}",
            build="build-other",
        )
        for index in range(1, extra + 1)
    )
    return tuple(result)


class BatchCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "batch.sqlite3"
        self.clock = FakeClock()
        self.store = self.open_store()
        self.addCleanup(self._close_store)

    def _close_store(self):
        try:
            self.store.close()
        except Exception:
            pass

    def open_store(self, name="batch.sqlite3", *, clock=None):
        return BatchStore(
            self.root / name, clock=clock or self.clock, timeout=10.0
        )

    def open_batch(self, count=8, *, revision=REV, suite=SUITE, batch=BATCH,
                   project=PROJECT, prefix="T", max_attempts=3):
        items = members(count, prefix=prefix)
        record = self.store.open_batch(
            project,
            batch,
            revision,
            suite=suite,
            members=items,
            max_attempts=max_attempts,
        )
        return record, items

    def claim_task(self, task_id, worker="worker-1", **kwargs):
        claim = self.store.claim_task(
            PROJECT, BATCH, REV, task_id, worker=worker, **kwargs
        )
        self.assertIsNotNone(claim)
        return claim

    def complete(self, claim, **kwargs):
        job = claim.job
        return self.store.complete(
            PROJECT,
            BATCH,
            REV,
            job.task_id,
            token=claim.token,
            thread_id=job.thread_id,
            run_id=job.run_id,
            build=job.build,
            **kwargs,
        )

    def complete_all(self, items, *, prefix="done"):
        for item in items:
            job = self.store.job(PROJECT, BATCH, REV, item.task_id)
            if job.state == JOB_PENDING:
                claim = self.claim_task(item.task_id)
            else:
                self.assertEqual(job.state, JOB_CLAIMED)
                claim = close_batch.Claim(
                    job=job, token=job.claim_token, applied=False
                )
            self.complete(claim, idempotency_key=f"{prefix}-{item.task_id}")

    def kinds(self, *, project=PROJECT, batch=BATCH, revision=REV):
        return [event["kind"] for event in self.store.events(project, batch, revision)]


# --------------------------------------------------------------------------
# manifest


class ManifestTests(BatchCase):
    def test_open_persists_exact_manifest_and_pending_jobs(self):
        record, items = self.open_batch()
        self.assertEqual(record.project, PROJECT)
        self.assertEqual(record.batch_id, BATCH)
        self.assertEqual(record.revision, REV)
        self.assertEqual(record.suite, SUITE)
        self.assertEqual(record.state, BATCH_OPEN)
        self.assertEqual(record.expected_count, 8)
        self.assertIsNone(record.closed_at)

        stored = self.store.members(PROJECT, BATCH, REV)
        self.assertEqual(
            tuple(member.key for member in stored),
            tuple(member.key for member in items),
        )
        jobs = self.store.jobs(PROJECT, BATCH, REV)
        self.assertEqual(len(jobs), 8)
        for position, job in enumerate(jobs):
            self.assertEqual(job.position, position)
            self.assertEqual(job.state, JOB_PENDING)
            self.assertEqual(job.attempts, 0)
            self.assertEqual(job.max_attempts, 3)
            self.assertEqual(job.kind, "review")
            self.assertIsNone(job.claim_token)
            self.assertIsNone(job.lease_owner)

        self.assertEqual(self.kinds(), [EVENT_BATCH_OPENED])
        event = self.store.events(PROJECT, BATCH, REV)[0]
        self.assertEqual(tuple(event), EVENT_KEYS)
        self.assertIsNone(event["task_id"])
        self.assertIsNone(event["thread_id"])
        self.assertIsNone(event["run_id"])
        self.assertIsNone(event["build"])
        self.assertEqual(event["revision"], REV)
        self.assertEqual(event["project"], PROJECT)
        self.assertEqual(event["batch_id"], BATCH)

    def test_open_is_idempotent_for_identical_manifest(self):
        first, _ = self.open_batch()
        second, _ = self.open_batch()
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(self.kinds(), [EVENT_BATCH_OPENED])
        self.assertEqual(len(self.store.jobs(PROJECT, BATCH, REV)), 8)

    def test_open_conflicts_on_changed_manifest(self):
        self.open_batch()
        changed_suite = members(8)
        with self.assertRaises(BatchConflict):
            self.store.open_batch(
                PROJECT, BATCH, REV, suite="other-suite", members=changed_suite
            )
        changed_build = tuple(
            Member(item.task_id, item.thread_id, item.run_id, "build-2")
            for item in members(8)
        )
        with self.assertRaises(BatchConflict):
            self.store.open_batch(
                PROJECT, BATCH, REV, suite=SUITE, members=changed_build
            )
        changed_order = tuple(reversed(members(8)))
        with self.assertRaises(BatchConflict):
            self.store.open_batch(
                PROJECT, BATCH, REV, suite=SUITE, members=changed_order
            )
        with self.assertRaises(BatchConflict):
            self.store.open_batch(
                PROJECT,
                BATCH,
                REV,
                suite=SUITE,
                members=members(8),
                max_attempts=4,
            )
        self.assertEqual(self.kinds(), [EVENT_BATCH_OPENED])

    def test_revision_must_increase_and_stays_independent(self):
        self.open_batch(8)
        second, _ = self.open_batch(3, revision=2, prefix="R")
        self.assertEqual(second.revision, 2)
        self.assertEqual(second.expected_count, 3)
        self.assertEqual(self.store.latest_revision(PROJECT, BATCH), 2)
        with self.assertRaises(BatchConflict):
            self.open_batch(3, revision=1, prefix="X")
        with self.assertRaises(BatchConflict):
            self.open_batch(4, revision=2, prefix="Z")
        self.assertEqual(len(self.store.jobs(PROJECT, BATCH, 1)), 8)
        self.assertEqual(len(self.store.jobs(PROJECT, BATCH, 2)), 3)
        self.assertEqual(
            [event["revision"] for event in self.store.events(PROJECT, BATCH, 1)],
            [1],
        )
        self.assertEqual(
            [event["revision"] for event in self.store.events(PROJECT, BATCH, 2)],
            [2],
        )

    def test_member_mappings_and_run_alias_are_accepted(self):
        payload = [
            {
                "task_id": f"M{index}",
                "thread_id": f"m-thread-{index}",
                "latest_run_id": f"m-run-{index}",
                "build": None,
            }
            for index in range(1, 3)
        ]
        record = self.store.open_batch(
            PROJECT, BATCH, REV, suite=SUITE, members=payload
        )
        self.assertEqual(record.expected_count, 2)
        self.assertEqual(
            [member.run_id for member in self.store.members(PROJECT, BATCH, REV)],
            ["m-run-1", "m-run-2"],
        )
        self.assertIsNone(self.store.members(PROJECT, BATCH, REV)[0].build)

    def test_bad_manifests_are_rejected(self):
        base = members(2)
        cases = {
            "empty": lambda: (),
            "duplicate task": lambda: (
                base[0],
                Member("T01", "t-2", "r-2", "b"),
            ),
            "duplicate thread": lambda: (
                base[0],
                Member("T02", base[0].thread_id, "r-2", "b"),
            ),
            "duplicate run": lambda: (
                base[0],
                Member("T02", "t-2", base[0].run_id, "b"),
            ),
            "bad task id": lambda: ({"task_id": "../T1", "thread_id": "t-1", "run_id": "r-1"},),
            "bad thread id": lambda: ({"task_id": "T1", "thread_id": "t 1", "run_id": "r-1"},),
            "blank build": lambda: ({"task_id": "T1", "thread_id": "t-1", "run_id": "r-1", "build": "  "},),
        }
        for name, factory in cases.items():
            with self.subTest(name=name):
                with self.assertRaises(InvalidBatch):
                    self.store.open_batch(
                        PROJECT, BATCH, REV + 1, suite=SUITE, members=factory()
                    )
        with self.assertRaises(InvalidBatch):
            self.store.open_batch(PROJECT, BATCH, 0, suite=SUITE, members=base)
        with self.assertRaises(InvalidBatch):
            self.store.open_batch(PROJECT, BATCH, 1, suite="", members=base)
        with self.assertRaises(InvalidBatch):
            self.store.open_batch(
                PROJECT, BATCH, 1, suite=SUITE, members=base, max_attempts=0
            )
        with self.assertRaises(InvalidBatch):
            self.store.open_batch(
                PROJECT, BATCH, 1, suite=SUITE, members=base, job_kind=""
            )

    def test_unknown_batch_and_job_are_fail_closed(self):
        with self.assertRaises(UnknownBatch):
            self.store.batch(PROJECT, BATCH, REV)
        with self.assertRaises(UnknownBatch):
            self.store.members(PROJECT, BATCH, REV)
        with self.assertRaises(UnknownBatch):
            self.store.jobs(PROJECT, BATCH, REV)
        with self.assertRaises(UnknownBatch):
            self.store.summary(PROJECT, BATCH, REV)
        with self.assertRaises(UnknownBatch):
            self.store.recover(PROJECT, BATCH, REV)
        self.open_batch(2)
        with self.assertRaises(UnknownJob):
            self.store.job(PROJECT, BATCH, REV, "NOPE")

    def test_project_and_batch_are_isolated(self):
        self.open_batch(2, batch="batch-a", prefix="A")
        self.open_batch(3, batch="batch-b", prefix="B")
        self.clock.advance()
        first = self.store.claim_next(PROJECT, "batch-a", REV, worker="w")
        self.assertEqual(first.job.task_id, "A01")
        second = self.store.claim_next(PROJECT, "batch-b", REV, worker="w")
        self.assertEqual(second.job.task_id, "B01")
        self.assertEqual(
            [event["batch_id"] for event in self.store.events(PROJECT, "batch-a", REV)],
            ["batch-a", "batch-a"],
        )
        self.assertEqual(
            self.store.events("other-project", "batch-a", REV), ()
        )


# --------------------------------------------------------------------------
# membership


class MembershipTests(BatchCase):
    def test_exact_eight_of_eight(self):
        _, items = self.open_batch()
        report = self.store.membership(
            PROJECT, BATCH, REV, observed_for(items)
        )
        self.assertTrue(report.ok)
        self.assertTrue(report.batch_ready)
        self.assertEqual(report.expected_count, 8)
        self.assertEqual(report.observed_count, 8)
        self.assertEqual(report.matched_count, 8)
        self.assertEqual(report.progress, "8/8")
        self.assertEqual(report.missing, ())
        self.assertEqual(report.extra, ())
        self.assertEqual(report.mismatches, ())
        self.assertTrue(report.checked_at.endswith("+00:00"))
        payload = report.to_dict()
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["batch_ready"])
        self.assertEqual(payload["progress"], "8/8")

    def test_repo_total_of_fifteen_is_reported_as_eight_of_eight(self):
        _, items = self.open_batch()
        report = self.store.membership(
            PROJECT, BATCH, REV, observed_for(items, extra=7)
        )
        self.assertFalse(report.ok)
        self.assertTrue(report.batch_ready)
        self.assertEqual(report.expected_count, 8)
        self.assertEqual(report.observed_count, 15)
        self.assertEqual(report.matched_count, 8)
        self.assertEqual(report.progress, "8/8")
        self.assertEqual(len(report.extra), 7)
        self.assertEqual(report.missing, ())
        self.assertEqual(report.mismatches, ())
        self.assertNotEqual(report.progress, "15/15")
        self.assertEqual(report.to_dict()["observed_count"], 15)

    def test_missing_expected_member_blocks(self):
        _, items = self.open_batch()
        report = self.store.membership(
            PROJECT, BATCH, REV, observed_for(items[1:])
        )
        self.assertFalse(report.ok)
        self.assertFalse(report.batch_ready)
        self.assertEqual(report.missing, (items[0],))
        self.assertEqual(report.progress, "7/8")

    def test_changed_thread_run_or_build_is_a_mismatch(self):
        _, items = self.open_batch()
        observed = list(observed_for(items))
        observed[0] = ObservedMember(
            thread_id="thread-wrong",
            run_id=items[0].run_id,
            task_id=items[0].task_id,
            build=items[0].build,
        )
        observed[1] = ObservedMember(
            thread_id=items[1].thread_id,
            run_id="run-wrong",
            task_id=items[1].task_id,
            build=items[1].build,
        )
        observed[2] = ObservedMember(
            thread_id=items[2].thread_id,
            run_id=items[2].run_id,
            task_id=items[2].task_id,
            build="build-2",
        )
        report = self.store.membership(PROJECT, BATCH, REV, observed)
        self.assertFalse(report.ok)
        self.assertFalse(report.batch_ready)
        self.assertEqual(len(report.mismatches), 3)
        fields = {mismatch.expected.task_id: mismatch.fields for mismatch in report.mismatches}
        self.assertEqual(fields["T01"], ("thread_id",))
        self.assertEqual(fields["T02"], ("run_id",))
        self.assertEqual(fields["T03"], ("build",))

    def test_extra_cannot_substitute_for_missing_expected_member(self):
        _, items = self.open_batch()
        observed = observed_for(items[:-1], extra=1)
        report = self.store.membership(PROJECT, BATCH, REV, observed)
        self.assertFalse(report.batch_ready)
        self.assertEqual(len(report.missing), 1)
        self.assertEqual(len(report.extra), 1)
        self.assertEqual(report.progress, "7/8")

    def test_duplicate_observations_are_rejected(self):
        _, items = self.open_batch()
        exact = observed_for(items)
        for name, duplicate in (
            ("thread", ObservedMember("repo-x", "run-x", None, "b")),
            ("run", ObservedMember("thread-x", "repo-x", None, "b")),
            ("task", ObservedMember("repo-x", "run-x", "T01", "b")),
        ):
            with self.subTest(name=name):
                if name == "thread":
                    duplicate = ObservedMember(
                        exact[0].thread_id, "run-new", None, "build-1"
                    )
                elif name == "run":
                    duplicate = ObservedMember(
                        "thread-new", exact[0].run_id, None, "build-1"
                    )
                else:
                    duplicate = ObservedMember(
                        "thread-new", "run-new", "T01", "build-1"
                    )
                with self.assertRaises(InvalidBatch):
                    self.store.membership(
                        PROJECT, BATCH, REV, tuple(exact) + (duplicate,)
                    )

    def test_observation_can_match_by_thread_or_run_without_task_id(self):
        _, items = self.open_batch(2)
        by_thread = [
            {"thread_id": item.thread_id, "run_id": item.run_id, "build": item.build}
            for item in items
        ]
        report = self.store.membership(PROJECT, BATCH, REV, by_thread)
        self.assertTrue(report.ok)
        self.assertEqual([m.task_id for m in report.matched], ["T01", "T02"])

        by_run = [
            {"thread_id": f"other-{index}", "run_id": item.run_id, "build": item.build}
            for index, item in enumerate(items, start=1)
        ]
        report = self.store.membership(PROJECT, BATCH, REV, by_run)
        self.assertFalse(report.batch_ready)
        self.assertEqual(len(report.mismatches), 2)

    def test_foreign_project_is_rejected(self):
        _, items = self.open_batch(2)
        payload = observed_for(items)
        payload = (
            dict(payload[0].to_dict(), project="other-project"),
            payload[1],
        )
        with self.assertRaises(ForeignProject):
            self.store.membership(PROJECT, BATCH, REV, payload)

    def test_membership_is_batch_scoped_and_deterministic(self):
        _, items = self.open_batch(2)
        report = self.store.membership(PROJECT, BATCH, REV, observed_for(items))
        again = self.store.membership(PROJECT, BATCH, REV, observed_for(items))
        self.assertEqual(report.to_dict().keys(), again.to_dict().keys())
        self.assertEqual(report.fingerprint(), again.fingerprint())
        self.assertEqual(report.to_dict()["batch_id"], BATCH)


# --------------------------------------------------------------------------
# claims


class ClaimTests(BatchCase):
    def test_claim_next_is_stable_and_atomic(self):
        _, items = self.open_batch(3)
        first = self.store.claim_next(PROJECT, BATCH, REV, worker="w1")
        second = self.store.claim_next(PROJECT, BATCH, REV, worker="w2")
        self.assertEqual(first.job.task_id, "T01")
        self.assertEqual(second.job.task_id, "T02")
        self.assertTrue(first.applied)
        self.assertTrue(second.applied)
        self.assertNotEqual(first.token, second.token)
        self.assertEqual(first.job.state, JOB_CLAIMED)
        self.assertEqual(first.job.attempts, 1)
        self.assertEqual(first.job.lease_owner, "w1")
        self.assertEqual(first.job.claim_token, first.token)
        self.assertEqual(self.kinds().count(EVENT_JOB_CLAIMED), 2)
        claimed = self.store.job(PROJECT, BATCH, REV, "T01")
        self.assertEqual(claimed.state, JOB_CLAIMED)
        self.assertEqual(claimed.thread_id, items[0].thread_id)
        self.assertEqual(claimed.run_id, items[0].run_id)
        self.assertEqual(claimed.build, items[0].build)

    def test_duplicate_tick_with_same_key_does_not_claim_twice(self):
        _, items = self.open_batch(3)
        first = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        again = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        self.assertEqual(first.job.task_id, again.job.task_id)
        self.assertEqual(first.token, again.token)
        self.assertFalse(again.applied)
        third = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-2"
        )
        self.assertEqual(third.job.task_id, "T02")
        self.assertEqual(self.kinds().count(EVENT_JOB_CLAIMED), 2)
        self.assertEqual(
            {job.state for job in self.store.jobs(PROJECT, BATCH, REV)},
            {JOB_CLAIMED, JOB_PENDING},
        )

    def test_claim_key_reused_for_another_task_conflicts(self):
        self.open_batch(3)
        first = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        with self.assertRaises(BatchConflict):
            self.store.claim_task(
                PROJECT,
                BATCH,
                REV,
                "T02",
                worker="w",
                idempotency_key="tick-1",
            )
        self.assertEqual(
            self.store.claim_task(
                PROJECT,
                BATCH,
                REV,
                first.job.task_id,
                worker="w",
                idempotency_key="tick-1",
            ).job.task_id,
            first.job.task_id,
        )

    def test_claim_task_claims_only_the_named_member(self):
        _, items = self.open_batch(3)
        claim = self.store.claim_task(
            PROJECT, BATCH, REV, "T02", worker="w", idempotency_key="one"
        )
        self.assertEqual(claim.job.task_id, "T02")
        self.assertEqual(
            self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_PENDING
        )
        with self.assertRaises(UnknownJob):
            self.store.claim_task(PROJECT, BATCH, REV, "NOPE", worker="w")

    def test_claim_without_key_is_a_fresh_claim(self):
        self.open_batch(3)
        first = self.store.claim_next(PROJECT, BATCH, REV, worker="w")
        second = self.store.claim_next(PROJECT, BATCH, REV, worker="w")
        self.assertNotEqual(first.job.task_id, second.job.task_id)
        self.assertTrue(second.applied)

    def test_two_connections_claim_unique_jobs(self):
        self.open_batch(8)
        second = self.open_store()
        self.addCleanup(second.close)
        claimed = []
        for _ in range(8):
            for store in (self.store, second):
                claim = store.claim_next(PROJECT, BATCH, REV, worker="w")
                if claim is not None:
                    claimed.append(claim.job.task_id)
                    break
        self.assertEqual(sorted(claimed), [f"T{index:02d}" for index in range(1, 9)])
        self.assertEqual(len(set(claimed)), 8)

    def test_threaded_claims_are_unique(self):
        self.open_batch(8)
        path = self.db_path
        clock = self.clock
        barrier = threading.Barrier(4)
        results = []
        errors = []

        def worker(number):
            try:
                store = BatchStore(path, clock=clock, timeout=10.0)
                barrier.wait(timeout=10)
                mine = []
                while True:
                    claim = store.claim_next(
                        PROJECT, BATCH, REV, worker=f"w{number}"
                    )
                    if claim is None:
                        break
                    mine.append(claim.job.task_id)
                store.close()
                results.append(mine)
            except Exception as exc:  # pragma: no cover - assertion reports it
                errors.append(exc)

        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(worker, index) for index in range(4)]
            for future in futures:
                future.result(timeout=30)

        self.assertEqual(errors, [])
        flattened = [task for chunk in results for task in chunk]
        self.assertEqual(sorted(flattened), [f"T{index:02d}" for index in range(1, 9)])
        self.assertEqual(len(set(flattened)), 8)
        self.assertEqual(
            self.kinds().count(EVENT_JOB_CLAIMED), 8
        )

    def test_claim_respects_available_at_after_retry(self):
        self.open_batch(2)
        claim = self.claim_task("T01")
        self.store.retry(
            PROJECT, BATCH, REV, "T01", token=claim.token, delay_seconds=30
        )
        self.assertIsNone(
            self.store.claim_task(PROJECT, BATCH, REV, "T01", worker="w")
        )
        self.clock.advance(30)
        again = self.store.claim_task(PROJECT, BATCH, REV, "T01", worker="w")
        self.assertIsNotNone(again)
        self.assertEqual(again.job.attempts, 2)

    def test_claim_validation(self):
        self.open_batch(2)
        with self.assertRaises(InvalidBatch):
            self.store.claim_next(PROJECT, BATCH, REV, worker="")
        with self.assertRaises(InvalidBatch):
            self.store.claim_next(PROJECT, BATCH, REV, worker="w", lease_seconds=0)
        with self.assertRaises(InvalidBatch):
            self.store.claim_next(
                PROJECT,
                BATCH,
                REV,
                worker="w",
                lease_seconds=close_batch.MAX_LEASE_SECONDS + 1,
            )
        with self.assertRaises(UnknownBatch):
            self.store.claim_next(PROJECT, "nope", REV, worker="w")

    def test_claim_events_carry_exact_member_identity(self):
        _, items = self.open_batch(1)
        claim = self.store.claim_next(PROJECT, BATCH, REV, worker="w")
        event = [
            item
            for item in self.store.events(PROJECT, BATCH, REV)
            if item["kind"] == EVENT_JOB_CLAIMED
        ][0]
        self.assertEqual(tuple(event), EVENT_KEYS)
        self.assertEqual(event["task_id"], "T01")
        self.assertEqual(event["thread_id"], items[0].thread_id)
        self.assertEqual(event["run_id"], items[0].run_id)
        self.assertEqual(event["build"], items[0].build)
        self.assertEqual(event["at"], claim.job.updated_at)
        self.assertTrue(event["at"].endswith("+00:00"))


# --------------------------------------------------------------------------
# transitions


class TransitionTests(BatchCase):
    def test_complete_requires_exact_thread_run_and_build(self):
        _, items = self.open_batch(1)
        claim = self.claim_task("T01")
        with self.assertRaises(IdentityMismatch):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token=claim.token,
                thread_id="other-thread",
                run_id=items[0].run_id,
                build=items[0].build,
            )
        with self.assertRaises(IdentityMismatch):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token=claim.token,
                thread_id=items[0].thread_id,
                run_id="other-run",
                build=items[0].build,
            )
        with self.assertRaises(IdentityMismatch):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token=claim.token,
                thread_id=items[0].thread_id,
                run_id=items[0].run_id,
                build="build-other",
            )
        self.assertEqual(self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_CLAIMED)
        self.assertNotIn(EVENT_JOB_COMPLETED, self.kinds())
        done = self.complete(claim)
        self.assertEqual(done.state, JOB_DONE)
        self.assertTrue(done.applied)

    def test_complete_with_wrong_token_is_rejected(self):
        self.open_batch(1)
        claim = self.claim_task("T01")
        with self.assertRaises(StaleClaim):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token="not-the-token",
                thread_id=claim.job.thread_id,
                run_id=claim.job.run_id,
                build=claim.job.build,
            )
        self.assertEqual(self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_CLAIMED)

    def test_idempotent_completion_replays_without_a_second_event(self):
        self.open_batch(1)
        claim = self.claim_task("T01")
        first = self.complete(claim, idempotency_key="done-1")
        self.clock.advance(60)
        second = self.complete(claim, idempotency_key="done-1")
        self.assertTrue(first.applied)
        self.assertFalse(second.applied)
        self.assertEqual(first.at, second.at)
        self.assertEqual(second.job.state, JOB_DONE)
        self.assertEqual(self.kinds().count(EVENT_JOB_COMPLETED), 1)
        with self.assertRaises(InvalidTransition):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token=claim.token,
                thread_id=claim.job.thread_id,
                run_id=claim.job.run_id,
                build=claim.job.build,
                idempotency_key="done-2",
            )
        self.assertEqual(self.kinds().count(EVENT_JOB_COMPLETED), 1)

    def test_failure_is_terminal_for_this_attempt_and_evented(self):
        self.open_batch(1)
        claim = self.claim_task("T01")
        failed = self.store.fail(
            PROJECT,
            BATCH,
            REV,
            "T01",
            token=claim.token,
            reason="reviewer missing",
            idempotency_key="fail-1",
        )
        self.assertEqual(failed.state, JOB_FAILED)
        self.assertTrue(failed.applied)
        job = self.store.job(PROJECT, BATCH, REV, "T01")
        self.assertEqual(job.state, JOB_FAILED)
        self.assertEqual(job.last_error, "reviewer missing")
        again = self.store.fail(
            PROJECT,
            BATCH,
            REV,
            "T01",
            token=claim.token,
            reason="reviewer missing",
            idempotency_key="fail-1",
        )
        self.assertFalse(again.applied)
        self.assertEqual(self.kinds().count(EVENT_JOB_FAILED), 1)
        with self.assertRaises(InvalidTransition):
            self.complete(claim)

    def test_retry_returns_job_to_pending_and_reclaims(self):
        self.open_batch(1)
        claim = self.claim_task("T01")
        retried = self.store.retry(
            PROJECT,
            BATCH,
            REV,
            "T01",
            token=claim.token,
            reason="delayed reviewer",
            delay_seconds=10,
            idempotency_key="retry-1",
        )
        self.assertEqual(retried.state, JOB_PENDING)
        self.assertTrue(retried.applied)
        self.assertEqual(retried.job.attempts, 1)
        self.assertIsNone(retried.job.claim_token)
        self.assertEqual(retried.job.last_error, "delayed reviewer")
        replay = self.store.retry(
            PROJECT,
            BATCH,
            REV,
            "T01",
            token=claim.token,
            reason="delayed reviewer",
            delay_seconds=10,
            idempotency_key="retry-1",
        )
        self.assertFalse(replay.applied)
        self.assertIsNone(
            self.store.claim_task(PROJECT, BATCH, REV, "T01", worker="w")
        )
        self.clock.advance(10)
        second = self.store.claim_task(PROJECT, BATCH, REV, "T01", worker="w")
        self.assertEqual(second.job.attempts, 2)
        self.assertNotEqual(second.token, claim.token)
        self.assertEqual(self.kinds().count(EVENT_JOB_RETRIED), 1)

    def test_retry_budget_is_bounded(self):
        self.open_batch(1, max_attempts=1)
        claim = self.claim_task("T01")
        with self.assertRaises(RetriesExhausted):
            self.store.retry(PROJECT, BATCH, REV, "T01", token=claim.token)
        self.assertEqual(self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_CLAIMED)
        self.store.fail(PROJECT, BATCH, REV, "T01", token=claim.token)
        self.assertEqual(self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_FAILED)

    def test_recover_requeues_expired_claim_once(self):
        self.open_batch(1)
        claim = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", lease_seconds=10
        )
        self.assertEqual(self.store.recover(PROJECT, BATCH, REV), ())
        self.clock.advance(10)
        recovered = self.store.recover(PROJECT, BATCH, REV)
        self.assertEqual(len(recovered), 1)
        job = recovered[0]
        self.assertEqual(job.state, JOB_PENDING)
        self.assertEqual(job.attempts, 1)
        self.assertIsNone(job.claim_token)
        self.assertEqual(job.last_error, "lease_expired")
        self.assertEqual(self.store.recover(PROJECT, BATCH, REV), ())
        self.assertEqual(self.kinds().count(EVENT_JOB_RECOVERED), 1)
        again = self.store.claim_next(PROJECT, BATCH, REV, worker="w")
        self.assertEqual(again.job.attempts, 2)
        self.assertNotEqual(again.token, claim.token)

    def test_recover_fails_when_attempt_budget_is_spent(self):
        self.open_batch(1, max_attempts=1)
        self.store.claim_next(PROJECT, BATCH, REV, worker="w", lease_seconds=1)
        self.clock.advance(1)
        recovered = self.store.recover(PROJECT, BATCH, REV)
        self.assertEqual(len(recovered), 1)
        job = self.store.job(PROJECT, BATCH, REV, "T01")
        self.assertEqual(job.state, JOB_FAILED)
        self.assertEqual(job.last_error, "lease_expired")
        self.assertEqual(self.kinds().count(EVENT_JOB_FAILED), 1)
        self.assertEqual(self.store.recover(PROJECT, BATCH, REV), ())

    def test_transitions_reject_unknown_or_incomplete_jobs(self):
        self.open_batch(1)
        with self.assertRaises(UnknownJob):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "NOPE",
                token="x",
                thread_id="thread-x",
                run_id="run-x",
            )
        claim = self.store.job(PROJECT, BATCH, REV, "T01")
        with self.assertRaises(InvalidTransition):
            self.store.complete(
                PROJECT,
                BATCH,
                REV,
                "T01",
                token="x",
                thread_id=claim.thread_id,
                run_id=claim.run_id,
                build=claim.build,
            )
        claim = self.claim_task("T01")
        self.store.fail(PROJECT, BATCH, REV, "T01", token=claim.token)
        with self.assertRaises(InvalidTransition):
            self.store.retry(PROJECT, BATCH, REV, "T01", token=claim.token)


# --------------------------------------------------------------------------
# finalisation and replay


class FinalizeTests(BatchCase):
    def test_seven_of_eight_is_incomplete_and_not_done(self):
        _, items = self.open_batch()
        self.complete_all(items[:7])
        report = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(report.status, FINAL_INCOMPLETE)
        self.assertFalse(report.applied)
        self.assertEqual(report.progress, "7/8")
        self.assertIn("jobs_pending", report.reasons)
        self.assertEqual(self.store.batch(PROJECT, BATCH, REV).state, BATCH_OPEN)
        self.assertNotIn(EVENT_BATCH_COMPLETED, self.kinds())
        self.assertNotIn("DONE", self.kinds())

    def test_eight_of_eight_completes_exactly_once(self):
        _, items = self.open_batch()
        self.complete_all(items)
        first = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(first.status, FINAL_COMPLETE)
        self.assertTrue(first.applied)
        self.assertTrue(first.ok)
        self.assertEqual(first.progress, "8/8")
        record = self.store.batch(PROJECT, BATCH, REV)
        self.assertEqual(record.state, BATCH_COMPLETE)
        self.assertIsNotNone(record.closed_at)
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)
        self.clock.advance(60)
        second = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(second.status, FINAL_COMPLETE)
        self.assertFalse(second.applied)
        self.assertEqual(second.progress, "8/8")
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)

    def test_eight_expected_members_versus_fifteen_repo_threads(self):
        _, items = self.open_batch(8)
        self.complete_all(items)
        observation = observed_for(items, extra=7)
        report = self.store.finalize(PROJECT, BATCH, REV, observed=observation)
        self.assertEqual(report.status, FINAL_COMPLETE)
        self.assertTrue(report.applied)
        self.assertTrue(report.ok)
        self.assertEqual(report.progress, "8/8")
        self.assertEqual(report.membership.observed_count, 15)
        self.assertEqual(report.membership.matched_count, 8)
        self.assertEqual(len(report.membership.extra), 7)
        self.assertIn("extra_members", report.reasons)
        self.assertNotEqual(report.progress, "15/15")
        self.assertIn(EVENT_MEMBERSHIP_EXTRA, self.kinds())
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)
        self.assertEqual(self.store.batch(PROJECT, BATCH, REV).state, BATCH_COMPLETE)

        again = self.store.finalize(PROJECT, BATCH, REV, observed=observation)
        self.assertFalse(again.applied)
        self.assertEqual(again.reasons, ("extra_members",))
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)
        self.assertEqual(self.kinds().count(EVENT_MEMBERSHIP_EXTRA), 1)

    def test_replay_eight_of_fifteen_with_duplicate_ticks_and_delayed_worker(self):
        _, items = self.open_batch(8)
        first = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        duplicate = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        self.assertFalse(duplicate.applied)
        self.assertEqual(duplicate.job.task_id, first.job.task_id)

        # The worker for the first member is delayed; the other seven finish.
        self.store.retry(
            PROJECT,
            BATCH,
            REV,
            first.job.task_id,
            token=first.token,
            reason="delayed reviewer",
            delay_seconds=60,
            idempotency_key="retry-1",
        )
        self.complete_all(items[1:])
        early = self.store.finalize(
            PROJECT, BATCH, REV, observed=observed_for(items, extra=7)
        )
        self.assertEqual(early.status, FINAL_INCOMPLETE)
        self.assertEqual(early.progress, "7/8")
        self.assertNotIn(EVENT_BATCH_COMPLETED, self.kinds())

        self.clock.advance(60)
        resumed = self.store.claim_task(
            PROJECT, BATCH, REV, first.job.task_id, worker="w"
        )
        self.assertEqual(resumed.job.attempts, 2)
        self.complete(resumed)
        report = self.store.finalize(
            PROJECT, BATCH, REV, observed=observed_for(items, extra=7)
        )
        self.assertEqual(report.status, FINAL_COMPLETE)
        self.assertTrue(report.ok)
        self.assertEqual(report.progress, "8/8")
        self.assertEqual(report.membership.observed_count, 15)
        self.assertEqual(self.kinds().count(EVENT_JOB_CLAIMED), 9)  # T01 claimed twice
        self.assertEqual(self.kinds().count(EVENT_JOB_RETRIED), 1)
        self.assertEqual(self.kinds().count(EVENT_MEMBERSHIP_EXTRA), 1)
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)

        # Duplicate finalisation and replay must not duplicate the report.
        again = self.store.finalize(
            PROJECT, BATCH, REV, observed=observed_for(items, extra=7)
        )
        self.assertFalse(again.applied)
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 1)
        self.assertEqual(self.kinds().count(EVENT_MEMBERSHIP_EXTRA), 1)

    def test_fifteen_expected_members_report_fifteen_of_fifteen(self):
        _, items = self.open_batch(15, prefix="F")
        self.complete_all(items)
        report = self.store.finalize(
            PROJECT, BATCH, REV, observed=observed_for(items)
        )
        self.assertEqual(report.status, FINAL_COMPLETE)
        self.assertEqual(report.progress, "15/15")
        self.assertTrue(report.membership.ok)
        self.assertEqual(report.reasons, ())

    def test_fifteen_observed_with_one_missing_expected_member_blocks(self):
        _, items = self.open_batch(8)
        self.complete_all(items)
        # Seven expected members plus eight unrelated repo threads: 15 observed,
        # but expected T08 is missing. The extra count must not mask that.
        observation = observed_for(items[:-1], extra=8)
        report = self.store.finalize(PROJECT, BATCH, REV, observed=observation)
        self.assertEqual(report.status, FINAL_BLOCKED)
        self.assertFalse(report.applied)
        self.assertEqual(report.progress, "7/8")
        self.assertIn("missing_members", report.reasons)
        self.assertIn("extra_members", report.reasons)
        self.assertIn(EVENT_MEMBERSHIP_MISMATCH, self.kinds())
        self.assertIn(EVENT_MEMBERSHIP_EXTRA, self.kinds())
        self.assertNotIn(EVENT_BATCH_COMPLETED, self.kinds())
        self.assertEqual(self.store.batch(PROJECT, BATCH, REV).state, BATCH_OPEN)
        self.assertEqual(self.kinds().count(EVENT_BATCH_COMPLETED), 0)

    def test_changed_expected_identity_blocks_completion(self):
        _, items = self.open_batch(2)
        self.complete_all(items)
        observation = list(observed_for(items))
        observation[1] = ObservedMember(
            thread_id=items[1].thread_id,
            run_id="run-stale",
            task_id=items[1].task_id,
            build=items[1].build,
        )
        report = self.store.finalize(PROJECT, BATCH, REV, observed=observation)
        self.assertEqual(report.status, FINAL_BLOCKED)
        self.assertIn("mismatched_members", report.reasons)
        self.assertNotIn(EVENT_BATCH_COMPLETED, self.kinds())
        self.assertEqual(self.store.batch(PROJECT, BATCH, REV).state, BATCH_OPEN)

    def test_failed_job_blocks_completion(self):
        _, items = self.open_batch(2)
        claim = self.claim_task(items[0].task_id)
        self.store.fail(PROJECT, BATCH, REV, items[0].task_id, token=claim.token)
        self.complete_all(items[1:])
        report = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(report.status, FINAL_INCOMPLETE)
        self.assertIn("jobs_failed", report.reasons)
        self.assertEqual(report.summary.failed, 1)
        self.assertNotIn(EVENT_BATCH_COMPLETED, self.kinds())

    def test_finalize_without_observation_still_uses_the_manifest(self):
        _, items = self.open_batch(8)
        self.complete_all(items)
        report = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(report.progress, "8/8")
        self.assertIsNone(report.membership)
        self.assertTrue(report.ok)

    def test_finalize_before_any_work_is_incomplete(self):
        self.open_batch(2)
        report = self.store.finalize(PROJECT, BATCH, REV)
        self.assertEqual(report.status, FINAL_INCOMPLETE)
        self.assertEqual(report.progress, "0/2")
        self.assertIn("jobs_pending", report.reasons)
        self.assertEqual(self.kinds(), [EVENT_BATCH_OPENED])

    def test_finalize_report_is_json_native(self):
        _, items = self.open_batch(2)
        self.complete_all(items)
        report = self.store.finalize(
            PROJECT, BATCH, REV, observed=observed_for(items, extra=1)
        )
        payload = json.loads(json.dumps(report.to_dict(), sort_keys=True))
        self.assertEqual(payload["status"], FINAL_COMPLETE)
        self.assertEqual(payload["progress"], "2/2")
        self.assertEqual(payload["counts"], {
            "expected": 2,
            "done": 2,
            "failed": 0,
            "pending": 0,
            "claimed": 0,
        })
        self.assertEqual(payload["membership"]["observed_count"], 3)


# --------------------------------------------------------------------------
# restart, events and safety


class RestartTests(BatchCase):
    def restart(self):
        path = self.db_path
        clock = self.clock
        self.store.close()
        self.store = BatchStore(path, clock=clock, timeout=10.0)
        return self.store

    def test_manifest_jobs_and_events_survive_restart(self):
        _, items = self.open_batch(3)
        claim = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        before_events = self.store.events(PROJECT, BATCH, REV)
        before_summary = self.store.summary(PROJECT, BATCH, REV).to_dict()
        self.restart()
        self.assertEqual(
            self.store.events(PROJECT, BATCH, REV), before_events
        )
        self.assertEqual(
            self.store.summary(PROJECT, BATCH, REV).to_dict(), before_summary
        )
        replay = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", idempotency_key="tick-1"
        )
        self.assertEqual(replay.job.task_id, claim.job.task_id)
        self.assertEqual(replay.token, claim.token)
        self.assertFalse(replay.applied)
        self.complete(replay)
        self.assertEqual(self.store.job(PROJECT, BATCH, REV, "T01").state, JOB_DONE)
        self.assertEqual(self.kinds().count(EVENT_JOB_CLAIMED), 1)

    def test_expired_claim_is_recovered_after_restart(self):
        self.open_batch(1)
        claim = self.store.claim_next(
            PROJECT, BATCH, REV, worker="w", lease_seconds=5
        )
        self.restart()
        self.clock.advance(5)
        recovered = self.store.recover(PROJECT, BATCH, REV)
        self.assertEqual(len(recovered), 1)
        self.assertEqual(recovered[0].state, JOB_PENDING)
        again = self.store.claim_next(PROJECT, BATCH, REV, worker="w")
        self.assertNotEqual(again.token, claim.token)
        self.assertEqual(again.job.attempts, 2)

    def test_completed_batch_and_event_stream_survive_restart(self):
        _, items = self.open_batch(2)
        self.complete_all(items)
        self.assertTrue(self.store.finalize(PROJECT, BATCH, REV).applied)
        before = self.store.events(PROJECT, BATCH, REV)
        self.restart()
        after = self.store.events(PROJECT, BATCH, REV)
        self.assertEqual(before, after)
        report = self.store.finalize(PROJECT, BATCH, REV)
        self.assertFalse(report.applied)
        self.assertEqual(report.progress, "2/2")
        self.assertEqual(
            [event["kind"] for event in self.store.events(PROJECT, BATCH, REV)],
            [event["kind"] for event in before],
        )

    def test_event_pagination_and_kind_filter(self):
        _, items = self.open_batch(2)
        self.complete_all(items)
        all_events = self.store.events(PROJECT, BATCH, REV)
        self.assertGreaterEqual(len(all_events), 5)
        page = self.store.events(PROJECT, BATCH, REV, after_seq=1, limit=2)
        self.assertEqual(page, all_events[1:3])
        claims = self.store.events(
            PROJECT, BATCH, REV, kind=EVENT_JOB_CLAIMED
        )
        self.assertEqual(len(claims), 2)
        self.assertTrue(all(event["kind"] == EVENT_JOB_CLAIMED for event in claims))
        with self.assertRaises(InvalidBatch):
            self.store.events(PROJECT, BATCH, REV, limit=0)
        with self.assertRaises(InvalidBatch):
            self.store.events(PROJECT, BATCH, REV, kind="unknown")

    def test_every_event_has_exact_keys_and_utc_timestamp(self):
        _, items = self.open_batch(2)
        self.complete_all(items)
        self.store.finalize(PROJECT, BATCH, REV)
        for event in self.store.events(PROJECT, BATCH, REV):
            self.assertEqual(tuple(event), EVENT_KEYS)
            moment = datetime.fromisoformat(event["at"])
            self.assertEqual(moment.utcoffset(), timedelta(0))
            self.assertEqual(event["project"], PROJECT)
            self.assertEqual(event["batch_id"], BATCH)
            self.assertEqual(event["revision"], REV)
        kinds = {event["kind"] for event in self.store.events(PROJECT, BATCH, REV)}
        self.assertEqual(
            kinds,
            {
                EVENT_BATCH_OPENED,
                EVENT_JOB_CLAIMED,
                EVENT_JOB_COMPLETED,
                EVENT_BATCH_COMPLETED,
            },
        )

    def test_summary_is_deterministic_across_restart(self):
        _, items = self.open_batch(2)
        claim = self.claim_task(items[0].task_id)
        self.complete(claim)
        before = self.store.summary(PROJECT, BATCH, REV).to_dict()
        self.restart()
        after = self.store.summary(PROJECT, BATCH, REV).to_dict()
        self.assertEqual(before, after)
        self.assertEqual(after["progress"], "1/2")
        self.assertEqual(after["pending"], 1)
        self.assertEqual(after["done"], 1)

    def test_schema_version_is_recorded_once(self):
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT value FROM meta WHERE key='schema_version'"
            ).fetchone()
        self.assertEqual(row, (str(close_batch.SCHEMA_VERSION),))
        self.restart()
        with sqlite3.connect(self.db_path) as conn:
            rows = conn.execute(
                "SELECT value FROM meta WHERE key='schema_version'"
            ).fetchall()
        self.assertEqual(rows, [(str(close_batch.SCHEMA_VERSION),)])

    def test_context_manager_closes_and_default_clock_is_utc(self):
        path = self.root / "default-clock.sqlite3"
        with BatchStore(path) as store:
            store.open_batch(PROJECT, BATCH, REV, suite=SUITE, members=members(1))
            event = store.events(PROJECT, BATCH, REV)[0]
            self.assertTrue(event["at"].endswith("+00:00"))
        with self.assertRaises(sqlite3.ProgrammingError):
            store.events(PROJECT, BATCH, REV)

    def test_naive_clock_is_rejected(self):
        naive = BatchStore(
            self.root / "naive.sqlite3",
            clock=lambda: datetime(2026, 12, 30, 10, 0, 0),
        )
        self.addCleanup(naive.close)
        with self.assertRaises(InvalidBatch):
            naive.open_batch(PROJECT, BATCH, REV, suite=SUITE, members=members(1))

    def test_to_dict_values_are_json_native(self):
        _, items = self.open_batch(2)
        claim = self.claim_task(items[0].task_id)
        transition = self.complete(claim)
        report = self.store.membership(PROJECT, BATCH, REV, observed_for(items))
        for value in (
            claim,
            transition,
            report,
            self.store.batch(PROJECT, BATCH, REV),
            self.store.job(PROJECT, BATCH, REV, items[0].task_id),
            self.store.summary(PROJECT, BATCH, REV),
        ):
            json.dumps(value.to_dict(), sort_keys=True)


class SafetyTests(unittest.TestCase):
    def test_module_imports_only_stdlib_and_has_no_live_paths(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        imports = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    imports.add("." * node.level + (node.module or ""))
                elif node.module:
                    imports.add(node.module.split(".")[0])
        forbidden = {
            "subprocess",
            "socket",
            "ssl",
            "http",
            "urllib",
            "requests",
            "webbrowser",
            "slp",
        }
        self.assertEqual(imports & forbidden, set())
        source = MODULE.read_text(encoding="utf-8")
        for needle in (
            "run_t3",
            "T3Adapter",
            "tiroot-supervisor",
            "crontab",
            "telegram",
            "state/",
        ):
            self.assertNotIn(needle, source)

    def test_event_contract_constant_is_exact(self):
        self.assertEqual(
            EVENT_KEYS,
            (
                "project",
                "batch_id",
                "revision",
                "task_id",
                "thread_id",
                "run_id",
                "build",
                "kind",
                "at",
            ),
        )
        self.assertEqual(len(set(EVENT_KEYS)), len(EVENT_KEYS))

    def test_no_wall_clock_or_randomness_imports(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        self.assertNotIn("random", imported)
        self.assertNotIn("uuid", imported)
        self.assertNotIn("secrets", imported)
        # The clock is injectable; the default is an explicit UTC datetime.
        self.assertNotIn("time.time", MODULE.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
