#!/usr/bin/env python3
"""Tests for slp/monitor.py (phase 05). Stdlib only, temp state only.

The monitor is offline: no live T3 call, no socket, no dispatch, no store
database opened by the module. One normalization test builds a real temp
``Store.snapshot()`` so the replay format cannot silently drift from phase 01.
"""

import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp import monitor
from slp.store import Store

ROOT = Path(__file__).resolve().parents[1]
BASE = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


class MonitorCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.state_path = self.root / "monitor.json"

    # -- fixtures ----------------------------------------------------------

    def at(self, seconds=0):
        return (BASE + timedelta(seconds=seconds)).isoformat().replace(
            "+00:00", "Z"
        )

    def task(self, **overrides):
        data = {
            "id": "T1",
            "project": "tiroot-workflow",
            "scope": "pilot",
            "state": "IMPLEMENTING",
            "revision": 5,
            "attempt": 1,
            "owner": "pi",
            "thread_id": None,
            "latest_run_id": None,
            "build": "build-1",
            "releaseRequired": False,
            "resume_state": None,
            "reason": None,
            "accepted_by": None,
            "updated_at": self.at(0),
        }
        data.update(overrides)
        return data

    def snap(
        self,
        task=None,
        *,
        required=("unit",),
        checks=None,
        findings=None,
        assignments=None,
    ):
        return {
            "task": self.task() if task is None else task,
            "required_checks": list(required),
            "checks": list(checks or ()),
            "findings": list(findings or ()),
            "assignments": list(assignments or ()),
        }

    def check(
        self,
        name="unit",
        verdict="pass",
        *,
        attempt=1,
        revision=5,
        build="build-1",
        evidence="proofs/unit.txt",
    ):
        return {
            "name": name,
            "verdict": verdict,
            "attempt": attempt,
            "revision": revision,
            "build": build,
            "evidence": evidence,
        }

    def finding(
        self,
        finding_id="F1",
        verdict="blocker",
        status="OPEN",
        *,
        revision=4,
        attempt=1,
        evidence="proofs/f.md",
        owner="qa",
        next_step="fix",
    ):
        return {
            "id": finding_id,
            "verdict": verdict,
            "status": status,
            "revision": revision,
            "attempt": attempt,
            "evidence": evidence,
            "owner": owner,
            "next": next_step,
        }

    def frame(self, seq, seconds, *snapshots):
        return {"seq": seq, "at": self.at(seconds), "tasks": list(snapshots)}

    def doc(self, *frames, batch="pilot-1"):
        return {"v": 1, "batch": batch, "frames": list(frames)}

    def replay(self, raw, state=None):
        return monitor.apply_document(monitor.parse_document(raw), state)

    def kinds(self, result):
        return [item.kind for item in result.notifications]

    def blockers(self, result):
        return [item for item in result.notifications if item.kind == "blocker"]

    def write_doc(self, raw, name="replay.json"):
        path = self.root / name
        path.write_text(json.dumps(raw), encoding="utf-8")
        return path

    def run_cli(self, argv):
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = monitor.main(argv)
        return code, stdout.getvalue(), stderr.getvalue()


class NormalizeTest(MonitorCase):
    def test_store_snapshot_is_accepted_and_notifies(self):
        project = self.root / "project"
        (project / "proofs").mkdir(parents=True)
        (project / "proofs" / "unit.txt").write_text("ok", encoding="utf-8")
        store = Store(self.root / "store.sqlite3", evidence_root=project)
        self.addCleanup(store.close)
        task = store.create_task(
            "T1", project="demo", goal="goal", scope="scope", checks=["unit"]
        )
        task = store.plan("T1", expected_revision=task.revision, actor="lead")
        task = store.mark_ready(
            "T1", expected_revision=task.revision, actor="lead"
        )
        task = store.claim("T1", "pi", expected_revision=task.revision)
        task = store.set_build(
            "T1", "build-1", expected_revision=task.revision, actor="pi"
        )
        task = store.start_verification(
            "T1", expected_revision=task.revision, actor="pi"
        )
        store.record_check(
            "T1",
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=store.get("T1").revision,
            actor="pi",
        )
        store.record_finding(
            "T1",
            "F1",
            verdict="blocker",
            evidence="proofs/unit.txt",
            expected_revision=store.get("T1").revision,
            actor="qa",
            owner="pi",
            next_step="fix it",
        )
        snapshot = store.snapshot("T1")
        view = monitor.normalize_snapshot(snapshot)
        self.assertEqual(view.state, "VERIFYING")
        self.assertEqual(view.required_checks, ("unit",))
        self.assertEqual([item.id for item in view.findings], ["F1"])
        self.assertEqual(view.findings[0].status, "OPEN")
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        self.assertEqual(len(result.notifications), 1)
        blocker = result.notifications[0]
        self.assertEqual(blocker.kind, "blocker")
        self.assertEqual(blocker.payload["finding"], "F1")
        self.assertEqual(blocker.payload["findingRevision"], 6)

    def test_rejects_unknown_state(self):
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.normalize_snapshot(
                self.snap(task=self.task(state="NOT_A_STATE"))
            )

    def test_rejects_future_finding_attempt_and_revision(self):
        with self.subTest(field="attempt"):
            with self.assertRaises(monitor.InvalidSnapshot):
                monitor.normalize_snapshot(
                    self.snap(findings=[self.finding(attempt=2)])
                )
        with self.subTest(field="revision"):
            with self.assertRaises(monitor.InvalidSnapshot):
                monitor.normalize_snapshot(
                    self.snap(findings=[self.finding(revision=6)])
                )

    def test_rejects_future_check(self):
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.normalize_snapshot(self.snap(checks=[self.check(attempt=2)]))

    def test_rejects_duplicate_tasks_in_frame(self):
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.parse_document(
                self.doc(self.frame(1, 0, self.snap(), self.snap()))
            )

    def test_release_required_accepts_snake_case(self):
        task = self.task(state="ACCEPTED")
        task.pop("releaseRequired")
        task["release_required"] = True
        view = monitor.normalize_snapshot(self.snap(task=task))
        self.assertTrue(view.release_required)

    def test_ignores_free_text_and_closed_blocker_mentions(self):
        task = self.task(
            state="REVIEWING",
            goal="blocker GHOST must be ignored",
            blockers=["GHOST"],
            blocker_mentions=["GHOST"],
        )
        snapshot = self.snap(
            task=task,
            findings=[
                self.finding("NIT", verdict="nit"),
                self.finding("OLD", status="RESOLVED"),
                self.finding("SUP", status="SUPERSEDED"),
                self.finding("REJ", status="REJECTED"),
            ],
        )
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        self.assertEqual(self.kinds(result), ["task_state"])
        self.assertEqual(self.blockers(result), [])

    def test_carried_blocker_from_an_older_attempt_is_not_hidden(self):
        task = self.task(state="REVIEWING", attempt=2, revision=6, build=None)
        snapshot = self.snap(
            task=task,
            findings=[self.finding("F1", revision=4, attempt=1)],
        )
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        blockers = self.blockers(result)
        self.assertEqual(len(blockers), 1)
        self.assertEqual(blockers[0].payload["recordedAttempt"], 1)
        self.assertEqual(blockers[0].payload["attempt"], 2)
        self.assertTrue(blockers[0].payload["carried"])

    def test_confirmed_assignment_must_match_bound_run(self):
        task = self.task(thread_id="mcp:t1", latest_run_id="run:1")
        assignment = {
            "task": "T1",
            "revision": 5,
            "attempt": 1,
            "state": "confirmed",
            "threadId": "mcp:t1",
            "latestRunId": "run:2",
        }
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.normalize_snapshot(
                self.snap(task=task, assignments=[assignment])
            )

    def test_multiple_confirmed_assignments_are_rejected(self):
        task = self.task(thread_id="mcp:t1", latest_run_id="run:1")
        assignments = [
            {
                "task": "T1",
                "revision": 5,
                "attempt": 1,
                "state": "confirmed",
                "threadId": "mcp:t1",
                "latestRunId": "run:1",
            },
            {
                "task": "T1",
                "revision": 5,
                "attempt": 1,
                "state": "confirmed",
                "threadId": "mcp:t1",
                "latestRunId": "run:1",
            },
        ]
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.normalize_snapshot(
                self.snap(task=task, assignments=assignments)
            )

    def test_pending_new_run_may_keep_the_old_bound_run(self):
        task = self.task(
            attempt=2,
            revision=6,
            thread_id="mcp:old",
            latest_run_id="run:old",
        )
        assignments = [
            {
                "task": "T1",
                "revision": 5,
                "attempt": 1,
                "state": "confirmed",
                "threadId": "mcp:old",
                "latestRunId": "run:old",
            },
            {
                "task": "T1",
                "revision": 6,
                "attempt": 2,
                "state": "pending",
            },
        ]
        view = monitor.normalize_snapshot(
            self.snap(task=task, assignments=assignments)
        )
        self.assertEqual(view.attempt, 2)
        self.assertEqual(len(view.assignments), 2)

    def test_missing_frame_at_uses_the_latest_task_timestamp(self):
        frame = {
            "seq": 1,
            "tasks": [
                self.snap(
                    task=self.task(state="REVIEWING", updated_at=self.at(30))
                )
            ],
        }
        document = monitor.parse_document(
            {"v": 1, "batch": "pilot-1", "frames": [frame]}
        )
        result = monitor.apply_document(document)
        self.assertEqual(result.notifications[0].at, self.at(30))

    def test_document_validation(self):
        cases = {
            "empty frames": {"v": 1, "batch": "b", "frames": []},
            "bad version": {
                "v": 2,
                "batch": "b",
                "frames": [self.frame(1, 0, self.snap())],
            },
            "missing batch": {"v": 1, "frames": [self.frame(1, 0, self.snap())]},
            "duplicate seq": self.doc(
                self.frame(1, 0, self.snap()),
                self.frame(1, 1, self.snap()),
            ),
            "frame batch mismatch": self.doc(
                {"seq": 1, "at": self.at(0), "batch": "other", "tasks": [self.snap()]}
            ),
            "bad at": {
                "v": 1,
                "batch": "b",
                "frames": [{"seq": 1, "at": "not-a-time", "tasks": []}],
            },
            "tasks not a list": {
                "v": 1,
                "batch": "b",
                "frames": [{"seq": 1, "at": self.at(0), "tasks": "no"}],
            },
        }
        for name, raw in cases.items():
            with self.subTest(name=name):
                with self.assertRaises(monitor.InvalidSnapshot):
                    monitor.parse_document(raw)


class ReplayTest(MonitorCase):
    def test_first_quiet_state_is_a_silent_baseline(self):
        result = self.replay(self.doc(self.frame(1, 0, self.snap())))
        self.assertEqual(result.notifications, ())

    def test_first_attention_state_notifies(self):
        result = self.replay(
            self.doc(
                self.frame(1, 0, self.snap(task=self.task(state="REVIEWING")))
            )
        )
        self.assertEqual(self.kinds(result), ["task_state"])
        payload = result.notifications[0].payload
        self.assertIsNone(payload["from"])
        self.assertEqual(payload["to"], "REVIEWING")

    def test_transition_emits_once_and_silent_revisions_do_not_repeat(self):
        first = self.replay(self.doc(self.frame(1, 0, self.snap())))
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    60,
                    self.snap(task=self.task(state="REVIEWING", revision=6)),
                )
            ),
            first.state,
        )
        self.assertEqual(self.kinds(second), ["task_state"])
        third = self.replay(
            self.doc(
                self.frame(
                    3,
                    120,
                    self.snap(task=self.task(state="REVIEWING", revision=7)),
                )
            ),
            second.state,
        )
        self.assertEqual(third.notifications, ())

    def test_attempt_change_with_same_state_notifies(self):
        first = self.replay(self.doc(self.frame(1, 0, self.snap())))
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    10,
                    self.snap(
                        task=self.task(
                            attempt=2,
                            revision=6,
                            reason="handoff",
                        )
                    ),
                )
            ),
            first.state,
        )
        self.assertEqual(self.kinds(second), ["task_state"])
        payload = second.notifications[0].payload
        self.assertEqual(payload["from"], "IMPLEMENTING")
        self.assertEqual(payload["to"], "IMPLEMENTING")
        self.assertEqual(payload["previousAttempt"], 1)
        self.assertEqual(payload["attempt"], 2)

    def test_missed_states_are_reported_not_fabricated(self):
        result = self.replay(
            self.doc(
                self.frame(1, 0, self.snap()),
                self.frame(
                    2,
                    60,
                    self.snap(task=self.task(state="DONE", revision=7)),
                ),
            )
        )
        task_states = [
            item for item in result.notifications if item.kind == "task_state"
        ]
        self.assertEqual(len(task_states), 1)
        self.assertEqual(
            task_states[0].payload["missed"],
            ["VERIFYING", "REVIEWING", "ACCEPTED"],
        )
        self.assertTrue(
            all(item.payload.get("to") not in {"VERIFYING", "REVIEWING", "ACCEPTED"}
                for item in task_states)
        )

    def test_release_path_reports_release_steps(self):
        accepted = self.task(
            state="ACCEPTED", revision=6, releaseRequired=True
        )
        first = self.replay(self.doc(self.frame(1, 0, self.snap(task=accepted))))
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(
                            state="DONE", revision=7, releaseRequired=True
                        )
                    ),
                )
            ),
            first.state,
        )
        task_states = [
            item for item in second.notifications if item.kind == "task_state"
        ]
        self.assertEqual(len(task_states), 1)
        self.assertEqual(
            task_states[0].payload["missed"],
            ["RELEASED", "LIVE_VERIFIED"],
        )

    def test_local_accepted_to_done_has_no_false_missed_states(self):
        accepted = self.task(state="ACCEPTED", revision=6)
        first = self.replay(self.doc(self.frame(1, 0, self.snap(task=accepted))))
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(task=self.task(state="DONE", revision=7)),
                )
            ),
            first.state,
        )
        task_states = [
            item for item in second.notifications if item.kind == "task_state"
        ]
        self.assertEqual(len(task_states), 1)
        self.assertEqual(task_states[0].payload["missed"], [])

    def test_rework_is_a_reset_not_a_missed_path(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1, 0, self.snap(task=self.task(state="REVIEWING", revision=6))
                )
            )
        )
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(
                            state="READY",
                            attempt=2,
                            revision=7,
                            reason="rework",
                            build=None,
                        )
                    ),
                )
            ),
            first.state,
        )
        task_states = [
            item for item in second.notifications if item.kind == "task_state"
        ]
        self.assertEqual(len(task_states), 1)
        self.assertEqual(task_states[0].payload["missed"], [])

    def test_stale_task_older_attempt_is_skipped(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(state="REVIEWING", attempt=2, revision=8)
                    ),
                )
            )
        )
        second = self.replay(
            self.doc(self.frame(2, 60, self.snap())),
            first.state,
        )
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.state.stats["stale_tasks"], 1)
        self.assertEqual(second.diagnostics[0]["reason"], "older_attempt")
        self.assertEqual(second.state.tasks["T1"].attempt, 2)

    def test_stale_task_older_revision_is_skipped(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(task=self.task(state="REVIEWING", revision=8)),
                )
            )
        )
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    60,
                    self.snap(task=self.task(state="VERIFYING", revision=7)),
                )
            ),
            first.state,
        )
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.diagnostics[0]["reason"], "older_revision")
        self.assertEqual(second.state.tasks["T1"].state, "REVIEWING")

    def test_stale_frame_with_conflicting_content_is_skipped(self):
        first = self.replay(
            self.doc(self.frame(1, 0, self.snap()))
        )
        second = self.replay(
            self.doc(
                self.frame(
                    1,
                    60,
                    self.snap(task=self.task(state="REVIEWING", revision=6)),
                )
            ),
            first.state,
        )
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.stale_frames, 1)
        self.assertEqual(second.diagnostics[0]["reason"], "content_conflict")
        self.assertEqual(second.state.tasks["T1"].state, "IMPLEMENTING")

    def test_duplicate_frame_is_deduplicated(self):
        document = self.doc(
            self.frame(
                1, 0, self.snap(task=self.task(state="REVIEWING", revision=6))
            )
        )
        first = self.replay(document)
        second = self.replay(document, first.state)
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.duplicate_frames, 1)
        self.assertEqual(second.state.stats["notifications"], 1)

    def test_new_finding_at_the_same_revision_notifies(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1, 0, self.snap(task=self.task(state="REVIEWING", revision=5))
                )
            )
        )
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=5),
                        findings=[self.finding()],
                    ),
                )
            ),
            first.state,
        )
        self.assertEqual(self.kinds(second), ["blocker"])

    def test_state_change_without_revision_is_rejected(self):
        first = self.replay(self.doc(self.frame(1, 0, self.snap())))
        with self.assertRaises(monitor.InvalidSnapshot):
            self.replay(
                self.doc(
                    self.frame(
                        2,
                        30,
                        self.snap(task=self.task(state="REVIEWING", revision=5)),
                    )
                ),
                first.state,
            )

    def test_new_attempt_without_revision_bump_is_rejected(self):
        first = self.replay(self.doc(self.frame(1, 0, self.snap())))
        with self.assertRaises(monitor.InvalidSnapshot):
            self.replay(
                self.doc(
                    self.frame(
                        2,
                        30,
                        self.snap(
                            task=self.task(
                                state="REVIEWING", attempt=2, revision=5
                            )
                        ),
                    )
                ),
                first.state,
            )

    def test_new_attempt_with_lower_revision_is_rejected(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(task=self.task(state="REVIEWING", revision=8)),
                )
            )
        )
        with self.assertRaises(monitor.InvalidSnapshot):
            self.replay(
                self.doc(
                    self.frame(
                        2,
                        30,
                        self.snap(
                            task=self.task(
                                state="IMPLEMENTING", attempt=2, revision=7
                            )
                        ),
                    )
                ),
                first.state,
            )

    def test_frame_gap_is_reported_without_fabricating_frames(self):
        result = self.replay(
            self.doc(
                self.frame(1, 0, self.snap()),
                self.frame(
                    3,
                    60,
                    self.snap(task=self.task(state="REVIEWING", revision=6)),
                ),
            )
        )
        self.assertEqual(result.frame_gaps, 1)
        self.assertEqual(result.diagnostics[0]["kind"], "frame_gap")
        self.assertEqual(self.kinds(result), ["task_state"])

    def test_empty_frame_applies_but_never_finalizes(self):
        result = self.replay(self.doc(self.frame(1, 0)))
        self.assertEqual(result.applied_frames, 1)
        self.assertEqual(result.notifications, ())
        self.assertFalse(result.batch_final)

    def test_missing_terminal_task_blocks_final(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(id="T1", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(id="T2", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(id="T3", state="VERIFYING", revision=4)
                    ),
                )
            )
        )
        self.assertFalse(first.batch_final)
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(id="T2", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(id="T3", state="DONE", revision=7)
                    ),
                )
            ),
            first.state,
        )
        self.assertFalse(second.batch_final)
        self.assertEqual(second.diagnostics[-1]["kind"], "final_blocked")
        self.assertEqual(second.diagnostics[-1]["missing"], ["T1"])
        third = self.replay(
            self.doc(
                self.frame(
                    3,
                    60,
                    self.snap(
                        task=self.task(id="T1", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(id="T2", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(id="T3", state="DONE", revision=7)
                    ),
                )
            ),
            second.state,
        )
        self.assertTrue(third.batch_final)
        self.assertEqual(
            [item.kind for item in third.notifications], ["batch_final"]
        )


class BlockerTest(MonitorCase):
    def test_blocker_and_issue_payloads_identify_finding_and_revision(self):
        snapshot = self.snap(
            task=self.task(state="REVIEWING"),
            findings=[
                self.finding("F1", verdict="blocker", revision=4),
                self.finding("F2", verdict="issue", revision=5),
                self.finding("N1", verdict="nit", revision=5),
            ],
        )
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        blockers = self.blockers(result)
        self.assertEqual(
            [item.payload["finding"] for item in blockers], ["F1", "F2"]
        )
        self.assertEqual(
            [item.payload["findingRevision"] for item in blockers], [4, 5]
        )
        self.assertEqual(
            [item.payload["verdict"] for item in blockers], ["blocker", "issue"]
        )
        self.assertEqual(blockers[0].payload["revision"], 5)
        self.assertEqual(blockers[0].payload["attempt"], 1)
        self.assertFalse(blockers[0].payload["carried"])
        self.assertNotEqual(blockers[0].key, blockers[1].key)

    def test_blocker_is_not_repeated_when_task_revision_moves(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=5),
                        findings=[self.finding()],
                    ),
                )
            )
        )
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=6),
                        findings=[self.finding()],
                    ),
                )
            ),
            first.state,
        )
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.state.stats["notifications_suppressed"], 1)
        self.assertEqual(len(self.blockers(first)), 1)

    def test_new_blocker_after_rework_notifies_but_old_one_does_not(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=5),
                        findings=[self.finding("F1", revision=4)],
                    ),
                )
            )
        )
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(
                            attempt=2,
                            revision=6,
                            state="IMPLEMENTING",
                            build=None,
                        ),
                        findings=[
                            self.finding("F1", revision=4),
                            self.finding("F2", revision=6, attempt=2),
                        ],
                    ),
                )
            ),
            first.state,
        )
        blockers = self.blockers(second)
        self.assertEqual([item.payload["finding"] for item in blockers], ["F2"])
        self.assertEqual(blockers[0].payload["recordedAttempt"], 2)

    def test_closed_findings_never_notify(self):
        snapshot = self.snap(
            task=self.task(state="REVIEWING"),
            findings=[
                self.finding("R", status="RESOLVED"),
                self.finding("S", status="SUPERSEDED"),
                self.finding("J", status="REJECTED"),
                self.finding("N", verdict="nit"),
            ],
        )
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        self.assertEqual(self.blockers(result), [])

    def test_open_blocker_on_done_blocks_batch_final(self):
        snapshot = self.snap(
            task=self.task(state="DONE", revision=7),
            findings=[self.finding()],
        )
        result = self.replay(self.doc(self.frame(1, 0, snapshot)))
        self.assertTrue(any(item.kind == "blocker" for item in result.notifications))
        self.assertFalse(result.batch_final)
        self.assertEqual(result.diagnostics[-1]["kind"], "final_blocked")
        self.assertEqual(result.diagnostics[-1]["reason"], "open_blockers")


class BatchFinalTest(MonitorCase):
    def done(self, task_id, revision=7, **overrides):
        return self.snap(
            task=self.task(id=task_id, state="DONE", revision=revision, **overrides)
        )

    def test_final_only_after_every_task_is_terminal(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.done("T1"),
                    self.snap(
                        task=self.task(id="T2", state="VERIFYING", revision=4)
                    ),
                )
            )
        )
        self.assertFalse(first.batch_final)
        second = self.replay(
            self.doc(self.frame(2, 30, self.done("T1"), self.done("T2"))),
            first.state,
        )
        self.assertTrue(second.batch_final)
        finals = [item for item in second.notifications if item.kind == "batch_final"]
        self.assertEqual(len(finals), 1)
        self.assertEqual(finals[0].payload["outcome"], "done")
        self.assertEqual(finals[0].payload["tasks"], 2)
        self.assertEqual(finals[0].payload["done"], 2)

    def test_accepted_released_and_live_verified_are_not_final(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(id="T1", state="ACCEPTED", revision=6)
                    ),
                    self.snap(
                        task=self.task(
                            id="T2",
                            state="RELEASED",
                            revision=7,
                            releaseRequired=True,
                        )
                    ),
                )
            )
        )
        self.assertFalse(first.batch_final)
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(id="T1", state="ACCEPTED", revision=6)
                    ),
                    self.snap(
                        task=self.task(
                            id="T2",
                            state="LIVE_VERIFIED",
                            revision=8,
                            releaseRequired=True,
                        )
                    ),
                )
            ),
            first.state,
        )
        self.assertFalse(second.batch_final)
        third = self.replay(
            self.doc(
                self.frame(
                    3,
                    60,
                    self.done("T1"),
                    self.done("T2", revision=9, releaseRequired=True),
                )
            ),
            second.state,
        )
        self.assertTrue(third.batch_final)
        self.assertEqual(
            third.notifications[-1].payload["outcome"], "done"
        )

    def test_final_is_not_repeated_by_a_later_terminal_frame(self):
        first = self.replay(
            self.doc(self.frame(1, 0, self.done("T1"), self.done("T2")))
        )
        self.assertTrue(first.batch_final)
        second = self.replay(
            self.doc(self.frame(2, 60, self.done("T1"), self.done("T2"))),
            first.state,
        )
        self.assertTrue(second.batch_final)
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.state.stats["batch_finals"], 1)

    def test_stale_task_in_the_final_frame_blocks_final(self):
        first = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.done("T1", revision=10),
                    self.done("T2", revision=10),
                    self.snap(
                        task=self.task(
                            id="T3", state="VERIFYING", revision=5
                        )
                    ),
                )
            )
        )
        self.assertFalse(first.batch_final)
        second = self.replay(
            self.doc(
                self.frame(
                    2,
                    30,
                    self.done("T1", revision=9),
                    self.done("T2", revision=10),
                    self.done("T3", revision=6),
                )
            ),
            first.state,
        )
        self.assertFalse(second.batch_final)
        self.assertEqual(second.diagnostics[-1]["kind"], "final_blocked")
        self.assertEqual(second.diagnostics[-1]["reason"], "stale_tasks")
        third = self.replay(
            self.doc(
                self.frame(
                    3,
                    60,
                    self.done("T1", revision=10),
                    self.done("T2", revision=10),
                    self.done("T3", revision=6),
                )
            ),
            second.state,
        )
        self.assertTrue(third.batch_final)
        self.assertEqual(
            [item.kind for item in third.notifications], ["batch_final"]
        )

    def test_closed_batch_reports_superseded_and_rolled_back(self):
        result = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.done("T1"),
                    self.snap(
                        task=self.task(
                            id="T2", state="SUPERSEDED", revision=6
                        )
                    ),
                    self.snap(
                        task=self.task(
                            id="T3", state="ROLLED_BACK", revision=8
                        )
                    ),
                )
            )
        )
        final = result.notifications[-1]
        self.assertEqual(final.kind, "batch_final")
        self.assertEqual(final.payload["outcome"], "closed")
        self.assertEqual(final.payload["done"], 1)
        self.assertEqual(final.payload["superseded"], 1)
        self.assertEqual(final.payload["rolledBack"], 1)
        self.assertEqual(final.payload["tasks"], 3)


class PersistenceTest(MonitorCase):
    def test_state_round_trip(self):
        result = self.replay(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=6),
                        findings=[self.finding()],
                    ),
                )
            )
        )
        monitor.save_state(self.state_path, result.state)
        loaded = monitor.load_state(self.state_path)
        self.assertEqual(
            monitor.state_to_dict(loaded), monitor.state_to_dict(result.state)
        )
        self.assertEqual(loaded.notified, result.state.notified)
        self.assertEqual(loaded.tasks["T1"].state, "REVIEWING")

    def test_second_persisted_replay_emits_nothing(self):
        document = monitor.parse_document(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(state="REVIEWING", revision=6),
                        findings=[self.finding()],
                    ),
                )
            )
        )
        first = monitor.replay_persisted(document, self.state_path)
        self.assertEqual(
            sorted(self.kinds(first)), ["blocker", "task_state"]
        )
        second = monitor.replay_persisted(document, self.state_path)
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.duplicate_frames, 1)
        self.assertEqual(second.state.stats["batch_finals"], 0)
        self.assertTrue(self.state_path.exists())
        self.assertEqual(list(self.root.glob("*.tmp")), [])
        loaded = monitor.load_state(self.state_path)
        self.assertEqual(loaded.notified, first.state.notified)

    def test_batch_final_is_persisted_once(self):
        document = monitor.parse_document(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(task=self.task(state="DONE", revision=7)),
                )
            )
        )
        first = monitor.replay_persisted(document, self.state_path)
        self.assertTrue(first.batch_final)
        self.assertEqual(self.kinds(first)[-1], "batch_final")
        second = monitor.replay_persisted(document, self.state_path)
        self.assertTrue(second.batch_final)
        self.assertEqual(second.notifications, ())
        self.assertEqual(second.state.stats["batch_finals"], 1)

    def test_state_batch_mismatch_is_rejected_and_not_overwritten(self):
        first_doc = monitor.parse_document(
            self.doc(self.frame(1, 0, self.snap()), batch="batch-a")
        )
        monitor.replay_persisted(first_doc, self.state_path)
        before = self.state_path.read_bytes()
        second_doc = monitor.parse_document(
            self.doc(self.frame(1, 0, self.snap()), batch="batch-b")
        )
        with self.assertRaises(monitor.MonitorError):
            monitor.replay_persisted(second_doc, self.state_path)
        self.assertEqual(self.state_path.read_bytes(), before)

    def test_corrupt_state_is_rejected_and_not_overwritten(self):
        self.state_path.write_text("{not json", encoding="utf-8")
        before = self.state_path.read_bytes()
        document = monitor.parse_document(
            self.doc(self.frame(1, 0, self.snap()))
        )
        with self.assertRaises(monitor.MonitorError):
            monitor.replay_persisted(document, self.state_path)
        self.assertEqual(self.state_path.read_bytes(), before)

    def test_state_ahead_of_its_task_marks_is_rejected(self):
        state = monitor.MonitorState(batch="pilot-1")
        state.last_seq = 1
        state.frame_hashes[1] = "a" * 64
        state.tasks["T1"] = monitor.TaskMark(
            attempt=1,
            revision=5,
            state="IMPLEMENTING",
            seq=2,
            at=self.at(0),
        )
        monitor.save_state(self.state_path, state)
        with self.assertRaises(monitor.MonitorError):
            monitor.load_state(self.state_path)

    def test_concurrent_replays_emit_each_notification_once(self):
        document = monitor.parse_document(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(id="T1", state="DONE", revision=7)
                    ),
                    self.snap(
                        task=self.task(
                            id="T2", state="REVIEWING", revision=6
                        ),
                        findings=[self.finding("F2", revision=5)],
                    ),
                )
            )
        )
        expected = {
            item.key for item in monitor.apply_document(document).notifications
        }
        barrier = threading.Barrier(4)

        def worker():
            barrier.wait()
            return monitor.replay_persisted(document, self.state_path)

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = [future.result() for future in
                       [pool.submit(worker) for _ in range(4)]]
        keys = [item.key for result in results for item in result.notifications]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(set(keys), expected)
        self.assertEqual(len(expected), 3)

    def test_default_state_path_is_batch_scoped(self):
        self.assertEqual(
            monitor.default_state_path("pilot:1"),
            Path("state/monitor/pilot_1.json"),
        )
        with self.assertRaises(monitor.InvalidSnapshot):
            monitor.default_state_path("../pilot")


class RetroTest(MonitorCase):
    def sample_document(self):
        frame1 = self.frame(
            1,
            0,
            self.snap(
                task=self.task(id="T1", state="IMPLEMENTING", revision=5),
                checks=[self.check()],
            ),
            self.snap(
                task=self.task(
                    id="T2",
                    state="BACKLOG",
                    revision=1,
                    build=None,
                )
            ),
        )
        frame2 = self.frame(
            2,
            60,
            self.snap(
                task=self.task(id="T1", state="REVIEWING", revision=6),
                checks=[self.check()],
                findings=[self.finding("F1", revision=5)],
            ),
            self.snap(
                task=self.task(id="T2", state="IMPLEMENTING", revision=2)
            ),
        )
        frame3 = self.frame(
            3,
            120,
            self.snap(
                task=self.task(id="T1", state="DONE", revision=7),
                checks=[self.check()],
                findings=[self.finding("F1", status="SUPERSEDED", revision=5)],
            ),
            self.snap(
                task=self.task(
                    id="T2",
                    state="READY",
                    attempt=2,
                    revision=3,
                    build=None,
                    reason="rework",
                ),
                checks=[self.check(attempt=1, revision=2, build="build-1")],
                findings=[
                    self.finding(
                        "F2",
                        status="REJECTED",
                        attempt=1,
                        revision=2,
                    )
                ],
            ),
        )
        return self.doc(frame1, frame2, frame3)

    def test_retro_counts_transitions_blockers_rework_and_misses(self):
        stats = monitor.retro(monitor.parse_document(self.sample_document()))
        self.assertEqual(stats["batch"], "pilot-1")
        self.assertEqual(stats["frames"], 3)
        self.assertEqual(stats["applied_frames"], 3)
        self.assertEqual(stats["notifications"]["total"], 5)
        self.assertEqual(
            stats["notifications"]["by_kind"],
            {"blocker": 1, "task_state": 4},
        )
        self.assertEqual(len(stats["transitions"]), 4)
        self.assertEqual(stats["missed_notifications"]["state_jumps"], 3)
        self.assertEqual(stats["missed_notifications"]["missed_states"], 4)
        self.assertEqual(stats["rework"], {"total": 1, "tasks": ["T2"]})
        self.assertEqual(stats["reopen_reasons"]["total"], 1)
        self.assertEqual(
            stats["reopen_reasons"]["by_kind"], {"new_attempt": 1}
        )
        self.assertEqual(
            stats["reopen_reasons"]["items"][0]["reason"], "rework"
        )
        self.assertEqual(stats["first_pass"]["accepted"], 1)
        self.assertEqual(stats["first_pass"]["tasks"], ["T1"])
        self.assertEqual(stats["first_pass"]["rate"], 0.5)
        self.assertEqual(stats["checks"]["required"], 2)
        self.assertEqual(stats["checks"]["verified"], 1)
        self.assertEqual(stats["checks"]["missing"], 1)
        self.assertEqual(stats["checks"]["failing"], 0)
        self.assertEqual(stats["checks"]["stale"], 0)
        self.assertEqual(stats["blockers"]["open"], [])
        self.assertEqual(
            [item["finding"] for item in stats["blockers"]["false"]], ["F2"]
        )
        self.assertEqual(stats["outcome"], "in_progress")
        rows = {row["id"]: row for row in stats["tasks"]}
        self.assertEqual(rows["T1"]["cycle_seconds"], 120.0)
        self.assertIsNone(rows["T2"]["cycle_seconds"])
        self.assertEqual(rows["T1"]["attempts"], 0)
        self.assertEqual(rows["T2"]["attempts"], 1)
        self.assertEqual(
            rows["T1"]["states"], ["IMPLEMENTING", "REVIEWING", "DONE"]
        )

    def test_retro_is_deterministic_and_json_serializable(self):
        document = monitor.parse_document(self.sample_document())
        first = monitor.retro(document)
        second = monitor.retro(document)
        self.assertEqual(first, second)
        json.dumps(first, sort_keys=True)

    def test_retro_reports_carried_open_blocker_by_finding_and_revision(self):
        document = monitor.parse_document(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(
                            state="REVIEWING", attempt=2, revision=7
                        ),
                        findings=[self.finding("F1", revision=4, attempt=1)],
                    ),
                )
            )
        )
        stats = monitor.retro(document)
        self.assertEqual(len(stats["blockers"]["open"]), 1)
        blocker = stats["blockers"]["open"][0]
        self.assertEqual(blocker["finding"], "F1")
        self.assertEqual(blocker["findingRevision"], 4)
        self.assertTrue(blocker["carried"])
        self.assertEqual(blocker["recordedAttempt"], 1)
        self.assertEqual(blocker["taskAttempt"], 2)
        self.assertEqual(stats["blockers"]["false"], [])

    def test_retro_tracks_resume_reason(self):
        document = monitor.parse_document(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(
                        task=self.task(
                            state="BLOCKED", reason="waiting on owner"
                        )
                    ),
                ),
                self.frame(
                    2,
                    30,
                    self.snap(
                        task=self.task(
                            state="IMPLEMENTING", revision=6, reason=None
                        )
                    ),
                ),
            )
        )
        stats = monitor.retro(document)
        self.assertEqual(stats["reopen_reasons"]["total"], 1)
        item = stats["reopen_reasons"]["items"][0]
        self.assertEqual(item["kind"], "resume")
        self.assertEqual(item["reason"], "waiting on owner")
        self.assertEqual(item["from"], "BLOCKED")
        self.assertEqual(item["to"], "IMPLEMENTING")

    def test_retro_checks_count_stale_failing_and_missing(self):
        snapshot = self.snap(
            task=self.task(state="VERIFYING", build="new"),
            required=("unit", "tests", "docs"),
            checks=[
                self.check("unit", "pass", build="old"),
                self.check("tests", "fail", build="new"),
            ],
        )
        stats = monitor.retro(
            monitor.parse_document(self.doc(self.frame(1, 0, snapshot)))
        )
        self.assertEqual(
            stats["checks"],
            {
                "required": 3,
                "verified": 0,
                "failing": 1,
                "stale": 1,
                "missing": 1,
            },
        )

    def test_retro_final_blocked_by_missing_terminal_task(self):
        frame1 = self.frame(
            1,
            0,
            self.snap(task=self.task(id="T1", state="DONE", revision=7)),
            self.snap(task=self.task(id="T2", state="DONE", revision=7)),
            self.snap(task=self.task(id="T3", state="VERIFYING", revision=4)),
        )
        frame2 = self.frame(
            2,
            30,
            self.snap(task=self.task(id="T2", state="DONE", revision=7)),
            self.snap(task=self.task(id="T3", state="DONE", revision=7)),
        )
        stats = monitor.retro(
            monitor.parse_document(self.doc(frame1, frame2))
        )
        self.assertFalse(stats["outcome"] == "final")
        self.assertEqual(stats["final_blocked_reason"], "missing_tasks")
        self.assertEqual(stats["final_blocked_by"], ["T1"])
        self.assertGreater(stats["diagnostics"]["by_kind"]["final_blocked"], 0)


class CliTest(MonitorCase):
    def test_replay_cli_persists_and_dedups(self):
        document = self.doc(
            self.frame(
                1,
                0,
                self.snap(
                    task=self.task(state="REVIEWING", revision=6),
                    findings=[self.finding()],
                ),
            )
        )
        path = self.write_doc(document)
        code, out, err = self.run_cli(
            ["replay", str(path), "--state", str(self.state_path)]
        )
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["batch"], "pilot-1")
        self.assertEqual(len(payload["notifications"]), 2)
        self.assertEqual(payload["state"], str(self.state_path.resolve()))
        code, out, err = self.run_cli(
            ["replay", str(path), "--state", str(self.state_path)]
        )
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["notifications"], [])
        self.assertEqual(payload["duplicate_frames"], 1)

    def test_replay_cli_no_state_is_a_dry_run(self):
        path = self.write_doc(
            self.doc(
                self.frame(
                    1, 0, self.snap(task=self.task(state="REVIEWING", revision=6))
                )
            )
        )
        code, out, err = self.run_cli(["replay", str(path), "--no-state"])
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertIsNone(payload["state"])
        self.assertEqual(len(payload["notifications"]), 1)

    def test_retro_cli(self):
        path = self.write_doc(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(task=self.task(state="DONE", revision=7)),
                )
            )
        )
        code, out, err = self.run_cli(["retro", str(path)])
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["batch"], "pilot-1")
        self.assertEqual(payload["outcome"], "final")
        self.assertEqual(payload["first_pass"]["tasks"], ["T1"])

    def test_cli_error_returns_two_and_writes_nothing(self):
        missing = self.root / "absent.json"
        code, out, err = self.run_cli(
            ["replay", str(missing), "--state", str(self.state_path)]
        )
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("error:", err)
        self.assertFalse(self.state_path.exists())

    def test_subprocess_cli_dedup_survives_a_new_process(self):
        path = self.write_doc(
            self.doc(
                self.frame(
                    1,
                    0,
                    self.snap(task=self.task(state="DONE", revision=7)),
                )
            )
        )
        env = {**os.environ, "PYTHONPATH": str(ROOT)}
        command = [
            sys.executable,
            "-m",
            "slp.monitor",
            "replay",
            str(path),
            "--state",
            str(self.state_path),
        ]
        first = subprocess.run(
            command,
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(first.returncode, 0, first.stderr)
        first_payload = json.loads(first.stdout)
        self.assertEqual(len(first_payload["notifications"]), 2)
        second = subprocess.run(
            command,
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(second.returncode, 0, second.stderr)
        second_payload = json.loads(second.stdout)
        self.assertEqual(second_payload["notifications"], [])
        self.assertTrue(second_payload["batch_final"])

    def test_module_has_no_dispatch_or_slp_dependency(self):
        source = (ROOT / "slp" / "monitor.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        allowed = {
            "__future__",
            "argparse",
            "hashlib",
            "json",
            "os",
            "re",
            "sys",
            "tempfile",
            "collections",
            "contextlib",
            "dataclasses",
            "datetime",
            "pathlib",
            "typing",
            "fcntl",
        }
        modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    modules.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom):
                modules.add((node.module or "").split(".")[0])
        self.assertEqual(modules - allowed, set())
        self.assertFalse(any(module.startswith("slp") for module in modules))
        forbidden_calls = {"eval", "exec", "compile", "__import__"}
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Name):
                self.assertNotIn(node.func.id, forbidden_calls)
            if isinstance(node.func, ast.Attribute):
                self.assertNotIn(
                    node.func.attr,
                    {"system", "popen", "spawn", "fork", "check_output", "Popen"},
                )
        self.assertNotIn("import subprocess", source)
        self.assertNotIn("import socket", source)
        self.assertNotIn("from slp", source)


if __name__ == "__main__":
    unittest.main()
