#!/usr/bin/env python3
"""Tests for slp/scheduler.py: pure DAG ready selection over temp store state.

Stdlib only. No dispatch, no live T3 call, no write to the repository state:
the integration tests use a temporary SQLite file, a temporary evidence root
and a read-only snapshot built from that store.
"""

import tempfile
import unittest
from pathlib import Path

from slp import scheduler
from slp.scheduler import (
    BUSY_SLOT,
    CYCLE,
    SCOPE_CONFLICT,
    STALE_ACCEPTANCE,
    UNKNOWN_DEPENDENCY,
    UNRESOLVED_DEPENDENCY,
    CheckRecord,
    FindingRecord,
    InvalidSnapshot,
    Snapshot,
    TaskNode,
    stable_key,
)
from slp.store import Store

DAY_1 = "2024-01-01T00:00:00+00:00"
DAY_2 = "2024-01-02T00:00:00+00:00"
DAY_3 = "2024-01-03T00:00:00+00:00"
ACCEPTED_AT = "2024-02-01T00:00:00+00:00"
MODULE = Path(__file__).resolve().parents[1] / "slp" / "scheduler.py"


def check(name="unit", verdict="pass", attempt=1, build="b1", revision=1):
    return CheckRecord(
        name=name, verdict=verdict, attempt=attempt, build=build, revision=revision
    )


def node(
    task_id,
    state="READY",
    *,
    project="demo",
    scope="main",
    priority=0,
    revision=1,
    attempt=1,
    created_at=DAY_1,
    deps=(),
    required=("unit",),
    checks=(),
    findings=(),
    build="b1",
    accepted_by=None,
    accepted_at=None,
    release_by=None,
    thread_id=None,
    latest_run_id=None,
):
    return TaskNode(
        id=task_id,
        project=project,
        scope=scope,
        state=state,
        priority=priority,
        revision=revision,
        attempt=attempt,
        created_at=created_at,
        thread_id=thread_id,
        latest_run_id=latest_run_id,
        build=build,
        dependencies=tuple(deps),
        required_checks=tuple(required),
        checks=tuple(checks),
        findings=tuple(findings),
        accepted_by=accepted_by,
        accepted_at=accepted_at,
        release_by=release_by,
    )


def accepted_node(
    task_id,
    state="ACCEPTED",
    *,
    build="b1",
    attempt=1,
    revision=7,
    required=("unit",),
    checks=None,
    findings=(),
    accepted_by="reviewer",
    release_by=None,
    scope="dep",
):
    if checks is None:
        checks = (check(attempt=attempt, build=build),)
    return node(
        task_id,
        state,
        scope=scope,
        revision=revision,
        attempt=attempt,
        build=build,
        required=required,
        checks=checks,
        findings=findings,
        accepted_by=accepted_by,
        accepted_at=ACCEPTED_AT,
        release_by=release_by,
    )


def snapshot(*nodes):
    return Snapshot(nodes)


class ReadySelectionTests(unittest.TestCase):
    def test_empty_snapshot_selects_nothing(self):
        plan = scheduler.plan(snapshot())
        self.assertEqual(plan.selected, ())
        self.assertEqual(plan.skipped, ())
        self.assertEqual(plan.cycles, ())
        self.assertEqual(plan.busy_slots, ())

    def test_selects_only_ready_state(self):
        states = (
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
        nodes = [
            node(f"T-{index}", state, scope=f"scope-{index}")
            for index, state in enumerate(states)
        ]
        plan = scheduler.plan(snapshot(*nodes))
        self.assertEqual(plan.selected, ("T-2",))
        self.assertEqual(plan.skipped, ())

    def test_planned_task_with_satisfied_dep_is_not_promoted(self):
        plan = scheduler.plan(
            snapshot(
                accepted_node("A"),
                node("B", "PLANNED", deps=("A",), scope="other"),
            )
        )
        self.assertEqual(plan.selected, ())
        self.assertEqual(plan.skipped, ())

    def test_satisfied_dependency_states_allow_selection(self):
        for index, state in enumerate(sorted(scheduler.DEP_SATISFIED)):
            with self.subTest(state=state):
                if state == "DONE":
                    dep = node("A", "DONE", scope="dep")
                elif state == "LIVE_VERIFIED":
                    dep = accepted_node(
                        "A",
                        state,
                        release_by="releaser",
                        checks=(
                            check(),
                            check(name="__live__"),
                        ),
                    )
                else:
                    dep = accepted_node(
                        "A",
                        state,
                        release_by="releaser" if state == "RELEASED" else None,
                    )
                plan = scheduler.plan(
                    snapshot(dep, node("B", deps=("A",), scope=f"scope-{index}"))
                )
                self.assertEqual(plan.selected, ("B",), state)
                self.assertEqual(plan.skipped, (), state)

    def test_unresolved_dependency_blocks_selection(self):
        for state in sorted(set(scheduler.STATES) - set(scheduler.DEP_SATISFIED)):
            with self.subTest(state=state):
                plan = scheduler.plan(
                    snapshot(
                        node("A", state, scope="dep"),
                        node("B", deps=("A",)),
                    )
                )
                self.assertFalse(plan.is_selected("B"), state)
                rejection = plan.rejections("B")
                self.assertEqual([r.code for r in rejection], [UNRESOLVED_DEPENDENCY])
                self.assertEqual(rejection[0].related, ("A",))

    def test_unknown_dependency_blocks_selection(self):
        plan = scheduler.plan(snapshot(node("A", deps=("MISSING",))))
        self.assertEqual(plan.selected, ())
        self.assertEqual(plan.unknown_dependencies, (("A", "MISSING"),))
        rejection = plan.rejections("A")[0]
        self.assertEqual(rejection.code, UNKNOWN_DEPENDENCY)
        self.assertEqual(rejection.related, ("MISSING",))

    def test_unknown_dependency_reported_for_blocked_task(self):
        plan = scheduler.plan(
            snapshot(
                node("A", "PLANNED", deps=("MISSING",)),
                node("B", "READY", deps=("A",), scope="other"),
            )
        )
        self.assertEqual(plan.unknown_dependencies, (("A", "MISSING"),))
        self.assertEqual(plan.selected, ())
        self.assertEqual(
            [r.code for r in plan.rejections("B")], [UNRESOLVED_DEPENDENCY]
        )

    def test_busy_slot_blocks_ready_candidate(self):
        plan = scheduler.plan(
            snapshot(
                node("W", "IMPLEMENTING"),
                node("R", "READY"),
            )
        )
        self.assertEqual(plan.selected, ())
        self.assertEqual(plan.busy_slots, (scheduler.BusySlot("demo", "main", ("W",)),))
        rejection = plan.rejections("R")[0]
        self.assertEqual(rejection.code, BUSY_SLOT)
        self.assertEqual(rejection.related, ("W",))

    def test_busy_slot_is_project_scoped(self):
        plan = scheduler.plan(
            snapshot(
                node("W", "IMPLEMENTING", project="demo"),
                node("R", "READY", project="other"),
            )
        )
        self.assertEqual(plan.selected, ("R",))

    def test_verifying_task_does_not_hold_the_v1_writer_slot(self):
        plan = scheduler.plan(
            snapshot(
                node("W", "VERIFYING"),
                node("R", "READY"),
            )
        )
        self.assertEqual(plan.selected, ("R",))
        self.assertEqual(plan.busy_slots, ())

    def test_scope_conflict_keeps_one_winner(self):
        plan = scheduler.plan(
            snapshot(
                node("LOW", priority=1),
                node("HIGH", priority=9),
            )
        )
        self.assertEqual(plan.selected, ("HIGH",))
        rejection = plan.rejections("LOW")[0]
        self.assertEqual(rejection.code, SCOPE_CONFLICT)
        self.assertEqual(rejection.related, ("HIGH",))

    def test_scope_conflict_independent_of_snapshot_order(self):
        nodes = [
            node("C", scope="shared", priority=1),
            node("A", scope="shared", priority=5),
            node("B", scope="shared", priority=3),
        ]
        forward = scheduler.plan(snapshot(*nodes))
        backward = scheduler.plan(snapshot(*reversed(nodes)))
        self.assertEqual(forward, backward)
        self.assertEqual(forward.selected, ("A",))
        self.assertEqual(
            [r.task for r in forward.skipped], ["B", "C"]
        )

    def test_one_selection_per_slot_and_no_duplicates(self):
        plan = scheduler.plan(
            snapshot(
                node("A1", scope="one", priority=2),
                node("A2", scope="one", priority=1),
                node("B1", scope="two", priority=3),
            )
        )
        self.assertEqual(plan.selected, ("B1", "A1"))
        self.assertEqual(len(set(plan.selected)), len(plan.selected))
        slots = [selection.slot for selection in plan.selections]
        self.assertEqual(len(set(slots)), len(slots))

    def test_stable_priority_order(self):
        plan = scheduler.plan(
            snapshot(
                node("X", scope="x", priority=1, created_at=DAY_2),
                node("Y", scope="y", priority=1, created_at=DAY_1),
                node("Z", scope="z", priority=2, created_at=DAY_3),
            )
        )
        self.assertEqual(plan.selected, ("Z", "Y", "X"))

    def test_stable_priority_uses_id_as_final_tiebreak(self):
        plan = scheduler.plan(
            snapshot(
                node("B", scope="b", priority=4, created_at=DAY_1),
                node("A", scope="a", priority=4, created_at=DAY_1),
            )
        )
        self.assertEqual(plan.selected, ("A", "B"))

    def test_plan_is_deterministic_and_pure(self):
        nodes = (
            node("A", scope="a", priority=2),
            node("B", deps=("A",), scope="b"),
        )
        snap = snapshot(*nodes)
        first = scheduler.plan(snap)
        second = scheduler.plan(snap)
        self.assertEqual(first, second)
        self.assertEqual(snap.nodes, tuple(sorted(nodes, key=lambda n: n.id)))
        self.assertEqual([n.id for n in snap], ["A", "B"])

    def test_analyze_reports_without_selecting(self):
        analysis = scheduler.analyze(
            snapshot(
                node("A", deps=("B",)),
                node("B", "PLANNED", deps=("A",)),
                node("C", "IMPLEMENTING", scope="busy"),
                accepted_node("D", build="b2", checks=(check(build="b1"),)),
            )
        )
        self.assertEqual(analysis["cycles"], (("A", "B"),))
        self.assertEqual(
            analysis["busy_slots"],
            (scheduler.BusySlot("demo", "busy", ("C",)),),
        )
        self.assertEqual(analysis["stale_acceptances"][0].task, "D")
        self.assertEqual(analysis["ready"], ("A",))


class CycleTests(unittest.TestCase):
    def test_self_dependency_is_a_cycle(self):
        plan = scheduler.plan(snapshot(node("A", deps=("A",))))
        self.assertEqual(plan.cycles, (("A",),))
        self.assertEqual([r.code for r in plan.rejections("A")], [CYCLE])
        self.assertEqual(plan.selected, ())

    def test_two_node_cycle(self):
        plan = scheduler.plan(
            snapshot(
                node("A", deps=("B",)),
                node("B", "PLANNED", deps=("A",)),
            )
        )
        self.assertEqual(plan.cycles, (("A", "B"),))
        self.assertEqual([r.code for r in plan.rejections("A")], [CYCLE])

    def test_three_node_cycle_is_canonically_rotated(self):
        plan = scheduler.plan(
            snapshot(
                node("B", "PLANNED", deps=("A",)),
                node("C", "PLANNED", deps=("B",)),
                node("A", deps=("C",)),
            )
        )
        self.assertEqual(plan.cycles, (("A", "C", "B"),))
        self.assertEqual(plan.cycles[0][0], "A")

    def test_cycle_detection_is_order_independent(self):
        nodes = [
            node("A", deps=("B",)),
            node("B", "PLANNED", deps=("C",)),
            node("C", "PLANNED", deps=("A",)),
        ]
        forward = scheduler.plan(snapshot(*nodes))
        backward = scheduler.plan(snapshot(*reversed(nodes)))
        self.assertEqual(forward, backward)
        self.assertEqual(forward.cycles, (("A", "B", "C"),))

    def test_cycle_blocks_dependents(self):
        plan = scheduler.plan(
            snapshot(
                node("A", deps=("B",)),
                node("B", "PLANNED", deps=("A",)),
                node("C", deps=("A",), scope="c"),
            )
        )
        self.assertEqual(plan.selected, ())
        self.assertEqual([r.code for r in plan.rejections("C")],
                         [UNRESOLVED_DEPENDENCY])

    def test_cycle_takes_precedence_over_unknown_dependency(self):
        plan = scheduler.plan(
            snapshot(node("A", deps=("A", "MISSING")))
        )
        self.assertEqual([r.code for r in plan.rejections("A")], [CYCLE])

    def test_two_cycles_are_reported_once_each(self):
        plan = scheduler.plan(
            snapshot(
                node("A", deps=("B",)),
                node("B", "PLANNED", deps=("A",)),
                node("C", "PLANNED", deps=("D",)),
                node("D", "PLANNED", deps=("C",)),
            )
        )
        self.assertEqual(plan.cycles, (("A", "B"), ("C", "D")))


class StaleAcceptanceTests(unittest.TestCase):
    def test_current_acceptance_is_not_stale(self):
        dep = accepted_node("A")
        self.assertEqual(scheduler.stale_reasons(dep), ())
        plan = scheduler.plan(snapshot(dep, node("B", deps=("A",))))
        self.assertEqual(plan.stale_acceptances, ())
        self.assertEqual(plan.selected, ("B",))

    def test_older_check_revision_is_not_stale(self):
        # Acceptance bumps the task revision after checks were recorded.
        dep = accepted_node("A", revision=9, checks=(check(revision=1),))
        self.assertEqual(scheduler.stale_reasons(dep), ())

    def test_build_mismatch_is_stale(self):
        dep = accepted_node("A", build="b2", checks=(check(build="b1"),))
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.STALE_BUILD,)
        )

    def test_attempt_mismatch_is_stale(self):
        dep = accepted_node("A", attempt=2, checks=(check(attempt=1),))
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.STALE_ATTEMPT,)
        )

    def test_missing_check_is_stale(self):
        dep = accepted_node("A", required=("unit", "lint"))
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.MISSING_CHECKS,)
        )

    def test_no_required_checks_is_stale(self):
        dep = accepted_node("A", required=())
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.MISSING_CHECKS,)
        )

    def test_multiple_stale_reasons_are_sorted(self):
        dep = accepted_node(
            "A", build=None, checks=(check(build=None),), accepted_by=None
        )
        self.assertEqual(
            scheduler.stale_reasons(dep),
            (scheduler.MISSING_ACCEPTANCE, scheduler.MISSING_BUILD),
        )

    def test_failing_check_is_stale(self):
        dep = accepted_node("A", checks=(check(verdict="fail"),))
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.FAILING_CHECK,)
        )

    def test_missing_acceptor_is_stale(self):
        dep = accepted_node("A", accepted_by=None)
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.MISSING_ACCEPTANCE,)
        )

    def test_missing_build_is_stale(self):
        dep = accepted_node("A", build=None, checks=(check(build=None),))
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.MISSING_BUILD,)
        )

    def test_open_blocker_or_issue_is_stale(self):
        for verdict in ("blocker", "issue"):
            with self.subTest(verdict=verdict):
                dep = accepted_node(
                    "A", findings=(FindingRecord("F-1", verdict, "OPEN"),)
                )
                self.assertEqual(
                    scheduler.stale_reasons(dep), (scheduler.OPEN_FINDINGS,)
                )

    def test_open_nit_and_closed_blocker_are_not_stale(self):
        dep = accepted_node(
            "A",
            findings=(
                FindingRecord("F-1", "nit", "OPEN"),
                FindingRecord("F-2", "blocker", "RESOLVED"),
            ),
        )
        self.assertEqual(scheduler.stale_reasons(dep), ())

    def test_released_without_actor_is_stale(self):
        dep = accepted_node("A", "RELEASED", release_by=None)
        self.assertEqual(
            scheduler.stale_reasons(dep), (scheduler.MISSING_RELEASE,)
        )

    def test_live_verified_needs_current_live_proof(self):
        missing = accepted_node("A", "LIVE_VERIFIED", release_by="releaser")
        self.assertEqual(
            scheduler.stale_reasons(missing), (scheduler.MISSING_LIVE_PROOF,)
        )
        stale = accepted_node(
            "A",
            "LIVE_VERIFIED",
            release_by="releaser",
            checks=(check(), check(name="__live__", build="b0")),
        )
        self.assertEqual(
            scheduler.stale_reasons(stale), (scheduler.MISSING_LIVE_PROOF,)
        )
        valid = accepted_node(
            "A",
            "LIVE_VERIFIED",
            release_by="releaser",
            checks=(check(), check(name="__live__")),
        )
        self.assertEqual(scheduler.stale_reasons(valid), ())

    def test_stale_acceptance_blocks_dependent(self):
        dep = accepted_node("A", build="b2", checks=(check(build="b1"),))
        plan = scheduler.plan(snapshot(dep, node("B", deps=("A",))))
        self.assertEqual(plan.selected, ())
        self.assertEqual(
            plan.stale_acceptances,
            (scheduler.StaleAcceptance("A", (scheduler.STALE_BUILD,)),),
        )
        rejection = plan.rejections("B")[0]
        self.assertEqual(rejection.code, STALE_ACCEPTANCE)
        self.assertEqual(rejection.related, ("A",))

    def test_stale_acceptance_is_reported_without_dependents(self):
        dep = accepted_node("A", checks=(check(verdict="fail"),))
        plan = scheduler.plan(snapshot(dep))
        self.assertEqual([s.task for s in plan.stale_acceptances], ["A"])

    def test_stale_acceptance_does_not_block_an_unrelated_task(self):
        dep = accepted_node("A", checks=(check(verdict="fail"),))
        plan = scheduler.plan(snapshot(dep, node("B", scope="other")))
        self.assertEqual(plan.selected, ("B",))

    def test_done_is_terminal_and_not_checked_for_staleness(self):
        done = node(
            "A",
            "DONE",
            build="b2",
            checks=(check(build="b1"),),
            accepted_by="reviewer",
            accepted_at=ACCEPTED_AT,
        )
        self.assertEqual(scheduler.stale_reasons(done), ())


class ApiAndValidationTests(unittest.TestCase):
    def test_identity_tuple_matches_v1_contract(self):
        item = node(
            "T-1",
            revision=4,
            attempt=2,
            thread_id="mcp:thread",
            latest_run_id="run-1",
            build="build-9",
        )
        self.assertEqual(
            scheduler.identity(item),
            ("demo", "T-1", 4, 2, "mcp:thread", "run-1", "build-9"),
        )
        self.assertEqual(item.identity, scheduler.identity(item))
        plan = scheduler.plan(snapshot(item))
        self.assertEqual(plan.selected_identities()[0], item.identity)

    def test_plan_lookup_helpers(self):
        plan = scheduler.plan(
            snapshot(node("A", deps=("Z",)), node("B", scope="b"))
        )
        self.assertTrue(plan.is_selected("B"))
        self.assertFalse(plan.is_selected("A"))
        self.assertEqual([r.code for r in plan.rejections("A")],
                         [UNKNOWN_DEPENDENCY])
        self.assertEqual(plan.rejections("missing"), ())

    def test_stable_key_matches_store_order(self):
        high = node("B", priority=9, created_at=DAY_3)
        low = node("A", priority=1, created_at=DAY_1)
        self.assertLess(stable_key(high), stable_key(low))

    def test_duplicate_task_ids_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            snapshot(node("A"), node("A", scope="other"))

    def test_unknown_state_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            node("A", "NOPE")

    def test_unknown_check_verdict_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            CheckRecord("unit", "maybe")

    def test_unknown_finding_verdict_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            FindingRecord("F-1", "fatal")

    def test_boolean_priority_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            node("A", priority=True)

    def test_duplicate_dependencies_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            node("A", deps=("B", "B"))

    def test_plan_requires_a_snapshot(self):
        with self.assertRaises(InvalidSnapshot):
            scheduler.plan({"A": node("A")})

    def test_malformed_store_snapshot_rejected(self):
        with self.assertRaises(InvalidSnapshot):
            TaskNode.from_store_snapshot({"task": {"id": "A"}})
        with self.assertRaises(InvalidSnapshot):
            TaskNode.from_store_snapshot({})

    def test_module_has_no_dispatch_or_write_path(self):
        source = MODULE.read_text(encoding="utf-8")
        forbidden = (
            "import subprocess",
            "subprocess.",
            "os.system",
            "shell=True",
            "socket.",
            "urllib",
            "requests.",
            "INSERT INTO",
            "UPDATE tasks",
            "DELETE FROM",
            "BEGIN IMMEDIATE",
            ".claim(",
            ".accept(",
            ".release(",
        )
        for token in forbidden:
            with self.subTest(token=token):
                self.assertNotIn(token, source)
        self.assertIn("def plan(", source)


class StoreSnapshotTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "proofs").mkdir()
        (self.root / "proofs" / "unit.txt").write_text("ok", encoding="utf-8")
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)

    def build_accepted(self, task_id="A", *, project="demo", scope="scope-a"):
        self.store.create_task(
            task_id, project=project, goal="prove", scope=scope, checks=("unit",)
        )
        task = self.store.plan(task_id, expected_revision=1, actor="lead")
        task = self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )
        task = self.store.claim(task_id, "writer", expected_revision=task.revision)
        task = self.store.set_build(
            task_id, "b1", expected_revision=task.revision, actor="writer"
        )
        self.store.record_check(
            task_id,
            "unit",
            verdict="pass",
            evidence="proofs/unit.txt",
            expected_revision=task.revision,
            actor="writer",
        )
        task = self.store.submit_review(
            task_id, expected_revision=task.revision, actor="writer"
        )
        return self.store.accept(
            task_id, by="reviewer", expected_revision=task.revision
        )

    def make_ready(self, task_id, *, project="demo", scope="scope-b", deps=()):
        self.store.create_task(
            task_id,
            project=project,
            goal="run",
            scope=scope,
            checks=("unit",),
            dependencies=deps,
        )
        task = self.store.plan(task_id, expected_revision=1, actor="lead")
        return self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )

    def test_snapshot_from_store_selects_ready_dependent(self):
        self.build_accepted("A")
        ready = self.make_ready("B", deps=("A",))
        plan = scheduler.plan_from_store(self.store)
        self.assertEqual(plan.selected, ("B",))
        self.assertEqual(
            plan.selections[0].identity,
            ("demo", "B", ready.revision, 1, None, None, None),
        )
        self.assertEqual(plan.stale_acceptances, ())

    def test_plan_from_store_performs_no_writes(self):
        self.build_accepted("A")
        self.make_ready("B", deps=("A",))
        history_before = len(self.store.history("B"))
        revision_before = self.store.get("B").revision
        plan = scheduler.plan_from_store(self.store)
        self.assertEqual(plan.selected, ("B",))
        self.assertEqual(self.store.get("B").revision, revision_before)
        self.assertEqual(self.store.get("B").state, "READY")
        self.assertEqual(len(self.store.history("B")), history_before)

    def test_snapshot_from_store_filters_by_project(self):
        self.build_accepted("A")
        self.make_ready("B")
        self.make_ready("C", project="other", scope="scope-c")
        snapshot = scheduler.snapshot_from_store(self.store, project="demo")
        self.assertEqual([item.id for item in snapshot], ["A", "B"])
        plan = scheduler.plan(snapshot)
        self.assertEqual(plan.selected, ("B",))

    def test_node_from_store_snapshot_maps_evidence(self):
        self.build_accepted("A")
        payload = self.store.snapshot("A")
        item = TaskNode.from_store_snapshot(payload)
        self.assertEqual(item.state, "ACCEPTED")
        self.assertEqual(item.build, "b1")
        self.assertEqual(item.required_checks, ("unit",))
        self.assertEqual([c.verdict for c in item.checks], ["pass"])
        self.assertEqual(item.accepted_by, "reviewer")
        self.assertEqual(scheduler.stale_reasons(item), ())

    def test_from_store_snapshot_detects_stale_build(self):
        self.build_accepted("A")
        payload = self.store.snapshot("A")
        payload["task"]["build"] = "b2"
        item = TaskNode.from_store_snapshot(payload)
        self.assertEqual(
            scheduler.stale_reasons(item), (scheduler.STALE_BUILD,)
        )

    def test_store_snapshot_busy_slot_blocks_ready_candidate(self):
        self.build_accepted("A")
        self.make_ready("B", deps=("A",))
        # A stays ACCEPTED; mark the ready slot busy with an implementing task.
        self.store.create_task(
            "W", project="demo", goal="work", scope="scope-b", checks=("unit",)
        )
        task = self.store.plan("W", expected_revision=1, actor="lead")
        task = self.store.mark_ready(
            "W", expected_revision=task.revision, actor="lead"
        )
        self.store.claim("W", "writer", expected_revision=task.revision)
        plan = scheduler.plan_from_store(self.store)
        self.assertEqual(plan.selected, ())
        self.assertEqual(
            plan.busy_slots,
            (scheduler.BusySlot("demo", "scope-b", ("W",)),),
        )
        self.assertEqual([r.code for r in plan.rejections("B")], [BUSY_SLOT])


if __name__ == "__main__":
    unittest.main()
