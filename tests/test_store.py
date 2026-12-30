#!/usr/bin/env python3
"""Tests for slp/store.py: atomic claims, deps, revisions, handoff, gates.

Stdlib only, isolated temporary state. The module is loaded by path because
phase 01 deliberately owns no package wiring (that is phase 03's job).
"""

import importlib.util
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
STORE_SRC = HERE.parent / "slp" / "store.py"


def load_store_module():
    spec = importlib.util.spec_from_file_location("slp_store", STORE_SRC)
    module = importlib.util.module_from_spec(spec)
    sys.modules["slp_store"] = module
    spec.loader.exec_module(module)
    return module


store = load_store_module()

WORKER = '''
import importlib.util, json, sys, time
from pathlib import Path

db, store_path, task_id, owner, revision, gate = sys.argv[1:7]
spec = importlib.util.spec_from_file_location("slp_store_worker", store_path)
mod = importlib.util.module_from_spec(spec)
sys.modules["slp_store_worker"] = mod
spec.loader.exec_module(mod)
deadline = time.time() + 15
while not Path(gate).exists():
    if time.time() > deadline:
        print(json.dumps({"ok": False, "error": "gate_timeout", "owner": owner}))
        sys.exit(0)
    time.sleep(0.005)
client = mod.Store(db, timeout=10.0)
try:
    task = client.claim(task_id, owner, expected_revision=int(revision))
    print(json.dumps({"ok": True, "owner": owner, "revision": task.revision}))
except Exception as exc:
    print(json.dumps({"ok": False, "owner": owner,
                      "error": type(exc).__name__}))
finally:
    client.close()
'''


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "proofs").mkdir()
        self.db = str(self.root / "slp.sqlite3")
        self.store = store.Store(self.db, evidence_root=self.root)
        self.addCleanup(self.store.close)

    # -- helpers -----------------------------------------------------------

    def proof(self, name="unit.txt", body="ok") -> str:
        path = self.root / "proofs" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
        return f"proofs/{name}"

    def new_task(self, task_id="T-1", *, checks=("unit",), scope="demo",
                 project="demo", priority=0, release_required=False):
        return self.store.create_task(
            task_id,
            project=project,
            goal="focused goal",
            scope=scope,
            checks=checks,
            priority=priority,
            release_required=release_required,
        )

    def ready_task(self, task_id="T-1", **kwargs):
        task = self.new_task(task_id, **kwargs)
        task = self.store.plan(task_id, expected_revision=task.revision, actor="lead")
        return self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )

    def claimed_task(self, task_id="T-1", owner="writer", **kwargs):
        task = self.ready_task(task_id, **kwargs)
        return self.store.claim(task_id, owner, expected_revision=task.revision)

    def reviewed_task(self, task_id="T-1", owner="writer", build="b1",
                      checks=("unit",), **kwargs):
        task = self.claimed_task(task_id, owner, checks=checks, **kwargs)
        task = self.store.set_build(
            task_id, build, expected_revision=task.revision, actor=owner
        )
        for name in checks:
            task = self.store.record_check(
                task_id,
                name,
                verdict="pass",
                evidence=self.proof(f"{task_id}-{name}.txt"),
                expected_revision=task.revision,
                actor=owner,
            )
        return self.store.submit_review(
            task_id, expected_revision=task.revision, actor=owner
        )

    def to_accepted(self, task_id="T-1", owner="writer", reviewer="reviewer",
                    *, create=True, checks=("unit",), **kwargs):
        if create:
            task = self.reviewed_task(task_id, owner, checks=checks, **kwargs)
        else:
            task = self.reviewed_task_for_existing(task_id, owner, checks)
        return self.store.accept(
            task_id, by=reviewer, expected_revision=task.revision
        )

    def reviewed_task_for_existing(self, task_id, owner, checks, build="b1"):
        task = self.store.claim(
            task_id, owner, expected_revision=self.store.get(task_id).revision
        )
        task = self.store.set_build(
            task_id, build, expected_revision=task.revision, actor=owner
        )
        for name in checks:
            task = self.store.record_check(
                task_id, name, verdict="pass",
                evidence=self.proof(f"{task_id}-{name}.txt"),
                expected_revision=task.revision, actor=owner,
            )
        return self.store.submit_review(
            task_id, expected_revision=task.revision, actor=owner
        )


# --------------------------------------------------------------------------
# definition and validation


class CreationTests(StoreTestCase):
    def test_create_plan_ready_lifecycle(self):
        task = self.new_task()
        self.assertEqual(task.state, "BACKLOG")
        self.assertEqual(task.revision, 1)
        self.assertEqual(task.attempt, 1)
        self.assertFalse(task.release_required)
        task = self.store.plan("T-1", expected_revision=task.revision, actor="lead")
        self.assertEqual(task.state, "PLANNED")
        task = self.store.mark_ready(
            "T-1", expected_revision=task.revision, actor="lead"
        )
        self.assertEqual(task.state, "READY")

    def test_plan_needs_a_required_check(self):
        task = self.new_task(checks=())
        with self.assertRaises(store.GateFailure):
            self.store.plan("T-1", expected_revision=task.revision, actor="lead")

    def test_duplicate_and_malformed_definitions(self):
        self.new_task()
        with self.assertRaises(store.Conflict):
            self.new_task()
        with self.assertRaises(store.InvalidInput):
            self.store.create_task(
                "../escape", project="demo", goal="g", scope="demo"
            )
        with self.assertRaises(store.InvalidInput):
            self.store.create_task(
                "T-2", project="demo", goal="g", scope="demo",
                release_required="yes",
            )
        with self.assertRaises(store.InvalidInput):
            self.store.create_task("T-2", project="demo", goal="", scope="demo")

    def test_unknown_task_and_unknown_state(self):
        with self.assertRaises(store.TaskNotFound):
            self.store.get("NOPE-1")
        with self.assertRaises(store.InvalidInput):
            self.store.list_tasks(state="SKIPPED")

    def test_revision_guard_blocks_stale_write(self):
        task = self.new_task()
        newer = self.store.plan("T-1", expected_revision=task.revision, actor="lead")
        with self.assertRaises(store.StaleRevision) as ctx:
            self.store.mark_ready(
                "T-1", expected_revision=task.revision, actor="lead"
            )
        self.assertEqual(ctx.exception.expected, 1)
        self.assertEqual(ctx.exception.actual, newer.revision)
        with self.assertRaises(store.InvalidInput):
            self.store.mark_ready("T-1", expected_revision=None, actor="lead")


# --------------------------------------------------------------------------
# claims and dependencies


class ClaimTests(StoreTestCase):
    def test_claim_requires_ready_and_revision(self):
        task = self.new_task()
        with self.assertRaises(store.Conflict):
            self.store.claim("T-1", "writer", expected_revision=task.revision)
        self.store.plan("T-1", expected_revision=task.revision, actor="lead")
        task2 = self.store.get("T-1")
        with self.assertRaises(store.InvalidInput):
            self.store.claim("T-1", "writer", expected_revision=None)
        with self.assertRaises(store.StaleRevision):
            self.store.claim("T-1", "writer", expected_revision=task.revision)
        task2 = self.store.mark_ready(
            "T-1", expected_revision=task2.revision, actor="lead"
        )
        claimed = self.store.claim("T-1", "writer", expected_revision=task2.revision)
        self.assertEqual(claimed.state, "IMPLEMENTING")
        self.assertEqual(claimed.owner, "writer")
        with self.assertRaises(store.Conflict):
            self.store.claim("T-1", "other", expected_revision=claimed.revision)

    def test_atomic_claim_under_threads(self):
        task = self.ready_task()
        barrier = threading.Barrier(8)
        results = []
        errors = []

        def attempt(index):
            client = store.Store(self.db, timeout=10.0)
            try:
                barrier.wait(timeout=10)
                try:
                    results.append(
                        client.claim(
                            "T-1", f"peer-{index}",
                            expected_revision=task.revision,
                        )
                    )
                except store.StoreError as exc:
                    errors.append(exc)
            finally:
                client.close()

        threads = [threading.Thread(target=attempt, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)

        self.assertEqual(len(results), 1, [type(e).__name__ for e in errors])
        self.assertEqual(len(errors), 7)
        for exc in errors:
            self.assertIsInstance(exc, (store.Conflict, store.StaleRevision))
        final = self.store.get("T-1")
        self.assertEqual(final.state, "IMPLEMENTING")
        self.assertEqual(final.revision, task.revision + 1)
        self.assertEqual(final.owner, results[0].owner)

    def test_atomic_claim_under_processes(self):
        task = self.ready_task()
        worker = self.root / "claim_worker.py"
        worker.write_text(WORKER, encoding="utf-8")
        gate = self.root / "go"
        procs = []
        for index in range(6):
            procs.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        str(worker),
                        self.db,
                        str(STORE_SRC),
                        "T-1",
                        f"proc-{index}",
                        str(task.revision),
                        str(gate),
                    ],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
            )
        gate.write_text("go", encoding="utf-8")
        outcomes = []
        for proc in procs:
            stdout, stderr = proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, 0, stderr)
            outcomes.append(json.loads(stdout.strip().splitlines()[-1]))

        winners = [o for o in outcomes if o["ok"]]
        losers = [o for o in outcomes if not o["ok"]]
        self.assertEqual(len(winners), 1, outcomes)
        self.assertEqual(len(losers), 5)
        self.assertIn(
            {o["error"] for o in losers}, ({"Conflict"}, {"StaleRevision"},
                                           {"Conflict", "StaleRevision"})
        )
        final = self.store.get("T-1")
        self.assertEqual(final.state, "IMPLEMENTING")
        self.assertEqual(final.owner, winners[0]["owner"])
        self.assertEqual(final.revision, task.revision + 1)

    def test_one_writer_per_scope(self):
        first = self.ready_task("T-1", scope="api")
        second = self.ready_task("T-2", scope="api")
        other_scope = self.ready_task("T-3", scope="ui")
        claimed = self.store.claim(
            "T-1", "writer-a", expected_revision=first.revision
        )
        with self.assertRaises(store.Conflict) as ctx:
            self.store.claim("T-2", "writer-b", expected_revision=second.revision)
        self.assertIn("one writer per scope", str(ctx.exception))
        self.store.claim("T-3", "writer-b", expected_revision=other_scope.revision)
        self.assertEqual(self.store.get("T-1").owner, "writer-a")
        self.assertEqual(self.store.get("T-2").state, "READY")
        self.assertNotEqual(claimed.revision, first.revision)

    def test_dependency_gate_and_promotion(self):
        self.ready_task("T-DEP")
        child = self.ready_task("T-CHILD")
        child = self.store.add_dependency(
            "T-CHILD", "T-DEP", expected_revision=child.revision, actor="lead"
        )
        with self.assertRaises(store.DependencyError) as ctx:
            self.store.claim("T-CHILD", "writer", expected_revision=child.revision)
        self.assertIn("T-DEP", str(ctx.exception))

        accepted = self.to_accepted("T-DEP", create=False)
        self.assertEqual(accepted.state, "ACCEPTED")
        self.assertEqual(self.store.promote_dependents("T-DEP", actor="lead"), [])

        # A satisfied dependency unblocks the already-READY child.
        child = self.store.get("T-CHILD")
        self.assertEqual(self.store.unresolved_dependencies("T-CHILD"), [])
        taken = self.store.claim(
            "T-CHILD", "writer", expected_revision=child.revision
        )
        self.assertEqual(taken.state, "IMPLEMENTING")

    def test_planned_child_waits_then_promotes(self):
        self.ready_task("T-DEP")
        child = self.new_task("T-CHILD")
        self.store.add_dependency(
            "T-CHILD", "T-DEP", expected_revision=child.revision, actor="lead"
        )
        child = self.store.plan(
            "T-CHILD", expected_revision=self.store.get("T-CHILD").revision,
            actor="lead",
        )
        with self.assertRaises(store.DependencyError):
            self.store.mark_ready(
                "T-CHILD", expected_revision=child.revision, actor="lead"
            )
        self.to_accepted("T-DEP", create=False)
        self.assertEqual(self.store.promote_dependents("T-DEP", actor="lead"),
                         ["T-CHILD"])
        self.assertEqual(self.store.get("T-CHILD").state, "READY")

    def test_dependency_cycle_and_self_dependency_rejected(self):
        task = self.new_task("T-1")
        with self.assertRaises(store.DependencyError):
            self.store.add_dependency(
                "T-1", "T-1", expected_revision=task.revision, actor="lead"
            )
        self.new_task("T-2")
        task1 = self.store.get("T-1")
        self.store.add_dependency(
            "T-1", "T-2", expected_revision=task1.revision, actor="lead"
        )
        with self.assertRaises(store.DependencyError) as ctx:
            self.store.add_dependency(
                "T-2", "T-1",
                expected_revision=self.store.get("T-2").revision,
                actor="lead",
            )
        self.assertIn("cycle", str(ctx.exception))
        with self.assertRaises(store.DependencyError):
            self.store.add_dependency(
                "T-2", "T-MISSING",
                expected_revision=self.store.get("T-2").revision,
                actor="lead",
            )

    def test_claim_next_priority_and_busy_scope(self):
        self.ready_task("T-1", scope="api", priority=5)
        self.ready_task("T-2", scope="api", priority=50)
        self.ready_task("T-3", scope="ui", priority=10)
        self.ready_task("T-4", scope="infra", priority=99)
        blocked = self.new_task("T-5", scope="infra")
        self.store.add_dependency(
            "T-5", "T-4", expected_revision=blocked.revision, actor="lead"
        )

        first = self.store.claim_next("peer-a")
        self.assertEqual(first.id, "T-4")
        self.assertEqual(first.owner, "peer-a")

        second = self.store.claim_next("peer-b")
        self.assertEqual(second.id, "T-2")

        third = self.store.claim_next("peer-c")
        self.assertEqual(third.id, "T-3")

        # T-1 shares the busy api scope; T-5 still waits on T-4.
        self.assertIsNone(self.store.claim_next("peer-d"))

    def test_claim_next_is_atomic(self):
        for index in range(4):
            self.ready_task(f"T-{index}", scope=f"scope-{index}")
        results = []
        lock = threading.Lock()

        def worker(owner):
            client = store.Store(self.db, timeout=10.0)
            try:
                task = client.claim_next(owner)
            finally:
                client.close()
            with lock:
                results.append(task)

        threads = [threading.Thread(target=worker, args=(f"peer-{i}",)) for i in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=20)
        ids = sorted(task.id for task in results if task is not None)
        self.assertEqual(ids, ["T-0", "T-1", "T-2", "T-3"])
        self.assertEqual(len({task.owner for task in results if task}), 4)


# --------------------------------------------------------------------------
# evidence, rework, handoff, acceptance


class EvidenceTests(StoreTestCase):
    def test_submit_review_requires_passing_checks(self):
        task = self.claimed_task()
        task = self.store.set_build(
            "T-1", "b1", expected_revision=task.revision, actor="writer"
        )
        with self.assertRaises(store.GateFailure):
            self.store.submit_review(
                "T-1", expected_revision=task.revision, actor="writer"
            )
        task = self.store.record_check(
            "T-1", "unit", verdict="fail", evidence=self.proof(),
            expected_revision=task.revision, actor="writer",
        )
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.submit_review(
                "T-1", expected_revision=task.revision, actor="writer"
            )
        self.assertIn("failing", str(ctx.exception))
        task = self.store.record_check(
            "T-1", "unit", verdict="pass", evidence=self.proof(),
            expected_revision=task.revision, actor="writer",
        )
        task = self.store.submit_review(
            "T-1", expected_revision=task.revision, actor="writer"
        )
        self.assertEqual(task.state, "REVIEWING")

    def test_unknown_verdict_and_evidence_traversal_rejected(self):
        task = self.claimed_task()
        self.store.set_build(
            "T-1", "b1", expected_revision=task.revision, actor="writer"
        )
        task = self.store.get("T-1")
        with self.assertRaises(store.InvalidInput):
            self.store.record_check(
                "T-1", "unit", verdict="maybe", evidence=self.proof(),
                expected_revision=task.revision, actor="writer",
            )
        for bad in ("../escape.txt", "/etc/passwd", "proofs\\..\\x", "",
                    "C:/windows/x"):
            with self.assertRaises(store.InvalidInput, msg=bad):
                self.store.record_check(
                    "T-1", "unit", verdict="pass", evidence=bad,
                    expected_revision=task.revision, actor="writer",
                )
        with self.assertRaises(store.GateFailure):
            self.store.record_check(
                "T-1", "unit", verdict="pass", evidence="proofs/missing.txt",
                expected_revision=task.revision, actor="writer",
            )
        with self.assertRaises(store.InvalidInput):
            self.store.record_finding(
                "T-1", "F-1", verdict="catastrophe",
                evidence=self.proof(), expected_revision=task.revision,
                actor="reviewer",
            )

    def test_checks_bound_to_writer_and_build(self):
        task = self.claimed_task()
        with self.assertRaises(store.GateFailure):
            self.store.record_check(
                "T-1", "unit", verdict="pass", evidence=self.proof(),
                expected_revision=task.revision, actor="writer",
            )
        task = self.store.set_build(
            "T-1", "b1", expected_revision=task.revision, actor="writer"
        )
        with self.assertRaises(store.Conflict):
            self.store.record_check(
                "T-1", "unit", verdict="pass", evidence=self.proof(),
                expected_revision=task.revision, actor="intruder",
            )
        with self.assertRaises(store.GateFailure):
            self.store.record_check(
                "T-1", "unit", verdict="pass", evidence=self.proof(),
                expected_revision=task.revision, actor="writer", build="b0",
            )

    def test_stale_proof_after_build_change(self):
        task = self.claimed_task()
        task = self.store.set_build(
            "T-1", "b1", expected_revision=task.revision, actor="writer"
        )
        task = self.store.record_check(
            "T-1", "unit", verdict="pass", evidence=self.proof("b1.txt"),
            expected_revision=task.revision, actor="writer",
        )
        task = self.store.set_build(
            "T-1", "b2", expected_revision=task.revision, actor="writer"
        )
        self.assertEqual(task.build, "b2")
        # The check was recorded against b1; review must refuse it.
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.submit_review(
                "T-1", expected_revision=task.revision, actor="writer"
            )
        self.assertIn("stale=['unit']", str(ctx.exception))
        task = self.store.record_check(
            "T-1", "unit", verdict="pass", evidence=self.proof("b2.txt"),
            expected_revision=task.revision, actor="writer",
        )
        task = self.store.submit_review(
            "T-1", expected_revision=task.revision, actor="writer"
        )
        task = self.store.accept(
            "T-1", by="reviewer", expected_revision=task.revision
        )
        self.assertEqual(task.state, "ACCEPTED")

    def test_rework_invalidates_evidence_and_bumps_attempt(self):
        task = self.to_accepted()
        before = (task.revision, task.attempt)
        task = self.store.rework(
            "T-1", reason="review found a gap",
            expected_revision=task.revision, actor="lead",
        )
        self.assertEqual(task.state, "READY")
        self.assertIsNone(task.owner)
        self.assertEqual(task.attempt, before[1] + 1)
        self.assertGreater(task.revision, before[0])
        with self.assertRaises(store.Conflict):
            self.store.finish_local(
                "T-1", by="lead", expected_revision=task.revision
            )

        task = self.store.claim(
            "T-1", "writer-2", expected_revision=task.revision
        )
        task = self.store.set_build(
            "T-1", "b2", expected_revision=task.revision, actor="writer-2"
        )
        task = self.store.record_check(
            "T-1", "unit", verdict="pass",
            evidence=self.proof("rework.txt"),
            expected_revision=task.revision, actor="writer-2",
        )
        task = self.store.submit_review(
            "T-1", expected_revision=task.revision, actor="writer-2"
        )
        task = self.store.accept(
            "T-1", by="reviewer-2", expected_revision=task.revision
        )
        self.assertEqual(task.state, "ACCEPTED")
        self.assertEqual(task.attempt, before[1] + 1)

    def test_handoff_transfers_ownership_and_stales_old_checks(self):
        task = self.reviewed_task(owner="writer-a")
        task = self.store.handoff(
            "T-1", to_owner="writer-b", reason="handoff for handoff test",
            expected_revision=task.revision, actor="writer-a",
        )
        self.assertEqual(task.owner, "writer-b")
        self.assertEqual(task.state, "IMPLEMENTING")
        self.assertEqual(task.attempt, 2)
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.submit_review(
                "T-1", expected_revision=task.revision, actor="writer-b"
            )
        self.assertIn("missing=['unit']", str(ctx.exception))

        # Old writer can no longer act as writer.
        with self.assertRaises(store.Conflict):
            self.store.record_check(
                "T-1", "unit", verdict="pass",
                evidence=self.proof("handoff.txt"),
                expected_revision=task.revision, actor="writer-a",
            )
        task = self.store.record_check(
            "T-1", "unit", verdict="pass",
            evidence=self.proof("handoff.txt"),
            expected_revision=task.revision, actor="writer-b",
        )
        task = self.store.submit_review(
            "T-1", expected_revision=task.revision, actor="writer-b"
        )
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.accept(
                "T-1", by="writer-b", expected_revision=task.revision
            )
        self.assertIn("no self-approval", str(ctx.exception))
        task = self.store.accept(
            "T-1", by="writer-a", expected_revision=task.revision
        )
        self.assertEqual(task.state, "ACCEPTED")
        self.assertEqual(task.accepted_by, "writer-a")

    def test_handoff_validations(self):
        task = self.claimed_task(owner="writer-a")
        with self.assertRaises(store.Conflict):
            self.store.handoff(
                "T-1", to_owner="writer-a", reason="self",
                expected_revision=task.revision, actor="writer-a",
            )
        with self.assertRaises(store.InvalidInput):
            self.store.handoff(
                "T-1", to_owner="writer-b", reason="   ",
                expected_revision=task.revision, actor="writer-a",
            )
        with self.assertRaises(store.Conflict):
            self.store.handoff(
                "T-1", to_owner="writer-b", reason="not the owner",
                expected_revision=task.revision, actor="intruder",
            )

    def test_no_self_acceptance(self):
        task = self.reviewed_task(owner="writer")
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.accept("T-1", by="writer", expected_revision=task.revision)
        self.assertIn("no self-approval", str(ctx.exception))
        task = self.store.accept("T-1", by="reviewer", expected_revision=task.revision)
        self.assertEqual(task.accepted_by, "reviewer")

    def test_accept_requires_complete_gates(self):
        task = self.reviewed_task(checks=("unit", "lint"))
        # reviewed_task records both checks; replay only one at a fresh build.
        task = self.store.rework(
            "T-1", reason="recheck the gate",
            expected_revision=task.revision, actor="lead",
        )
        task = self.store.claim("T-1", "writer", expected_revision=task.revision)
        task = self.store.set_build(
            "T-1", "b3", expected_revision=task.revision, actor="writer"
        )
        task = self.store.record_check(
            "T-1", "unit", verdict="pass", evidence=self.proof("gate.txt"),
            expected_revision=task.revision, actor="writer",
        )
        task = self.store.submit_review(
            "T-1", expected_revision=task.revision, actor="writer"
        )
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.accept("T-1", by="reviewer", expected_revision=task.revision)
        self.assertIn("missing=['lint']", str(ctx.exception))

    def test_supersede_findings_partially_and_atomically(self):
        self.reviewed_task()
        task = self.store.get("T-1")
        for finding_id, verdict, proof_name in (
            ("F-1", "blocker", "f1.txt"),
            ("F-2", "blocker", "f2.txt"),
            ("F-3", "nit", "f3.txt"),
        ):
            self.store.record_finding(
                "T-1", finding_id, verdict=verdict,
                evidence=self.proof(proof_name),
                expected_revision=task.revision, actor="reviewer",
            )
        task = self.store.get("T-1")
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.accept("T-1", by="reviewer", expected_revision=task.revision)
        self.assertIn("F-1", str(ctx.exception))

        # Unknown ids fail the whole call: no silent partial change.
        with self.assertRaises(store.GateFailure):
            self.store.supersede_findings(
                "T-1", ["F-1", "F-NOPE"], evidence=self.proof("fix.txt"),
                expected_revision=task.revision, actor="reviewer",
            )
        self.assertEqual(
            [f["status"] for f in self.store.findings("T-1")].count("SUPERSEDED"), 0
        )

        # Partial supersession: one blocker fixed, the other still blocks.
        self.store.supersede_findings(
            "T-1", ["F-1"], evidence=self.proof("fix-1.txt"),
            expected_revision=task.revision, actor="reviewer",
        )
        task = self.store.get("T-1")
        with self.assertRaises(store.GateFailure):
            self.store.accept("T-1", by="reviewer", expected_revision=task.revision)
        self.store.supersede_findings(
            "T-1", ["F-2"], evidence=self.proof("fix-2.txt"),
            expected_revision=task.revision, actor="reviewer",
        )
        task = self.store.get("T-1")
        task = self.store.accept(
            "T-1", by="reviewer", expected_revision=task.revision
        )
        self.assertEqual(task.state, "ACCEPTED")
        statuses = {f["id"]: f["status"] for f in self.store.findings("T-1")}
        self.assertEqual(
            statuses, {"F-1": "SUPERSEDED", "F-2": "SUPERSEDED", "F-3": "OPEN"}
        )
        with self.assertRaises(store.GateFailure):
            self.store.supersede_findings(
                "T-1", ["F-1"], evidence=self.proof("again.txt"),
                expected_revision=task.revision, actor="reviewer",
            )

    def test_resolve_finding_closes_gate(self):
        self.reviewed_task()
        task = self.store.get("T-1")
        self.store.record_finding(
            "T-1", "F-1", verdict="issue", evidence=self.proof("issue.txt"),
            expected_revision=task.revision, actor="reviewer",
        )
        with self.assertRaises(store.GateFailure):
            self.store.accept("T-1", by="reviewer", expected_revision=task.revision)
        self.store.resolve_finding(
            "T-1", "F-1", status="RESOLVED", note="fixed in b1",
            expected_revision=task.revision, actor="reviewer",
        )
        task = self.store.get("T-1")
        task = self.store.accept(
            "T-1", by="reviewer", expected_revision=task.revision
        )
        self.assertEqual(task.state, "ACCEPTED")


# --------------------------------------------------------------------------
# local vs release gates


class ReleaseGateTests(StoreTestCase):
    def test_local_task_cannot_release(self):
        task = self.to_accepted()
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.release(
                "T-1", by="human", evidence=self.proof(),
                human_approval=True, expected_revision=task.revision,
            )
        self.assertIn("local-only", str(ctx.exception))
        task = self.store.finish_local(
            "T-1", by="lead", expected_revision=task.revision
        )
        self.assertEqual(task.state, "DONE")
        with self.assertRaises(store.Conflict):
            self.store.finish_local(
                "T-1", by="lead", expected_revision=task.revision
            )

    def test_release_task_cannot_close_locally(self):
        task = self.to_accepted(release_required=True)
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.finish_local(
                "T-1", by="lead", expected_revision=task.revision
            )
        self.assertIn("requires release", str(ctx.exception))

    def test_release_requires_human_approval_and_independent_proof(self):
        task = self.to_accepted(release_required=True)
        with self.assertRaises(store.GateFailure):
            self.store.release(
                "T-1", by="human", evidence=self.proof(),
                human_approval=False, expected_revision=task.revision,
            )
        with self.assertRaises(store.GateFailure):
            self.store.release(
                "T-1", by="writer", evidence=self.proof(),
                human_approval=True, expected_revision=task.revision,
            )
        task = self.store.release(
            "T-1", by="human", evidence=self.proof("release.txt"),
            human_approval=True, expected_revision=task.revision,
        )
        self.assertEqual(task.state, "RELEASED")
        self.assertEqual(task.release_by, "human")

        # Not live-verified yet.
        with self.assertRaises(store.Conflict):
            self.store.finish_release(
                "T-1", by="lead", expected_revision=task.revision
            )
        with self.assertRaises(store.GateFailure):
            self.store.mark_live_verified(
                "T-1", by="writer", evidence=self.proof("live.txt"),
                expected_revision=task.revision,
            )
        with self.assertRaises(store.GateFailure):
            self.store.mark_live_verified(
                "T-1", by="human", evidence=self.proof("live.txt"),
                expected_revision=task.revision,
            )
        task = self.store.mark_live_verified(
            "T-1", by="reviewer", evidence=self.proof("live.txt"),
            expected_revision=task.revision,
        )
        self.assertEqual(task.state, "LIVE_VERIFIED")
        with self.assertRaises(store.GateFailure):
            self.store.finish_release(
                "T-1", by="writer", expected_revision=task.revision
            )
        task = self.store.finish_release(
            "T-1", by="human", expected_revision=task.revision
        )
        self.assertEqual(task.state, "DONE")
        self.assertIn("__live__", [c["name"] for c in
                                   self.store.snapshot("T-1")["checks"]])

    def test_rollback_requires_release_and_reason(self):
        task = self.claimed_task()
        with self.assertRaises(store.Conflict):
            self.store.rollback(
                "T-1", reason="nope", expected_revision=task.revision,
                actor="lead",
            )
        task = self.to_accepted(
            task_id="T-9", release_required=True, scope="rollback"
        )
        task = self.store.release(
            "T-9", by="human", evidence=self.proof("r9.txt"),
            human_approval=True, expected_revision=task.revision,
        )
        task = self.store.rollback(
            "T-9", reason="canary regression",
            expected_revision=task.revision, actor="human",
        )
        self.assertEqual(task.state, "ROLLED_BACK")
        self.assertEqual(task.reason, "canary regression")


# --------------------------------------------------------------------------
# holds, terminal states, history, persistence


class LifecycleTests(StoreTestCase):
    def test_hold_requires_reason_and_resume_restores_state(self):
        task = self.claimed_task()
        with self.assertRaises(store.InvalidInput):
            self.store.hold(
                "T-1", "WAITING", reason="  ",
                expected_revision=task.revision, actor="lead",
            )
        with self.assertRaises(store.InvalidInput):
            self.store.hold(
                "T-1", "DONE", reason="nope",
                expected_revision=task.revision, actor="lead",
            )
        waiting = self.store.hold(
            "T-1", "WAITING", reason="waiting for upstream",
            expected_revision=task.revision, actor="lead",
        )
        self.assertEqual(waiting.state, "WAITING")
        self.assertEqual(waiting.resume_state, "IMPLEMENTING")
        with self.assertRaises(store.Conflict):
            self.store.hold(
                "T-1", "BLOCKED", reason="double hold",
                expected_revision=waiting.revision, actor="lead",
            )
        restored = self.store.resume(
            "T-1", expected_revision=waiting.revision, actor="lead"
        )
        self.assertEqual(restored.state, "IMPLEMENTING")
        self.assertIsNone(restored.resume_state)
        with self.assertRaises(store.Conflict):
            self.store.resume(
                "T-1", expected_revision=restored.revision, actor="lead"
            )

    def test_terminal_states_are_final(self):
        task = self.to_accepted()
        task = self.store.finish_local(
            "T-1", by="lead", expected_revision=task.revision
        )
        with self.assertRaises(store.Conflict):
            self.store.rework(
                "T-1", reason="too late", expected_revision=task.revision,
                actor="lead",
            )
        with self.assertRaises(store.Conflict):
            self.store.supersede_task(
                "T-1", reason="too late", expected_revision=task.revision,
                actor="lead",
            )
        self.assertEqual(self.store.get("T-1").state, "DONE")

    def test_supersede_requires_reason(self):
        task = self.claimed_task()
        with self.assertRaises(store.InvalidInput):
            self.store.supersede_task(
                "T-1", reason="", expected_revision=task.revision, actor="lead"
            )
        task = self.store.supersede_task(
            "T-1", reason="replaced by T-2",
            expected_revision=task.revision, actor="lead",
        )
        self.assertEqual(task.state, "SUPERSEDED")
        self.assertEqual(task.reason, "replaced by T-2")
        self.assertIsNone(task.owner)

    def test_history_records_ordered_transitions(self):
        task = self.to_accepted()
        events = self.store.history("T-1")
        kinds = [event["kind"] for event in events]
        for expected in ("CREATED", "PLANNED", "READY", "CLAIMED",
                         "BUILD_SET", "CHECK_RECORDED", "REVIEWING",
                         "ACCEPTED"):
            self.assertIn(expected, kinds)
        self.assertEqual(events[0]["kind"], "CREATED")
        self.assertEqual(events[-1]["kind"], "ACCEPTED")
        self.assertEqual(
            [e["revision"] for e in events],
            sorted(e["revision"] for e in events),
        )

    def test_state_survives_reopen(self):
        task = self.to_accepted()
        self.store.close()
        reopened = store.Store(self.db, evidence_root=self.root)
        self.addCleanup(reopened.close)
        again = reopened.get("T-1")
        self.assertEqual(again.state, "ACCEPTED")
        self.assertEqual(again.revision, task.revision)
        self.assertEqual(again.build, "b1")
        self.assertEqual(len(reopened.snapshot("T-1")["checks"]), 1)
        snapshot = reopened.snapshot("T-1")
        self.assertEqual(snapshot["required_checks"], ["unit"])
        self.assertEqual(snapshot["task"]["accepted_by"], "reviewer")

    def test_store_module_cannot_spawn_commands(self):
        source = STORE_SRC.read_text(encoding="utf-8")
        for forbidden in ("import subprocess", "os.system", "eval(", "exec(",
                          "shell=True", "shutil.rmtree"):
            self.assertNotIn(forbidden, source)
        # Text is only ever stored, never interpreted.
        self.assertNotIn("pickle", source)


# --------------------------------------------------------------------------
# assignments: persist pending before start, reconcile, never blind-retry


class AssignmentTests(StoreTestCase):
    def test_pending_then_confirmed_binding(self):
        task = self.claimed_task()
        assignment = self.store.prepare_assignment(
            "T-1", expected_revision=task.revision, actor="writer",
            note="handshake",
        )
        self.assertEqual(assignment.state, "pending")
        self.assertEqual(assignment.revision, task.revision)
        self.assertEqual(assignment.attempt, task.attempt)

        duplicate = None
        try:
            self.store.prepare_assignment(
                "T-1", expected_revision=task.revision, actor="writer"
            )
        except store.DuplicateAssignment as exc:
            duplicate = exc
        self.assertIsNotNone(duplicate)

        bound = self.store.bind_run(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            thread_id="mcp:abc", latest_run_id="run-7", actor="writer",
        )
        self.assertEqual(bound.thread_id, "mcp:abc")
        self.assertEqual(bound.latest_run_id, "run-7")
        self.assertEqual(bound.revision, task.revision)
        stored = self.store.assignments("T-1")
        self.assertEqual([a.state for a in stored], ["confirmed"])
        self.assertEqual(stored[0].latest_run_id, "run-7")

        with self.assertRaises(store.StaleRevision):
            self.store.bind_run(
                "T-1", revision=assignment.revision - 1,
                attempt=assignment.attempt, thread_id="mcp:zzz",
                latest_run_id="run-8", actor="writer",
            )

    def test_ambiguous_timeout_needs_explicit_reconciliation(self):
        task = self.claimed_task()
        assignment = self.store.prepare_assignment(
            "T-1", expected_revision=task.revision, actor="writer"
        )
        unknown = self.store.mark_assignment_unknown(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            note="timeout after start", actor="writer",
        )
        self.assertEqual(unknown.state, "unknown")

        with self.assertRaises(store.DuplicateAssignment):
            self.store.prepare_assignment(
                "T-1", expected_revision=task.revision,
                actor="writer", note="blind retry",
            )
        with self.assertRaises(store.Conflict):
            self.store.bind_run(
                "T-1", revision=assignment.revision,
                attempt=assignment.attempt, thread_id="mcp:abc",
                latest_run_id="run-7", actor="writer",
            )

        resolved = self.store.resolve_assignment(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            outcome="confirmed", actor="writer", thread_id="mcp:late",
            latest_run_id="run-late", note="found via list/show",
        )
        self.assertEqual(resolved.state, "confirmed")
        self.assertEqual(self.store.get("T-1").latest_run_id, "run-late")

        # The ambiguous key is never reused: a follow-up is a new attempt.
        current = self.store.get("T-1")
        followup = self.store.prepare_assignment(
            "T-1", expected_revision=current.revision, actor="writer",
            note="new attempt after reconciliation",
        )
        self.assertEqual(followup.attempt, assignment.attempt + 1)
        self.assertEqual(followup.state, "pending")

    def test_failed_assignment_does_not_retry_same_key(self):
        task = self.claimed_task()
        assignment = self.store.prepare_assignment(
            "T-1", expected_revision=task.revision, actor="writer"
        )
        self.store.mark_assignment_unknown(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            note="no thread found", actor="writer",
        )
        self.store.resolve_assignment(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            outcome="failed", actor="writer", note="not launched",
        )
        with self.assertRaises(store.DuplicateAssignment):
            self.store.prepare_assignment(
                "T-1", expected_revision=task.revision, actor="writer"
            )
        self.assertEqual(
            [a.state for a in self.store.assignments("T-1")], ["failed"]
        )

    def test_new_run_invalidates_acceptance(self):
        task = self.to_accepted()
        old = (task.revision, task.attempt)
        assignment = self.store.prepare_assignment(
            "T-1", expected_revision=task.revision, actor="writer",
            note="second opinion",
        )
        self.assertEqual(assignment.revision, old[0] + 1)
        self.assertEqual(assignment.attempt, old[1] + 1)
        current = self.store.get("T-1")
        self.assertEqual(current.state, "IMPLEMENTING")
        self.assertIsNone(current.accepted_by)
        with self.assertRaises(store.Conflict):
            self.store.finish_local(
                "T-1", by="lead", expected_revision=current.revision
            )
        # Old evidence is stale for the new attempt.
        with self.assertRaises(store.GateFailure) as ctx:
            self.store.submit_review(
                "T-1", expected_revision=current.revision, actor="writer"
            )
        self.assertIn("missing=['unit']", str(ctx.exception))

        bound = self.store.bind_run(
            "T-1", revision=assignment.revision, attempt=assignment.attempt,
            thread_id="mcp:second", latest_run_id="run-2", actor="writer",
        )
        self.assertEqual(bound.state, "IMPLEMENTING")
        bound = self.store.record_check(
            "T-1", "unit", verdict="pass", evidence=self.proof("second.txt"),
            expected_revision=bound.revision, actor="writer",
        )
        bound = self.store.submit_review(
            "T-1", expected_revision=bound.revision, actor="writer"
        )
        bound = self.store.accept(
            "T-1", by="reviewer-2", expected_revision=bound.revision
        )
        self.assertEqual(bound.state, "ACCEPTED")

    def test_assignment_requires_active_state(self):
        task = self.ready_task()
        with self.assertRaises(store.Conflict):
            self.store.prepare_assignment(
                "T-1", expected_revision=task.revision, actor="writer"
            )


if __name__ == "__main__":
    unittest.main()
