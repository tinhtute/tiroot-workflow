#!/usr/bin/env python3
"""Tests for slp/context.py: durable project context rebuilt from temp state.

Stdlib only. Every store is a temporary SQLite file, all evidence lives below
a temporary root and no CLI call leaves the process. Nothing here touches live
state, cron, profiles, T3 or the network.
"""

import hashlib
import io
import json
import re
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace

from slp import context
from slp.store import STATES as V1_STATES
from slp.store import Store

PROJECT = "tiroot-workflow"
OTHER = "other-project"
TASK = "T-1"
SECOND = "T-2"
THREAD = "mcp:11111111-2222-3333-4444-555555555555"
RUN = "run:thread:mcp%3A11111111-2222-3333-4444-555555555555:ordinal:3"
AT = "2026-01-01T00:00:00+00:00"
MODULE = Path(__file__).resolve().parents[1] / "slp" / "context.py"


# --------------------------------------------------------------------------
# fixtures


def check(
    name="unit",
    verdict="pass",
    evidence="proofs/unit.txt",
    attempt=2,
    build="b1",
    revision=3,
):
    return {
        "name": name,
        "verdict": verdict,
        "evidence": evidence,
        "attempt": attempt,
        "build": build,
        "revision": revision,
    }


def finding(
    finding_id="F-1",
    verdict="blocker",
    status="OPEN",
    owner="qa",
    next_step="fix the leak",
    attempt=2,
    revision=3,
):
    return {
        "id": finding_id,
        "verdict": verdict,
        "evidence": "proofs/unit.txt",
        "owner": owner,
        "next": next_step,
        "status": status,
        "revision": revision,
        "attempt": attempt,
        "resolution": None,
    }


def assignment(revision=1, attempt=2, thread=THREAD, run=RUN):
    return {
        "task": TASK,
        "revision": revision,
        "attempt": attempt,
        "state": "confirmed",
        "threadId": thread,
        "latestRunId": run,
        "note": None,
        "created_at": AT,
        "confirmed_at": AT,
    }


def snapshot(
    task_id=TASK,
    *,
    project=PROJECT,
    goal="Ship the v2 context",
    scope="main",
    state="REVIEWING",
    owner="pi",
    revision=5,
    attempt=2,
    build="b1",
    thread=THREAD,
    run=RUN,
    required=("unit",),
    checks=(),
    findings=(),
    deps=(),
    assignments=(),
    reason=None,
    release_required=False,
    priority=0,
):
    return {
        "task": {
            "id": task_id,
            "project": project,
            "goal": goal,
            "scope": scope,
            "state": state,
            "owner": owner,
            "revision": revision,
            "attempt": attempt,
            "priority": priority,
            "thread_id": thread,
            "latest_run_id": run,
            "build": build,
            "releaseRequired": release_required,
            "resume_state": None,
            "reason": reason,
            "accepted_by": None,
            "accepted_at": None,
            "release_by": None,
            "created_at": AT,
            "updated_at": AT,
        },
        "required_checks": list(required),
        "checks": [dict(item) for item in checks],
        "findings": [dict(item) for item in findings],
        "dependencies": list(deps),
        "unresolved_dependencies": [],
        "assignments": [dict(item) for item in assignments],
    }


def journal_entry(
    entry_id="D-1",
    kind="decision",
    text="Keep the gate independent",
    *,
    at=AT,
    status=None,
    refs=(),
    supersedes=None,
    evidence=(),
    project=None,
):
    entry = {
        "id": entry_id,
        "kind": kind,
        "at": at,
        "text": text,
        "refs": list(refs),
    }
    if status is not None:
        entry["status"] = status
    if supersedes is not None:
        entry["supersedes"] = supersedes
    if evidence:
        entry["evidence"] = list(evidence)
    if project is not None:
        entry["project"] = project
    return entry


class ContextCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "proofs").mkdir()
        (self.root / "proofs" / "unit.txt").write_text(
            "unit proof\n", encoding="utf-8"
        )
        (self.root / "proofs" / "lint.txt").write_text(
            "lint proof\n", encoding="utf-8"
        )

    def build(self, *tasks, journal=(), root="default", project=PROJECT):
        if root == "default":
            root = self.root
        return context.build_context(
            project, tasks=tasks, journal=journal, evidence_root=root
        )

    def assert_no_secret(self, text, secrets):
        for secret in secrets:
            self.assertNotIn(secret, text)

    def seed_store(self, db="context.sqlite3", project=PROJECT, task_id=TASK,
                   goal="Ship the v2 context", checks=("unit",)):
        store = Store(self.root / db, evidence_root=self.root)
        self.addCleanup(store.close)
        task = store.create_task(
            task_id, project=project, goal=goal, scope="main", checks=checks
        )
        task = store.plan(task_id, expected_revision=task.revision, actor="lead")
        task = store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )
        task = store.claim(task_id, "pi", expected_revision=task.revision)
        prepared = store.prepare_assignment(
            task_id, expected_revision=task.revision, actor="pi"
        )
        task = store.bind_run(
            task_id,
            revision=prepared.revision,
            attempt=prepared.attempt,
            thread_id=THREAD,
            latest_run_id=RUN,
            actor="pi",
        )
        task = store.set_build(
            task_id, "b1", expected_revision=task.revision, actor="pi"
        )
        task = store.start_verification(
            task_id, expected_revision=task.revision, actor="pi"
        )
        for name in checks:
            task = store.record_check(
                task_id,
                name,
                verdict="pass",
                evidence=f"proofs/{name}.txt",
                expected_revision=task.revision,
                actor="pi",
            )
        task = store.submit_review(
            task_id, expected_revision=task.revision, actor="pi"
        )
        return store, task

    def write_document(self, document, name="document.json"):
        path = self.root / name
        path.write_text(json.dumps(document), encoding="utf-8")
        return path

    def run_cli(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = context.main(argv)
        return code, out.getvalue(), err.getvalue()


# --------------------------------------------------------------------------
# build


class BuildCase(ContextCase):
    def test_full_document_has_every_section(self):
        journal = [
            journal_entry("G-1", "goal", "Ship durable project memory"),
            journal_entry("C-1", "constraint", "Python stdlib only"),
            journal_entry("A-1", "architecture", "Read-only derivation",
                          refs=[TASK]),
            journal_entry(
                "D-1",
                "decision",
                "Acceptance stays a separate gate",
                refs=[TASK],
                evidence=[
                    {
                        "task": TASK,
                        "check": "unit",
                        "path": "proofs/unit.txt",
                        "verdict": "pass",
                        "attempt": 2,
                        "build": "b1",
                        "revision": 3,
                    }
                ],
            ),
            journal_entry("I-1", "incident", "A token appeared in a log",
                          status="open"),
        ]
        ctx = self.build(snapshot(checks=[check()]), journal=journal)
        self.assertEqual(len(ctx.tasks), 1)
        self.assertEqual([goal.id for goal in ctx.goals], ["G-1", TASK])
        kinds = {item.kind for item in ctx.constraints}
        self.assertTrue({"constraint", "scope", "check"} <= kinds)
        self.assertEqual([record.id for record in ctx.architecture], ["A-1"])
        self.assertEqual([record.id for record in ctx.decisions], ["D-1"])
        self.assertEqual(ctx.decisions[0].status, "accepted")
        self.assertEqual([item.id for item in ctx.incidents], ["I-1"])
        self.assertEqual(len(ctx.current_evidence), 2)
        self.assertEqual(ctx.stale_evidence, ())
        proof = (self.root / "proofs" / "unit.txt").read_bytes()
        for pointer in ctx.current_evidence:
            self.assertEqual(pointer.sha256, hashlib.sha256(proof).hexdigest())
            self.assertEqual(pointer.size, len(proof))
            self.assertTrue(pointer.exists)
        document = ctx.to_dict()
        self.assertEqual(document["v"], 2)
        self.assertEqual(document["project"], PROJECT)
        self.assertEqual(
            set(document),
            {
                "v",
                "project",
                "tasks",
                "goals",
                "constraints",
                "architecture",
                "decisions",
                "incidents",
                "evidence",
                "missing_checks",
                "unknown_dependencies",
                "unknown_references",
                "unknown_supersedes",
                "redactions",
                "fingerprint",
            },
        )
        self.assertRegex(ctx.fingerprint, r"^[0-9a-f]{64}$")
        for value in document.values():
            json.dumps(value)  # JSON-native, no tuples or dataclasses

    def test_empty_context_is_deterministic(self):
        first = context.build_context(PROJECT)
        second = context.rebuild(PROJECT)
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(first.fingerprint, second.fingerprint)
        self.assertEqual(first.tasks, ())
        self.assertEqual(first.current_evidence, ())
        rendered = first.render()
        self.assertIn("# Project context - tiroot-workflow", rendered)
        self.assertIn("(none recorded)", rendered)

    def test_v1_vocabulary_is_reused(self):
        self.assertEqual(context.STATES, V1_STATES)
        self.assertIn("BLOCKED", context.STATES)
        self.assertEqual(context.CHECK_VERDICTS, ("pass", "fail"))
        self.assertEqual(context.FINDING_VERDICTS, ("blocker", "issue", "nit"))

    def test_identity_tuple_matches_v1_contract(self):
        view = context.TaskView.from_snapshot(snapshot())
        self.assertEqual(
            view.identity, (PROJECT, TASK, 5, 2, THREAD, RUN, "b1")
        )
        bare = context.TaskView.from_snapshot(
            snapshot(
                task_id=SECOND,
                state="READY",
                build=None,
                thread=None,
                run=None,
                required=(),
            )
        )
        self.assertEqual(
            bare.identity, (PROJECT, SECOND, 5, 2, None, None, None)
        )

    def test_task_goal_and_constraints_are_derived(self):
        task = snapshot(
            checks=[check()],
            deps=[SECOND],
            release_required=True,
        )
        dep = snapshot(task_id=SECOND, state="READY", checks=(), required=(),
                       build=None, thread=None, run=None)
        ctx = self.build(task, dep)
        kinds = [item.kind for item in ctx.constraints]
        self.assertEqual(kinds.count("scope"), 2)
        self.assertEqual(kinds.count("release"), 1)
        self.assertIn("dependency", kinds)
        self.assertIn("check", kinds)
        dependency = next(
            item for item in ctx.constraints if item.kind == "dependency"
        )
        self.assertIn("READY", dependency.text)
        self.assertEqual(ctx.unknown_dependencies, ())

    def test_task_summary_exposes_current_identity(self):
        ctx = self.build(snapshot(checks=[check()]))
        summary = ctx.tasks[0]
        self.assertEqual(summary.id, TASK)
        self.assertEqual(summary.state, "REVIEWING")
        self.assertEqual(summary.revision, 5)
        self.assertEqual(summary.attempt, 2)
        self.assertEqual(summary.thread_id, THREAD)
        self.assertEqual(summary.latest_run_id, RUN)
        self.assertEqual(summary.build, "b1")

    def test_duplicate_task_ids_are_rejected(self):
        with self.assertRaises(context.InvalidContext):
            self.build(snapshot(), snapshot())

    def test_malformed_snapshot_is_rejected(self):
        for payload in (
            {},
            {"task": None},
            {"task": {**snapshot()["task"], "state": "NOPE"}},
            {"task": {**snapshot()["task"], "revision": 0}},
            {"task": {**snapshot()["task"], "attempt": True}},
            {"task": {k: v for k, v in snapshot()["task"].items() if k != "goal"}},
            {"task": {**snapshot()["task"], "releaseRequired": "yes"}},
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(context.InvalidContext):
                    context.build_context(PROJECT, tasks=[payload])


# --------------------------------------------------------------------------
# isolation


class IsolationCase(ContextCase):
    def test_foreign_task_snapshot_is_rejected(self):
        foreign = snapshot(task_id="B-1", project=OTHER, goal="Other goal")
        with self.assertRaises(context.ForeignProject) as caught:
            context.build_context(PROJECT, tasks=[snapshot(), foreign])
        self.assertEqual(caught.exception.rows, ("B-1",))
        self.assertNotIn("Other goal", str(caught.exception))

    def test_foreign_journal_entry_is_rejected(self):
        # A journal entry that carries the wrong project must not be merged.
        entry = journal_entry("G-1", "goal", "Other project goal", project=OTHER)
        with self.assertRaises(context.ForeignProject):
            context.build_context(PROJECT, journal=[entry])

    def test_cross_project_dependency_is_reported_not_followed(self):
        ctx = self.build(
            snapshot(checks=[check()], deps=["B-1"]),
        )
        self.assertEqual(ctx.unknown_dependencies, ((TASK, "B-1"),))
        self.assertNotIn("B-1", {goal.id for goal in ctx.goals})
        self.assertNotIn("Other", ctx.render())

    def test_unknown_journal_reference_is_reported(self):
        ctx = context.build_context(
            PROJECT,
            tasks=[snapshot(checks=[check()])],
            journal=[journal_entry("D-1", "decision", "input", refs=["T-9"])],
        )
        self.assertEqual(ctx.unknown_references, (("D-1", "T-9"),))

    def test_foreign_evidence_pointer_is_stale_and_not_followed(self):
        ctx = context.build_context(
            PROJECT,
            tasks=[snapshot(checks=[check()])],
            journal=[
                journal_entry(
                    "D-1",
                    "decision",
                    "input",
                    evidence=[
                        {
                            "task": "B-1",
                            "check": "unit",
                            "path": "proofs/unit.txt",
                            "verdict": "pass",
                        }
                    ],
                )
            ],
            evidence_root=self.root,
        )
        orphan = [pointer for pointer in ctx.evidence if pointer.task == "B-1"]
        self.assertEqual(len(orphan), 1)
        self.assertTrue(orphan[0].stale)
        self.assertIn(context.UNKNOWN_TASK, orphan[0].reasons)
        self.assertEqual(ctx.unknown_references, (("D-1", "B-1"),))
        self.assertEqual(len(ctx.current_evidence), 1)

    def test_from_store_isolates_projects(self):
        store, _ = self.seed_store()
        store.create_task(
            "B-1", project=OTHER, goal="Other project secret", scope="main"
        )
        ctx = context.from_store(store, PROJECT, evidence_root=self.root)
        self.assertEqual([task.id for task in ctx.tasks], [TASK])
        self.assertNotIn("Other project secret", ctx.render())
        self.assertNotIn("Other project secret", json.dumps(ctx.to_dict()))

    def test_from_store_cross_project_dependency(self):
        store, _ = self.seed_store()
        store.create_task(
            "B-1", project=OTHER, goal="Other goal", scope="main"
        )
        store.create_task(
            "A-2",
            project=PROJECT,
            goal="Depends across projects",
            scope="main",
            dependencies=["B-1"],
        )
        ctx = context.from_store(store, PROJECT, evidence_root=self.root)
        self.assertIn(("A-2", "B-1"), ctx.unknown_dependencies)
        self.assertNotIn("Other goal", ctx.render())

    def test_from_store_rejects_foreign_snapshot(self):
        class LyingStore:
            def list_tasks(self, *, project=None, state=None):
                return [SimpleNamespace(id="B-1")]

            def snapshot(self, task_id):
                return snapshot(task_id="B-1", project=OTHER)

        with self.assertRaises(context.ForeignProject):
            context.from_store(LyingStore(), PROJECT)


# --------------------------------------------------------------------------
# stale evidence


class StalenessCase(ContextCase):
    def test_attempt_mismatch_is_stale(self):
        ctx = self.build(snapshot(checks=[check(attempt=1)]))
        pointer = ctx.evidence[0]
        self.assertTrue(pointer.stale)
        self.assertEqual(pointer.reasons, (context.STALE_ATTEMPT,))
        self.assertEqual(ctx.current_evidence, ())

    def test_build_mismatch_is_stale(self):
        ctx = self.build(snapshot(checks=[check(build="b0")]))
        self.assertEqual(ctx.evidence[0].reasons, (context.STALE_BUILD,))

    def test_check_newer_than_task_is_stale(self):
        ctx = self.build(snapshot(checks=[check(revision=9)]))
        self.assertEqual(ctx.evidence[0].reasons, (context.STALE_REVISION,))

    def test_older_revision_is_current(self):
        # Store.submit_review bumps the task revision after checks are stored.
        ctx = self.build(snapshot(checks=[check(revision=1)]))
        self.assertFalse(ctx.evidence[0].stale)

    def test_failing_check_is_not_current_evidence(self):
        ctx = self.build(snapshot(checks=[check(verdict="fail")]))
        pointer = ctx.evidence[0]
        self.assertTrue(pointer.stale)
        self.assertIn(context.FAILING, pointer.reasons)
        self.assertEqual(ctx.current_evidence, ())

    def test_missing_required_check_is_reported(self):
        ctx = self.build(
            snapshot(required=("unit", "lint"), checks=[check()])
        )
        self.assertEqual(ctx.missing_checks, (context.MissingCheck(TASK, "lint"),))

    def test_unstarted_task_needs_no_checks(self):
        ctx = self.build(
            snapshot(
                state="BACKLOG",
                build=None,
                thread=None,
                run=None,
                checks=(),
            )
        )
        self.assertEqual(ctx.missing_checks, ())

    def test_journal_pointer_thread_mismatch_is_stale(self):
        ctx = context.build_context(
            PROJECT,
            tasks=[snapshot(checks=[check()])],
            journal=[
                journal_entry(
                    "D-1",
                    "decision",
                    "Reassignment invalidates proof",
                    evidence=[
                        {
                            "task": TASK,
                            "check": "unit",
                            "path": "proofs/unit.txt",
                            "verdict": "pass",
                            "attempt": 2,
                            "build": "b1",
                            "thread_id": "mcp:other",
                            "latest_run_id": "run:other",
                        }
                    ],
                )
            ],
            evidence_root=self.root,
        )
        pointer = next(item for item in ctx.evidence if item.entry == "D-1")
        self.assertEqual(
            set(pointer.reasons), {context.STALE_THREAD, context.STALE_RUN}
        )

    def test_same_attempt_rebind_invalidates_stored_check(self):
        ctx = self.build(
            snapshot(
                checks=[check(revision=3)],
                assignments=[assignment(revision=4, thread="mcp:rebind", run="run:rebind")],
            )
        )
        self.assertEqual(
            set(ctx.evidence[0].reasons),
            {context.STALE_THREAD, context.STALE_RUN},
        )

    def test_assignment_before_check_keeps_evidence_current(self):
        ctx = self.build(
            snapshot(
                checks=[check(revision=3)],
                assignments=[assignment(revision=1)],
            )
        )
        self.assertFalse(ctx.evidence[0].stale)

    def test_stale_evidence_is_retained_for_audit(self):
        ctx = self.build(
            snapshot(checks=[check(attempt=1), check(name="lint", evidence="proofs/lint.txt")])
        )
        self.assertEqual(len(ctx.evidence), 2)
        self.assertEqual(len(ctx.stale_evidence), 1)
        self.assertEqual(len(ctx.current_evidence), 1)
        self.assertIn("Evidence (stale, excluded)", ctx.render())

    def test_journal_pointer_without_facets_is_current_when_file_exists(self):
        ctx = context.build_context(
            PROJECT,
            tasks=[snapshot(checks=[check()])],
            journal=[
                journal_entry(
                    "D-1",
                    "decision",
                    "Pointer without facets",
                    evidence=[
                        {
                            "task": TASK,
                            "check": "unit",
                            "path": "proofs/unit.txt",
                            "verdict": "pass",
                        }
                    ],
                )
            ],
            evidence_root=self.root,
        )
        pointer = next(item for item in ctx.evidence if item.entry == "D-1")
        self.assertFalse(pointer.stale)
        self.assertEqual(pointer.declared, ())


# --------------------------------------------------------------------------
# evidence files


class EvidenceFileCase(ContextCase):
    def test_missing_file_is_stale(self):
        ctx = self.build(snapshot(checks=[check(evidence="proofs/absent.txt")]))
        pointer = ctx.evidence[0]
        self.assertEqual(pointer.reasons, (context.MISSING_EVIDENCE,))
        self.assertFalse(pointer.exists)

    def test_symlinked_file_is_stale(self):
        link = self.root / "proofs" / "link.txt"
        link.symlink_to(self.root / "proofs" / "unit.txt")
        ctx = self.build(snapshot(checks=[check(evidence="proofs/link.txt")]))
        pointer = ctx.evidence[0]
        self.assertEqual(pointer.reasons, (context.SYMLINK,))
        self.assertFalse(pointer.exists)

    def test_symlinked_parent_is_stale(self):
        (self.root / "linked").symlink_to(self.root / "proofs")
        ctx = self.build(snapshot(checks=[check(evidence="linked/unit.txt")]))
        self.assertEqual(ctx.evidence[0].reasons, (context.SYMLINK,))

    def test_directory_is_unsupported(self):
        ctx = self.build(snapshot(checks=[check(evidence="proofs")]))
        self.assertEqual(ctx.evidence[0].reasons, (context.UNSUPPORTED,))
        self.assertFalse(ctx.evidence[0].exists)

    def test_empty_file_is_unsupported(self):
        (self.root / "proofs" / "empty.txt").write_text("", encoding="utf-8")
        ctx = self.build(snapshot(checks=[check(evidence="proofs/empty.txt")]))
        pointer = ctx.evidence[0]
        self.assertTrue(pointer.exists)
        self.assertEqual(pointer.reasons, (context.UNSUPPORTED,))
        self.assertIsNone(pointer.sha256)

    def test_no_root_does_not_claim_existence(self):
        ctx = self.build(snapshot(checks=[check(evidence="proofs/unit.txt")]),
                         root=None)
        pointer = ctx.evidence[0]
        self.assertIsNone(pointer.exists)
        self.assertIsNone(pointer.sha256)
        self.assertFalse(pointer.stale)

    def test_absent_root_is_invalid(self):
        with self.assertRaises(context.InvalidContext):
            self.build(snapshot(), root=self.root / "absent")

    def test_unsafe_paths_are_rejected(self):
        for path in (
            "/etc/passwd",
            "../unit.txt",
            "proofs/../../unit.txt",
            "C:proofs/unit.txt",
            "proofs\\unit.txt",
        ):
            with self.subTest(path=path):
                with self.assertRaises(context.InvalidContext):
                    self.build(snapshot(checks=[check(evidence=path)]))

    def test_evidence_files_are_not_modified(self):
        target = self.root / "proofs" / "unit.txt"
        before = target.read_bytes()
        stat_before = target.stat()
        self.build(snapshot(checks=[check()]))
        self.assertEqual(target.read_bytes(), before)
        self.assertEqual(target.stat().st_mtime_ns, stat_before.st_mtime_ns)


# --------------------------------------------------------------------------
# restart and determinism


class RestartCase(ContextCase):
    def test_rebuild_after_store_restart_is_identical(self):
        store, _ = self.seed_store()
        current = store.snapshot(TASK)["task"]
        journal = [
            journal_entry(
                "D-1",
                "decision",
                "Restart keeps the same context",
                refs=[TASK],
                evidence=[
                    {
                        "task": TASK,
                        "check": "unit",
                        "path": "proofs/unit.txt",
                        "verdict": "pass",
                        "attempt": current["attempt"],
                        "build": current["build"],
                    }
                ],
            )
        ]
        first = context.from_store(
            store, PROJECT, journal=journal, evidence_root=self.root
        )
        before = (self.root / "proofs" / "unit.txt").read_bytes()
        store.close()

        reopened = Store(self.root / "context.sqlite3", evidence_root=self.root)
        self.addCleanup(reopened.close)
        second = context.from_store(
            reopened, PROJECT, journal=journal, evidence_root=self.root
        )
        third = context.rebuild(
            PROJECT,
            tasks=[reopened.snapshot(TASK)],
            journal=journal,
            evidence_root=self.root,
        )
        self.assertEqual(first.to_dict(), second.to_dict())
        self.assertEqual(first.to_dict(), third.to_dict())
        self.assertEqual(first.render(), second.render())
        self.assertEqual(first.fingerprint, second.fingerprint)
        self.assertEqual(len(second.current_evidence), 2)
        self.assertEqual((self.root / "proofs" / "unit.txt").read_bytes(), before)

    def test_input_order_does_not_change_the_document(self):
        first_task = snapshot(checks=[check()])
        second_task = snapshot(
            task_id=SECOND,
            required=(),
            checks=(),
            build=None,
            thread=None,
            run=None,
            state="READY",
        )
        entries = [
            journal_entry("G-1", "goal", "first goal"),
            journal_entry("C-1", "constraint", "first constraint"),
            journal_entry("D-1", "decision", "first decision"),
        ]
        forward = context.build_context(
            PROJECT,
            tasks=[first_task, second_task],
            journal=entries,
            evidence_root=self.root,
        )
        backward = context.build_context(
            PROJECT,
            tasks=[second_task, first_task],
            journal=list(reversed(entries)),
            evidence_root=self.root,
        )
        self.assertEqual(forward.to_dict(), backward.to_dict())
        self.assertEqual(forward.fingerprint, backward.fingerprint)


# --------------------------------------------------------------------------
# redaction


class RedactionCase(ContextCase):
    def test_known_secret_shapes_are_redacted(self):
        samples = (
            "token=abc123",
            "password: hunter2",
            "api_key: sk-abcdefghijklmnop12345",
            "Authorization: Bearer abcdefghijklmnop",
            "https://user:pass@example.com/x",
            "-----BEGIN RSA PRIVATE KEY-----\nMIIE\n-----END RSA PRIVATE KEY-----",
            "ghp_abcdefghijklmnopqrstuvwxyz0123456789",
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl",
        )
        secrets = (
            "abc123",
            "hunter2",
            "sk-abcdefghijklmnop12345",
            "abcdefghijklmnop",
            "user:pass",
            "MIIE",
            "ghp_abcdefghijklmnopqrstuvwxyz0123456789",
            "eyJhbGciOiJIUzI1NiJ9",
        )
        for sample in samples:
            with self.subTest(sample=sample):
                cleaned, counts = context.redact(sample)
                self.assertIn("[REDACTED:", cleaned)
                self.assertTrue(counts)
                for secret in secrets:
                    if secret in sample:
                        self.assertNotIn(secret, cleaned)

    def test_redaction_is_idempotent_on_text(self):
        for sample in (
            "token=abc123",
            "Authorization: Bearer abcdefghijklmnop",
            "password: hunter2",
            "https://user:pass@example.com/x",
            "-----BEGIN PRIVATE KEY-----\nAA\n-----END PRIVATE KEY-----",
        ):
            with self.subTest(sample=sample):
                once, _ = context.redact(sample)
                twice, _ = context.redact(once)
                self.assertEqual(once, twice)

    def test_benign_text_is_preserved(self):
        digest = "0123456789abcdef" * 4
        for sample in (
            "design tokens are documented",
            "token budget of 100",
            f"sha256:{digest}",
            "https://example.com/docs",
            "a secret sauce recipe",
        ):
            with self.subTest(sample=sample):
                cleaned, counts = context.redact(sample)
                self.assertEqual(cleaned, sample)
                self.assertEqual(counts, {})

    def test_all_published_text_is_redacted(self):
        secrets = (
            "GOALSECRET",
            "SCOPESECRET",
            "REASONSECRET",
            "FINDSECRET",
            "JOURNALSECRET",
            "token=OWNERSECRET",
        )
        task = snapshot(
            goal="token=GOALSECRET",
            scope="api_key=SCOPESECRET",
            state="BLOCKED",
            reason="password=REASONSECRET",
            findings=[finding(next_step="Authorization: Bearer FINDSECRET")],
            checks=[check()],
            owner="token=OWNERSECRET",
        )
        entry = journal_entry(
            "D-1",
            "decision",
            "ghp_JOURNALSECRETJOURNALSECRET123456",
        )
        ctx = self.build(task, journal=[entry])
        rendered = ctx.render()
        document = json.dumps(ctx.to_dict())
        for secret in secrets:
            self.assertNotIn(secret, rendered)
            self.assertNotIn(secret, document)
        self.assertIn("[REDACTED:", rendered)
        self.assertTrue(ctx.redactions)
        self.assertGreater(sum(count for _, count in ctx.redactions), 0)

    def test_project_name_cannot_carry_a_credential(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context("token=abc123")

    def test_redaction_counts_are_aggregated_and_sorted(self):
        task = snapshot(
            goal="token=one password=two",
            scope="api_key=three",
            checks=[check()],
        )
        ctx = self.build(task, journal=[journal_entry("G-1", "goal", "secret=four")])
        kinds = dict(ctx.redactions)
        self.assertEqual(kinds.get("secret"), 4)
        self.assertEqual(list(dict(ctx.redactions)), sorted(kinds))


# --------------------------------------------------------------------------
# journal


class JournalCase(ContextCase):
    def test_multiline_text_stays_inside_its_list_item(self):
        ctx = context.build_context(
            PROJECT,
            journal=[
                journal_entry("D-1", "decision", "line one\nline two"),
            ],
        )
        self.assertIn("- [D-1] line one\n  line two", ctx.render())

    def test_supersedes_demotes_the_target(self):
        entries = [
            journal_entry("D-1", "decision", "first"),
            journal_entry("D-2", "decision", "second", supersedes="D-1"),
        ]
        ctx = context.build_context(PROJECT, journal=entries)
        by_id = {record.id: record for record in ctx.decisions}
        self.assertEqual(by_id["D-1"].status, "superseded")
        self.assertEqual(by_id["D-1"].superseded_by, ("D-2",))
        self.assertEqual(by_id["D-2"].status, "accepted")

    def test_default_statuses_per_kind(self):
        entries = [
            journal_entry("G-1", "goal", "goal"),
            journal_entry("C-1", "constraint", "constraint"),
            journal_entry("A-1", "architecture", "architecture"),
            journal_entry("D-1", "decision", "decision"),
            journal_entry("I-1", "incident", "incident"),
        ]
        ctx = context.build_context(PROJECT, journal=entries)
        self.assertEqual(ctx.goals[0].status, "active")
        self.assertEqual(ctx.constraints[0].status, "active")
        self.assertEqual(ctx.architecture[0].status, "active")
        self.assertEqual(ctx.decisions[0].status, "accepted")
        self.assertEqual(ctx.incidents[0].status, "open")

    def test_unknown_supersedes_is_reported(self):
        ctx = context.build_context(
            PROJECT,
            journal=[journal_entry("D-2", "decision", "new", supersedes="D-9")],
        )
        self.assertEqual(ctx.unknown_supersedes, (("D-2", "D-9"),))
        self.assertEqual(ctx.decisions[0].status, "accepted")

    def test_supersede_cycle_is_rejected(self):
        with self.assertRaises(context.InvalidContext) as caught:
            context.build_context(
                PROJECT,
                journal=[
                    journal_entry("D-1", "decision", "one", supersedes="D-2"),
                    journal_entry("D-2", "decision", "two", supersedes="D-1"),
                ],
            )
        self.assertIn("cycle", str(caught.exception))

    def test_self_supersede_is_rejected(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[journal_entry("D-1", "decision", "one", supersedes="D-1")],
            )

    def test_duplicate_entry_ids_are_rejected(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[
                    journal_entry("D-1", "decision", "one"),
                    journal_entry("D-1", "goal", "two"),
                ],
            )

    def test_unknown_kind_is_rejected(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT, journal=[journal_entry("X-1", "rumour", "text")]
            )

    def test_status_must_match_kind(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[journal_entry("G-1", "goal", "text", status="accepted")],
            )

    def test_timestamp_requires_timezone(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[
                    journal_entry("D-1", "decision", "text", at="2026-01-01T00:00:00")
                ],
            )

    def test_timestamp_is_normalised_to_utc(self):
        ctx = context.build_context(
            PROJECT,
            journal=[
                journal_entry(
                    "D-1", "decision", "text", at="2026-01-01T02:00:00+02:00"
                )
            ],
        )
        self.assertEqual(ctx.decisions[0].at, "2026-01-01T00:00:00+00:00")

    def test_control_characters_are_rejected(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[journal_entry("D-1", "decision", "bad\x00text")],
            )

    def test_duplicate_refs_are_rejected(self):
        with self.assertRaises(context.InvalidContext):
            context.build_context(
                PROJECT,
                journal=[journal_entry("D-1", "decision", "text", refs=["T-1", "T-1"])],
            )

    def test_bad_evidence_specs_are_rejected(self):
        for spec in (
            {"task": TASK, "check": "unit", "path": "/abs/unit.txt"},
            {"task": TASK, "check": "unit", "path": "proofs/unit.txt",
             "verdict": "maybe"},
            {"task": TASK, "path": "proofs/unit.txt"},
            {"task": TASK, "check": "unit", "path": "proofs/unit.txt",
             "attempt": 0},
        ):
            with self.subTest(spec=spec):
                with self.assertRaises(context.InvalidContext):
                    context.build_context(
                        PROJECT,
                        tasks=[snapshot(checks=[check()])],
                        journal=[
                            journal_entry(
                                "D-1", "decision", "text", evidence=[spec]
                            )
                        ],
                    )


# --------------------------------------------------------------------------
# document and CLI


class DocumentCase(ContextCase):
    def document(self, **overrides):
        document = {
            "v": 2,
            "project": PROJECT,
            "tasks": [snapshot(checks=[check()])],
            "entries": [journal_entry("D-1", "decision", "decide", refs=[TASK])],
        }
        document.update(overrides)
        return document

    def test_document_roundtrip(self):
        ctx = context.context_from_document(
            self.document(), evidence_root=self.root
        )
        self.assertEqual(ctx.project, PROJECT)
        self.assertEqual([record.id for record in ctx.decisions], ["D-1"])
        self.assertEqual(len(ctx.current_evidence), 1)

    def test_document_version_is_required(self):
        for version in (None, 1, 3, True, "2"):
            with self.subTest(version=version):
                with self.assertRaises(context.InvalidContext):
                    context.context_from_document(
                        self.document(v=version), evidence_root=self.root
                    )

    def test_document_project_is_required(self):
        with self.assertRaises(context.InvalidContext):
            context.context_from_document(
                self.document(project=""), evidence_root=self.root
            )

    def test_document_lists_are_validated(self):
        for overrides in ({"tasks": "nope"}, {"entries": "nope"}):
            with self.subTest(overrides=overrides):
                with self.assertRaises(context.InvalidContext):
                    context.context_from_document(
                        self.document(**overrides), evidence_root=self.root
                    )

    def test_load_document_reads_json(self):
        path = self.write_document(self.document())
        document = context.load_document(path)
        self.assertEqual(document["project"], PROJECT)

    def test_load_document_rejects_bad_input(self):
        bad = self.root / "bad.json"
        bad.write_text("{not json", encoding="utf-8")
        with self.assertRaises(context.InvalidContext):
            context.load_document(bad)
        with self.assertRaises(context.InvalidContext):
            context.load_document(self.root / "missing.json")
        directory = self.root / "directory.json"
        directory.mkdir()
        with self.assertRaises(context.InvalidContext):
            context.load_document(directory)

    def test_load_document_rejects_symlink(self):
        path = self.write_document(self.document())
        link = self.root / "link.json"
        link.symlink_to(path)
        with self.assertRaises(context.InvalidContext):
            context.load_document(link)

    def test_cli_json(self):
        path = self.write_document(self.document())
        code, out, err = self.run_cli(
            ["--input", str(path), "--root", str(self.root), "--format", "json"]
        )
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["project"], PROJECT)
        self.assertRegex(payload["fingerprint"], r"^[0-9a-f]{64}$")
        self.assertEqual(len(payload["evidence"]), 1)
        self.assertEqual(err, "")

    def test_cli_markdown(self):
        path = self.write_document(self.document())
        code, out, err = self.run_cli(
            ["--input", str(path), "--root", str(self.root)]
        )
        self.assertEqual(code, 0, err)
        self.assertTrue(out.startswith("# Project context - "))
        self.assertIn("## Decisions", out)

    def test_cli_project_mismatch_is_rejected(self):
        path = self.write_document(self.document())
        code, out, err = self.run_cli(
            ["--input", str(path), "--project", OTHER]
        )
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("does not match", err)

    def test_cli_invalid_document_is_rejected(self):
        path = self.write_document(self.document(v=99))
        code, out, err = self.run_cli(["--input", str(path)])
        self.assertEqual(code, 2)
        self.assertIn("version", err)

    def test_cli_symlink_input_is_rejected(self):
        path = self.write_document(self.document())
        link = self.root / "cli-link.json"
        link.symlink_to(path)
        code, _, err = self.run_cli(["--input", str(link)])
        self.assertEqual(code, 2)
        self.assertIn("symlink", err)

    def test_cli_writes_nothing(self):
        path = self.write_document(self.document())
        before = {
            item.relative_to(self.root).as_posix(): item.read_bytes()
            for item in self.root.rglob("*")
            if item.is_file()
        }
        code, _, err = self.run_cli(
            ["--input", str(path), "--root", str(self.root), "--format", "json"]
        )
        self.assertEqual(code, 0, err)
        after = {
            item.relative_to(self.root).as_posix(): item.read_bytes()
            for item in self.root.rglob("*")
            if item.is_file()
        }
        self.assertEqual(before, after)


# --------------------------------------------------------------------------
# guards


class GuardCase(ContextCase):
    def test_no_side_effect_imports(self):
        source = MODULE.read_text(encoding="utf-8")
        imports = set(
            re.findall(r"^\s*(?:from|import)\s+([A-Za-z0-9_.]+)", source, re.M)
        )
        forbidden = (
            "sqlite3",
            "subprocess",
            "socket",
            "shutil",
            "urllib",
            "requests",
            "http",
        )
        for name in forbidden:
            self.assertFalse(
                [
                    imported
                    for imported in imports
                    if imported == name or imported.startswith(name + ".")
                ],
                f"context.py must not import {name}",
            )

    def test_from_store_uses_only_read_calls(self):
        class RecordingStore:
            def __init__(self, payloads):
                self.payloads = list(payloads)
                self.calls = []

            def list_tasks(self, *, project=None, state=None):
                self.calls.append(("list_tasks", project))
                return [
                    SimpleNamespace(id=payload["task"]["id"])
                    for payload in self.payloads
                    if payload["task"]["project"] == project
                ]

            def snapshot(self, task_id):
                self.calls.append(("snapshot", task_id))
                return next(
                    payload
                    for payload in self.payloads
                    if payload["task"]["id"] == task_id
                )

            def __getattr__(self, name):
                raise AssertionError(f"unexpected store access: {name}")

        store = RecordingStore([snapshot(checks=[check()])])
        ctx = context.from_store(store, PROJECT, evidence_root=self.root)
        self.assertEqual(ctx.tasks[0].id, TASK)
        self.assertEqual(
            store.calls, [("list_tasks", PROJECT), ("snapshot", TASK)]
        )

    def test_no_dispatch_acceptance_or_release_api(self):
        for name in (
            "accept",
            "claim",
            "dispatch",
            "release",
            "record_check",
            "rework",
            "start_thread",
            "send",
            "settle",
        ):
            self.assertFalse(hasattr(context, name), name)
        self.assertFalse(hasattr(context.ProjectContext, "recommended_state"))

    def test_reasons_are_sorted(self):
        self.assertEqual(context.REASONS, tuple(sorted(context.REASONS)))


if __name__ == "__main__":
    unittest.main()
