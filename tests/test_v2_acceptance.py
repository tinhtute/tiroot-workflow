#!/usr/bin/env python3
"""Tests for slp/acceptance.py: independent evidence gate, negative cases.

Stdlib only, temporary state and a fake read-only T3 observation. Nothing here
touches live state, cron, profiles or the network; no acceptance action is
performed on a real task.
"""

import copy
import hashlib
import os
import re
import tempfile
import unittest
from pathlib import Path

from slp import acceptance
from slp.store import STATES as V1_STATES
from slp.store import Store

PROJECT = "tiroot-workflow"
TASK = "T-1"
REV = 7
ATTEMPT = 2
THREAD = "mcp:11111111-2222-3333-4444-555555555555"
RUN = "run:thread:mcp%3A11111111-2222-3333-4444-555555555555:ordinal:3"
BUILD = "build-42"
MODULE = Path(__file__).resolve().parents[1] / "slp" / "acceptance.py"


class AcceptanceGateCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / "proofs").mkdir()
        for name in ("unit.txt", "lint.txt", "review.txt"):
            (self.root / "proofs" / name).write_text(
                f"evidence for {name}\n", encoding="utf-8"
            )
        self.bundle = self.manual_bundle()

    # -- fixtures ----------------------------------------------------------

    def manual_identity(self):
        return acceptance.Identity(
            PROJECT, TASK, REV, ATTEMPT, THREAD, RUN, BUILD
        )

    def manual_bundle(self):
        expected = self.manual_identity()
        identity = expected.to_dict()
        return {
            "expected": expected,
            "task": {
                "task": {**identity, "state": "REVIEWING", "owner": "pi"},
                "required_checks": ["unit", "lint"],
                "checks": [
                    {
                        "name": name,
                        "verdict": "pass",
                        "evidence": f"proofs/{name}.txt",
                        "revision": REV - 1,
                        "attempt": ATTEMPT,
                        "build": BUILD,
                    }
                    for name in ("unit", "lint")
                ],
                "findings": [],
            },
            "observed": identity,
            "review": {
                **identity,
                "v": 2,
                "reviewer": "harison",
                "verdict": "pass",
                "evidence": "proofs/review.txt",
            },
            "writers": ("pi",),
        }

    def gate(self, bundle=None, *, evidence_root=None):
        bundle = self.bundle if bundle is None else bundle
        return acceptance.evaluate(
            bundle["expected"],
            task=bundle["task"],
            observed=bundle["observed"],
            review=bundle["review"],
            writers=bundle["writers"],
            evidence_root=self.root if evidence_root is None else evidence_root,
        )

    def changed(self):
        return copy.deepcopy(self.bundle)

    def reasons(self, report):
        return {(reason.code, reason.subject) for reason in report.reasons}

    def assert_rejected(self, report, code, subject_prefix=""):
        self.assertFalse(report.accepted)
        self.assertIsNone(report.recommended_state)
        matching = [
            reason
            for reason in report.reasons
            if reason.code == code and reason.subject.startswith(subject_prefix)
        ]
        self.assertTrue(
            matching,
            f"expected {code} for {subject_prefix!r}, got {report.reasons}",
        )

    # -- happy path --------------------------------------------------------

    def test_accepts_current_independent_bundle(self):
        report = self.gate()
        self.assertTrue(report.accepted, report.reasons)
        self.assertEqual(report.recommended_state, "ACCEPTED")
        self.assertEqual(report.verified_checks, ("lint", "unit"))
        self.assertEqual(report.reasons, ())
        paths = {artifact.path: artifact for artifact in report.artifacts}
        self.assertEqual(
            set(paths), {"proofs/lint.txt", "proofs/review.txt", "proofs/unit.txt"}
        )
        expected_digest = hashlib.sha256(
            (self.root / "proofs" / "unit.txt").read_bytes()
        ).hexdigest()
        self.assertEqual(paths["proofs/unit.txt"].sha256, expected_digest)

    def test_report_is_deterministic_and_read_only(self):
        before = sorted(
            (str(path.relative_to(self.root)), path.read_bytes())
            for path in self.root.rglob("*")
            if path.is_file()
        )
        first = self.gate().to_dict()
        second = self.gate().to_dict()
        after = sorted(
            (str(path.relative_to(self.root)), path.read_bytes())
            for path in self.root.rglob("*")
            if path.is_file()
        )
        self.assertEqual(first, second)
        self.assertEqual(before, after)

    def test_store_snapshot_integration(self):
        snapshot, identity = self.populate_store()
        # submit_review bumps the task revision after the checks were recorded;
        # the gate accepts the current attempt/build and refuses newer checks.
        self.assertLess(
            max(check["revision"] for check in snapshot["checks"]),
            snapshot["task"]["revision"],
        )
        review = {
            **identity.to_dict(),
            "v": 2,
            "reviewer": "harison",
            "verdict": "pass",
            "evidence": "proofs/review.txt",
        }
        report = acceptance.evaluate(
            identity,
            task=snapshot,
            observed=identity.to_dict(),
            review=review,
            writers=("pi",),
            evidence_root=self.root,
        )
        self.assertTrue(report.accepted, report.reasons)
        self.assertEqual(report.recommended_state, "ACCEPTED")

    def populate_store(self):
        store = Store(self.root / "acceptance.sqlite3", evidence_root=self.root)
        self.addCleanup(store.close)
        task = store.create_task(
            TASK,
            project=PROJECT,
            goal="Independent acceptance gate",
            scope="demo",
            checks=("unit", "lint"),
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
        for name in ("unit", "lint"):
            task = store.record_check(
                TASK,
                name,
                verdict="pass",
                evidence=f"proofs/{name}.txt",
                expected_revision=task.revision,
                actor="pi",
            )
        task = store.submit_review(
            TASK, expected_revision=task.revision, actor="pi"
        )
        snapshot = store.snapshot(TASK)
        self.assertEqual(task.state, "REVIEWING")
        self.assertEqual(snapshot["required_checks"], ["lint", "unit"])
        identity = acceptance.Identity(
            snapshot["task"]["project"],
            snapshot["task"]["id"],
            snapshot["task"]["revision"],
            snapshot["task"]["attempt"],
            snapshot["task"]["thread_id"],
            snapshot["task"]["latest_run_id"],
            snapshot["task"]["build"],
        )
        return snapshot, identity

    # -- missing -----------------------------------------------------------

    def test_missing_check_record(self):
        bundle = self.changed()
        bundle["task"]["checks"] = [
            check for check in bundle["task"]["checks"] if check["name"] != "lint"
        ]
        report = self.gate(bundle)
        self.assert_rejected(report, "missing", "check:lint")
        self.assertNotIn("lint", report.verified_checks)

    def test_missing_artifact_file(self):
        (self.root / "proofs" / "unit.txt").unlink()
        report = self.gate()
        self.assert_rejected(report, "missing", "check:unit")
        self.assertNotIn("unit", report.verified_checks)

    def test_empty_artifact_is_rejected(self):
        (self.root / "proofs" / "unit.txt").write_text("", encoding="utf-8")
        report = self.gate()
        self.assert_rejected(report, "missing", "check:unit")

    def test_missing_review_is_rejected(self):
        report = self.gate(self.changed() | {"review": None})
        self.assert_rejected(report, "missing", "review")

    def test_missing_review_evidence(self):
        (self.root / "proofs" / "review.txt").unlink()
        report = self.gate()
        self.assert_rejected(report, "missing", "review.evidence")

    def test_missing_observed_field(self):
        bundle = self.changed()
        del bundle["observed"]["build"]
        report = self.gate(bundle)
        self.assert_rejected(report, "missing", "observed.build")

    # -- stale -------------------------------------------------------------

    def test_stale_attempt(self):
        bundle = self.changed()
        for check in bundle["task"]["checks"]:
            check["attempt"] = ATTEMPT - 1
        report = self.gate(bundle)
        self.assert_rejected(report, "stale", "check:unit.attempt")
        self.assert_rejected(report, "stale", "check:lint.attempt")

    def test_stale_build(self):
        bundle = self.changed()
        bundle["task"]["checks"][0]["build"] = "build-old"
        report = self.gate(bundle)
        self.assert_rejected(report, "stale", "check:unit.build")

    def test_stale_run(self):
        bundle = self.changed()
        bundle["observed"]["latest_run_id"] = RUN + "-old"
        report = self.gate(bundle)
        self.assert_rejected(report, "stale", "observed.latest_run_id")

    def test_stale_review_revision(self):
        bundle = self.changed()
        bundle["review"]["revision"] = REV - 1
        report = self.gate(bundle)
        self.assert_rejected(report, "stale", "review.revision")

    def test_check_newer_than_task_revision_is_mismatch(self):
        bundle = self.changed()
        bundle["task"]["checks"][0]["revision"] = REV + 1
        report = self.gate(bundle)
        self.assert_rejected(report, "mismatch", "check:unit.revision")

    # -- symlink -----------------------------------------------------------

    def test_symlink_artifact_is_rejected(self):
        link = self.root / "proofs" / "link.txt"
        link.symlink_to(self.root / "proofs" / "unit.txt")
        bundle = self.changed()
        bundle["task"]["checks"][0]["evidence"] = "proofs/link.txt"
        report = self.gate(bundle)
        self.assert_rejected(report, "symlink", "check:unit")

    def test_symlink_parent_is_rejected(self):
        real = self.root / "real" / "unit.txt"
        real.parent.mkdir()
        real.write_text("ok\n", encoding="utf-8")
        (self.root / "alias").symlink_to(real.parent, target_is_directory=True)
        bundle = self.changed()
        bundle["task"]["checks"][0]["evidence"] = "alias/unit.txt"
        report = self.gate(bundle)
        self.assert_rejected(report, "symlink", "check:unit")

    def test_symlinked_review_evidence_is_rejected(self):
        review = self.root / "proofs" / "review.txt"
        review.unlink()
        review.symlink_to(self.root / "proofs" / "unit.txt")
        report = self.gate()
        self.assert_rejected(report, "symlink", "review.evidence")

    # -- mismatch ----------------------------------------------------------

    def test_identity_mismatches(self):
        cases = {
            "observed.project": "other-project",
            "observed.id": "T-2",
            "observed.thread_id": "mcp:deadbeef",
            "task.project": "other-project",
            "task.thread_id": "mcp:deadbeef",
        }
        for subject, value in cases.items():
            with self.subTest(subject=subject):
                bundle = self.changed()
                section, field = subject.split(".")
                if section == "task":
                    bundle["task"]["task"][field] = value
                else:
                    bundle["observed"][field] = value
                report = self.gate(bundle)
                self.assert_rejected(report, "mismatch", subject)

    def test_duplicate_check_record_is_mismatch(self):
        bundle = self.changed()
        bundle["task"]["checks"].append(copy.deepcopy(bundle["task"]["checks"][0]))
        report = self.gate(bundle)
        self.assert_rejected(report, "mismatch", "check:unit")

    # -- unsupported -------------------------------------------------------

    def test_unsupported_review_version(self):
        bundle = self.changed()
        bundle["review"]["v"] = 3
        report = self.gate(bundle)
        self.assert_rejected(report, "unsupported", "review.v")

    def test_unsupported_check_verdict(self):
        bundle = self.changed()
        bundle["task"]["checks"][0]["verdict"] = "mostly"
        report = self.gate(bundle)
        self.assert_rejected(report, "unsupported", "check:unit.verdict")

    def test_unsupported_state(self):
        bundle = self.changed()
        bundle["task"]["task"]["state"] = "ALMOST_DONE"
        report = self.gate(bundle)
        self.assert_rejected(report, "unsupported", "task.state")

    def test_unsupported_evidence_paths(self):
        for evidence in (
            "/etc/passwd",
            "C:\\proofs\\unit.txt",
            "proofs/../../outside.txt",
            "proofs",
        ):
            with self.subTest(evidence=evidence):
                bundle = self.changed()
                bundle["task"]["checks"][0]["evidence"] = evidence
                report = self.gate(bundle)
                self.assert_rejected(report, "unsupported", "check:unit")

    def test_unsupported_finding_status(self):
        bundle = self.changed()
        bundle["task"]["findings"] = [
            {"id": "F-1", "verdict": "nit", "status": "LANDED"}
        ]
        report = self.gate(bundle)
        self.assert_rejected(report, "unsupported", "finding:F-1.status")

    def test_missing_writers_is_unsupported(self):
        bundle = self.changed()
        bundle["task"]["task"]["owner"] = None
        bundle["writers"] = ()
        report = self.gate(bundle)
        self.assert_rejected(report, "unsupported", "writers")

    # -- self review -------------------------------------------------------

    def test_owner_self_review_is_rejected(self):
        bundle = self.changed()
        bundle["review"]["reviewer"] = "pi"
        report = self.gate(bundle)
        self.assert_rejected(report, "self_review", "review.reviewer")

    def test_writer_self_review_is_rejected(self):
        bundle = self.changed()
        bundle["writers"] = ("pi", "harison")
        bundle["review"]["reviewer"] = "harison"
        report = self.gate(bundle)
        self.assert_rejected(report, "self_review", "review.reviewer")

    def test_missing_reviewer_is_rejected(self):
        for reviewer in (None, ""):
            with self.subTest(reviewer=reviewer):
                bundle = self.changed()
                if reviewer is None:
                    del bundle["review"]["reviewer"]
                else:
                    bundle["review"]["reviewer"] = reviewer
                report = self.gate(bundle)
                self.assert_rejected(report, "missing", "review.reviewer")

    # -- failed / blocking / not ready ------------------------------------

    def test_failing_check_is_rejected(self):
        bundle = self.changed()
        bundle["task"]["checks"][0]["verdict"] = "fail"
        report = self.gate(bundle)
        self.assert_rejected(report, "failed", "check:unit")
        self.assertNotIn("unit", report.verified_checks)

    def test_failing_review_is_rejected(self):
        bundle = self.changed()
        bundle["review"]["verdict"] = "fail"
        report = self.gate(bundle)
        self.assert_rejected(report, "failed", "review.verdict")

    def test_open_blocking_finding_is_rejected(self):
        bundle = self.changed()
        bundle["task"]["findings"] = [
            {"id": "F-1", "verdict": "blocker", "status": "OPEN"}
        ]
        report = self.gate(bundle)
        self.assert_rejected(report, "blocking_findings", "finding:F-1")

    def test_closed_blocker_and_open_nit_are_allowed(self):
        bundle = self.changed()
        bundle["task"]["findings"] = [
            {"id": "F-1", "verdict": "blocker", "status": "RESOLVED"},
            {"id": "F-2", "verdict": "nit", "status": "OPEN"},
        ]
        report = self.gate(bundle)
        self.assertTrue(report.accepted, report.reasons)

    def test_extra_non_required_check_is_ignored(self):
        bundle = self.changed()
        bundle["task"]["checks"].append(
            {
                "name": "notes",
                "verdict": "fail",
                "evidence": "proofs/unit.txt",
                "revision": REV - 1,
                "attempt": ATTEMPT,
                "build": BUILD,
            }
        )
        report = self.gate(bundle)
        self.assertTrue(report.accepted, report.reasons)

    # -- never auto-DONE ---------------------------------------------------

    def test_never_recommends_done(self):
        self.assertEqual(acceptance.TARGET_STATE, "ACCEPTED")
        self.assertEqual(acceptance.FORBIDDEN_STATES, ("DONE",))
        report = self.gate()
        self.assertEqual(report.recommended_state, "ACCEPTED")
        self.assertNotEqual(report.recommended_state, "DONE")
        self.assertEqual([n for n in dir(acceptance) if "done" in n.lower()], [])

    def test_done_state_is_rejected_not_advanced(self):
        bundle = self.changed()
        bundle["task"]["task"]["state"] = "DONE"
        report = self.gate(bundle)
        self.assert_rejected(report, "not_ready", "task.state")
        self.assertIsNone(report.recommended_state)

    def test_accepted_state_is_rejected_not_reaccepted(self):
        bundle = self.changed()
        bundle["task"]["task"]["state"] = "ACCEPTED"
        report = self.gate(bundle)
        self.assert_rejected(report, "not_ready", "task.state")

    def test_gate_has_no_side_effect_modules(self):
        source = MODULE.read_text(encoding="utf-8")
        imports = set(
            re.findall(r"^\s*(?:from|import)\s+([A-Za-z0-9_.]+)", source, re.M)
        )
        for forbidden in (
            "sqlite3",
            "subprocess",
            "socket",
            "shutil",
            "urllib",
            "requests",
            "slp.store",
        ):
            self.assertFalse(
                [name for name in imports if name == forbidden or name.startswith(forbidden + ".")],
                f"acceptance.py must not import {forbidden}",
            )

    # -- input validation --------------------------------------------------

    def test_identity_validation(self):
        base = dict(
            project=PROJECT,
            id=TASK,
            revision=REV,
            attempt=ATTEMPT,
            thread_id=THREAD,
            latest_run_id=RUN,
            build=BUILD,
        )
        for field, value in (
            ("revision", 0),
            ("attempt", 0),
            ("revision", True),
            ("project", ""),
            ("build", " "),
            ("id", "bad id"),
            ("thread_id", "x\ny"),
        ):
            with self.subTest(field=field, value=value):
                args = dict(base)
                args[field] = value
                with self.assertRaises(acceptance.InvalidInput):
                    acceptance.Identity(**args)

    def test_missing_evidence_root_is_invalid_input(self):
        with self.assertRaises(acceptance.InvalidInput):
            self.gate(evidence_root=self.root / "absent")

    def test_v1_state_vocabulary_is_reused(self):
        self.assertEqual(acceptance.STATES, V1_STATES)

    def test_reason_order_is_stable(self):
        bundle = self.changed()
        del bundle["observed"]["build"]
        bundle["task"]["task"]["state"] = "DONE"
        bundle["task"]["findings"] = [
            {"id": "F-1", "verdict": "blocker", "status": "OPEN"}
        ]
        report = self.gate(bundle)
        self.assertEqual(
            list(report.reasons),
            sorted(
                set(report.reasons),
                key=lambda item: (item.code, item.subject, item.detail),
            ),
        )


if __name__ == "__main__":
    unittest.main()
