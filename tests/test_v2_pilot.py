#!/usr/bin/env python3
"""Tests for slp/pilot.py: bounded offline end-to-end pilot.

Every test uses temporary roots and the built-in fake transport. Nothing here
opens a socket, runs a subprocess, calls ``t3`` or touches the repository's
``state/`` directory.
"""

import ast
import contextlib
import io
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from slp import dispatch, pilot
from slp.store import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = REPO_ROOT / "slp" / "pilot.py"
PROJECT = "tiroot-workflow"
TASK_A = "PILOT-A"
TASK_B = "PILOT-B"


class PilotCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name) / "pilot"
        self.root.mkdir()

    def run_pilot(self, root=None, *, keep=False):
        return pilot.run_pilot(self.root if root is None else root, keep=keep)

    def make_root(self, name="second"):
        path = Path(self._tmp.name) / name
        path.mkdir()
        return path


class FullRunTests(PilotCase):
    def test_full_offline_run_passes_and_is_evidence_backed(self):
        report = self.run_pilot()
        payload = report.to_dict()
        self.assertEqual(payload["verdict"], "PASS")
        self.assertEqual(payload["mode"], "offline-fake-transport")
        self.assertEqual(report.verdict, "PASS")
        self.assertEqual(report.root, self.root)

        self.assertEqual(
            [stage["name"] for stage in payload["stages"]],
            [
                "dag",
                "dispatch-start",
                "failure-backoff",
                "restart",
                "retry-resume",
                "acceptance",
                "dag-unlock",
                "second-run",
                "close",
                "notifier",
                "retro",
                "guards",
            ],
        )
        self.assertTrue(all(stage["status"] == "pass" for stage in payload["stages"]))
        self.assertTrue(payload["checks"])
        self.assertTrue(all(check["pass"] for check in payload["checks"]))
        self.assertIn(
            "no_duplicate_starts",
            {check["name"] for check in payload["checks"]},
        )
        self.assertIn(
            "retro_proposals_not_applied",
            {check["name"] for check in payload["checks"]},
        )

        counts = payload["counts"]
        self.assertEqual(counts["dag_tasks"], 2)
        self.assertEqual(counts["starts"], 3)
        self.assertEqual(counts["duplicate_starts"], 0)
        self.assertEqual(counts["retry_deferred"], 1)
        self.assertEqual(counts["retry_resumed"], 1)
        self.assertEqual(counts["failure_escalations"], 2)
        self.assertEqual(counts["acceptance"], 2)
        self.assertEqual(counts["gate_rejections"], 4)
        self.assertEqual(counts["explicit_closes"], 2)
        self.assertEqual(counts["auto_done"], 0)
        self.assertTrue(counts["context_stable"])
        self.assertEqual(counts["intents_after_restart"], 1)
        self.assertEqual(counts["open_intents"], 0)
        self.assertEqual(counts["notifications"], 12)
        self.assertEqual(counts["notifier_task_states"], 11)
        self.assertEqual(counts["notification_duplicates"], 0)
        self.assertEqual(counts["rework"], 1)
        self.assertEqual(counts["missed_alerts"], 1)
        self.assertEqual(counts["proposals"], 2)
        self.assertEqual(counts["proposals_applied"], 0)

        retro_payload = payload["retro"]
        self.assertEqual(retro_payload["tasks"], [TASK_A, TASK_B])
        self.assertEqual(retro_payload["rework"], 1)
        self.assertEqual(retro_payload["missed"], 1)
        self.assertEqual(len(retro_payload["proposals"]), 2)
        for proposal in retro_payload["proposals"]:
            self.assertFalse(proposal["applied"])
            self.assertFalse(proposal["automatic"])

        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        self.assertLessEqual(len(encoded), pilot.MAX_REPORT_CHARS)
        self.assertEqual(json.loads(json.dumps(payload)), payload)

        store = Store(self.root / "pilot.sqlite3", evidence_root=self.root)
        self.addCleanup(store.close)
        a = store.snapshot(TASK_A)["task"]
        b = store.snapshot(TASK_B)["task"]
        self.assertEqual((a["state"], a["attempt"]), ("DONE", 2))
        self.assertEqual((b["state"], b["attempt"]), ("DONE", 1))
        self.assertEqual(a["accepted_by"], "rev")
        self.assertEqual(b["accepted_by"], "rev")
        self.assertNotEqual(a["thread_id"], b["thread_id"])
        self.assertNotEqual(a["latest_run_id"], b["latest_run_id"])

        journal = dispatch.IntentJournal(self.root / "journal").load()
        self.assertEqual(journal.active(), ())
        self.assertTrue((self.root / "monitor-notify.json").is_file())
        self.assertTrue((self.root / "proofs" / "unit.txt").is_file())
        self.assertTrue((self.root / "proofs" / "review.txt").is_file())

    def test_render_is_bounded_and_mentions_pass(self):
        report = self.run_pilot()
        text = report.render()
        self.assertIn("SLP v2 pilot: PASS", text)
        self.assertIn("isolated, offline, fake transport", text)
        self.assertIn(f"root: {self.root}", text)
        self.assertLess(len(text), pilot.MAX_REPORT_CHARS)

    def test_report_is_deterministic_across_roots(self):
        first = self.run_pilot().to_dict()
        second = self.run_pilot(self.make_root("deterministic")).to_dict()
        self.assertEqual(first, second)

    def test_to_dict_is_a_copy(self):
        report = self.run_pilot()
        payload = report.to_dict()
        payload["verdict"] = "MUTATED"
        self.assertEqual(report.verdict, "PASS")
        self.assertEqual(report.to_dict()["verdict"], "PASS")


class RootTests(PilotCase):
    def test_default_root_is_removed(self):
        captured = {}
        real = tempfile.mkdtemp

        def capture(*args, **kwargs):
            path = Path(real(*args, **kwargs))
            captured["path"] = path
            return str(path)

        with mock.patch("slp.pilot.tempfile.mkdtemp", side_effect=capture):
            report = pilot.run_pilot()
        self.assertIsNone(report.root)
        self.assertTrue(report.temporary)
        self.assertFalse(captured["path"].exists())

    def test_keep_retains_the_default_temporary_root(self):
        captured = {}
        real = tempfile.mkdtemp

        def capture(*args, **kwargs):
            path = Path(real(*args, **kwargs))
            captured["path"] = path
            return str(path)

        with mock.patch("slp.pilot.tempfile.mkdtemp", side_effect=capture):
            report = pilot.run_pilot(keep=True)
        self.addCleanup(shutil.rmtree, captured["path"], ignore_errors=True)
        self.assertEqual(report.root, captured["path"])
        self.assertTrue((captured["path"] / "pilot.sqlite3").is_file())

    def test_explicit_root_is_kept_and_used(self):
        report = self.run_pilot()
        self.assertEqual(report.root, self.root)
        self.assertTrue((self.root / "pilot.sqlite3").is_file())

    def test_non_empty_root_is_refused(self):
        (self.root / "residue.txt").write_text("do not overwrite\n", encoding="utf-8")
        with self.assertRaises(pilot.InvalidRoot):
            pilot.run_pilot(self.root)
        self.assertEqual(
            (self.root / "residue.txt").read_text(encoding="utf-8"),
            "do not overwrite\n",
        )

    def test_file_root_is_refused(self):
        path = Path(self._tmp.name) / "file-root"
        path.write_text("not a directory\n", encoding="utf-8")
        with self.assertRaises(pilot.InvalidRoot):
            pilot.run_pilot(path)

    def test_symlink_root_is_refused(self):
        target = self.make_root("target")
        link = Path(self._tmp.name) / "link-root"
        link.symlink_to(target, target_is_directory=True)
        with self.assertRaises(pilot.InvalidRoot):
            pilot.run_pilot(link)

    def test_repository_root_is_refused_without_creating_state(self):
        path = REPO_ROOT / "state" / "pilot-unittest-must-not-exist"
        self.assertFalse(path.exists())
        with self.assertRaises(pilot.InvalidRoot):
            pilot.run_pilot(path)
        self.assertFalse(path.exists())


class CliTests(PilotCase):
    def invoke(self, argv):
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = pilot.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_json_cli(self):
        root = self.make_root("cli-json")
        code, out, err = self.invoke(["run", "--json", "--root", str(root)])
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["verdict"], "PASS")
        self.assertNotIn("root", payload)
        self.assertTrue((root / "pilot.sqlite3").is_file())

    def test_text_cli(self):
        root = self.make_root("cli-text")
        code, out, err = self.invoke(["run", "--root", str(root)])
        self.assertEqual(code, 0, err)
        self.assertIn("SLP v2 pilot: PASS", out)
        self.assertIn(f"root: {root}", out)

    def test_invalid_root_returns_two(self):
        path = REPO_ROOT / "state" / "pilot-cli-unittest-must-not-exist"
        code, out, err = self.invoke(["run", "--root", str(path)])
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("error[root]", err)
        self.assertFalse(path.exists())

    def test_bad_arguments_return_two(self):
        code, _, _ = self.invoke(["run", "--unknown"])
        self.assertEqual(code, 2)
        code, _, _ = self.invoke(["unknown"])
        self.assertEqual(code, 2)

    def test_a_failed_stage_returns_two_without_a_partial_report(self):
        with mock.patch.object(
            pilot,
            "_scenario",
            side_effect=pilot.PilotError("dag", "injected dependency failure"),
        ):
            code, out, err = self.invoke(
                ["run", "--root", str(self.make_root("blocked"))]
            )
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("error[dag]: injected dependency failure", err)


class SafetyTests(PilotCase):
    def test_environment_opt_in_is_scoped_and_restored(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("SLP_T3_PILOT", None)
            self.run_pilot()
            self.assertNotIn("SLP_T3_PILOT", os.environ)
            os.environ["SLP_T3_PILOT"] = "0"
            self.run_pilot(self.make_root("env-two"))
            self.assertEqual(os.environ["SLP_T3_PILOT"], "0")

    def test_real_t3_runner_is_never_called(self):
        with mock.patch(
            "slp.t3.run_t3", side_effect=AssertionError("the pilot must not run t3")
        ):
            report = self.run_pilot()
        self.assertEqual(report.verdict, "PASS")

    def test_source_has_no_external_transport_or_live_state_path(self):
        source = MODULE.read_text(encoding="utf-8")
        tree = ast.parse(source)
        modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.add(node.module.split(".")[0])
        forbidden = {
            "http",
            "requests",
            "socket",
            "ssl",
            "subprocess",
            "urllib",
            "webbrowser",
        }
        self.assertEqual(modules & forbidden, set())
        self.assertNotIn("state/tiroot-supervisor", source)
        self.assertNotIn("run_t3", source)
        self.assertNotIn("T3Adapter", source)
        self.assertIn("class _FakeTransport", source)
        self.assertIn("def run_pilot", source)
        self.assertIn("MAX_REPORT_CHARS", source)

    def test_no_repository_state_is_referenced_by_the_module(self):
        source = MODULE.read_text(encoding="utf-8")
        self.assertNotIn("tiroot-supervisor.state", source)
        self.assertNotIn("state/monitor", source)

    def test_report_excludes_absolute_root_from_json(self):
        payload = self.run_pilot().to_dict()
        self.assertNotIn("root", payload)
        self.assertNotIn(str(self.root), json.dumps(payload))

    def test_pilot_artifacts_stay_under_the_isolated_root(self):
        parent = self.root.parent
        before = {
            path
            for path in parent.rglob("*")
            if not path.resolve().is_relative_to(self.root.resolve())
        }
        self.run_pilot()
        after = {
            path
            for path in parent.rglob("*")
            if not path.resolve().is_relative_to(self.root.resolve())
        }
        self.assertEqual(before, after)
        self.assertTrue((self.root / "monitor-notify.json").is_file())

    def test_report_size_gate_fails_closed(self):
        with mock.patch.object(pilot, "MAX_REPORT_CHARS", 10):
            with self.assertRaises(pilot.PilotError) as caught:
                pilot.run_pilot()
        self.assertEqual(caught.exception.stage, "guards")
        self.assertIn("bounded", caught.exception.reason)


if __name__ == "__main__":
    unittest.main()
