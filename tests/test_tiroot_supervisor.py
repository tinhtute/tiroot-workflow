#!/usr/bin/env python3
"""Fixture tests for tiroot-supervisor.py. Stdlib only, fully isolated state."""

import datetime as dt
import fcntl
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPT = HERE.parent / "tiroot-supervisor.py"
PROJECTS = ("tiroot-auth", "voice-studio", "spinupmail")

FAKE_T3 = """#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
try:
    project = Path(args[args.index("--project") + 1]).name
except (ValueError, IndexError):
    sys.exit(2)
fixture = Path(os.environ["FIXTURE_DIR"]) / (project + ".json")
try:
    data = fixture.read_text()
except OSError:
    sys.exit(1)
try:
    json.loads(data)
except ValueError:
    sys.exit(3)
sys.stdout.write(data)
"""


def iso(ts=None):
    value = time.time() if ts is None else ts
    return dt.datetime.fromtimestamp(value, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def thread(tid, title, status="running", run="run-1", waiting=False, updated=None):
    return {
        "threadId": tid,
        "title": title,
        "status": status,
        "latestRunId": run,
        "waitingForInput": waiting,
        "updatedAt": iso(updated),
        "settled": False,
    }


def load_module():
    spec = importlib.util.spec_from_file_location("tiroot_supervisor", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SupervisorCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.fixtures = root / "fixtures"
        self.fixtures.mkdir()
        self.projects = root / "projects"
        for repo in PROJECTS:
            (self.projects / repo / "qa" / "browser-migration").mkdir(parents=True)
        self.workflow = root / "workflow"
        self.state = root / "state" / "supervisor.state"
        fake = root / "t3"
        fake.write_text(FAKE_T3, encoding="utf-8")
        fake.chmod(0o755)
        self.env = {
            **os.environ,
            "TIROOT_SUPERVISOR_STATE": str(self.state),
            "TIROOT_WORKFLOW_DIR": str(self.workflow),
            "TIROOT_PROJECTS_ROOT": str(self.projects),
            "T3_BIN": str(fake),
            "FIXTURE_DIR": str(self.fixtures),
        }
        self.set_jobs({})

    def tearDown(self):
        self.tmp.cleanup()

    def set_jobs(self, jobs):
        for repo in PROJECTS:
            (self.fixtures / f"{repo}.json").write_text(json.dumps(jobs.get(repo, [])), encoding="utf-8")

    def set_final(self, repo, text):
        (self.projects / repo / "qa" / "browser-migration" / "final.md").write_text(text, encoding="utf-8")

    def run_supervisor(self, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            env=self.env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )

    def tick(self):
        result = self.run_supervisor()
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_identical_tick_silent(self):
        self.set_jobs({"tiroot-auth": [thread("t1", "Pi · done job", status="completed")]})
        self.assertEqual(self.tick(), "")
        self.assertEqual(self.tick(), "")
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["version"], 1)

    def test_changed_run_reports(self):
        self.set_jobs({"tiroot-auth": [thread("t1", "Pi · job A", status="completed", run="run-1")]})
        self.assertEqual(self.tick(), "")
        self.set_jobs({"tiroot-auth": [thread("t1", "Pi · job A", status="completed", run="run-2")]})
        out = self.tick()
        self.assertIn("1 thay đổi", out)
        self.assertIn("job A", out)
        self.assertIn("Chờ nghiệm thu", out)

    def test_completed_between_ticks_discovered(self):
        self.assertEqual(self.tick(), "")
        self.set_jobs(
            {"spinupmail": [thread("t9", "Pi · finished between ticks", status="completed")]}
        )
        out = self.tick()
        self.assertIn("finished between ticks", out)
        self.assertIn("Chờ nghiệm thu", out)

    def test_all_finish_aggregate_once(self):
        self.set_jobs(
            {
                "voice-studio": [
                    thread("a", "Pi · voice one", status="running"),
                    thread("b", "Pi · voice two", status="running"),
                ]
            }
        )
        self.tick()  # baseline on purpose
        self.set_jobs(
            {
                "voice-studio": [
                    thread("a", "Pi · voice one", status="completed"),
                    thread("b", "Pi · voice two", status="completed"),
                ]
            }
        )
        out = self.tick()
        self.assertIn("kết thúc 2/2", out)
        self.assertEqual(out.count("kết thúc 2/2"), 1)
        self.assertEqual(self.tick(), "")

    def test_blocked_report(self):
        self.set_final("tiroot-auth", "# Final\n\n| C4 | **PARTIAL → BLOCKED** |\n")
        self.set_jobs(
            {
                "tiroot-auth": [
                    thread("m1", "Pi · tiroot-auth browser migration", status="completed")
                ]
            }
        )
        out = self.tick()
        self.assertIn("BLOCKED", out)
        self.assertIn("browser migration", out)

    def test_blocked_word_boundary(self):
        module = load_module()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "final.md"
            path.write_text("Nothing is unblocked; notblocked at all.", encoding="utf-8")
            self.assertFalse(module.report_has_blocked(path))
            path.write_text("**Status: BLOCKED**", encoding="utf-8")
            self.assertTrue(module.report_has_blocked(path))
            path.write_text("the final verdict is **BLOCKED** because render failed", encoding="utf-8")
            self.assertTrue(module.report_has_blocked(path))
            path.write_text("| Suite | **BLOCKED** |\n", encoding="utf-8")
            self.assertTrue(module.report_has_blocked(path))

    def test_missing_worker_reported(self):
        self.set_jobs({"tiroot-auth": [thread("m1", "Pi · vanished", status="completed")]})
        self.assertEqual(self.tick(), "")
        self.set_jobs({})
        out = self.tick()
        self.assertIn("Không thấy worker", out)

    def test_failed_status_reported(self):
        self.set_jobs({"spinupmail": [thread("f1", "Pi · broken job", status="failed")]})
        out = self.tick()
        self.assertIn("Thất bại", out)

    def test_corrupt_state_rebaselines(self):
        self.state.parent.mkdir(parents=True)
        self.state.write_text("{not json", encoding="utf-8")
        self.set_jobs({"tiroot-auth": [thread("c1", "Pi · after corrupt", status="completed")]})
        result = self.run_supervisor()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertEqual(json.loads(self.state.read_text(encoding="utf-8"))["version"], 1)

    def test_waiting_for_input(self):
        self.set_jobs(
            {"spinupmail": [thread("w1", "Pi · needs answer", status="running", waiting=True)]}
        )
        out = self.tick()
        self.assertIn("Chờ phản hồi", out)

    def test_stale_after_twenty_minutes(self):
        self.set_jobs({"tiroot-auth": [thread("s1", "Pi · quiet job", status="running")]})
        first = self.tick()
        self.assertIn("Đang chạy", first)
        self.set_jobs(
            {
                "tiroot-auth": [
                    thread("s1", "Pi · quiet job", status="running", updated=time.time() - 1800)
                ]
            }
        )
        out = self.tick()
        self.assertIn("Im lặng ≥20 phút", out)

    def test_query_failure_then_recovery(self):
        self.set_jobs({"tiroot-auth": [thread("q1", "Pi · stable", status="completed")]})
        self.assertEqual(self.tick(), "")
        fixture = self.fixtures / "tiroot-auth.json"
        fixture.unlink()
        out = self.tick()
        self.assertIn("Lỗi truy vấn T3", out)
        self.assertEqual(self.tick(), "")
        fixture.write_text(
            json.dumps([thread("q1", "Pi · stable", status="completed")]), encoding="utf-8"
        )
        out = self.tick()
        self.assertIn("Đã kết nối lại", out)

    def test_test_mode_writes_nothing(self):
        self.set_jobs({"tiroot-auth": [thread("p1", "Pi · preview me", status="running")]})
        result = self.run_supervisor("--test")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("preview me", result.stdout)
        self.assertIn("Đang chạy", result.stdout)
        self.assertFalse(self.state.exists())
        self.assertFalse(Path(str(self.state) + ".lock").exists())
        self.assertFalse(self.workflow.exists())

    def test_lock_prevents_second_writer(self):
        self.set_jobs({"tiroot-auth": [thread("l1", "Pi · locked", status="completed")]})
        lock_path = Path(str(self.state) + ".lock")
        lock_path.parent.mkdir(parents=True)
        handle = open(lock_path, "a+")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            result = self.run_supervisor()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "")
            self.assertFalse(self.state.exists())
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def test_titles_are_sanitized(self):
        self.set_jobs(
            {
                "tiroot-auth": [
                    thread("x1", "Pi · evil | title\n**bold** `code` [link](x)", status="running")
                ]
            }
        )
        out = self.tick()
        self.assertIn("evil", out)
        self.assertNotIn("`", out)
        self.assertNotIn("**bold**", out)
        self.assertNotIn("[link]", out)
        for line in out.splitlines():
            if line.startswith("| tiroot-auth"):
                self.assertEqual(line.count("|"), 4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
