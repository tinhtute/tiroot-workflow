#!/usr/bin/env python3
"""Tests for slp/t3.py. Stdlib only; isolated temp state and a fake `t3` binary."""

import datetime as dt
import fcntl
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
MODULE_PATH = HERE.parent / "slp" / "t3.py"
WORKFLOW = str(HERE.parent)
REAL_ALLOWED = tuple(
    Path(p) for p in (
        HERE.parent,
        "/home/ubuntu/projects/tiroot-auth",
        "/home/ubuntu/projects/voice-studio",
        "/home/ubuntu/projects/spinupmail",
    )
)

FAKE_T3 = r'''#!/usr/bin/env python3
import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

argv = sys.argv[1:]
fixtures = Path(os.environ["FAKE_T3_FIXTURES"])
logger = os.environ.get("FAKE_T3_LOG")
watch = os.environ.get("FAKE_T3_WATCH")

def stamp(offset=0):
    value = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=offset)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

if logger:
    with open(logger, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({
            "argv": argv,
            "pending": bool(watch) and Path(watch).exists(),
        }, sort_keys=True) + "\n")

sleep = float(os.environ.get("FAKE_T3_SLEEP", "0") or 0)
if sleep:
    time.sleep(sleep)

if argv[:2] == ["environment", "name"]:
    name = os.environ.get("FAKE_T3_ENV_NAME", "oracle-sg (the machine name)")
    if name == "__FAIL__":
        print("environment unavailable", file=sys.stderr)
        sys.exit(4)
    print(name)
    sys.exit(0)

if argv[:2] == ["thread", "list"]:
    try:
        project = argv[argv.index("--project") + 1]
    except (ValueError, IndexError):
        print("missing --project", file=sys.stderr)
        sys.exit(2)
    path = fixtures / (Path(project).name + ".list.json")
    if not path.exists():
        print("list failed", file=sys.stderr)
        sys.exit(1)
    sys.stdout.write(path.read_text(encoding="utf-8"))
    sys.exit(0)

if argv[:2] == ["thread", "show"]:
    if len(argv) < 3:
        print("missing thread", file=sys.stderr)
        sys.exit(2)
    path = fixtures / ("show_" + argv[2].replace(":", "_") + ".json")
    if not path.exists():
        print("thread not found", file=sys.stderr)
        sys.exit(1)
    sys.stdout.write(path.read_text(encoding="utf-8"))
    sys.exit(0)

if argv[:2] == ["thread", "start"]:
    project = argv[-2]
    message = argv[-1]
    start_sleep = float(os.environ.get("FAKE_T3_START_SLEEP", "0") or 0)
    if start_sleep:
        time.sleep(start_sleep)
    title = argv[argv.index("--title") + 1] if "--title" in argv else "untitled"
    tid = os.environ.get("FAKE_T3_START_ID", "mcp:11111111-2222-3333-4444-555555555555")
    run = os.environ.get("FAKE_T3_RUN_ID", "run:thread:" + tid + ":ordinal:1")
    latest = None if run == "NONE" else run
    status = os.environ.get("FAKE_T3_START_STATUS", "running")
    created = stamp()
    thread = {
        "threadId": tid,
        "projectId": os.environ.get("FAKE_T3_PROJECT_ID", "proj-1"),
        "title": title,
        "status": status,
        "latestRunId": latest,
        "waitingForInput": False,
        "settled": False,
        "createdAt": created,
        "updatedAt": created,
    }
    if os.environ.get("FAKE_T3_START_CREATE", "1") != "0":
        list_path = fixtures / (Path(project).name + ".list.json")
        items = []
        if list_path.exists():
            try:
                items = json.loads(list_path.read_text(encoding="utf-8"))
            except ValueError:
                items = []
        items.insert(0, thread)
        list_path.write_text(json.dumps(items), encoding="utf-8")
        show_thread = dict(thread)
        show_thread["activeRunId"] = None
        messages = [{"role": "user", "text": message, "runId": latest or "run:x"}]
        (fixtures / ("show_" + tid.replace(":", "_") + ".json")).write_text(
            json.dumps({"thread": show_thread, "messages": messages, "error": None}),
            encoding="utf-8",
        )
        if os.environ.get("FAKE_T3_START_DROP_LIST") == "1":
            list_path.unlink(missing_ok=True)
    code = int(os.environ.get("FAKE_T3_START_EXIT", "0") or 0)
    if code:
        print("start failed after dispatch", file=sys.stderr)
        sys.exit(code)
    print(tid)
    sys.exit(0)

print("unsupported command: " + " ".join(argv), file=sys.stderr)
sys.exit(2)
'''


def iso(offset=0.0):
    value = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=offset)
    return value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def load_module():
    spec = importlib.util.spec_from_file_location("slp_t3", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["slp_t3"] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop("slp_t3", None)
        raise
    return module


class T3Case(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.fixtures = self.root / "fixtures"
        self.fixtures.mkdir()
        self.project = self.root / "project"
        self.project.mkdir()
        self.state = self.root / "state"
        self.fake = self.root / "t3"
        self.fake.write_text(FAKE_T3, encoding="utf-8")
        self.fake.chmod(0o755)
        self.log = self.root / "calls.jsonl"
        self.env = {
            "T3_BIN": str(self.fake),
            "SLP_T3_STATE_DIR": str(self.state),
            "FAKE_T3_FIXTURES": str(self.fixtures),
            "FAKE_T3_LOG": str(self.log),
            "FAKE_T3_WATCH": str(self.state / "pending.json"),
            "FAKE_T3_ENV_NAME": "oracle-sg (the machine name)",
        }
        self.patch = mock.patch.dict(os.environ, self.env, clear=False)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.addCleanup(self.tmp.cleanup)
        self.module = load_module()
        self.original_allowed = self.module.ALLOWED_PROJECTS
        patcher = mock.patch.object(self.module, "ALLOWED_PROJECTS", (self.project,))
        patcher.start()
        self.addCleanup(patcher.stop)
        host = mock.patch("socket.gethostname", return_value="oracle-sg")
        host.start()
        self.addCleanup(host.stop)

    # --- helpers ---------------------------------------------------------

    def call(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = self.module.main([str(a) for a in argv])
        return code, out.getvalue(), err.getvalue()

    def calls(self):
        if not self.log.exists():
            return []
        return [
            json.loads(line)
            for line in self.log.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    def started_calls(self):
        return [c for c in self.calls() if c["argv"][:2] == ["thread", "start"]]

    def write_list(self, threads, name="project"):
        (self.fixtures / f"{name}.list.json").write_text(
            json.dumps(threads), encoding="utf-8"
        )

    def write_show(self, thread, messages=None):
        payload = {"thread": thread, "messages": messages or [], "error": None}
        path = self.fixtures / ("show_" + thread["threadId"].replace(":", "_") + ".json")
        path.write_text(json.dumps(payload), encoding="utf-8")

    def make_thread(self, tid="mcp:abc", title="t", status="running",
                    run="run:thread:mcp:abc:ordinal:1", waiting=False,
                    updated=None, project_id="proj-1"):
        return {
            "threadId": tid,
            "projectId": project_id,
            "title": title,
            "status": status,
            "latestRunId": run,
            "waitingForInput": waiting,
            "settled": False,
            "createdAt": iso(10),
            "updatedAt": iso(0 if updated is None else updated),
        }

    def assignment(self, task="DEMO-1", revision=1, attempt=1):
        return self.module.build_assignment(
            self.project, task, revision, attempt, "demo", "Read-only handshake",
            checks=["ack"], constraints=["no edits"],
        )

    def assign_argv(self, execute=False, task="DEMO-1", revision=1, attempt=1,
                    goal="Read-only handshake"):
        argv = [
            "assign", "--project", self.project, "--task", task,
            "--revision", str(revision), "--attempt", str(attempt),
            "--scope", "demo", "--goal", goal, "--check", "ack",
            "--constraint", "no edits", "--json",
        ]
        if execute:
            argv.append("--execute")
        return argv

    def seed_started(self, assignment=None, status="completed"):
        assignment = assignment or self.assignment()
        journal = self.module.Journal()
        journal.add_pending(assignment)
        journal.update(
            assignment.key(), state="started", threadId="mcp:abc",
            latestRunId="run:thread:mcp:abc:ordinal:1",
        )
        self.write_list([self.make_thread(status=status)])
        self.write_show(
            self.make_thread(status=status),
            messages=[{"role": "user", "text": assignment.message(),
                       "runId": "run:thread:mcp:abc:ordinal:1"}],
        )
        return assignment


class SanitizeTest(unittest.TestCase):
    def setUp(self):
        self.module = load_module()

    def test_scrub_redacts_urls_controls_and_bounds(self):
        text = "\x1b[31mevil\x00 https://secret.example/x?token=1 " + "a" * 50
        cleaned = self.module.scrub(text, 40)
        self.assertNotIn("https://", cleaned)
        self.assertNotIn("\x00", cleaned)
        self.assertNotIn("\x1b", cleaned)
        self.assertLessEqual(len(cleaned), 40)

    def test_scrub_collapses_newlines(self):
        self.assertEqual(self.module.scrub("a\nb\tc"), "a b c")

    def test_clean_env_drops_secret_keys(self):
        with mock.patch.dict(os.environ, {"SOME_TOKEN": "x", "DB_PASSWORD": "y",
                                          "PATH": "/usr/bin"}, clear=True):
            env = self.module.clean_env()
        self.assertNotIn("SOME_TOKEN", env)
        self.assertNotIn("DB_PASSWORD", env)
        self.assertIn("PATH", env)


class TransportTest(T3Case):
    def test_missing_binary_fails_closed(self):
        result = self.module.run_t3(["thread", "list"], binary=str(self.root / "nope"))
        self.assertEqual(result.status, "missing")

    def test_timeout_is_reported_not_retried(self):
        with mock.patch.dict(os.environ, {"FAKE_T3_SLEEP": "5"}):
            result = self.module.run_t3(["thread", "list"], timeout=1.0)
        self.assertEqual(result.status, "timeout")
        self.assertEqual(result.code, -1)

    def test_argv_is_passed_without_shell(self):
        marker = self.root / "pwned"
        payload = f"x; touch {marker}; $(id) `id` | cat\n"
        result = self.module.run_t3(["thread", "show", payload], timeout=10)
        self.assertEqual(result.code, 1)  # fake rejects unknown id, but argv arrived
        logged = self.calls()[-1]["argv"]
        self.assertEqual(logged[2], payload)
        self.assertFalse(marker.exists())

    def test_timeout_is_bounded(self):
        for bad in (0, 301, "nan", None):
            with self.assertRaises(self.module.SlpError):
                self.module.bounded_timeout(bad)


class ProjectTest(T3Case):
    def test_allowed_project_resolves_to_real_path(self):
        self.assertEqual(self.module.resolve_project(self.project), self.project.resolve())

    def test_relative_project_rejected(self):
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.resolve_project("slp")
        self.assertEqual(ctx.exception.kind, "project_rejected")

    def test_outside_allowlist_rejected(self):
        with self.assertRaises(self.module.SlpError):
            self.module.resolve_project(self.root)

    def test_traversal_rejected(self):
        with self.assertRaises(self.module.SlpError):
            self.module.resolve_project(str(self.project / ".." / "elsewhere"))

    def test_symlink_escape_rejected(self):
        link = self.root / "escape"
        link.symlink_to("/etc")
        with self.assertRaises(self.module.SlpError):
            self.module.resolve_project(link)

    def test_symlink_to_allowed_project_accepted(self):
        link = self.root / "alias"
        link.symlink_to(self.project)
        self.assertEqual(self.module.resolve_project(link), self.project.resolve())

    def test_control_characters_rejected(self):
        with self.assertRaises(self.module.SlpError):
            self.module.resolve_project(str(self.project) + "\x00evil")


class PreflightTest(T3Case):
    def test_host_pin_accepts_oracle_sg(self):
        self.assertEqual(self.module.check_host(), "oracle-sg")

    def test_wrong_host_rejected(self):
        with mock.patch("socket.gethostname", return_value="evil-host"):
            code, _, err = self.call("preflight", "--json")
        self.assertEqual(code, self.module.EXIT_PREFLIGHT)
        self.assertIn("host_mismatch", err)

    def test_environment_pin_accepts_oracle_sg(self):
        self.assertTrue(self.module.check_environment().startswith("oracle-sg"))

    def test_wrong_environment_rejected(self):
        with mock.patch.dict(os.environ, {"FAKE_T3_ENV_NAME": "other-machine"}):
            with self.assertRaises(self.module.SlpError) as ctx:
                self.module.check_environment()
        self.assertEqual(ctx.exception.kind, "env_mismatch")

    def test_environment_failure_rejected(self):
        with mock.patch.dict(os.environ, {"FAKE_T3_ENV_NAME": "__FAIL__"}):
            with self.assertRaises(self.module.SlpError) as ctx:
                self.module.check_environment()
        self.assertEqual(ctx.exception.kind, "query_error")

    def test_environment_timeout_rejected(self):
        with mock.patch.dict(os.environ, {"FAKE_T3_SLEEP": "5"}):
            with self.assertRaises(self.module.SlpError) as ctx:
                self.module.check_environment(timeout=1.0)
        self.assertEqual(ctx.exception.kind, "timeout")


class ListShowTest(T3Case):
    def test_list_returns_classified_threads(self):
        self.write_list([
            self.make_thread(tid="mcp:a", status="running", updated=10),
            self.make_thread(tid="mcp:b", status="completed", title="done"),
            self.make_thread(tid="mcp:c", status="running", waiting=True),
            self.make_thread(tid="mcp:d", status="running", updated=3600),
        ])
        code, out, err = self.call("list", "--project", self.project, "--json")
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["count"], 4)
        phases = {t["threadId"]: t["phase"] for t in payload["threads"]}
        self.assertEqual(phases, {"mcp:a": "running", "mcp:b": "review",
                                  "mcp:c": "waiting", "mcp:d": "stale"})

    def test_list_malformed_json_rejected(self):
        (self.fixtures / "project.list.json").write_text("not json", encoding="utf-8")
        code, _, err = self.call("list", "--project", self.project)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("malformed", err)

    def test_list_object_payload_rejected(self):
        (self.fixtures / "project.list.json").write_text("{}", encoding="utf-8")
        code, _, err = self.call("list", "--project", self.project)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("malformed", err)

    def test_list_missing_thread_id_rejected(self):
        thread = self.make_thread()
        del thread["threadId"]
        self.write_list([thread])
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertEqual(ctx.exception.kind, "unsafe_id")

    def test_list_traversal_thread_id_rejected(self):
        self.write_list([self.make_thread(tid="../../etc/passwd")])
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertIn(ctx.exception.kind, ("unsafe_id", "malformed"))

    def test_list_bad_status_rejected(self):
        self.write_list([self.make_thread(status="Running!")])
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_list_duplicate_ids_rejected(self):
        self.write_list([self.make_thread(), self.make_thread()])
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_list_nonzero_exit_is_query_error(self):
        self.fixtures.joinpath("project.list.json").unlink(missing_ok=True)
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertEqual(ctx.exception.kind, "query_error")

    def test_list_empty_output_rejected(self):
        (self.fixtures / "project.list.json").write_text("", encoding="utf-8")
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.list_threads(self.project)
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_show_binds_thread_and_run(self):
        self.write_show(
            self.make_thread(status="completed"),
            messages=[{"role": "user", "text": "hi", "runId": "run:1"}],
        )
        code, out, err = self.call("show", "mcp:abc", "--messages", "2", "--json")
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["thread"]["latestRunId"], "run:thread:mcp:abc:ordinal:1")
        self.assertEqual(payload["messages"][0]["text"], "hi")

    def test_show_rejects_unsafe_id(self):
        for bad in ("../../etc", "a b", "x\ny", "a/b"):
            code, _, err = self.call("show", bad)
            self.assertEqual(code, self.module.EXIT_REJECT, bad)
            self.assertIn("unsafe_id", err)

    def test_show_id_mismatch_rejected(self):
        payload = {"thread": self.make_thread(tid="mcp:other"), "messages": []}
        (self.fixtures / "show_mcp_abc.json").write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.show_thread("mcp:abc")
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_show_missing_thread_is_separate_from_malformed(self):
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.show_thread("mcp:missing")
        self.assertEqual(ctx.exception.kind, "missing")
        self.assertEqual(ctx.exception.code, self.module.EXIT_PREFLIGHT)

    def test_show_bad_messages_rejected(self):
        thread = self.make_thread()
        self.write_show(thread, messages="nope")
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.show_thread("mcp:abc")
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_show_timeout_is_reported(self):
        with mock.patch.dict(os.environ, {"FAKE_T3_SLEEP": "5"}):
            with self.assertRaises(self.module.SlpError) as ctx:
                self.module.show_thread("mcp:abc", timeout=1.0)
        self.assertEqual(ctx.exception.kind, "timeout")


class AssignTest(T3Case):
    def test_dry_run_writes_nothing_and_starts_nothing(self):
        self.write_list([self.make_thread()])
        code, out, err = self.call(*self.assign_argv())
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["mode"], "dry-run")
        self.assertIn("--local", payload["argv"])
        self.assertIn("--provider", payload["argv"])
        self.assertEqual(payload["argv"][payload["argv"].index("--provider") + 1], "pi")
        self.assertEqual(payload["argv"][payload["argv"].index("--model") + 1], "default")
        self.assertFalse((self.state / "pending.json").exists())
        self.assertEqual(self.started_calls(), [])

    def test_dry_run_checks_list_before_claiming(self):
        self.write_list([self.make_thread()])
        self.call(*self.assign_argv())
        commands = [c["argv"][:3] for c in self.calls()]
        self.assertIn(["thread", "list", "--project"], commands)
        self.assertNotIn(["thread", "start", "--local"], commands)

    def test_dry_run_fails_closed_on_bad_list(self):
        code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_PREFLIGHT)
        self.assertIn("query_error", err)
        self.assertFalse((self.state / "pending.json").exists())

    def test_dry_run_wrong_host_rejected(self):
        with mock.patch("socket.gethostname", return_value="elsewhere"):
            code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_PREFLIGHT)
        self.assertIn("host_mismatch", err)

    def test_execute_without_pilot_gate_refused(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": ""}, clear=False):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_OPT_IN)
        self.assertIn("opt_in_required", err)
        self.assertEqual(self.started_calls(), [])
        self.assertFalse((self.state / "pending.json").exists())

    def test_execute_persists_pending_before_start(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1"}):
            code, out, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["mode"], "execute")
        self.assertEqual(payload["threadId"], "mcp:11111111-2222-3333-4444-555555555555")
        self.assertEqual(payload["latestRunId"],
                         "run:thread:mcp:11111111-2222-3333-4444-555555555555:ordinal:1")
        started = self.started_calls()
        self.assertEqual(len(started), 1)
        self.assertTrue(started[0]["pending"], "pending journal must exist before start")
        journal = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))
        entry = journal["entries"][0]
        self.assertEqual(entry["state"], "started")
        self.assertEqual(entry["latestRunId"], payload["latestRunId"])
        self.assertEqual(entry["threadId"], payload["threadId"])

    def test_execute_is_duplicate_prevented(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1"}):
            self.assertEqual(self.call(*self.assign_argv(execute=True))[0], 0)
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_DUPLICATE)
        self.assertIn("duplicate", err)
        self.assertEqual(len(self.started_calls()), 1)

    def test_dry_run_duplicate_from_journal(self):
        journal = self.module.Journal()
        journal.add_pending(self.assignment())
        code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_DUPLICATE)
        self.assertIn("duplicate", err)
        self.assertEqual(self.calls(), [])

    def test_live_duplicate_detected_by_message_not_title(self):
        assignment = self.assignment()
        thread = self.make_thread(title=assignment.title())
        self.write_list([thread])
        self.write_show(thread, messages=[
            {"role": "user", "text": assignment.message(), "runId": "run:1"}
        ])
        code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_DUPLICATE)
        self.assertIn("duplicate_live", err)

    def test_same_title_different_message_is_not_duplicate(self):
        assignment = self.assignment()
        thread = self.make_thread(title=assignment.title())
        self.write_list([thread])
        self.write_show(thread, messages=[
            {"role": "user", "text": "a different request", "runId": "run:1"}
        ])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, 0, err)
        self.assertEqual(len(self.started_calls()), 1)

    def test_message_argv_is_literal(self):
        self.write_list([])
        marker = self.root / "pwned"
        goal = f"prove; touch {marker}; $(id)"
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1"}):
            code, _, err = self.call(*self.assign_argv(execute=True, goal=goal))
        self.assertEqual(code, 0, err)
        start = self.started_calls()[0]["argv"]
        self.assertEqual(json.loads(start[-1])["goal"], goal)
        self.assertEqual(
            start[-1],
            json.dumps(json.loads(start[-1]), sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False),
        )
        self.assertFalse(marker.exists())

    def test_ambiguous_start_timeout_marks_unconfirmed(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_SLEEP": "5"}):
            code, _, err = self.call(*self.assign_argv(execute=True), "--timeout", "1")
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("ambiguous", err)
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "unconfirmed")

    def test_ambiguous_start_exit_marks_unconfirmed(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_EXIT": "7"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "unconfirmed")

    def test_garbage_start_output_is_ambiguous(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1",
                                          "FAKE_T3_START_ID": "not a thread id"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("ambiguous", err)

    def test_thread_missing_from_list_is_ambiguous(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_CREATE": "0"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("ambiguous", err)

    def test_missing_latest_run_is_ambiguous(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_RUN_ID": "NONE"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("latestRunId", err)

    def test_list_show_project_mismatch_is_unconfirmed(self):
        thread = self.make_thread(tid="mcp:11111111-2222-3333-4444-555555555555",
                                  project_id="list-proj")
        self.write_list([thread])
        observed = self.make_thread(tid=thread["threadId"], project_id="show-proj")
        self.write_show(observed, messages=[{"role": "user", "text": "x"}])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_CREATE": "0"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("projectId", err)
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "unconfirmed")

    def test_list_failure_after_start_is_unconfirmed(self):
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1",
                                          "FAKE_T3_START_DROP_LIST": "1"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("start not confirmed", err)
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "unconfirmed")
        self.assertIn("thread list exited", entry["reason"])

    def test_started_thread_without_request_message_is_ambiguous(self):
        thread = self.make_thread(tid="mcp:11111111-2222-3333-4444-555555555555")
        self.write_list([thread])
        self.write_show(thread, messages=[{"role": "user", "text": "someone else",
                                            "runId": thread["latestRunId"]}])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_CREATE": "0"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("does not carry the request", err)

    def test_too_many_same_title_threads_fail_closed(self):
        assignment = self.assignment()
        threads = [self.make_thread(tid=f"mcp:{index}", title=assignment.title())
                   for index in range(6)]
        self.write_list(threads)
        code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        self.assertIn("share this title", err)

    def test_corrupt_journal_fails_closed(self):
        self.write_list([])
        self.state.mkdir(parents=True)
        (self.state / "pending.json").write_text("{broken", encoding="utf-8")
        code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("malformed", err)

    def test_busy_journal_fails_closed(self):
        self.write_list([])
        self.state.mkdir(parents=True)
        handle = open(self.state / "pending.lock", "a+")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1"}):
                code, _, err = self.call(*self.assign_argv(execute=True))
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()
        self.assertEqual(code, self.module.EXIT_PREFLIGHT)
        self.assertIn("busy", err)
        self.assertEqual(self.started_calls(), [])


class ReconcileTest(T3Case):
    def setUp(self):
        super().setUp()
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": "1", "FAKE_T3_START_EXIT": "7"}):
            code, _, err = self.call(*self.assign_argv(execute=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS, err)
        self.entry = json.loads(
            (self.state / "pending.json").read_text(encoding="utf-8")
        )["entries"][0]
        self.assertTrue(self.started_calls()[0]["pending"])

    def reconcile_argv(self, apply=False):
        argv = [
            "reconcile", "--project", self.project, "--task", "DEMO-1",
            "--revision", "1", "--attempt", "1", "--json",
        ]
        if apply:
            argv.append("--apply")
        return argv

    def test_reconcile_finds_dispatched_thread(self):
        assignment = self.assignment()
        thread = self.make_thread(tid="mcp:found")
        self.write_list([thread])
        self.write_show(thread, messages=[
            {"role": "user", "text": assignment.message(), "runId": thread["latestRunId"]}
        ])
        code, out, err = self.call(*self.reconcile_argv(apply=True))
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["result"], "found")
        self.assertEqual(payload["threadId"], "mcp:found")
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "started")
        self.assertEqual(entry["latestRunId"], thread["latestRunId"])

    def test_reconcile_absent_allows_new_attempt(self):
        self.write_list([])
        code, out, err = self.call(*self.reconcile_argv(apply=True))
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["result"], "absent")
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "absent")
        self.write_list([])
        with mock.patch.dict(os.environ, {"SLP_T3_PILOT": ""}):
            code, _, err = self.call(*self.assign_argv())
        self.assertEqual(code, 0, err)

    def test_reconcile_multiple_matches_stays_pending(self):
        assignment = self.assignment()
        threads = [self.make_thread(tid="mcp:a"), self.make_thread(tid="mcp:b")]
        self.write_list(threads)
        for thread in threads:
            self.write_show(thread, messages=[
                {"role": "user", "text": assignment.message(),
                 "runId": thread["latestRunId"]}
            ])
        code, _, err = self.call(*self.reconcile_argv(apply=True))
        self.assertEqual(code, self.module.EXIT_AMBIGUOUS)
        entry = json.loads((self.state / "pending.json").read_text(encoding="utf-8"))["entries"][0]
        self.assertEqual(entry["state"], "unconfirmed")

    def test_reconcile_without_journal_rejected(self):
        (self.state / "pending.json").unlink()
        code, _, err = self.call(*self.reconcile_argv())
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("missing", err)

    def test_reconcile_original_request_survives_round_trip(self):
        assignment = self.assignment()
        self.assertEqual(self.module.assignment_from_entry(self.entry), assignment)


class ReplyTest(T3Case):
    def setUp(self):
        super().setUp()
        self.pending = self.seed_started()
        self.evidence = self.project / "qa" / "browser-migration"
        self.evidence.mkdir(parents=True)
        (self.evidence / "final.md").write_text("# ok\n", encoding="utf-8")

    def reply(self, **overrides):
        payload = {
            "v": 1,
            "kind": "result",
            "task": "DEMO-1",
            "revision": 1,
            "attempt": 1,
            "build": "build-7",
            "findings": [{
                "id": "F1",
                "verdict": "pass",
                "evidence": "qa/browser-migration/final.md",
                "owner": "pi",
                "next": "accept",
            }],
        }
        payload.update(overrides)
        return payload

    def validate(self, payload, expect_build=None):
        return self.call_validate(json.dumps(payload), expect_build)

    def call_validate(self, raw, expect_build=None):
        argv = ["validate-reply", "--project", self.project, "--task", "DEMO-1",
                "--revision", "1", "--attempt", "1"]
        if expect_build:
            argv += ["--expect-build", expect_build]
        with mock.patch("sys.stdin", io.StringIO(raw)):
            return self.call(*argv)

    def test_valid_reply_is_review_only(self):
        code, out, err = self.validate(self.reply())
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertEqual(payload["next_state"], "REVIEWING")
        self.assertTrue(payload["review_only"])
        self.assertEqual(payload["findings"][0]["evidence"], "qa/browser-migration/final.md")

    def test_wrong_revision_rejected(self):
        code, _, err = self.validate(self.reply(revision=2))
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("wrong revision", err)

    def test_wrong_task_rejected(self):
        code, _, err = self.validate(self.reply(task="OTHER-1"))
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("task", err)

    def test_unknown_verdict_rejected(self):
        payload = self.reply()
        payload["findings"][0]["verdict"] = "looks-good"
        code, _, err = self.validate(payload)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("unknown verdict", err)

    def test_traversal_evidence_rejected(self):
        payload = self.reply()
        payload["findings"][0]["evidence"] = "../secret.txt"
        (self.root / "secret.txt").write_text("x", encoding="utf-8")
        code, _, err = self.validate(payload)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("unsafe_evidence", err)

    def test_absolute_evidence_rejected(self):
        payload = self.reply()
        payload["findings"][0]["evidence"] = "/etc/passwd"
        code, _, err = self.validate(payload)
        self.assertIn("relative", err)

    def test_backslash_evidence_rejected(self):
        payload = self.reply()
        payload["findings"][0]["evidence"] = "qa\\browser-migration\\final.md"
        code, _, err = self.validate(payload)
        self.assertIn("forward slashes", err)

    def test_missing_proof_rejected(self):
        payload = self.reply()
        payload["findings"][0]["evidence"] = "qa/browser-migration/missing.md"
        code, _, err = self.validate(payload)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("missing_proof", err)

    def test_stale_build_rejected(self):
        code, _, err = self.validate(self.reply(), expect_build="build-8")
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("stale build", err)

    def test_unknown_field_rejected(self):
        payload = self.reply()
        payload["run"] = "run:other"
        code, _, err = self.validate(payload)
        self.assertIn("unknown field", err)

    def test_unknown_finding_field_rejected(self):
        payload = self.reply()
        payload["findings"][0]["command"] = "rm -rf /"
        code, _, err = self.validate(payload)
        self.assertIn("unknown field", err)

    def test_wrong_version_rejected(self):
        code, _, err = self.validate(self.reply(v=2))
        self.assertIn("v must be 1", err)

    def test_empty_findings_rejected(self):
        code, _, err = self.validate(self.reply(findings=[]))
        self.assertIn("findings", err)

    def test_duplicate_finding_ids_rejected(self):
        payload = self.reply()
        payload["findings"].append(dict(payload["findings"][0]))
        code, _, err = self.validate(payload)
        self.assertIn("duplicate id", err)

    def test_non_object_reply_rejected(self):
        code, _, err = self.call_validate('["nope"]')
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("reply must be a JSON object", err)

    def test_nan_reply_rejected(self):
        raw = '{"v":1,"kind":"result","task":"DEMO-1","revision":1,"attempt":1,' \
              '"build":"b","findings":[],"extra":NaN}'
        code, _, err = self.call_validate(raw)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("invalid JSON", err)

    def test_new_run_invalidates_reply(self):
        thread = self.make_thread(status="completed", run="run:new")
        self.write_show(thread)
        code, _, err = self.validate(self.reply())
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("run_changed", err)

    def test_unfinished_thread_rejects_reply(self):
        thread = self.make_thread(status="running")
        self.write_show(thread)
        code, _, err = self.validate(self.reply())
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("not_completed", err)

    def test_reply_without_started_entry_rejected(self):
        assignment = self.assignment(task="DEMO-2")
        self.module.Journal().add_pending(assignment)
        argv = ["validate-reply", "--project", self.project, "--task", "DEMO-2",
                "--revision", "1", "--attempt", "1"]
        with mock.patch("sys.stdin", io.StringIO(json.dumps(self.reply(task="DEMO-2")))):
            code, _, err = self.call(*argv)
        self.assertEqual(code, self.module.EXIT_REJECT)
        self.assertIn("not started", err)


class JournalTest(T3Case):
    def test_atomic_write_leaves_no_temp(self):
        journal = self.module.Journal()
        journal.add_pending(self.assignment())
        self.assertTrue((self.state / "pending.json").exists())
        self.assertEqual(
            [p.name for p in self.state.iterdir() if p.name.endswith(".tmp")], []
        )

    def test_started_entry_cannot_downgrade(self):
        journal = self.module.Journal()
        assignment = self.assignment()
        journal.add_pending(assignment)
        journal.update(assignment.key(), state="started", threadId="mcp:abc",
                       latestRunId="run:1")
        with self.assertRaises(self.module.SlpError):
            journal.update(assignment.key(), state="pending")

    def test_unknown_entry_rejected(self):
        with self.assertRaises(self.module.SlpError):
            self.module.Journal().update("deadbeef", state="started")

    def test_symlinked_journal_rejected(self):
        self.state.mkdir(parents=True)
        target = self.root / "elsewhere.json"
        target.write_text(json.dumps({"v": 1, "entries": []}), encoding="utf-8")
        (self.state / "pending.json").symlink_to(target)
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.Journal().load()
        self.assertEqual(ctx.exception.kind, "unsafe_state")

    def test_symlinked_state_dir_rejected(self):
        real = self.root / "real-state"
        real.mkdir()
        link = self.root / "linked-state"
        link.symlink_to(real)
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.Journal(str(link))
        self.assertEqual(ctx.exception.kind, "unsafe_state")

    def test_journal_bad_version_fails_closed(self):
        self.state.mkdir(parents=True)
        (self.state / "pending.json").write_text(
            json.dumps({"v": 2, "entries": []}), encoding="utf-8"
        )
        with self.assertRaises(self.module.SlpError) as ctx:
            self.module.Journal().load()
        self.assertEqual(ctx.exception.kind, "malformed")

    def test_journal_tampered_request_fails_closed(self):
        journal = self.module.Journal()
        journal.add_pending(self.assignment())
        path = self.state / "pending.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["entries"][0]["request"] = payload["entries"][0]["request"].replace(
            "Read-only handshake", "Something else"
        )
        path.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaises(self.module.SlpError) as ctx:
            journal.load()
        self.assertIn("hash mismatch", str(ctx.exception))


@unittest.skipUnless(
    os.environ.get("SLP_T3_LIVE") == "1" and os.environ.get("SLP_T3_LIVE_THREAD"),
    "set SLP_T3_LIVE=1 and SLP_T3_LIVE_THREAD=<pilot thread> for the real read-only probe",
)
class LiveCliTest(unittest.TestCase):
    def test_real_list_and_show(self):
        module = load_module()
        self.assertEqual(module.REPO_ROOT.resolve(), Path(WORKFLOW).resolve())
        project = module.resolve_project(module.REPO_ROOT)
        threads = module.list_threads(project, timeout=30)
        self.assertTrue(threads, "pilot project has no threads")
        wanted = os.environ["SLP_T3_LIVE_THREAD"]
        self.assertIn(wanted, {t["threadId"] for t in threads})
        observed = module.show_thread(wanted, messages=2, timeout=30)
        self.assertEqual(observed["thread"]["threadId"], wanted)
        self.assertIsInstance(observed["thread"]["latestRunId"], str)
        self.assertTrue(observed["thread"]["latestRunId"])
        self.assertEqual(observed["thread"]["projectId"],
                         next(t["projectId"] for t in threads if t["threadId"] == wanted))

    def test_real_read_only_commands(self):
        module = load_module()
        code, out, err = self.call_module(module, "list", "--project", str(module.REPO_ROOT),
                                         "--json")
        self.assertEqual(code, 0, err)
        payload = json.loads(out)
        self.assertGreaterEqual(payload["count"], 1)
        for thread in payload["threads"]:
            self.assertNotIn("https://", json.dumps(thread))
        code, out, err = self.call_module(
            module, "show", os.environ["SLP_T3_LIVE_THREAD"], "--json"
        )
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["thread"]["threadId"],
                         os.environ["SLP_T3_LIVE_THREAD"])

    def call_module(self, module, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = module.main([str(a) for a in argv])
        return code, out.getvalue(), err.getvalue()


class StaticSafetyTest(unittest.TestCase):
    def test_module_cannot_spawn_a_shell_or_execute_text(self):
        source = MODULE_PATH.read_text(encoding="utf-8")
        for needle in ("shell=True", "os.system", "os.popen", "eval(", "exec(",
                       "import requests", "urllib", "http://", "https://"):
            self.assertNotIn(needle, source, needle)
        self.assertIn("subprocess.run(", source)

    def test_adapter_has_no_send_settle_or_delete_path(self):
        source = MODULE_PATH.read_text(encoding="utf-8")
        for command in ('"send"', '"settle"', '"archive"', '"interrupt"', '"delete"'):
            self.assertNotIn(command, source, command)


class AllowlistTest(unittest.TestCase):
    def test_real_allowlist_is_frozen(self):
        module = load_module()
        self.assertEqual(tuple(Path(p) for p in module.ALLOWED_PROJECTS), REAL_ALLOWED)
        self.assertEqual(module.EXPECTED_HOST, "oracle-sg")
        self.assertEqual(module.EXPECTED_ENV, "oracle-sg")
        self.assertEqual(module.CONTRACT_VERSION, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
