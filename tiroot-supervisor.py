#!/usr/bin/env python3
"""tiroot-supervisor.py - read-only T3 job supervisor for three Tiroot projects.

One writer, atomic state + lock. Queries `t3 thread list --project ABS --json`
for tiroot-auth, voice-studio and spinupmail; auto-discovers jobs (repo +
threadId + latestRunId), snapshots status/waitingForInput/updatedAt and emits a
short Vietnamese Telegram Markdown table only on transitions or batch
completion. It never settles, releases, messages or mutates a thread.

Portable: stdlib only, no relative imports. Can be copied to ~/.hermes/scripts.
All writes stay under ~/projects/tiroot-workflow (state + lock).
"""

from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Python < 3.9
    ZoneInfo = None

PROJECTS = ("tiroot-auth", "voice-studio", "spinupmail")
STALE_SECONDS = 20 * 60
QUERY_TIMEOUT = 20
MAX_ROWS = 12
STATE_VERSION = 1
MIGRATION_REPORT = Path("qa") / "browser-migration" / "final.md"

HOME = Path.home()
WORKFLOW_DIR = Path(os.environ.get("TIROOT_WORKFLOW_DIR", HOME / "projects" / "tiroot-workflow"))
PROJECTS_ROOT = Path(os.environ.get("TIROOT_PROJECTS_ROOT", HOME / "projects"))
STATE_PATH = Path(
    os.environ.get("TIROOT_SUPERVISOR_STATE", WORKFLOW_DIR / "state" / "tiroot-supervisor.state")
)
T3_BIN = os.environ.get("T3_BIN", str(HOME / ".local" / "bin" / "t3"))

ACTIVE = {"queued", "starting", "running"}
FAILED = {"failed", "error"}
STOPPED = {"stopped", "canceled", "cancelled"}
DONE = {"review", "blocked", "failed", "stopped"}

STATE_LABELS = {
    "queued": "⏳ Xếp hàng",
    "starting": "🚀 Khởi động",
    "running": "🔵 Đang chạy",
    "waiting": "💬 Chờ phản hồi",
    "stale": "🟠 Im lặng ≥20 phút",
    "review": "🧪 Chờ nghiệm thu",
    "blocked": "⚠️ BLOCKED",
    "failed": "🔴 Thất bại",
    "stopped": "⏹ Đã dừng",
    "missing": "❓ Không thấy worker",
    "query_error": "📡 Lỗi truy vấn T3",
    "recovered": "✅ Đã kết nối lại",
    "unknown": "⚠️ Cần kiểm tra",
}

_SAFE_CHARS = set(" .-_/·")
_ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\u2060\ufeff"), None)
_BLOCKED_RE = re.compile(r"(?<![0-9A-Za-z])BLOCKED(?![0-9A-Za-z])", re.IGNORECASE)


# ---------------------------------------------------------------------------
# small helpers


def tz():
    if ZoneInfo is not None:
        try:
            return ZoneInfo("Asia/Ho_Chi_Minh")
        except Exception:
            pass
    return dt.timezone(dt.timedelta(hours=7))


def parse_timestamp(value):
    if not isinstance(value, str) or not value:
        return 0.0
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return parsed.timestamp()
    except (TypeError, ValueError):
        return 0.0


def safe_label(title, thread_id):
    """Turn an untrusted thread title into one safe table cell."""
    text = (title or "").translate(_ZERO_WIDTH)
    text = re.sub(r"^\s*Pi\s*[·|]\s*", "", text, flags=re.IGNORECASE)
    chars = []
    for ch in text:
        if ch.isalnum() or ch in _SAFE_CHARS:
            chars.append(ch)
        elif ch.isspace():
            chars.append(" ")
        else:
            chars.append(" ")
    cleaned = re.sub(r"\s+", " ", "".join(chars)).strip(" .-·_/")
    if not cleaned:
        cleaned = "Thread " + re.sub(r"[^0-9A-Za-z]", "", thread_id or "")[:8]
    return cleaned[:48].rstrip(" .-·_/")


def is_migration(label):
    normalized = re.sub(r"[^a-z0-9]+", " ", (label or "").lower())
    return "browser migration" in normalized


def report_has_blocked(path):
    """Detect BLOCKED anywhere, including **bold**, tables and mid-sentence."""
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    text = re.sub(r"[*_`~#>|\[\]()]", " ", text)
    return bool(_BLOCKED_RE.search(text))


def evaluate(job, now, blocked=False):
    if job is None:
        return "missing"
    if job.get("waitingForInput"):
        return "waiting"
    status = job.get("status")
    if status == "completed":
        return "blocked" if blocked else "review"
    if status in FAILED:
        return "failed"
    if status in STOPPED:
        return "stopped"
    if status in ACTIVE:
        updated = job.get("updatedAt") or 0
        if not updated or now - updated >= STALE_SECONDS:
            return "stale"
        return status
    return "unknown"


# ---------------------------------------------------------------------------
# state, lock, atomic write


def load_state(path):
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, ValueError, TypeError):
        print("state ignored: unreadable; starting baseline", file=sys.stderr)
        return None
    if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
        return None
    if not isinstance(data.get("jobs"), dict) or not isinstance(data.get("projects"), dict):
        return None
    if not data.get("initialized"):
        return None
    return data


def _fsync_dir(path):
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def save_state(path, state):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
        _fsync_dir(path.parent)
    finally:
        with contextlib.suppress(OSError):
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)


@contextlib.contextmanager
def exclusive_lock(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(path, "a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            yield False
            return
        yield True
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


# ---------------------------------------------------------------------------
# discovery


def query_threads(repo, projects_root, t3_bin, timeout):
    """Return (rows, None) or (None, short_reason). Never leaks CLI output."""
    project_dir = Path(projects_root) / repo
    command = [str(t3_bin), "thread", "list", "--project", str(project_dir), "--json"]
    try:
        proc = subprocess.run(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return None, "timeout"
    except OSError:
        return None, "spawn"
    if proc.returncode != 0:
        return None, "exit"
    try:
        rows = json.loads(proc.stdout)
    except (ValueError, TypeError):
        return None, "json"
    if not isinstance(rows, list):
        return None, "shape"
    return rows, None


def collect(projects_root, t3_bin, timeout=QUERY_TIMEOUT):
    return {repo: query_threads(repo, projects_root, t3_bin, timeout) for repo in PROJECTS}


def snapshot_job(repo, raw):
    if not isinstance(raw, dict):
        return None
    thread_id = raw.get("threadId")
    if not isinstance(thread_id, str) or not thread_id.strip():
        return None
    run_id = raw.get("latestRunId")
    status = raw.get("status")
    title = raw.get("title")
    raw_title = title if isinstance(title, str) else ""
    label = safe_label(raw_title, thread_id)
    return {
        "repo": repo,
        "threadId": thread_id,
        "latestRunId": run_id if isinstance(run_id, str) and run_id else None,
        "status": status if isinstance(status, str) and status else "unknown",
        "waitingForInput": bool(raw.get("waitingForInput")),
        "updatedAt": parse_timestamp(raw.get("updatedAt")),
        "label": label,
        "migration": is_migration(raw_title),
    }


def latest_migration(rows):
    best = None
    for job in rows:
        if job and job["migration"] and (best is None or job["updatedAt"] > best["updatedAt"]):
            best = job
    return best


# ---------------------------------------------------------------------------
# tick computation


def reviewed_limit(repo, migration, jobs, projects_root):
    if not migration: return None
    try:
        rule = json.loads(Path(__file__).with_name('qa-reviewed.json').read_text())[repo]
        if migration['latestRunId'] != rule['blocked']: return None
        if not any(j['latestRunId']==rule['review'] and j['status']=='completed' and not j['waitingForInput'] for j in jobs): return None
        report = Path(projects_root)/repo/'qa/obscura-fix/report.md'
        if report.is_symlink() or hashlib.sha256(report.read_bytes()).hexdigest()!=rule['sha']: return None
        return {'tiroot-auth':'Obscura · popup, checkbox', 'spinupmail':'Obscura · phím Tab', 'voice-studio':'Obscura · dither, focus'}[repo]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def batch_signature(jobs):
    values = list(jobs.values())
    if not values:
        return None
    if not all(job.get("verdict") in DONE for job in values):
        return None
    payload = "|".join(
        sorted(f"{job['threadId']}:{job.get('latestRunId')}:{job.get('verdict')}" for job in values)
    )
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def compute(state, collected, now, projects_root):
    """Return (new_state, transition_rows, batch_rows, baseline)."""
    baseline = state is None
    old_jobs = {} if baseline else dict(state.get("jobs", {}))
    old_projects = {} if baseline else dict(state.get("projects", {}))
    new_jobs = {} if baseline else dict(old_jobs)
    new_projects = {} if baseline else {k: dict(v) for k, v in old_projects.items()}
    rows = []
    batches = []

    for repo in PROJECTS:
        raw_rows, error = collected.get(repo, (None, "missing-query"))
        project = dict(new_projects.get(repo, {"query": "unknown", "batchSig": None}))
        previous_query = project.get("query")

        if error:
            project["query"] = "error"
            project["reason"] = error
            if baseline or previous_query != "error":
                rows.append((repo, "(kết nối)", "query_error"))
            new_projects[repo] = project
            continue

        jobs = []
        seen = set()
        for raw in raw_rows:
            job = snapshot_job(repo, raw)
            if job and job["threadId"] not in seen:
                jobs.append(job)
                seen.add(job["threadId"])

        migration = latest_migration(jobs)
        migration_blocked = bool(
            migration
            and report_has_blocked(Path(projects_root) / repo / MIGRATION_REPORT)
        )

        limit = reviewed_limit(repo, migration, jobs, projects_root) if migration_blocked else None
        repo_jobs = {}
        for job in jobs:
            key = f"{repo}/{job['threadId']}"
            blocked = bool(migration and job["threadId"] == migration["threadId"] and migration_blocked)
            verdict = evaluate(job, now, blocked)
            if limit and verdict == 'blocked':
                job['label'] = limit
            snapshot = {
                **job,
                "blocked": blocked,
                "verdict": verdict,
                "lastSeen": now,
            }
            repo_jobs[key] = snapshot
            previous = old_jobs.get(key)

            if baseline:
                # Historical completed work stays quiet; active and BLOCKED do not.
                if verdict != "review":
                    rows.append((repo, snapshot["label"], verdict))
            elif previous is None:
                rows.append((repo, snapshot["label"], verdict))
            elif (
                previous.get("latestRunId") != snapshot["latestRunId"]
                or previous.get("verdict") != verdict
                or (blocked and previous.get('label') != job['label'])
            ):
                rows.append((repo, snapshot["label"], verdict))
            new_jobs[key] = snapshot

        # Jobs of this repo that vanished from a successful query are missing.
        for key, previous in list(new_jobs.items()):
            if not key.startswith(repo + "/") or key in repo_jobs:
                continue
            if previous.get("threadId") in seen:
                continue
            missing = dict(previous)
            missing["verdict"] = "missing"
            missing["lastSeen"] = now
            new_jobs[key] = missing
            repo_jobs[key] = missing
            if not baseline and previous.get("verdict") != "missing":
                rows.append((repo, missing.get("label") or "(worker)", "missing"))

        project["query"] = "ok"
        project.pop("reason", None)
        if not baseline and previous_query == "error":
            rows.append((repo, "(kết nối)", "recovered"))

        signature = batch_signature(repo_jobs)
        if not baseline and signature and signature != project.get("batchSig"):
            counts = {key: 0 for key in STATE_LABELS}
            for job in repo_jobs.values():
                counts[job["verdict"]] = counts.get(job["verdict"], 0) + 1
            batches.append((repo, len(repo_jobs), counts))
        project["batchSig"] = signature
        project["count"] = len(repo_jobs)
        new_projects[repo] = project

    new_state = {
        "version": STATE_VERSION,
        "initialized": True,
        "jobs": new_jobs,
        "projects": new_projects,
    }
    return new_state, rows, batches, baseline


def render(rows, batches, now, preview=False):
    if not rows and not batches and not preview:
        return ""
    lines = ["🍑 **T3 · Tiroot supervisor**"]
    stamp = dt.datetime.fromtimestamp(now, tz()).strftime("%d/%m %H:%M")
    if rows:
        lines.append(f"{stamp} · {len(rows)} thay đổi" if not preview else f"{stamp} · {len(rows)} việc hiện tại")
    elif batches:
        lines.append(f"{stamp} · tổng kết")
    else:
        lines.append(f"{stamp} · không có việc đang chạy")
    if rows:
        lines.extend(["", "| Repo | Việc | Trạng thái |", "|---|---|---|"])
        for repo, label, verdict in rows[:MAX_ROWS]:
            cell = str(label).replace("|", " ").strip() or "(worker)"
            lines.append(f"| {repo} | {cell} | {STATE_LABELS.get(verdict, STATE_LABELS['unknown'])} |")
        if len(rows) > MAX_ROWS:
            lines.append(f"| … | +{len(rows) - MAX_ROWS} việc khác | |")
    if batches:
        if rows:
            lines.append("")
        for repo, total, counts in batches:
            review = counts.get("review", 0)
            blocked = counts.get("blocked", 0)
            failed = counts.get("failed", 0)
            other = total - review - blocked - failed
            details = []
            if blocked:
                details.append(f"{blocked} BLOCKED")
            if failed:
                details.append(f"{failed} thất bại")
            if other:
                details.append(f"{other} khác")
            tail = f" — {', '.join(details)}" if details else " — chờ nghiệm thu"
            lines.append(f"📌 **{repo}**: kết thúc {total}/{total}{tail}.")
    return "\n".join(lines)


def preview_rows(new_state):
    """Current interesting jobs for --test: active/failed plus latest migration."""
    rows = []
    for repo in PROJECTS:
        best = None
        for key, job in new_state["jobs"].items():
            if job.get("repo") != repo:
                continue
            if job.get("migration") and (best is None or job.get("updatedAt", 0) > best.get("updatedAt", 0)):
                best = job
            if job.get("verdict") != "review":
                rows.append((repo, job.get("label") or "(worker)", job.get("verdict", "unknown")))
        if best and best.get("verdict") != "blocked":
            rows.append((repo, best.get("label") or "(worker)", best.get("verdict", "unknown")))
    # De-duplicate while keeping project order.
    seen = set()
    unique = []
    for repo, label, verdict in rows:
        key = (repo, label, verdict)
        if key in seen:
            continue
        seen.add(key)
        unique.append((repo, label, verdict))
    return unique


# ---------------------------------------------------------------------------
# entrypoint


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    preview = "--test" in argv
    if any(arg in ("-h", "--help") for arg in argv):
        print(
            "Usage: tiroot-supervisor.py [--test]\n"
            "  (default)  one tick: query, report transitions, persist atomic state\n"
            "  --test     preview current jobs; never writes state or lock\n"
        )
        return 0
    unknown = [arg for arg in argv if arg not in ("--test",)]
    if unknown:
        print(f"unknown argument: {unknown[0]}", file=sys.stderr)
        return 2

    now = dt.datetime.now(dt.timezone.utc).timestamp()

    if preview:
        state = load_state(STATE_PATH)
        collected = collect(PROJECTS_ROOT, T3_BIN)
        new_state, _, _, _ = compute(state, collected, now, PROJECTS_ROOT)
        rows = preview_rows(new_state)
        print(render(rows, [], now, preview=True))
        return 0

    lock_path = Path(str(STATE_PATH) + ".lock")
    with exclusive_lock(lock_path) as acquired:
        if not acquired:
            return 0
        state = load_state(STATE_PATH)
        collected = collect(PROJECTS_ROOT, T3_BIN)
        new_state, rows, batches, _ = compute(state, collected, now, PROJECTS_ROOT)
        save_state(STATE_PATH, new_state)
        report = render(rows, batches, now)
        if report:
            print(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
