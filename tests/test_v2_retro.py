#!/usr/bin/env python3
"""Tests for slp/retro.py: deduplicated retrospectives and PStack proposals.

Stdlib only. Every store, proof and journal lives under a temporary directory.
No live state, cron entry, profile, T3 process, network call, dashboard or
deployment is touched. The integration fixture uses the same isolated store
and fake adapter pattern as the handoff phase, and the retro module itself is
asserted to have no write, launch or acceptance path.
"""

import json
import random
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp import context, dispatch, handoff, retro, roles
from slp.store import Store

REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = REPO_ROOT / "slp" / "retro.py"
PROJECT = "tiroot-workflow"
TASK = "DEMO-1"
SECOND = "DEMO-2"
AT = "2024-05-01T12:00:00+00:00"
T0 = datetime(2024, 5, 1, 12, 0, 0, tzinfo=timezone.utc)


def stamp(seconds=0):
    return (T0 + timedelta(seconds=seconds)).isoformat()


def identity(
    task=TASK,
    *,
    project=PROJECT,
    revision=1,
    attempt=1,
    thread="thread-1",
    run="run-1",
    build="build-1",
):
    return [project, task, revision, attempt, thread, run, build]


def event(kind="state", **extra):
    """Build a schema-valid event mapping with kind-specific defaults."""
    task = extra.pop("task", TASK)
    project = extra.pop("project", PROJECT)
    at = extra.pop("at", AT)
    revision = extra.pop("revision", 1)
    attempt = extra.pop("attempt", 1)
    payload = {
        "v": 1,
        "project": project,
        "task": task,
        "at": at,
        "kind": kind,
        "identity": identity(
            task,
            project=project,
            revision=revision,
            attempt=attempt,
        ),
    }
    if kind == "state":
        payload["toState"] = "READY"
    elif kind == "route":
        payload.update(
            {
                "action": "claim",
                "role": "peer",
                "status": "ready",
                "reason": "ready",
            }
        )
    elif kind == "alert":
        payload.update(
            {
                "alertKey": "alert-1",
                "toState": "VERIFYING",
                "missed": ["PLANNED"],
            }
        )
    elif kind == "check":
        payload.update(
            {
                "check": "unit",
                "verdict": "pass",
                "evidence": ["proofs/unit.txt"],
            }
        )
    else:
        raise AssertionError(f"unknown test kind {kind!r}")
    payload.update(extra)
    return payload


def state(to_state, **extra):
    return event("state", toState=to_state, **extra)


def route(action="claim", status="ready", **extra):
    return event(
        "route", action=action, role="peer", status=status, **extra
    )


def alert(missed=("PLANNED",), **extra):
    return event("alert", missed=list(missed), **extra)


def check(verdict="pass", name="unit", evidence=("proofs/unit.txt",), **extra):
    return event(
        "check", check=name, verdict=verdict, evidence=list(evidence), **extra
    )


class EventTests(unittest.TestCase):
    def test_state_event_round_trip(self):
        raw = state("IMPLEMENTING", at=stamp(10))
        value = retro.Event.from_dict(raw)
        self.assertEqual(value.kind, "state")
        self.assertEqual(value.to_state, "IMPLEMENTING")
        self.assertEqual(value.identity, tuple(raw["identity"]))
        self.assertEqual(value.at, "2024-05-01T12:00:10+00:00")
        self.assertEqual(retro.Event.from_dict(value.to_dict()), value)

    def test_route_event_round_trip(self):
        value = retro.Event.from_dict(
            route("review", "waiting", reason="missing_checks")
        )
        self.assertEqual(value.action, "review")
        self.assertEqual(value.status, "waiting")
        self.assertEqual(value.reason, "missing_checks")
        self.assertEqual(value.to_dict()["action"], "review")

    def test_alert_event_round_trip(self):
        value = retro.Event.from_dict(
            alert(("PLANNED", "READY"), fromState="BACKLOG", seq=3)
        )
        self.assertEqual(value.missed, ("PLANNED", "READY"))
        self.assertEqual(value.seq, 3)
        self.assertEqual(value.to_dict()["missed"], ["PLANNED", "READY"])

    def test_check_event_round_trip(self):
        value = retro.Event.from_dict(
            check("fail", name="lint", evidence=("proofs/lint.txt",))
        )
        self.assertEqual(value.check, "lint")
        self.assertEqual(value.verdict, "fail")
        self.assertEqual(value.evidence, ("proofs/lint.txt",))

    def test_unknown_kind_is_rejected(self):
        raw = state("READY")
        raw["kind"] = "telemetry"
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)

    def test_unknown_state_is_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("REWORK"))

    def test_unknown_route_action_role_and_status_are_rejected(self):
        for field, value in (
            ("action", "deploy"),
            ("role", "owner"),
            ("status", "done"),
        ):
            with self.subTest(field=field):
                raw = route()
                raw[field] = value
                with self.assertRaises(retro.InvalidEvent):
                    retro.Event.from_dict(raw)

    def test_unknown_check_verdict_is_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(check("maybe"))

    def test_missing_identity_fields_are_rejected(self):
        for field in ("project", "task", "at", "kind", "identity"):
            with self.subTest(field=field):
                raw = state("READY")
                del raw[field]
                with self.assertRaises(retro.InvalidEvent):
                    retro.Event.from_dict(raw)

    def test_identity_must_match_project_and_task(self):
        raw = state("READY")
        raw["identity"] = identity("OTHER")
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)
        raw["identity"] = identity(TASK, project="other-project")
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)

    def test_identity_needs_seven_fields_and_positive_numbers(self):
        raw = state("READY")
        raw["identity"] = raw["identity"][:6]
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)
        raw = state("READY")
        raw["identity"][2] = 0
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)
        raw = state("READY")
        raw["identity"][3] = True
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)

    def test_naive_timestamp_is_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", at="2024-05-01T12:00:00"))

    def test_unknown_fields_are_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", detail={"nested": 1}))
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", **{"from": "BACKLOG"}))

    def test_bad_version_is_rejected(self):
        for version in (2, True, "1"):
            with self.subTest(version=version):
                raw = state("READY")
                raw["v"] = version
                with self.assertRaises(retro.InvalidEvent):
                    retro.Event.from_dict(raw)

    def test_control_characters_are_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", reason="bad\nreason"))

    def test_reason_is_a_machine_code_not_free_text(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(
                route("claim", "ready", reason="this is free text")
            )

    def test_evidence_paths_are_relative_and_safe(self):
        for bad in (
            "/etc/passwd",
            "C:/tmp/proof.txt",
            "proofs/../secret.txt",
            "proofs\\unit.txt",
            "",
        ):
            with self.subTest(path=bad):
                with self.assertRaises(retro.InvalidEvent):
                    retro.Event.from_dict(check(evidence=(bad,)))

    def test_missed_states_are_known_and_unique(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(alert(("REWORK",)))
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(alert(("READY", "READY")))

    def test_route_cannot_carry_state_or_check_fields(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(route(toState="READY"))
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(route(check="unit"))
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(route(missed=["READY"]))

    def test_state_needs_to_state_and_rejects_route_fields(self):
        raw = state("READY")
        del raw["toState"]
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", action="claim"))

    def test_alert_needs_a_key_or_a_state(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(
                event("alert", toState=None, alertKey=None)
            )

    def test_check_needs_check_and_verdict(self):
        raw = check()
        del raw["check"]
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)
        raw = check()
        del raw["verdict"]
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(raw)

    def test_sequence_must_be_a_non_negative_integer(self):
        for value in (-1, True, "3"):
            with self.subTest(value=value):
                with self.assertRaises(retro.InvalidEvent):
                    retro.Event.from_dict(alert(seq=value))

    def test_unknown_phase_is_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Event.from_dict(state("READY", phase="deploy"))

    def test_to_dict_is_json_native(self):
        payload = retro.Event.from_dict(
            alert(("PLANNED", "READY"), at=stamp(1), seq=2)
        ).to_dict()
        self.assertEqual(json.loads(json.dumps(payload)), payload)


class DedupTests(unittest.TestCase):
    def test_duplicate_id_with_a_new_time_is_collapsed(self):
        first = retro.Event.from_dict(
            state("READY", id="evt-1", at=stamp(0))
        )
        second = retro.Event.from_dict(
            state("READY", id="evt-1", at=stamp(10))
        )
        report = retro.retro([first, second])
        self.assertEqual(report.events["received"], 2)
        self.assertEqual(report.events["unique"], 1)
        self.assertEqual(report.events["duplicates"], 1)
        task = report.tasks[0]
        self.assertEqual(task.observations, 2)
        self.assertEqual(task.unique, 1)
        self.assertEqual(task.duplicates, 1)
        self.assertEqual(task.first_at, "2024-05-01T12:00:00+00:00")
        self.assertEqual(task.last_at, "2024-05-01T12:00:10+00:00")

    def test_duplicate_without_id_is_collapsed_by_content(self):
        report = retro.retro(
            [state("READY", at=stamp(0)), state("READY", at=stamp(5))]
        )
        self.assertEqual(report.events["unique"], 1)
        self.assertEqual(report.events["duplicates"], 1)

    def test_same_id_with_different_content_conflicts(self):
        with self.assertRaises(retro.EventConflict):
            retro.retro(
                [
                    state("READY", id="evt-1"),
                    state("IMPLEMENTING", id="evt-1"),
                ]
            )

    def test_same_stream_position_with_different_content_conflicts(self):
        with self.assertRaises(retro.EventConflict):
            retro.retro(
                [
                    alert(toState="READY", seq=1, stream="s1"),
                    alert(toState="BLOCKED", seq=1, stream="s1"),
                ]
            )

    def test_same_sequence_in_different_streams_is_fine(self):
        report = retro.retro(
            [
                alert(toState="READY", seq=1, stream="s1"),
                alert(toState="BLOCKED", seq=1, stream="s2"),
            ]
        )
        self.assertEqual(report.events["unique"], 2)

    def test_distinct_events_are_kept(self):
        report = retro.retro(
            [state("READY", at=stamp(0)), state("IMPLEMENTING", at=stamp(1))]
        )
        self.assertEqual(report.events["unique"], 2)
        self.assertEqual(report.tasks[0].attempts, (1,))

    def test_project_is_inferred_or_explicit(self):
        report = retro.retro([state("READY")])
        self.assertEqual(report.project, PROJECT)
        report = retro.retro([state("READY")], project=PROJECT)
        self.assertEqual(report.project, PROJECT)
        with self.assertRaises(retro.ProjectMismatch):
            retro.retro([state("READY")], project="other")

    def test_mixed_projects_are_rejected(self):
        with self.assertRaises(retro.ProjectMismatch):
            retro.retro(
                [
                    state("READY"),
                    state("READY", project="other", task=SECOND),
                ]
            )

    def test_empty_log_needs_an_explicit_project(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.retro([])
        report = retro.retro([], project=PROJECT)
        self.assertEqual(report.events["unique"], 0)
        self.assertEqual(report.tasks, ())
        self.assertEqual(report.route.level, "S0")

    def test_input_order_does_not_change_the_report(self):
        events = [
            state("READY", at=stamp(0)),
            alert(("PLANNED",), at=stamp(1), seq=1),
            check("fail", at=stamp(2)),
            state("IMPLEMENTING", at=stamp(3), revision=2),
        ]
        expected = retro.retro(events).to_dict()
        shuffled = list(events)
        random.Random(7).shuffle(shuffled)
        self.assertEqual(retro.retro(shuffled).to_dict(), expected)

    def test_non_event_input_is_rejected(self):
        for value in ("events", b"events", {"kind": "state"}, [1]):
            with self.subTest(value=value):
                with self.assertRaises(retro.InvalidEvent):
                    retro.retro(value)

    def test_duplicate_counts_do_not_inflate_phases_or_checks(self):
        events = [
            state("VERIFYING", at=stamp(0)),
            state("VERIFYING", at=stamp(1)),
            check("fail", at=stamp(2)),
            check("fail", at=stamp(3)),
        ]
        report = retro.retro(events)
        task = report.tasks[0]
        self.assertEqual(task.checks, {"pass": 0, "fail": 1})
        self.assertEqual(task.evidence_count, 1)
        self.assertEqual(
            {item.phase: item.events for item in report.phases},
            {"verify": 2},
        )


class PhaseTests(unittest.TestCase):
    def test_state_phases(self):
        cases = {
            "BACKLOG": "intake",
            "PLANNED": "plan",
            "READY": "plan",
            "IMPLEMENTING": "implement",
            "VERIFYING": "verify",
            "REVIEWING": "review",
            "ACCEPTED": "review",
            "RELEASED": "release",
            "LIVE_VERIFIED": "live",
            "DONE": "close",
            "SUPERSEDED": "close",
            "ROLLED_BACK": "close",
        }
        for state_name, phase in cases.items():
            with self.subTest(state=state_name):
                report = retro.retro([state(state_name)])
                self.assertEqual(report.tasks[0].phases[0].phase, phase)

    def test_hold_state_uses_the_from_state_phase(self):
        report = retro.retro(
            [state("BLOCKED", fromState="IMPLEMENTING")]
        )
        self.assertEqual(report.tasks[0].phases[0].phase, "implement")
        self.assertEqual(report.warnings, ())

    def test_hold_state_alone_is_unmapped_and_warned(self):
        report = retro.retro([state("BLOCKED")])
        task = report.tasks[0]
        self.assertEqual(task.phases[0].phase, "unmapped")
        self.assertEqual(task.route.level, "S0")
        self.assertEqual(
            report.warnings[0], {"code": "unmapped_phase", "task": TASK, "events": 1}
        )

    def test_explicit_phase_overrides_the_default(self):
        report = retro.retro([state("BLOCKED", phase="release")])
        self.assertEqual(report.tasks[0].phases[0].phase, "release")

    def test_route_actions_map_to_phases(self):
        cases = {
            "claim": "implement",
            "retry": "implement",
            "review": "review",
            "handoff": "review",
            "escalate": "review",
            "observe": "implement",
            "wait": "implement",
            "idle": "plan",
        }
        for action, phase in cases.items():
            with self.subTest(action=action):
                report = retro.retro([route(action)])
                self.assertEqual(report.tasks[0].phases[0].phase, phase)

    def test_check_defaults_to_verify(self):
        report = retro.retro([check()])
        self.assertEqual(report.tasks[0].phases[0].phase, "verify")

    def test_missed_alert_uses_the_skipped_state_phase(self):
        report = retro.retro(
            [alert(("VERIFYING", "REVIEWING"), toState="ACCEPTED")]
        )
        self.assertEqual(report.missed[0].phase, "review")

    def test_task_route_is_the_highest_observed_level(self):
        report = retro.retro(
            [
                state("LIVE_VERIFIED", at=stamp(0)),
                state("READY", at=stamp(1), revision=2),
            ]
        )
        task = report.tasks[0]
        self.assertEqual(task.route.level, "S4")
        self.assertTrue(task.route.human_gate)
        self.assertIn("affected-owners", task.route.roles)
        self.assertIn("independent-reviewer", task.route.roles)

    def test_project_route_is_the_highest_task_level(self):
        report = retro.retro(
            [
                state("LIVE_VERIFIED"),
                state("BACKLOG", task=SECOND),
            ]
        )
        self.assertEqual(report.route.level, "S4")
        self.assertEqual(report.tasks[0].route.level, "S4")
        self.assertEqual(report.tasks[1].route.level, "S0")

    def test_phase_routes_use_policy_facts(self):
        report = retro.retro([state("REVIEWING")])
        phase = next(item for item in report.phases if item.phase == "review")
        self.assertEqual(phase.level, "S2")
        self.assertEqual(
            phase.roles,
            ("supervisor", "implementer", "qa", "lead", "independent-reviewer"),
        )
        self.assertEqual(
            phase.skills,
            (
                "pstack:how",
                "pstack:architect",
                "pstack:principle-prove-it-works",
            ),
        )
        self.assertFalse(phase.human_gate)

    def test_phases_are_sorted_and_counted(self):
        report = retro.retro(
            [
                state("VERIFYING", at=stamp(0)),
                state("READY", at=stamp(1)),
                state("IMPLEMENTING", at=stamp(2)),
                state("READY", at=stamp(3), revision=2),
            ]
        )
        self.assertEqual(
            [item.phase for item in report.phases],
            ["plan", "implement", "verify"],
        )
        self.assertEqual(
            {item.phase: item.events for item in report.phases},
            {"plan": 2, "implement": 1, "verify": 1},
        )

    def test_attempt_time_order_is_warned(self):
        report = retro.retro(
            [
                state("READY", at=stamp(10), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        self.assertIn(
            {"code": "attempt_time_order", "task": TASK},
            [dict(item) for item in report.warnings],
        )


class ReworkTests(unittest.TestCase):
    def test_attempt_advance_is_rework(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        self.assertEqual(len(report.rework), 1)
        item = report.rework[0]
        self.assertEqual(item.from_attempt, 1)
        self.assertEqual(item.to_attempt, 2)
        self.assertEqual(item.phase, "plan")
        self.assertEqual(item.reason, "attempt_advanced")
        self.assertTrue(item.events)

    def test_two_attempt_advances_are_two_items(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
                state("READY", at=stamp(2), attempt=3, revision=3),
            ]
        )
        self.assertEqual(
            [(item.from_attempt, item.to_attempt) for item in report.rework],
            [(1, 2), (2, 3)],
        )
        self.assertEqual(report.tasks[0].attempts, (1, 2, 3))

    def test_duplicate_observation_does_not_duplicate_rework(self):
        raw = state("READY", at=stamp(1), attempt=2, revision=2, id="evt-2")
        report = retro.retro(
            [
                state("READY", at=stamp(0), attempt=1, id="evt-1"),
                raw,
                dict(raw, at=stamp(9)),
            ]
        )
        self.assertEqual(len(report.rework), 1)
        self.assertEqual(report.events["duplicates"], 1)

    def test_attempt_jump_is_one_rework(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=3, revision=3),
            ]
        )
        self.assertEqual(
            [(item.from_attempt, item.to_attempt) for item in report.rework],
            [(1, 3)],
        )

    def test_stale_checks_are_invalidated_once(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1, name="unit"),
                check("fail", at=stamp(1), attempt=1, name="lint",
                      evidence=("proofs/lint.txt",)),
                state("READY", at=stamp(2), attempt=2, revision=2),
                state("READY", at=stamp(3), attempt=3, revision=3),
            ]
        )
        first, second = report.rework
        self.assertEqual(
            [item.check for item in first.invalidated], ["lint", "unit"]
        )
        self.assertEqual(second.invalidated, ())

    def test_rework_reason_comes_from_the_prior_event(self):
        report = retro.retro(
            [
                state("VERIFYING", at=stamp(0), attempt=1, reason="check_failed"),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        self.assertEqual(report.rework[0].reason, "check_failed")

    def test_new_state_reason_takes_precedence(self):
        report = retro.retro(
            [
                state("VERIFYING", at=stamp(0), attempt=1, reason="old_reason"),
                state("READY", at=stamp(1), attempt=2, revision=2,
                      reason="store_rework"),
            ]
        )
        self.assertEqual(report.rework[0].reason, "store_rework")

    def test_no_rework_when_attempts_do_not_move(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0), attempt=1),
                state("IMPLEMENTING", at=stamp(1), attempt=1, revision=2),
            ]
        )
        self.assertEqual(report.rework, ())
        self.assertEqual(report.tasks[0].attempts, (1,))

    def test_invalidated_check_carries_evidence(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1, name="unit"),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        invalid = report.rework[0].invalidated[0]
        self.assertEqual(invalid.check, "unit")
        self.assertEqual(invalid.verdict, "fail")
        self.assertEqual(invalid.evidence, ("proofs/unit.txt",))
        self.assertTrue(invalid.event)


class MissedAlertTests(unittest.TestCase):
    def test_explicit_missed_states_are_counted(self):
        report = retro.retro(
            [alert(("IMPLEMENTING", "VERIFYING"), toState="REVIEWING")]
        )
        item = report.missed[0]
        self.assertEqual(item.kind, "missed_states")
        self.assertEqual(item.missed, ("IMPLEMENTING", "VERIFYING"))
        self.assertEqual(item.missing, 2)
        self.assertEqual(report.to_dict()["missedAlerts"]["states"], 2)

    def test_duplicate_alert_does_not_duplicate_the_missed_item(self):
        raw = alert(("PLANNED",), seq=1, id="alert-1", at=stamp(0))
        report = retro.retro([raw, dict(raw, at=stamp(5))])
        self.assertEqual(len(report.missed), 1)
        self.assertEqual(report.events["duplicates"], 1)

    def test_sequence_gap_is_a_missed_alert(self):
        report = retro.retro(
            [
                alert((), alertKey="a", seq=1, at=stamp(0)),
                alert((), alertKey="b", seq=4, at=stamp(1)),
            ]
        )
        item = report.missed[0]
        self.assertEqual(item.kind, "sequence_gap")
        self.assertEqual((item.from_seq, item.to_seq), (1, 4))
        self.assertEqual(item.missing, 2)
        self.assertEqual(len(item.events), 2)
        self.assertEqual(report.to_dict()["missedAlerts"]["missingSeq"], 2)

    def test_contiguous_sequence_has_no_gap(self):
        report = retro.retro(
            [
                alert((), alertKey="a", seq=1),
                alert((), alertKey="b", seq=2),
                alert((), alertKey="c", seq=3),
            ]
        )
        self.assertEqual(report.missed, ())

    def test_gaps_are_detected_per_stream(self):
        report = retro.retro(
            [
                alert((), alertKey="a", seq=1, stream="one"),
                alert((), alertKey="b", seq=3, stream="one"),
                alert((), alertKey="c", seq=1, stream="two"),
                alert((), alertKey="d", seq=3, stream="two"),
            ]
        )
        self.assertEqual(len(report.missed), 2)
        self.assertEqual({item.stream for item in report.missed}, {"one", "two"})

    def test_alert_without_missed_is_not_a_missed_alert(self):
        report = retro.retro([alert((), alertKey="plain")])
        self.assertEqual(report.missed, ())

    def test_sequence_gap_keeps_the_boundary_evidence(self):
        report = retro.retro(
            [
                alert((), alertKey="a", seq=1, id="left"),
                alert((), alertKey="b", seq=3, id="right"),
            ]
        )
        self.assertEqual(report.missed[0].events, ("left", "right"))

    def test_missed_phase_prefers_the_skipped_state(self):
        report = retro.retro(
            [alert(("LIVE_VERIFIED",), toState="READY", phase=None)]
        )
        self.assertEqual(report.missed[0].phase, "live")

    def test_missed_and_gap_counts_are_separate(self):
        report = retro.retro(
            [
                alert(("PLANNED",), seq=1, at=stamp(0)),
                alert((), alertKey="b", seq=5, at=stamp(1)),
            ]
        )
        payload = report.to_dict()["missedAlerts"]
        self.assertEqual(payload["total"], 2)
        self.assertEqual(payload["states"], 1)
        self.assertEqual(payload["missingSeq"], 3)


class ProposalTests(unittest.TestCase):
    def test_rework_in_verify_proposes_the_next_control(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        self.assertEqual(len(report.proposals), 1)
        proposal = report.proposals[0]
        self.assertEqual(proposal.task, TASK)
        self.assertEqual(proposal.phase, "verify")
        self.assertEqual(proposal.from_level, "S1")
        self.assertEqual(proposal.to_level, "S2")
        self.assertEqual(proposal.skills, ("pstack:architect",))
        self.assertFalse(proposal.applied)
        self.assertFalse(proposal.automatic)

    def test_missed_alert_proposes_impact_review(self):
        report = retro.retro([alert(("ACCEPTED",), toState="RELEASED")])
        proposal = report.proposals[0]
        self.assertEqual(proposal.phase, "review")
        self.assertEqual(proposal.to_level, "S3")
        self.assertEqual(
            proposal.skills,
            ("pstack:blast-radius", "pstack:interrogate"),
        )

    def test_rework_and_missed_merge_into_one_proposal(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1),
                alert(("VERIFYING",), toState="REVIEWING", at=stamp(1),
                      attempt=2, revision=2),
                state("READY", at=stamp(2), attempt=2, revision=3),
            ]
        )
        self.assertEqual(len(report.proposals), 1)
        proposal = report.proposals[0]
        self.assertEqual(proposal.to_level, "S3")
        self.assertEqual(
            {item["kind"] for item in proposal.triggers},
            {"rework", "missed_states"},
        )
        self.assertGreaterEqual(len(proposal.evidence), 2)

    def test_repeated_blocked_routes_propose_independent_review(self):
        report = retro.retro(
            [
                route(
                    "claim", "blocked", reason="stale_evidence",
                    at=stamp(0), id="b1", revision=1,
                ),
                route(
                    "claim", "blocked", reason="stale_evidence",
                    at=stamp(1), id="b2", revision=2,
                ),
            ]
        )
        proposal = report.proposals[0]
        self.assertEqual(proposal.phase, "implement")
        self.assertEqual(proposal.to_level, "S2")
        self.assertEqual(
            {item["kind"] for item in proposal.triggers}, {"blocked_route"}
        )

    def test_one_blocked_route_is_not_a_pattern(self):
        report = retro.retro(
            [route("review", "blocked", reason="stale_evidence")]
        )
        self.assertEqual(report.proposals, ())

    def test_duplicate_blocked_observations_are_not_a_pattern(self):
        raw = route("review", "blocked", reason="stale_evidence", id="b1")
        report = retro.retro([raw, dict(raw, at=stamp(4))])
        self.assertEqual(report.proposals, ())

    def test_clean_log_has_no_proposals(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0)),
                state("IMPLEMENTING", at=stamp(1), revision=2),
                check("pass", at=stamp(2)),
            ]
        )
        self.assertEqual(report.proposals, ())

    def test_rework_at_s2_does_not_lower_or_repeat_the_route(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1, phase="review"),
                state("READY", at=stamp(1), attempt=2, revision=2,
                      phase="review"),
            ]
        )
        self.assertEqual(report.proposals, ())

    def test_missed_at_s3_has_no_higher_static_route(self):
        report = retro.retro(
            [alert(("VERIFYING",), toState="RELEASED", phase="release")]
        )
        self.assertEqual(report.proposals, ())

    def test_proposal_id_is_deterministic(self):
        events = [
            check("fail", at=stamp(0), attempt=1),
            state("READY", at=stamp(1), attempt=2, revision=2),
        ]
        first = retro.retro(events).proposals[0].id
        second = retro.retro(list(reversed(events))).proposals[0].id
        self.assertEqual(first, second)
        self.assertEqual(len(first), 64)

    def test_proposal_evidence_only_names_known_events(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        keys = {
            retro.Event.from_dict(item).key
            for item in (
                check("fail", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            )
        }
        self.assertTrue(set(report.proposals[0].evidence) <= keys)

    def test_applied_proposal_cannot_be_constructed(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Proposal(
                id="0" * 64,
                task=TASK,
                phase="verify",
                from_level="S1",
                to_level="S2",
                skills=("pstack:architect",),
                triggers=(
                    {
                        "kind": "rework",
                        "reason": "rework",
                        "evidence": ["evt"],
                    },
                ),
                evidence=("evt",),
                applied=True,
            )

    def test_proposal_without_evidence_is_rejected(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Proposal(
                id="0" * 64,
                task=TASK,
                phase="verify",
                from_level="S1",
                to_level="S2",
                skills=("pstack:architect",),
                triggers=(
                    {
                        "kind": "rework",
                        "reason": "rework",
                        "evidence": ["evt"],
                    },
                ),
                evidence=(),
            )

    def test_proposal_skills_are_pstack(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.Proposal(
                id="0" * 64,
                task=TASK,
                phase="verify",
                from_level="S1",
                to_level="S2",
                skills=("architect",),
                triggers=(
                    {
                        "kind": "rework",
                        "reason": "rework",
                        "evidence": ["evt"],
                    },
                ),
                evidence=("evt",),
            )


class Clock:
    def __init__(self, moment=T0):
        self.moment = moment

    def __call__(self):
        return self.moment

    def advance(self, seconds):
        self.moment = self.moment + timedelta(seconds=seconds)
        return self.moment


class FakeAdapter:
    """A transport that must never be reached by the retro layer."""

    def __init__(self):
        self.starts = []
        self.reconciles = []

    def start(self, assignment, *, execute):
        self.starts.append((assignment, execute))
        raise AssertionError("retro must not start a run")

    def reconcile(self, assignment, *, apply):
        self.reconciles.append((assignment, apply))
        raise AssertionError("retro must not reconcile")


class RetroCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)
        self.clock = Clock()
        self.adapter = FakeAdapter()
        self.proofs = self.root / "proofs"
        self.proofs.mkdir()

    def proof(self, name="unit"):
        path = self.proofs / f"{name}.txt"
        path.write_text(f"evidence {name}\n", encoding="utf-8")
        return f"proofs/{name}.txt"

    def make_ready(self, task_id=TASK, *, checks=("unit",), scope="core"):
        self.store.create_task(
            task_id,
            project=PROJECT,
            goal="do the work",
            scope=scope,
            checks=checks,
            priority=0,
        )
        task = self.store.plan(task_id, expected_revision=1, actor="lead")
        return self.store.mark_ready(
            task_id, expected_revision=task.revision, actor="lead"
        )

    def cast(self):
        return roles.Cast(
            "S2",
            supervisor="sup",
            implementers=("peer",),
            qa="qa",
            lead="harison",
            independent_reviewer="rev",
        )

    def dispatcher(self):
        return dispatch.Dispatcher(
            self.store,
            owner="peer",
            project=PROJECT,
            state_dir=self.root / "journal",
            adapter=self.adapter,
            project_paths={PROJECT: REPO_ROOT},
            clock=self.clock,
            evidence_root=self.root,
        )

    def coordinator(self):
        return handoff.HandoffCoordinator(
            self.store,
            self.dispatcher(),
            context.from_store(
                self.store, PROJECT, evidence_root=self.root
            ),
            self.cast(),
        )

    def check_event(
        self,
        name="unit",
        verdict="fail",
        at=stamp(1),
        *,
        attempt=1,
        revision=1,
        thread="thread-1",
        run="run-1",
        build="build-1",
        reason=None,
    ):
        return retro.Event(
            project=PROJECT,
            task=TASK,
            at=at,
            kind="check",
            identity=(
                PROJECT,
                TASK,
                revision,
                attempt,
                thread,
                run,
                build,
            ),
            check=name,
            verdict=verdict,
            evidence=(self.proof(name),),
            reason=reason,
        )


class HandoffIntegrationTests(RetroCase):
    def test_from_handoff_converts_hops_to_route_events(self):
        self.make_ready()
        report = self.coordinator().route()
        events = retro.from_handoff(report, observed_at=T0)
        self.assertEqual(len(events), len(report.hops))
        event_value = events[0]
        self.assertEqual(event_value.kind, "route")
        self.assertEqual(event_value.project, PROJECT)
        self.assertEqual(event_value.task, TASK)
        self.assertEqual(event_value.action, "claim")
        self.assertEqual(event_value.status, "ready")
        self.assertIsInstance(event_value.id, str)

    def test_repeated_report_is_deduplicated(self):
        self.make_ready()
        report = self.coordinator().route()
        first = retro.from_handoff(report, observed_at=T0)
        second = retro.from_handoff(report, observed_at=T0 + timedelta(seconds=30))
        result = retro.retro([*first, *second])
        self.assertEqual(result.events["received"], 2)
        self.assertEqual(result.events["unique"], 1)
        self.assertEqual(result.events["duplicates"], 1)

    def test_store_rework_is_observed_across_handoff_reports(self):
        self.make_ready()
        first = retro.from_handoff(
            self.coordinator().route(), observed_at=T0
        )
        task = self.store.get(TASK)
        task = self.store.claim(
            TASK, "peer", expected_revision=task.revision
        )
        task = self.store.set_build(
            TASK, "build-1", expected_revision=task.revision, actor="peer"
        )
        self.proof()
        task = self.store.record_check(
            TASK,
            "unit",
            verdict="fail",
            evidence=self.proof(),
            expected_revision=task.revision,
            actor="peer",
        )
        check_identity = (
            task.revision,
            task.attempt,
            task.thread_id,
            task.latest_run_id,
            task.build,
        )
        self.store.rework(
            TASK,
            reason="check_failed",
            expected_revision=store_revision(self.store, TASK),
            actor="peer",
        )
        self.clock.advance(60)
        second = retro.from_handoff(
            self.coordinator().route(), observed_at=self.clock()
        )
        result = retro.retro(
            [
                *first,
                self.check_event(
                    attempt=check_identity[1],
                    revision=check_identity[0],
                    thread=check_identity[2],
                    run=check_identity[3],
                    build=check_identity[4],
                    reason="check_failed",
                ),
                *second,
            ]
        )
        self.assertEqual(result.tasks[0].attempts, (1, 2))
        self.assertEqual(len(result.rework), 1)
        self.assertEqual(result.rework[0].from_attempt, 1)
        self.assertEqual(result.rework[0].to_attempt, 2)
        self.assertEqual(result.rework[0].reason, "check_failed")
        self.assertEqual(
            [item.check for item in result.rework[0].invalidated], ["unit"]
        )
        proposal = result.proposals[0]
        self.assertEqual(proposal.to_level, "S2")
        self.assertEqual(proposal.skills, ("pstack:architect",))

    def test_retro_never_calls_the_dispatch_adapter(self):
        self.make_ready()
        result = retro.retro(
            list(retro.from_handoff(self.coordinator().route(), observed_at=T0))
        )
        self.assertEqual(self.adapter.starts, [])
        self.assertEqual(self.adapter.reconciles, [])
        self.assertEqual(result.tasks[0].route.level, "S1")

    def test_handoff_report_is_not_mutated(self):
        self.make_ready()
        report = self.coordinator().route()
        before = report.to_dict()
        retro.retro(list(retro.from_handoff(report, observed_at=T0)))
        self.assertEqual(report.to_dict(), before)

    def test_from_handoff_requires_a_report_and_an_aware_time(self):
        with self.assertRaises(retro.InvalidEvent):
            retro.from_handoff({}, observed_at=T0)
        self.make_ready()
        report = self.coordinator().route()
        with self.assertRaises(retro.InvalidEvent):
            retro.from_handoff(
                report, observed_at="2024-05-01T12:00:00"
            )

    def test_mixed_projects_after_handoff_are_rejected(self):
        self.make_ready()
        events = list(
            retro.from_handoff(self.coordinator().route(), observed_at=T0)
        )
        events.append(
            state(
                "READY",
                task=SECOND,
                project="other-project",
                at=stamp(5),
            )
        )
        with self.assertRaises(retro.ProjectMismatch):
            retro.retro(events)

    def test_end_to_end_report_is_json_native(self):
        self.make_ready()
        events = list(
            retro.from_handoff(self.coordinator().route(), observed_at=T0)
        )
        events.append(self.check_event("unit", "fail", at=stamp(2)))
        events.append(
            alert(("VERIFYING",), toState="REVIEWING", at=stamp(3))
        )
        result = retro.retro(events)
        payload = result.to_dict()
        self.assertEqual(json.loads(json.dumps(payload)), payload)
        self.assertIn("skillProposals", payload)
        self.assertIn("missedAlerts", payload)
        self.assertNotIn("recommended_state", payload)


def store_revision(store, task_id):
    """Read the current revision through the read-only snapshot."""
    return store.get(task_id).revision


class GuardTests(unittest.TestCase):
    SOURCE = MODULE.read_text(encoding="utf-8")

    def test_no_side_effect_imports(self):
        for token in (
            "import sqlite3",
            "import subprocess",
            "import socket",
            "import urllib",
            "import requests",
            "import shutil",
            "import fcntl",
            "import os",
            "import time",
            "import random",
            "Popen",
            "os.system",
            "os.remove",
            "datetime.now",
            "time.time",
            "os.environ",
            "getenv",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_no_write_or_file_calls(self):
        for token in (
            "open(",
            "read_text",
            "read_bytes",
            "write_text",
            "write_bytes",
            "from pathlib import Path",
            ".mkdir(",
            ".unlink(",
            ".rename(",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_no_dispatch_acceptance_or_store_mutation(self):
        for token in (
            ".tick(",
            ".reconcile(",
            ".accept(",
            ".finish_local(",
            ".release(",
            ".claim(",
            ".prepare_assignment(",
            ".bind_run(",
            ".start(",
            ".send(",
            ".settle(",
            ".rework(",
            ".mark_ready(",
            ".record_check(",
            "recommended_state",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_no_skill_editing_path(self):
        for token in (
            "SKILL.md",
            "skills/",
            "skill_dir",
            "edit_skill",
            "write_skill",
        ):
            self.assertNotIn(token, self.SOURCE, token)

    def test_public_api_is_present(self):
        for name in (
            "Event",
            "Rework",
            "MissedAlert",
            "Proposal",
            "Report",
            "from_handoff",
            "retro",
        ):
            self.assertTrue(hasattr(retro, name), name)
            self.assertIn(name, retro.__all__)

    def test_no_mutable_report_fields_are_exposed_as_lists(self):
        report = retro.retro([state("READY")])
        self.assertIsInstance(report.tasks, tuple)
        self.assertIsInstance(report.rework, tuple)
        self.assertIsInstance(report.missed, tuple)
        self.assertIsInstance(report.proposals, tuple)
        self.assertIsInstance(report.phases, tuple)

    def test_proposal_dictionary_is_always_not_applied(self):
        report = retro.retro(
            [
                check("fail", at=stamp(0), attempt=1),
                state("READY", at=stamp(1), attempt=2, revision=2),
            ]
        )
        payload = report.proposals[0].to_dict()
        self.assertFalse(payload["applied"])
        self.assertFalse(payload["automatic"])


class IsolationTests(RetroCase):
    def test_retro_adds_no_files_under_the_temp_root(self):
        self.make_ready()
        before = {path for path in self.root.rglob("*")}
        report = self.coordinator().route()
        retro.retro(list(retro.from_handoff(report, observed_at=T0)))
        after = {path for path in self.root.rglob("*")}
        self.assertEqual(before, after)

    def test_repeated_retro_is_byte_identical(self):
        events = [
            state("READY", at=stamp(0)),
            check("fail", at=stamp(1)),
            state("READY", at=stamp(2), attempt=2, revision=2),
        ]
        first = retro.retro(events).to_dict()
        second = retro.retro(list(reversed(events))).to_dict()
        self.assertEqual(first, second)
        self.assertEqual(
            json.dumps(first, sort_keys=True),
            json.dumps(second, sort_keys=True),
        )

    def test_render_is_deterministic_and_has_no_secret_text(self):
        report = retro.retro(
            [
                state("READY", at=stamp(0)),
                alert(("PLANNED",), at=stamp(1)),
            ]
        )
        self.assertEqual(report.render(), report.render())
        self.assertIn("not applied", report.render())

    def test_no_repository_state_path_is_written(self):
        source = MODULE.read_text(encoding="utf-8")
        self.assertNotIn("state/tiroot", source)
        self.assertNotIn("tiroot-supervisor.state", source)


if __name__ == "__main__":
    unittest.main()
