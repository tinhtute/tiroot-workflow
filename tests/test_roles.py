#!/usr/bin/env python3
"""Tests for slp/roles.py. Stdlib only; isolated temp store and role ledger.

No T3 call, no dispatch, no service state: every test uses a temporary SQLite
file, a temporary evidence project and a temporary JSONL ledger.
"""

import ast
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from slp import integration, policy, roles
from slp.store import Conflict, GateFailure, InvalidInput, Store

TASK = "TASK-1"
BUILD = "build-1"
THREAD = "mcp:thread-1"
RUN = "run-1"
AT = "2026-01-01T00:00:00+00:00"


class RolesCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.project = self.root / "tiroot-workflow"
        (self.project / "proofs").mkdir(parents=True)
        for name in (
            "ack.txt",
            "tests.txt",
            "finding.txt",
            "review.txt",
            "approval.txt",
            "rollback.txt",
        ):
            (self.project / "proofs" / name).write_text("ok", encoding="utf-8")
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.project)
        self.addCleanup(self.store.close)
        self.ledger = roles.RoleLedger(self.root / "roles.jsonl")

    # -- fixtures ----------------------------------------------------------

    def cast(self, level="S2", **overrides):
        data = {
            "S0": {"supervisor": "sup"},
            "S1": {
                "supervisor": "sup",
                "implementers": ("pi",),
                "qa": "qa",
            },
            "S2": {
                "supervisor": "sup",
                "implementers": ("pi",),
                "qa": "qa",
                "lead": "lead",
                "independent_reviewer": "rev",
            },
            "S3": {
                "supervisor": "sup",
                "implementers": ("pi",),
                "qa": "qa",
                "lead": "lead",
                "independent_reviewer": "rev",
                "affected_owners": ("own-1", "own-2"),
            },
            "S4": {
                "supervisor": "sup",
                "implementers": ("pi",),
                "qa": "qa",
                "lead": "lead",
                "independent_reviewer": "rev",
                "affected_owners": ("own-1", "own-2"),
                "human": "human",
            },
        }[level]
        data = dict(data)
        data.update(overrides)
        return roles.Cast(level=level, **data)

    def gate_for(self, level="S2", *, ledger=None, **overrides):
        return roles.RoleGate(
            self.store,
            self.cast(level, **overrides),
            ledger if ledger is not None else self.ledger,
        )

    def ready(self, task=TASK, *, checks=("ack", "tests")):
        created = self.store.create_task(
            task,
            project="tiroot-workflow",
            goal=f"Role gate test {task}",
            scope=f"scope-{task}",
            checks=checks,
        )
        created = self.store.plan(
            task, expected_revision=created.revision, actor="lead"
        )
        return self.store.mark_ready(
            task, expected_revision=created.revision, actor="lead"
        )

    def working(
        self,
        task=TASK,
        *,
        owner="pi",
        build=BUILD,
        required=("ack", "tests"),
        recorded=None,
    ):
        self.ready(task, checks=required)
        current = self.store.get(task)
        current = self.store.claim(
            task, owner, expected_revision=current.revision
        )
        current = self.store.set_build(
            task, build, expected_revision=current.revision, actor=owner
        )
        current = self.store.start_verification(
            task, expected_revision=current.revision, actor=owner
        )
        for name in recorded if recorded is not None else required:
            current = self.store.record_check(
                task,
                name,
                verdict="pass",
                evidence=f"proofs/{name}.txt",
                expected_revision=current.revision,
                actor=owner,
                build=build,
            )
        return self.store.get(task)

    def reviewing(self, task=TASK, **kwargs):
        current = self.working(task, **kwargs)
        return self.store.submit_review(
            task,
            expected_revision=current.revision,
            actor=kwargs.get("owner", "pi"),
        )

    def bind_run(self, task=TASK, *, owner="pi"):
        assignment, _request = integration.prepare_run(
            self.store,
            task,
            actor=owner,
            project=self.project,
            allowed_projects=(self.project,),
        )
        return self.store.bind_run(
            task,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=THREAD,
            latest_run_id=RUN,
            actor=owner,
        )

    def approve(self, gate, actor, role, **kwargs):
        data = {
            "evidence": "proofs/approval.txt",
            "rollback": "proofs/rollback.txt" if role == "human" else None,
        }
        data.update(kwargs)
        return gate.approve(TASK, actor, role=role, **data)


class CastTest(RolesCase):
    def test_route_drives_every_level(self):
        for level in roles.LEVELS:
            cast = self.cast(level)
            route = policy.route(level)
            self.assertEqual(cast.route.roles, route.roles)
            self.assertEqual(cast.human_gate, route.human_gate)
            self.assertEqual(cast.skills, route.skills)
            self.assertTrue(all(skill.startswith("pstack:") for skill in cast.skills))
        self.assertEqual(self.cast("S0").implementers, ())
        self.assertEqual(
            self.cast("S1").allowed_roles("review"), ("qa",)
        )
        self.assertEqual(
            self.cast("S2").allowed_roles("review"),
            ("independent-reviewer",),
        )
        self.assertEqual(
            self.cast("S1").allowed_roles("plan"), ("supervisor",)
        )
        self.assertEqual(
            self.cast("S2").allowed_roles("plan"), ("supervisor", "lead")
        )
        self.assertIn("human", self.cast("S4").allowed_roles("challenge"))
        self.assertEqual(self.cast("S3").allowed_roles("approve-human"), ())

    def test_missing_required_role_rejected(self):
        cases = (
            ("S1", {"implementers": ()}),
            ("S1", {"qa": None}),
            ("S2", {"lead": None}),
            ("S2", {"independent_reviewer": None}),
            ("S3", {"affected_owners": ()}),
            ("S4", {"human": None}),
            ("S2", {"supervisor": ""}),
        )
        for level, overrides in cases:
            with self.subTest(level=level, overrides=overrides):
                with self.assertRaises(InvalidInput):
                    self.cast(level, **overrides)

    def test_role_from_another_level_rejected(self):
        cases = (
            ("S0", {"implementers": ("pi",)}),
            ("S1", {"lead": "lead"}),
            ("S1", {"independent_reviewer": "rev"}),
            ("S2", {"affected_owners": ("own-1",)}),
            ("S3", {"human": "human"}),
        )
        for level, overrides in cases:
            with self.subTest(level=level, overrides=overrides):
                with self.assertRaises(InvalidInput):
                    self.cast(level, **overrides)

    def test_role_holders_must_be_distinct(self):
        cases = (
            ("S2", {"qa": "pi"}),
            ("S2", {"lead": "qa"}),
            ("S2", {"independent_reviewer": "pi"}),
            ("S4", {"human": "rev"}),
            ("S3", {"affected_owners": ("pi",)}),
            ("S3", {"affected_owners": ("own-1", "own-1")}),
            ("S2", {"implementers": ("pi", "pi")}),
        )
        for level, overrides in cases:
            with self.subTest(level=level, overrides=overrides):
                with self.assertRaises(InvalidInput):
                    self.cast(level, **overrides)

    def test_actor_syntax_and_unknown_level(self):
        for bad in ("", "bad\nname", 3):
            with self.subTest(bad=bad):
                with self.assertRaises(InvalidInput):
                    self.cast("S2", supervisor=bad)
        with self.assertRaises(InvalidInput):
            self.cast("S2", implementers="pi")
        with self.assertRaises(InvalidInput):
            self.cast("S2", implementers=(1,))
        with self.assertRaises(InvalidInput):
            self.cast("S3", affected_owners="own-1")
        with self.assertRaises(InvalidInput):
            roles.Cast(level="S5", supervisor="sup")
        with self.assertRaises(InvalidInput):
            roles.Cast(level=None, supervisor="sup")

    def test_role_helpers(self):
        cast = self.cast("S4")
        self.assertEqual(cast.role_for("pi"), "implementer")
        self.assertEqual(cast.role_for("qa"), "qa")
        self.assertEqual(cast.role_for("rev"), "independent-reviewer")
        self.assertEqual(cast.role_for("own-2"), "affected-owner")
        self.assertEqual(cast.role_for("human"), "human")
        self.assertEqual(cast.actors_for("affected-owners"), ("own-1", "own-2"))
        self.assertEqual(cast.actors_for("affected-owner"), ("own-1", "own-2"))
        with self.assertRaises(roles.RoleDenied):
            cast.role_for("nobody")
        with self.assertRaises(InvalidInput):
            cast.actors_for("nobody")
        with self.assertRaises(InvalidInput):
            cast.allowed_roles("deploy")


class RoutingTest(RolesCase):
    def test_s0_only_supervisor_actions(self):
        gate = self.gate_for("S0")
        self.assertEqual(gate.require_action("sup", "plan"), "supervisor")
        self.assertEqual(gate.require_action("sup", "challenge"), "supervisor")
        for action in ("claim", "review", "accept", "approve-human"):
            with self.subTest(action=action):
                with self.assertRaises(roles.RoleDenied):
                    gate.require_action("sup", action)
        self.ready()
        with self.assertRaises(roles.RoleDenied):
            gate.claim(TASK, "sup")
        self.assertEqual(self.store.get(TASK).state, "READY")

    def test_s1_implementer_and_qa_split(self):
        gate = self.gate_for("S1")
        self.assertEqual(gate.require_action("pi", "claim"), "implementer")
        self.assertEqual(gate.require_action("qa", "review"), "qa")
        self.assertEqual(gate.require_action("qa", "accept"), "qa")
        for actor, action in (
            ("qa", "claim"),
            ("pi", "review"),
            ("pi", "accept"),
            ("sup", "accept"),
        ):
            with self.subTest(actor=actor, action=action):
                with self.assertRaises(roles.RoleDenied):
                    gate.require_action(actor, action)

    def test_s2_lead_does_not_review_or_accept(self):
        gate = self.gate_for("S2")
        self.assertEqual(
            gate.require_action("rev", "review"), "independent-reviewer"
        )
        self.assertEqual(
            gate.require_action("rev", "accept"), "independent-reviewer"
        )
        self.assertEqual(gate.require_action("lead", "plan"), "lead")
        for actor in ("lead", "qa", "pi", "sup"):
            with self.subTest(actor=actor):
                with self.assertRaises(roles.RoleDenied):
                    gate.require_action(actor, "accept")
        for actor in ("lead", "qa"):
            with self.subTest(actor=actor):
                with self.assertRaises(roles.RoleDenied):
                    gate.require_action(actor, "review")

    def test_s3_affected_owner_only_approves(self):
        gate = self.gate_for("S3")
        self.assertEqual(
            gate.require_action("own-1", "approve-affected"), "affected-owner"
        )
        with self.assertRaises(roles.RoleDenied):
            gate.require_action("rev", "approve-affected")
        with self.assertRaises(roles.RoleDenied):
            gate.require_action("own-1", "review")
        self.assertEqual(
            gate.require_action("rev", "accept"), "independent-reviewer"
        )

    def test_s4_human_only_approves(self):
        gate = self.gate_for("S4")
        self.assertEqual(
            gate.require_action("human", "approve-human"), "human"
        )
        self.assertEqual(gate.require_action("human", "challenge"), "human")
        for actor, action in (
            ("human", "review"),
            ("human", "accept"),
            ("rev", "approve-human"),
            ("own-1", "approve-human"),
        ):
            with self.subTest(actor=actor, action=action):
                with self.assertRaises(roles.RoleDenied):
                    gate.require_action(actor, action)

    def test_unknown_action_and_actor(self):
        gate = self.gate_for("S2")
        with self.assertRaises(InvalidInput):
            gate.require_action("pi", "deploy")
        with self.assertRaises(roles.RoleDenied):
            gate.require_action("nobody", "claim")
        with self.assertRaises(InvalidInput):
            gate.require_action("", "claim")


class ClaimHandoffTest(RolesCase):
    def test_gate_claim_requires_implementer(self):
        self.ready()
        gate = self.gate_for("S2")
        with self.assertRaises(roles.RoleDenied):
            gate.claim(TASK, "qa")
        self.assertEqual(self.store.get(TASK).state, "READY")
        claimed = gate.claim(TASK, "pi")
        self.assertEqual(claimed.state, "IMPLEMENTING")
        self.assertEqual(claimed.owner, "pi")

    def test_claim_at_s0_denied(self):
        self.ready()
        gate = self.gate_for("S0")
        with self.assertRaises(roles.RoleDenied):
            gate.claim(TASK, "sup")
        self.assertEqual(self.store.get(TASK).state, "READY")

    def test_handoff_transfers_to_a_second_implementer(self):
        gate = self.gate_for("S2", implementers=("pi", "pi-2"))
        before = self.working()
        after = gate.handoff(
            TASK, "pi", "pi-2", reason="Shift change; finish verification"
        )
        self.assertEqual(after.owner, "pi-2")
        self.assertEqual(after.attempt, before.attempt + 1)
        self.assertEqual(after.state, "IMPLEMENTING")
        self.assertIn("Shift change", after.reason)
        event = self.store.history(TASK)[-1]
        self.assertEqual(event["kind"], "HANDOFF")
        self.assertEqual(event["detail"]["from"], "pi")
        self.assertEqual(event["detail"]["to"], "pi-2")

    def test_handoff_rejections(self):
        gate = self.gate_for("S2", implementers=("pi", "pi-2"))
        self.working()
        for target in ("pi", "rev", "own-1", "nobody"):
            with self.subTest(target=target):
                with self.assertRaises(roles.RoleDenied):
                    gate.handoff(TASK, "pi", target, reason="not allowed")
        with self.assertRaises(roles.RoleDenied):
            gate.handoff(TASK, "pi-2", "pi", reason="not the owner")
        with self.assertRaises(InvalidInput):
            gate.handoff(TASK, "pi", "pi-2", reason="  ")
        self.assertEqual(self.store.get(TASK).owner, "pi")

    def test_handoff_invalidates_review_and_approvals(self):
        gate = self.gate_for(
            "S3", implementers=("pi", "pi-2")
        )
        self.reviewing()
        gate.review(TASK, "rev")
        self.approve(gate, "own-1", "affected-owner")
        self.approve(gate, "own-2", "affected-owner")
        before = gate.status(TASK)
        self.assertEqual(len(before["approvals"]), 2)
        self.assertEqual(len(before["reviews"]), 1)

        after_task = gate.handoff(TASK, "pi", "pi-2", reason="ownership move")
        after = gate.status(TASK)
        self.assertEqual(after_task.attempt, before["attempt"] + 1)
        self.assertEqual(after["reviews"], [])
        self.assertEqual(after["approvals"], [])
        self.assertEqual(after["state"], "IMPLEMENTING")
        with self.assertRaises(Conflict):
            gate.accept(TASK, "rev")

    def test_handoff_does_not_accept(self):
        gate = self.gate_for("S2", implementers=("pi", "pi-2"))
        self.working()
        with mock.patch.object(
            self.store, "accept", side_effect=AssertionError("accept called")
        ) as spy:
            gate.handoff(TASK, "pi", "pi-2", reason="ownership move")
        self.assertEqual(spy.call_count, 0)


class ChallengeTest(RolesCase):
    def test_challenge_escalates_without_dispatch(self):
        gate = self.gate_for("S2")
        self.working()
        self.bind_run()
        before = self.store.get(TASK)
        assignments = len(self.store.assignments(TASK))
        with mock.patch.object(
            self.store, "accept", side_effect=AssertionError("accept called")
        ) as spy:
            result = gate.challenge(
                TASK,
                "pi",
                premise="The premise only works on the old schema",
                repro="Run the fixture against schema v1",
                impact="The acceptance check would pass on stale data",
                alternative="Re-scope to a migration task first",
                note="Evidence attached in the task",
            )
        self.assertEqual(spy.call_count, 0)
        self.assertFalse(result["dispatched"])
        self.assertFalse(result["accepted"])
        self.assertEqual(result["state"], "ESCALATED")
        after = self.store.get(TASK)
        self.assertEqual(after.state, "ESCALATED")
        self.assertEqual(after.thread_id, before.thread_id)
        self.assertEqual(after.latest_run_id, before.latest_run_id)
        self.assertEqual(after.attempt, before.attempt)
        self.assertEqual(after.owner, before.owner)
        self.assertEqual(after.resume_state, before.state)
        self.assertIn("challenge", after.reason)
        self.assertIn("old schema", after.reason)
        self.assertEqual(len(self.store.assignments(TASK)), assignments)
        self.assertEqual(self.store.history(TASK)[-1]["kind"], "HOLD")

        entries = self.ledger.entries()
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["kind"], "challenge")
        self.assertEqual(entry["task"], TASK)
        self.assertEqual(entry["level"], "S2")
        self.assertEqual(entry["attempt"], before.attempt)
        self.assertEqual(entry["build"], before.build)
        self.assertEqual(entry["actor"], "pi")
        self.assertEqual(entry["role"], "implementer")
        self.assertEqual(entry["prior_state"], before.state)
        self.assertEqual(entry["premise"], result["premise"])

    def test_challenge_is_available_to_route_roles(self):
        gate = self.gate_for("S2")
        for actor in ("sup", "pi", "qa", "lead", "rev"):
            with self.subTest(actor=actor):
                gate.require_action(actor, "challenge")
        with self.assertRaises(roles.RoleDenied):
            gate.require_action("nobody", "challenge")
        self.working()
        result = gate.challenge(
            TASK,
            "qa",
            premise="Premise disputed by QA",
            repro="Minimal failing fixture",
            impact="A false pass would ship",
            alternative="Retest with the independent fixture",
        )
        self.assertEqual(result["role"], "qa")
        self.assertEqual(self.ledger.entries()[0]["actor"], "qa")

    def test_challenge_rejects_held_state(self):
        gate = self.gate_for("S2")
        self.working()
        gate.challenge(
            TASK,
            "pi",
            premise="First premise",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        with self.assertRaises(Conflict):
            gate.challenge(
                TASK,
                "qa",
                premise="Second premise",
                repro="repro",
                impact="impact",
                alternative="alternative",
            )

        self.working("TASK-2")
        held = self.store.hold(
            "TASK-2",
            "BLOCKED",
            reason="waiting for input",
            expected_revision=self.store.get("TASK-2").revision,
            actor="pi",
        )
        self.assertEqual(held.state, "BLOCKED")
        with self.assertRaises(Conflict):
            gate.challenge(
                "TASK-2",
                "pi",
                premise="Cannot challenge a hold",
                repro="repro",
                impact="impact",
                alternative="alternative",
            )

    def test_challenge_text_is_validated_before_any_write(self):
        gate = self.gate_for("S2")
        self.working()
        cases = (
            {"premise": ""},
            {"repro": "  "},
            {"impact": "bad\nline"},
            {"alternative": "x" * 1025},
            {"premise": "x" * 801},
        )
        for overrides in cases:
            data = {
                "premise": "A premise",
                "repro": "A repro",
                "impact": "An impact",
                "alternative": "An alternative",
            }
            data.update(overrides)
            with self.subTest(overrides=overrides):
                with self.assertRaises(InvalidInput):
                    gate.challenge(TASK, "pi", **data)
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")
        self.assertEqual(self.ledger.entries(), [])

    def test_resolve_accepted_invalidates_work(self):
        gate = self.gate_for("S2")
        self.reviewing()
        self.bind_run()
        before = self.store.get(TASK)
        challenge = gate.challenge(
            TASK,
            "pi",
            premise="The premise is wrong",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        result = gate.resolve_challenge(
            TASK,
            "lead",
            challenge_id=challenge["challenge_id"],
            outcome="accepted",
            rationale="Premise is invalid; re-scope and redo evidence",
        )
        self.assertEqual(result["state"], "READY")
        self.assertEqual(result["attempt"], before.attempt + 1)
        self.assertIsNone(result["build"])
        self.assertFalse(result["accepted"])
        self.assertFalse(result["dispatched"])
        task = self.store.get(TASK)
        self.assertEqual(task.state, "READY")
        self.assertEqual(task.attempt, before.attempt + 1)
        self.assertIsNone(task.owner)
        self.assertIsNone(task.build)
        self.assertIsNone(task.thread_id)
        self.assertIsNone(task.latest_run_id)
        decision = self.ledger.entries()[-1]
        self.assertEqual(decision["kind"], "decision")
        self.assertEqual(decision["outcome"], "accepted")
        self.assertEqual(decision["challenge_id"], challenge["challenge_id"])
        self.assertEqual(decision["role"], "lead")
        status = gate.status(TASK)
        self.assertEqual(status["reviews"], [])
        self.assertEqual(status["approvals"], [])

    def test_resolve_rejected_resumes_and_preserves_review(self):
        gate = self.gate_for("S2")
        self.reviewing()
        review = gate.review(TASK, "rev")
        self.assertEqual(review["decision"], "APPROVED")
        challenge = gate.challenge(
            TASK,
            "pi",
            premise="Disputed premise",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        before = self.store.get(TASK)
        result = gate.resolve_challenge(
            TASK,
            "lead",
            challenge_id=challenge["challenge_id"],
            outcome="rejected",
            rationale="Premise stands; original evidence remains current",
        )
        self.assertEqual(result["state"], "REVIEWING")
        self.assertEqual(result["attempt"], before.attempt)
        self.assertEqual(result["build"], before.build)
        accepted = gate.accept(TASK, "rev")
        self.assertEqual(accepted.state, "ACCEPTED")
        self.assertEqual(accepted.accepted_by, "rev")

    def test_resolve_requires_lead_role(self):
        gate = self.gate_for("S2")
        self.working()
        challenge = gate.challenge(
            TASK,
            "pi",
            premise="Disputed premise",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        for actor in ("pi", "qa", "rev", "sup"):
            with self.subTest(actor=actor):
                with self.assertRaises(roles.RoleDenied):
                    gate.resolve_challenge(
                        TASK,
                        actor,
                        challenge_id=challenge["challenge_id"],
                        outcome="rejected",
                        rationale="not allowed",
                    )
        self.assertEqual(self.store.get(TASK).state, "ESCALATED")
        resolved = gate.resolve_challenge(
            TASK,
            "lead",
            challenge_id=challenge["challenge_id"],
            outcome="rejected",
            rationale="Premise stands",
        )
        self.assertEqual(resolved["role"], "lead")

    def test_resolve_at_s1_uses_supervisor(self):
        gate = self.gate_for("S1")
        self.working()
        challenge = gate.challenge(
            TASK,
            "qa",
            premise="S1 disputed premise",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        result = gate.resolve_challenge(
            TASK,
            "sup",
            challenge_id=challenge["challenge_id"],
            outcome="accepted",
            rationale="Challenge upheld",
        )
        self.assertEqual(result["role"], "supervisor")
        self.assertEqual(result["state"], "READY")

    def test_resolve_requires_matching_open_challenge(self):
        gate = self.gate_for("S2")
        self.working()
        with self.assertRaises(Conflict):
            gate.resolve_challenge(
                TASK,
                "lead",
                challenge_id="missing",
                outcome="rejected",
                rationale="no challenge",
            )
        challenge = gate.challenge(
            TASK,
            "pi",
            premise="Disputed premise",
            repro="repro",
            impact="impact",
            alternative="alternative",
        )
        with self.assertRaises(roles.LedgerError):
            gate.resolve_challenge(
                TASK,
                "lead",
                challenge_id="not-the-id",
                outcome="rejected",
                rationale="wrong id",
            )
        self.assertEqual(self.store.get(TASK).state, "ESCALATED")
        gate.resolve_challenge(
            TASK,
            "lead",
            challenge_id=challenge["challenge_id"],
            outcome="rejected",
            rationale="Premise stands",
        )
        with self.assertRaises(Conflict):
            gate.resolve_challenge(
                TASK,
                "lead",
                challenge_id=challenge["challenge_id"],
                outcome="rejected",
                rationale="again",
            )

    def test_challenge_makes_no_adapter_call(self):
        gate = self.gate_for("S2")
        self.working()
        with mock.patch(
            "slp.t3.run_t3", side_effect=AssertionError("adapter called")
        ) as runner:
            gate.challenge(
                TASK,
                "pi",
                premise="Disputed premise",
                repro="repro",
                impact="impact",
                alternative="alternative",
            )
        self.assertEqual(runner.call_count, 0)
        self.assertEqual(self.store.get(TASK).state, "ESCALATED")

    def test_challenge_corrupt_ledger_fails_closed(self):
        self.ledger.path.write_text("{not json}\n", encoding="utf-8")
        gate = self.gate_for("S2")
        self.working()
        with self.assertRaises(roles.LedgerError):
            gate.challenge(
                TASK,
                "pi",
                premise="Disputed premise",
                repro="repro",
                impact="impact",
                alternative="alternative",
            )
        self.assertEqual(self.store.get(TASK).state, "VERIFYING")
        self.assertEqual(self.store.get(TASK).owner, "pi")


class ReviewTest(RolesCase):
    def test_review_records_blocker_and_blocks_acceptance(self):
        gate = self.gate_for("S2")
        self.reviewing()
        result = gate.review(
            TASK,
            "rev",
            [
                {
                    "id": "F-1",
                    "verdict": "blocker",
                    "evidence": "proofs/finding.txt",
                    "owner": "pi",
                    "next": "Fix the failing path",
                }
            ],
        )
        self.assertEqual(result["decision"], "CHANGES_REQUIRED")
        self.assertEqual(result["state"], "REVIEWING")
        self.assertEqual(result["findings"], ["F-1"])
        self.assertEqual(result["openBlocking"], ["F-1"])
        self.assertFalse(result["accepted"])
        finding = self.store.findings(TASK)[0]
        self.assertEqual(finding["status"], "OPEN")
        self.assertEqual(finding["owner"], "pi")
        self.assertEqual(result["entry"]["role"], "independent-reviewer")
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_review_does_not_accept(self):
        gate = self.gate_for("S2")
        self.reviewing()
        with mock.patch.object(
            self.store, "accept", side_effect=AssertionError("accept called")
        ) as spy:
            result = gate.review(TASK, "rev", note="clean review")
        self.assertEqual(spy.call_count, 0)
        self.assertEqual(result["decision"], "APPROVED")
        self.assertEqual(result["state"], "REVIEWING")
        self.assertFalse(result["accepted"])
        task = self.store.get(TASK)
        self.assertEqual(task.state, "REVIEWING")
        self.assertIsNone(task.accepted_by)
        self.assertEqual(result["entry"]["task"], TASK)
        self.assertEqual(result["entry"]["attempt"], task.attempt)
        self.assertEqual(result["entry"]["build"], task.build)
        self.assertEqual(result["entry"]["decision"], "APPROVED")
        self.assertEqual(result["entry"]["findings"], [])

    def test_review_requires_the_independent_reviewer(self):
        gate = self.gate_for("S2")
        self.reviewing()
        for actor in ("pi", "qa", "lead", "sup"):
            with self.subTest(actor=actor):
                with self.assertRaises(roles.RoleDenied):
                    gate.review(TASK, actor)
        self.assertEqual(gate.review(TASK, "rev")["decision"], "APPROVED")

    def test_s1_qa_reviews(self):
        gate = self.gate_for("S1")
        self.reviewing()
        with self.assertRaises(roles.RoleDenied):
            gate.review(TASK, "pi")
        self.assertEqual(gate.review(TASK, "qa")["role"], "qa")

    def test_review_requires_reviewing_state(self):
        gate = self.gate_for("S2")
        self.working()
        with self.assertRaises(Conflict):
            gate.review(TASK, "rev")

    def test_review_rejects_invalid_findings_before_writing(self):
        gate = self.gate_for("S2")
        self.reviewing()
        cases = (
            "not-a-list",
            [{"id": "F-1", "verdict": "bad", "evidence": "proofs/finding.txt"}],
            [{"id": "F-1", "verdict": "blocker", "evidence": "/tmp/x"}],
            [{"id": "F-1", "verdict": "blocker", "evidence": "../x"}],
            [{"id": "F-1", "verdict": "blocker"}],
            [
                {"id": "F-1", "verdict": "nit", "evidence": "proofs/finding.txt"},
                {"id": "F-1", "verdict": "nit", "evidence": "proofs/finding.txt"},
            ],
            [
                {
                    "id": "F-1",
                    "verdict": "issue",
                    "evidence": "proofs/finding.txt",
                    "owner": "bad\nowner",
                }
            ],
        )
        for findings in cases:
            with self.subTest(findings=findings):
                with self.assertRaises((InvalidInput, Conflict)):
                    gate.review(TASK, "rev", findings)
        self.assertEqual(self.store.findings(TASK), [])
        self.assertEqual(self.ledger.entries(), [])

    def test_review_rejects_an_existing_finding(self):
        gate = self.gate_for("S2")
        self.reviewing()
        self.store.record_finding(
            TASK,
            "F-1",
            verdict="nit",
            evidence="proofs/finding.txt",
            expected_revision=self.store.get(TASK).revision,
            actor="rev",
        )
        with self.assertRaises(Conflict):
            gate.review(
                TASK,
                "rev",
                [
                    {
                        "id": "F-1",
                        "verdict": "nit",
                        "evidence": "proofs/finding.txt",
                    }
                ],
            )

    def test_review_is_incomplete_with_missing_checks(self):
        gate = self.gate_for("S2")
        self.reviewing(recorded=("ack",))
        result = gate.review(TASK, "rev")
        self.assertEqual(result["decision"], "INCOMPLETE")
        self.assertEqual(result["missing"], ["tests"])
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")

    def test_review_requires_current_evidence_files(self):
        gate = self.gate_for("S2")
        self.reviewing()
        (self.project / "proofs" / "tests.txt").unlink()
        result = gate.review(TASK, "rev")
        self.assertEqual(result["decision"], "CHANGES_REQUIRED")
        self.assertEqual(result["evidenceMissing"], ["tests"])
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")

    def test_review_corrupt_ledger_writes_no_findings(self):
        gate = self.gate_for("S2")
        self.reviewing()
        self.ledger.path.write_text("{not json}\n", encoding="utf-8")
        with self.assertRaises(roles.LedgerError):
            gate.review(
                TASK,
                "rev",
                [
                    {
                        "id": "F-1",
                        "verdict": "blocker",
                        "evidence": "proofs/finding.txt",
                    }
                ],
            )
        self.assertEqual(self.store.findings(TASK), [])

    def test_review_independence_uses_store_authorship(self):
        self.ready()
        current = self.store.get(TASK)
        current = self.store.claim(
            TASK, "rev", expected_revision=current.revision
        )
        current = self.store.set_build(
            TASK, BUILD, expected_revision=current.revision, actor="rev"
        )
        current = self.store.start_verification(
            TASK, expected_revision=current.revision, actor="rev"
        )
        for name in ("ack", "tests"):
            current = self.store.record_check(
                TASK,
                name,
                verdict="pass",
                evidence=f"proofs/{name}.txt",
                expected_revision=current.revision,
                actor="rev",
                build=BUILD,
            )
        self.store.submit_review(
            TASK, expected_revision=current.revision, actor="rev"
        )
        gate = self.gate_for("S2")
        with self.assertRaises(roles.RoleDenied) as ctx:
            gate.review(TASK, "rev")
        self.assertIn("no self-approval", str(ctx.exception))

    def test_later_changes_required_review_blocks_acceptance(self):
        gate = self.gate_for("S2")
        self.reviewing()
        self.assertEqual(gate.review(TASK, "rev")["decision"], "APPROVED")
        result = gate.review(
            TASK,
            "rev",
            [
                {
                    "id": "F-2",
                    "verdict": "blocker",
                    "evidence": "proofs/finding.txt",
                }
            ],
        )
        self.assertEqual(result["decision"], "CHANGES_REQUIRED")
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")


class ApprovalAcceptTest(RolesCase):
    def test_s2_acceptance_is_explicit(self):
        gate = self.gate_for("S2")
        self.reviewing()
        gate.review(TASK, "rev")
        before = self.store.get(TASK)
        self.assertEqual(before.state, "REVIEWING")
        self.assertIsNone(before.accepted_by)
        accepted = gate.accept(TASK, "rev", note="independent review clean")
        self.assertEqual(accepted.state, "ACCEPTED")
        self.assertEqual(accepted.accepted_by, "rev")
        self.assertEqual(self.store.history(TASK)[-1]["kind"], "ACCEPTED")

    def test_acceptance_requires_a_current_review(self):
        gate = self.gate_for("S2")
        self.reviewing()
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_acceptance_role_is_the_reviewer(self):
        gate = self.gate_for("S2")
        self.reviewing()
        gate.review(TASK, "rev")
        for actor in ("pi", "qa", "lead", "sup"):
            with self.subTest(actor=actor):
                with self.assertRaises(roles.RoleDenied):
                    gate.accept(TASK, actor)
        self.assertEqual(gate.accept(TASK, "rev").state, "ACCEPTED")

    def test_s3_requires_every_affected_owner(self):
        gate = self.gate_for("S3")
        self.reviewing()
        gate.review(TASK, "rev")
        with self.assertRaises(roles.RoleDenied) as ctx:
            gate.accept(TASK, "rev")
        self.assertIn("own-1", str(ctx.exception))
        self.approve(gate, "own-1", "affected-owner")
        with self.assertRaises(roles.RoleDenied) as ctx:
            gate.accept(TASK, "rev")
        self.assertIn("own-2", str(ctx.exception))
        self.approve(gate, "own-2", "affected-owner")
        self.assertEqual(gate.accept(TASK, "rev").state, "ACCEPTED")

    def test_approval_role_and_state_validation(self):
        gate = self.gate_for("S3")
        self.reviewing()
        with self.assertRaises(roles.RoleDenied):
            gate.approve(
                TASK, "rev", role="affected-owner",
                evidence="proofs/approval.txt",
            )
        with self.assertRaises(roles.RoleDenied):
            gate.approve(
                TASK, "own-1", role="human",
                evidence="proofs/approval.txt",
                rollback="proofs/rollback.txt",
            )
        with self.assertRaises(InvalidInput):
            gate.approve(
                TASK, "own-1", role="reviewer",
                evidence="proofs/approval.txt",
            )
        self.ready("TASK-2")
        with self.assertRaises(Conflict):
            gate.approve(
                "TASK-2", "own-1", role="affected-owner",
                evidence="proofs/approval.txt",
            )
        self.working("TASK-3")
        approved = gate.approve(
            "TASK-3", "own-1", role="affected-owner",
            evidence="proofs/approval.txt",
        )
        self.assertEqual(approved["role"], "affected-owner")

    def test_approval_duplicate_and_paths(self):
        gate = self.gate_for("S3")
        self.reviewing()
        self.approve(gate, "own-1", "affected-owner")
        with self.assertRaises(Conflict):
            self.approve(gate, "own-1", "affected-owner")
        for evidence in ("/tmp/x", "../x", "proofs\\x"):
            with self.subTest(evidence=evidence):
                with self.assertRaises(InvalidInput):
                    gate.approve(
                        TASK, "own-2", role="affected-owner", evidence=evidence
                    )
        self.assertEqual(len(self.ledger.entries()), 1)

    def test_approval_evidence_must_exist(self):
        gate = self.gate_for("S3")
        self.reviewing()
        (self.project / "proofs" / "approval.txt").unlink()
        with self.assertRaises(GateFailure):
            self.approve(gate, "own-1", "affected-owner")
        self.assertEqual(self.ledger.entries(), [])

    def test_approvals_are_stale_after_handoff(self):
        gate = self.gate_for("S3", implementers=("pi", "pi-2"))
        self.reviewing()
        gate.review(TASK, "rev")
        self.approve(gate, "own-1", "affected-owner")
        self.approve(gate, "own-2", "affected-owner")
        before = gate.status(TASK)
        gate.handoff(TASK, "pi", "pi-2", reason="ownership move")
        after = gate.status(TASK)
        self.assertEqual(after["attempt"], before["attempt"] + 1)
        self.assertEqual(after["approvals"], [])
        with self.assertRaises(Conflict):
            gate.accept(TASK, "rev")

    def test_s4_requires_human_approval_and_rollback(self):
        gate = self.gate_for("S4")
        self.reviewing()
        gate.review(TASK, "rev")
        self.approve(gate, "own-1", "affected-owner")
        self.approve(gate, "own-2", "affected-owner")
        with self.assertRaises(roles.RoleDenied) as ctx:
            gate.accept(TASK, "rev")
        self.assertIn("human", str(ctx.exception))
        with self.assertRaises(InvalidInput):
            gate.approve(
                TASK,
                "human",
                role="human",
                evidence="proofs/approval.txt",
            )
        human = self.approve(gate, "human", "human")
        self.assertEqual(human["rollback"], "proofs/rollback.txt")
        self.assertEqual(gate.accept(TASK, "rev").state, "ACCEPTED")
        status = gate.status(TASK)
        self.assertEqual(
            [entry["role"] for entry in status["approvals"]],
            ["affected-owner", "affected-owner", "human"],
        )

    def test_acceptance_restats_current_evidence(self):
        gate = self.gate_for("S2")
        self.reviewing()
        gate.review(TASK, "rev")
        (self.project / "proofs" / "ack.txt").unlink()
        with self.assertRaises(integration.ProofRejected):
            gate.accept(TASK, "rev")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_acceptance_restats_approval_evidence(self):
        gate = self.gate_for("S3")
        self.reviewing()
        gate.review(TASK, "rev")
        self.approve(gate, "own-1", "affected-owner")
        self.approve(gate, "own-2", "affected-owner")
        (self.project / "proofs" / "approval.txt").unlink()
        with self.assertRaises(GateFailure):
            gate.accept(TASK, "rev")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_acceptance_project_must_match_evidence_root(self):
        gate = self.gate_for("S2")
        self.reviewing()
        gate.review(TASK, "rev")
        other = self.root / "other-project"
        other.mkdir()
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev", project=other, allowed_projects=(other,))
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_store_gate_still_blocks_open_findings(self):
        gate = self.gate_for("S2")
        self.reviewing()
        gate.review(TASK, "rev")
        self.store.record_finding(
            TASK,
            "F-9",
            verdict="blocker",
            evidence="proofs/finding.txt",
            expected_revision=self.store.get(TASK).revision,
            actor="rev",
        )
        with self.assertRaises(GateFailure):
            gate.accept(TASK, "rev")
        self.assertEqual(self.store.get(TASK).state, "REVIEWING")

    def test_s1_qa_accepts(self):
        gate = self.gate_for("S1")
        self.reviewing()
        gate.review(TASK, "qa")
        self.assertEqual(gate.accept(TASK, "qa").state, "ACCEPTED")

    def test_s0_acceptance_denied(self):
        gate = self.gate_for("S0")
        self.ready()
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "sup")

    def test_acceptance_requires_an_evidence_root(self):
        bare = Store(self.root / "bare.sqlite3")
        self.addCleanup(bare.close)
        created = bare.create_task(
            "BARE-1",
            project="tiroot-workflow",
            goal="No evidence root",
            scope="bare",
            checks=("ack",),
        )
        created = bare.plan(
            "BARE-1", expected_revision=created.revision, actor="lead"
        )
        created = bare.mark_ready(
            "BARE-1", expected_revision=created.revision, actor="lead"
        )
        created = bare.claim(
            "BARE-1", "pi", expected_revision=created.revision
        )
        created = bare.set_build(
            "BARE-1", BUILD, expected_revision=created.revision, actor="pi"
        )
        created = bare.start_verification(
            "BARE-1", expected_revision=created.revision, actor="pi"
        )
        created = bare.record_check(
            "BARE-1",
            "ack",
            verdict="pass",
            evidence="proofs/ack.txt",
            expected_revision=created.revision,
            actor="pi",
            build=BUILD,
        )
        bare.submit_review(
            "BARE-1", expected_revision=created.revision, actor="pi"
        )
        gate = roles.RoleGate(
            bare, self.cast("S2"), roles.RoleLedger(self.root / "bare.jsonl")
        )
        gate.review("BARE-1", "rev")
        with self.assertRaises(roles.RoleDenied) as ctx:
            gate.accept("BARE-1", "rev")
        self.assertIn("evidence root", str(ctx.exception))


class LedgerTest(RolesCase):
    def review_entry(self, **overrides):
        data = {
            "v": 1,
            "kind": "review",
            "at": AT,
            "task": TASK,
            "level": "S2",
            "attempt": 1,
            "build": BUILD,
            "actor": "rev",
            "role": "independent-reviewer",
            "decision": "APPROVED",
            "findings": [],
            "note": None,
        }
        data.update(overrides)
        return data

    def human_approval(self, **overrides):
        data = {
            "v": 1,
            "kind": "approval",
            "at": AT,
            "task": TASK,
            "level": "S4",
            "attempt": 1,
            "build": BUILD,
            "actor": "human",
            "role": "human",
            "evidence": "proofs/approval.txt",
            "rollback": "proofs/rollback.txt",
            "note": None,
        }
        data.update(overrides)
        return data

    def test_missing_ledger_is_empty(self):
        ledger = roles.RoleLedger(self.root / "new.jsonl")
        self.assertEqual(ledger.entries(), [])

    def test_append_and_read_roundtrip(self):
        entry = self.ledger.append(self.review_entry())
        self.assertEqual(entry["decision"], "APPROVED")
        entries = self.ledger.entries()
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["role"], "independent-reviewer")
        self.assertEqual(entries[0]["task"], TASK)

    def test_append_is_append_only(self):
        self.ledger.append(self.review_entry())
        first = self.ledger.path.read_text(encoding="utf-8")
        challenge = {
            "v": 1,
            "kind": "challenge",
            "at": AT,
            "task": TASK,
            "level": "S2",
            "attempt": 1,
            "build": None,
            "actor": "pi",
            "role": "implementer",
            "challenge_id": "challenge-1",
            "premise": "A premise",
            "repro": "A repro",
            "impact": "An impact",
            "alternative": "An alternative",
            "prior_state": "VERIFYING",
            "note": None,
        }
        self.ledger.append(challenge)
        text = self.ledger.path.read_text(encoding="utf-8")
        self.assertTrue(text.startswith(first))
        self.assertEqual(len(self.ledger.entries()), 2)

    def test_malformed_ledger_fails_closed(self):
        self.ledger.path.write_text("{bad json}\n", encoding="utf-8")
        with self.assertRaises(roles.LedgerError):
            self.ledger.entries()
        gate = self.gate_for("S2")
        self.working()
        with self.assertRaises(roles.LedgerError):
            gate.status(TASK)

    def test_unknown_version_and_kind_fail_closed(self):
        for payload in (
            {"v": 2, "kind": "review"},
            {"v": 1, "kind": "deploy"},
        ):
            with self.subTest(payload=payload):
                self.ledger.path.write_text(
                    json.dumps(payload) + "\n", encoding="utf-8"
                )
                with self.assertRaises(roles.LedgerError):
                    self.ledger.entries()

    def test_symlink_ledger_rejected(self):
        target = self.root / "target.jsonl"
        target.write_text("", encoding="utf-8")
        link = self.root / "link.jsonl"
        os.symlink(target, link)
        ledger = roles.RoleLedger(link)
        with self.assertRaises(roles.LedgerError):
            ledger.entries()
        with self.assertRaises(roles.LedgerError):
            ledger.append(self.review_entry())
        broken = self.root / "broken.jsonl"
        os.symlink(self.root / "missing.jsonl", broken)
        with self.assertRaises(roles.LedgerError):
            roles.RoleLedger(broken).entries()

    def test_entry_validation(self):
        cases = (
            self.review_entry(role="qa"),
            self.review_entry(build=None),
            self.review_entry(finding="x"),
            self.review_entry(findings=["F-1", "F-1"]),
            self.review_entry(level="S1"),
            self.review_entry(evidence="/tmp/x"),
            self.human_approval(rollback=None),
            self.human_approval(level="S3"),
            self.human_approval(evidence="../x"),
            self.human_approval(actor=None),
            self.review_entry(at=None),
        )
        for entry in cases:
            with self.subTest(entry=entry):
                with self.assertRaises(roles.LedgerError):
                    self.ledger.append(entry)

    def test_ledger_path_validation(self):
        for bad in ("", 3, None):
            with self.subTest(bad=bad):
                with self.assertRaises(InvalidInput):
                    roles.RoleLedger(bad)

    def test_status_scopes_entries_to_current_epoch(self):
        gate = self.gate_for("S3")
        self.reviewing()
        gate.review(TASK, "rev")
        self.approve(gate, "own-1", "affected-owner")
        current = gate.status(TASK)
        self.assertEqual(len(current["reviews"]), 1)
        self.assertEqual(len(current["approvals"]), 1)
        old_build = gate.status(TASK)["build"]
        # A hand-edited entry for another task/attempt must not satisfy this one.
        foreign = {
            "v": 1,
            "kind": "approval",
            "at": AT,
            "task": "TASK-2",
            "level": "S3",
            "attempt": 1,
            "build": old_build,
            "actor": "own-2",
            "role": "affected-owner",
            "evidence": "proofs/approval.txt",
            "rollback": None,
            "note": None,
        }
        self.ledger.append(foreign)
        self.assertEqual(len(gate.status(TASK)["approvals"]), 1)
        with self.assertRaises(roles.RoleDenied):
            gate.accept(TASK, "rev")


class StaticSafetyTest(RolesCase):
    def module_source(self):
        return Path(roles.__file__).read_text(encoding="utf-8")

    def test_imports_are_stdlib_and_local(self):
        tree = ast.parse(self.module_source())
        allowed = {
            "json",
            "os",
            "re",
            "uuid",
            "dataclasses",
            "datetime",
            "pathlib",
            ".integration",
            ".policy",
            ".store",
        }
        modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                prefix = "." * node.level
                if node.module:
                    modules.add(prefix + node.module)
                else:
                    for alias in node.names:
                        modules.add(prefix + alias.name)
        self.assertTrue(modules <= allowed, sorted(modules - allowed))
        for forbidden in (
            "subprocess",
            "socket",
            "urllib",
            "requests",
            "t3",
            "slp.t3",
        ):
            self.assertNotIn(forbidden, modules)

    def test_no_dispatch_shell_or_network_calls(self):
        tree = ast.parse(self.module_source())
        forbidden_attrs = {
            "system",
            "popen",
            "check_output",
            "Popen",
            "run_t3",
            "start",
            "send",
            "settle",
        }
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Attribute):
                self.assertNotIn(node.func.attr, forbidden_attrs)
            if isinstance(node.func, ast.Name):
                self.assertNotIn(node.func.id, {"eval", "exec", "__import__"})

    def test_only_accept_calls_store_accept(self):
        tree = ast.parse(self.module_source())
        accept_calls = []
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "accept"
            ):
                accept_calls.append(node)
        self.assertEqual(len(accept_calls), 1)
        owners = []
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and any(
                child is accept_calls[0] for child in ast.walk(node)
            ):
                owners.append(node.name)
        self.assertEqual(owners, ["accept"])

    def test_no_release_or_live_transition(self):
        tree = ast.parse(self.module_source())
        forbidden = {
            "release",
            "finish_local",
            "mark_live_verified",
            "finish_release",
        }
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr in forbidden
            ):
                self.fail(f"forbidden call: {node.func.attr}")

    def test_challenge_review_and_handoff_do_not_accept(self):
        gate = self.gate_for("S2", implementers=("pi", "pi-2"))
        self.working()
        with mock.patch.object(self.store, "accept") as spy:
            gate.challenge(
                TASK,
                "pi",
                premise="A premise",
                repro="A repro",
                impact="An impact",
                alternative="An alternative",
            )
            self.reviewing("TASK-2")
            gate.review("TASK-2", "rev")
            gate.handoff(TASK, "pi", "pi-2", reason="ownership move")
        self.assertEqual(spy.call_count, 0)


if __name__ == "__main__":
    unittest.main()
