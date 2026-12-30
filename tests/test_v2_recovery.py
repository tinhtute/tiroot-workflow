#!/usr/bin/env python3
"""Tests for slp/recovery.py: fake-clock stall detection and bounded retries.

Stdlib only. No dispatch, no T3 call, no cron/profile change, no write to the
repository state: the handoff tests use a temporary SQLite store, and every
decision is taken with an explicit fake clock. No test reads the wall clock.
"""

import ast
import dataclasses
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp import recovery
from slp.recovery import (
    ESCALATE_DUPLICATE,
    ESCALATE_EXHAUSTED,
    ESCALATE_PERMANENT,
    ESCALATE_SENSITIVE,
    ESCALATE_STALLED,
    ESCALATE_STALL_UNOBSERVED,
    ESCALATE_STOPPED,
    ESCALATE_UNCONFIRMED,
    ESCALATE_UNKNOWN_LAUNCH,
    ESCALATE_WAITING,
    HANDOFF_COMPLETED,
    IDLE_NOT_LAUNCHED,
    IDLE_TASK_HOLD,
    IDLE_TASK_TERMINAL,
    RETRY_TRANSIENT,
    WAIT_BACKOFF,
    WAIT_PROGRESSING,
    Decision,
    DuplicateRetry,
    Failure,
    FakeClock,
    InvalidLedger,
    InvalidObservation,
    InvalidPolicy,
    InvalidRecovery,
    Ledger,
    Observation,
    Policy,
    RetryPlan,
)
from slp.store import Store

T0 = datetime(2024, 5, 1, 12, 0, 0, tzinfo=timezone.utc)
MODULE = Path(__file__).resolve().parents[1] / "slp" / "recovery.py"
STALL = 1200


def at(seconds):
    return T0 + timedelta(seconds=seconds)


def observation(**overrides):
    values = dict(
        task_id="T",
        project="demo",
        scope="core",
        state="IMPLEMENTING",
        revision=3,
        attempt=1,
        thread_id="thread-1",
        latest_run_id="run-1",
        build="b1",
        launch_state="confirmed",
        thread_status="running",
        last_progress_at=T0,
    )
    values.update(overrides)
    return Observation(**values)


def transient(run_id="run-1", code="runner_error"):
    return Failure(code=code, kind="transient", confirmed=True, run_id=run_id)


def failed_observation(run_id="run-1", **overrides):
    values = dict(
        latest_run_id=run_id,
        thread_status="failed",
        failure=transient(run_id),
        last_progress_at=T0,
    )
    values.update(overrides)
    return observation(**values)


def ledger(retries_used=0, **overrides):
    runs = tuple(f"run-{index}" for index in range(1, retries_used + 1))
    values = dict(
        task_id="T",
        project="demo",
        revision=3,
        attempt=1,
        retries_used=retries_used,
        retried_runs=runs,
        last_retry_at=T0 if retries_used else None,
        last_action=None,
        last_reason=None,
        last_decided_at=None,
    )
    values.update(overrides)
    return Ledger(**values)


class FakeClockTests(unittest.TestCase):
    def test_default_start_and_now(self):
        clock = FakeClock()
        self.assertEqual(clock.now(), datetime(2024, 1, 1, tzinfo=timezone.utc))
        self.assertEqual(clock.elapsed, 0)

    def test_advance_moves_forward_and_returns_now(self):
        clock = FakeClock(T0)
        self.assertEqual(clock.advance(90), at(90))
        self.assertEqual(clock.now(), at(90))
        self.assertEqual(clock.elapsed, 90)

    def test_advance_rejects_negative_bool_and_text(self):
        clock = FakeClock(T0)
        for value in (-1, True, "10", None):
            with self.subTest(value=value):
                with self.assertRaises(InvalidRecovery):
                    clock.advance(value)
        self.assertEqual(clock.now(), T0)

    def test_set_is_forward_only(self):
        clock = FakeClock(T0)
        clock.set(at(60))
        self.assertEqual(clock.now(), at(60))
        with self.assertRaises(InvalidRecovery):
            clock.set(at(59))

    def test_naive_start_is_rejected(self):
        with self.assertRaises(InvalidRecovery):
            FakeClock(datetime(2024, 1, 1))

    def test_instances_are_independent(self):
        first = FakeClock(T0)
        second = FakeClock(T0)
        first.advance(500)
        self.assertEqual(second.now(), T0)

    def test_aware_offset_is_normalised_to_utc(self):
        offset = timezone(timedelta(hours=2))
        clock = FakeClock(datetime(2024, 5, 1, 14, 0, tzinfo=offset))
        self.assertEqual(clock.now().tzinfo, timezone.utc)
        self.assertEqual(clock.now(), T0)


class PolicyTests(unittest.TestCase):
    def test_defaults_match_the_contract(self):
        policy = Policy()
        self.assertEqual(policy.stall_seconds, STALL)
        self.assertEqual(policy.max_retries, recovery.HARD_MAX_RETRIES)
        self.assertEqual([policy.backoff(1), policy.backoff(2)], [60, 240])

    def test_max_retries_is_capped_at_two(self):
        for value in (3, 10, -1, True, 1.5):
            with self.subTest(value=value):
                with self.assertRaises(InvalidPolicy):
                    Policy(max_retries=value)
        self.assertEqual(Policy(max_retries=0).max_retries, 0)

    def test_backoff_bounds_and_validation(self):
        with self.assertRaises(InvalidPolicy):
            Policy(stall_seconds=0)
        with self.assertRaises(InvalidPolicy):
            Policy(stall_seconds=True)
        with self.assertRaises(InvalidPolicy):
            Policy(backoff_base_seconds=0)
        with self.assertRaises(InvalidPolicy):
            Policy(backoff_factor=0)
        with self.assertRaises(InvalidPolicy):
            Policy(backoff_base_seconds=100, backoff_max_seconds=99)
        with self.assertRaises(InvalidPolicy):
            Policy().backoff(0)
        with self.assertRaises(InvalidPolicy):
            Policy().backoff(3)

    def test_backoff_is_capped(self):
        policy = Policy(backoff_base_seconds=1000, backoff_factor=10, backoff_max_seconds=3600)
        self.assertEqual(policy.backoff(1), 1000)
        self.assertEqual(policy.backoff(2), 3600)

    def test_frozen(self):
        policy = Policy()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            policy.max_retries = 2  # type: ignore[misc]


class ObservationValidationTests(unittest.TestCase):
    def test_identity_is_the_v1_tuple_in_order(self):
        item = observation()
        self.assertEqual(item.identity(), ("demo", "T", 3, 1, "thread-1", "run-1", "b1"))
        self.assertEqual(recovery.identity(item), item.identity())

    def test_unknown_state_and_launch_are_rejected(self):
        for field_name, value, error in (
            ("state", "RUNNING", InvalidRecovery),
            ("state", "", InvalidRecovery),
            ("launch_state", "started", InvalidRecovery),
            ("thread_status", "done", InvalidRecovery),
        ):
            with self.subTest(field=field_name, value=value):
                with self.assertRaises(error):
                    observation(**{field_name: value})

    def test_numbers_must_be_positive_integers(self):
        for field_name in ("revision", "attempt"):
            for value in (0, -1, True, "1", 1.0):
                with self.subTest(field=field_name, value=value):
                    with self.assertRaises(InvalidRecovery):
                        observation(**{field_name: value})

    def test_text_fields_are_bounded(self):
        for field_name, value in (
            ("task_id", ""),
            ("project", "   "),
            ("scope", "bad\x00scope"),
            ("build", "\x07"),
        ):
            with self.subTest(field=field_name):
                with self.assertRaises(InvalidRecovery):
                    observation(**{field_name: value})

    def test_confirmed_requires_status_thread_and_run(self):
        base = dict(
            task_id="T", project="demo", scope="core", state="IMPLEMENTING",
            revision=3, attempt=1, thread_id="thread-1", latest_run_id="run-1",
            build="b1", launch_state="confirmed", thread_status="running",
            last_progress_at=T0,
        )
        for missing in ("thread_status", "thread_id", "latest_run_id"):
            values = dict(base)
            values.pop(missing)
            with self.subTest(missing=missing):
                with self.assertRaises(InvalidObservation):
                    Observation(**values)

    def test_non_confirmed_forbids_thread_status(self):
        for launch_state in ("absent", "pending", "unknown"):
            with self.subTest(launch_state=launch_state):
                with self.assertRaises(InvalidObservation):
                    observation(
                        launch_state=launch_state,
                        thread_status="running",
                        last_progress_at=None,
                    )

    def test_absent_forbids_thread_and_progress(self):
        with self.assertRaises(InvalidObservation):
            observation(launch_state="absent", thread_status=None)
        with self.assertRaises(InvalidObservation):
            observation(
                launch_state="absent", thread_status=None, thread_id=None,
                latest_run_id=None, last_progress_at=T0,
            )

    def test_waiting_requires_an_active_status(self):
        for status in ("completed", "failed", "stopped"):
            with self.subTest(status=status):
                with self.assertRaises(InvalidObservation):
                    observation(thread_status=status, waiting_for_input=True)
        self.assertTrue(observation(waiting_for_input=True).waiting_for_input)

    def test_failure_requires_failed_status_and_matching_run(self):
        with self.assertRaises(InvalidObservation):
            observation(failure=transient())
        with self.assertRaises(InvalidObservation):
            failed_observation(latest_run_id="run-2")
        with self.assertRaises(InvalidObservation):
            failed_observation(failure="boom")
        with self.assertRaises(InvalidRecovery):
            failed_observation(failure=Failure("", "transient", True, "run-1"))
        with self.assertRaises(InvalidRecovery):
            failed_observation(failure=Failure("x", "flaky", True, "run-1"))

    def test_naive_progress_timestamp_is_rejected(self):
        with self.assertRaises(InvalidRecovery):
            observation(last_progress_at=datetime(2024, 5, 1, 12, 0, 0))

    def test_progress_timestamp_is_normalised(self):
        offset = timezone(timedelta(hours=2))
        item = observation(
            last_progress_at=datetime(2024, 5, 1, 14, 0, tzinfo=offset)
        )
        self.assertEqual(item.last_progress_at, T0)
        self.assertEqual(item.last_progress_at.tzinfo, timezone.utc)

    def test_frozen(self):
        item = observation()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            item.state = "VERIFYING"  # type: ignore[misc]

    def test_decided_at_is_normalised(self):
        offset = timezone(timedelta(hours=2))
        decision = recovery.decide(
            observation(), now=datetime(2024, 5, 1, 14, 0, tzinfo=offset)
        )
        self.assertEqual(decision.decided_at, T0)
        self.assertEqual(decision.decided_at.tzinfo, timezone.utc)

    def test_from_task_maps_a_task_dict(self):
        task = dict(
            id="T", project="demo", scope="core", state="IMPLEMENTING",
            revision=3, attempt=1, thread_id="thread-1", latest_run_id="run-1",
            build="b1",
        )
        item = Observation.from_task(
            task, thread_status="running", last_progress_at=T0,
            launch_state="confirmed",
        )
        self.assertEqual(item.identity(), observation().identity())

    def test_from_task_rejects_missing_fields(self):
        with self.assertRaises(InvalidObservation):
            Observation.from_task({"id": "T"})

    def test_from_task_accepts_a_store_task_object(self):
        class Task:
            id = "T"
            project = "demo"
            scope = "core"
            state = "IMPLEMENTING"
            revision = 3
            attempt = 1
            thread_id = "thread-1"
            latest_run_id = "run-1"
            build = "b1"

        item = Observation.from_task(
            Task(), launch_state="confirmed", thread_status="completed",
        )
        self.assertEqual(item.bucket(now=T0), "completed")


class BucketTests(unittest.TestCase):
    def test_buckets(self):
        cases = (
            (dict(launch_state="absent", thread_status=None, thread_id=None,
                  latest_run_id=None, last_progress_at=None), "not_launched"),
            (dict(thread_status="completed"), "completed"),
            (dict(waiting_for_input=True), "waiting"),
            (dict(launch_state="pending", thread_status=None), "unknown_launch"),
            (dict(launch_state="unknown", thread_status=None), "unknown_launch"),
            (dict(thread_status="failed", failure=transient(), last_progress_at=T0),
             "failed"),
            (dict(thread_status="stopped"), "stopped"),
            (dict(last_progress_at=None), "unknown_progress"),
            (dict(last_progress_at=T0), "running"),
            (dict(last_progress_at=at(-STALL)), "stalled"),
            (dict(thread_status="queued"), "running"),
            (dict(thread_status="starting"), "running"),
        )
        for overrides, expected in cases:
            with self.subTest(expected=expected, overrides=overrides):
                self.assertEqual(observation(**overrides).bucket(now=T0), expected)

    def test_stall_threshold_is_inclusive(self):
        self.assertEqual(
            observation(last_progress_at=at(-STALL + 1)).bucket(now=T0), "running"
        )
        self.assertEqual(
            observation(last_progress_at=at(-STALL)).bucket(now=T0), "stalled"
        )
        self.assertEqual(
            recovery.decide(
                observation(last_progress_at=at(-STALL)), now=T0
            ).reason,
            ESCALATE_STALLED,
        )

    def test_stall_age(self):
        item = observation(last_progress_at=at(-30))
        self.assertEqual(item.stall_age(now=T0), 30)
        self.assertIsNone(observation(last_progress_at=None).stall_age(now=T0))
        with self.assertRaises(InvalidRecovery):
            observation(thread_status="completed").stall_age(now=T0)
        with self.assertRaises(InvalidObservation):
            observation(last_progress_at=at(5)).stall_age(now=T0)

    def test_custom_policy_threshold_changes_the_bucket(self):
        item = observation(last_progress_at=at(-100))
        self.assertEqual(item.bucket(now=T0), "running")
        self.assertEqual(item.bucket(Policy(stall_seconds=60), now=T0), "stalled")


class IdleAndEscalationTests(unittest.TestCase):
    def test_terminal_states_are_idle_even_with_a_bad_run(self):
        for state in ("DONE", "SUPERSEDED", "ROLLED_BACK"):
            with self.subTest(state=state):
                item = observation(
                    state=state, thread_status="failed", failure=transient(),
                )
                decision = recovery.decide(item, now=T0)
                self.assertEqual(decision.action, "idle")
                self.assertEqual(decision.reason, IDLE_TASK_TERMINAL)
                self.assertIsNone(decision.retry)

    def test_hold_states_are_idle(self):
        for state in sorted(recovery.HOLD_STATES):
            with self.subTest(state=state):
                decision = recovery.decide(observation(state=state), now=T0)
                self.assertEqual(decision.action, "idle")
                self.assertEqual(decision.reason, IDLE_TASK_HOLD)

    def test_unlaunched_task_is_idle(self):
        item = observation(
            state="READY", launch_state="absent", thread_status=None,
            thread_id=None, latest_run_id=None, last_progress_at=None,
        )
        decision = recovery.decide(item, now=T0)
        self.assertEqual((decision.action, decision.reason),
                         ("idle", IDLE_NOT_LAUNCHED))

    def test_implementing_without_a_run_is_not_assumed_healthy(self):
        for state in ("IMPLEMENTING", "VERIFYING"):
            with self.subTest(state=state):
                item = observation(
                    state=state, launch_state="absent", thread_status=None,
                    thread_id=None, latest_run_id=None, last_progress_at=None,
                )
                decision = recovery.decide(item, now=T0)
                self.assertEqual(decision.action, "escalate")
                self.assertEqual(decision.reason, ESCALATE_UNKNOWN_LAUNCH)
                self.assertIsNone(decision.retry)

    def test_completed_hands_off_but_never_accepts(self):
        decision = recovery.decide(
            observation(thread_status="completed"), now=T0
        )
        self.assertEqual(decision.action, "handoff")
        self.assertEqual(decision.reason, HANDOFF_COMPLETED)
        self.assertIsNone(decision.retry)
        self.assertNotIn("DONE", decision.action.upper())
        self.assertNotIn("ACCEPT", decision.action.upper())

    def test_waiting_for_input_escalates(self):
        for status in ("queued", "starting", "running"):
            with self.subTest(status=status):
                decision = recovery.decide(
                    observation(thread_status=status, waiting_for_input=True),
                    now=T0,
                )
                self.assertEqual(decision.action, "escalate")
                self.assertEqual(decision.reason, ESCALATE_WAITING)
                self.assertIsNone(decision.retry)

    def test_unknown_launch_escalates(self):
        for launch_state in ("pending", "unknown"):
            with self.subTest(launch_state=launch_state):
                decision = recovery.decide(
                    observation(launch_state=launch_state, thread_status=None),
                    now=T0,
                )
                self.assertEqual(decision.action, "escalate")
                self.assertEqual(decision.reason, ESCALATE_UNKNOWN_LAUNCH)
                self.assertIsNone(decision.retry)

    def test_stopped_run_escalates(self):
        decision = recovery.decide(observation(thread_status="stopped"), now=T0)
        self.assertEqual(decision.action, "escalate")
        self.assertEqual(decision.reason, ESCALATE_STOPPED)
        self.assertIsNone(decision.retry)

    def test_active_run_without_progress_escalates(self):
        decision = recovery.decide(observation(last_progress_at=None), now=T0)
        self.assertEqual(decision.action, "escalate")
        self.assertEqual(decision.reason, ESCALATE_STALL_UNOBSERVED)
        self.assertIsNone(decision.retry)

    def test_fresh_running_waits(self):
        decision = recovery.decide(observation(last_progress_at=at(-59)), now=T0)
        self.assertEqual(decision.action, "wait")
        self.assertEqual(decision.reason, WAIT_PROGRESSING)
        self.assertEqual(decision.stall_seconds, 59)
        self.assertIsNone(decision.retry)

    def test_stalled_running_escalates_not_duplicates(self):
        decision = recovery.decide(observation(last_progress_at=at(-STALL)), now=T0)
        self.assertEqual(decision.action, "escalate")
        self.assertEqual(decision.reason, ESCALATE_STALLED)
        self.assertEqual(decision.trigger, "stall")
        self.assertIsNone(decision.retry)
        self.assertIsNone(decision.eligible_at)

    def test_sensitive_stall_and_missing_progress_escalate(self):
        stalled = recovery.decide(
            observation(sensitive=True, last_progress_at=at(-STALL)), now=T0
        )
        self.assertEqual((stalled.action, stalled.reason),
                         ("escalate", ESCALATE_SENSITIVE))
        self.assertTrue(stalled.sensitive)
        unobserved = recovery.decide(
            observation(sensitive=True, last_progress_at=None), now=T0
        )
        self.assertEqual((unobserved.action, unobserved.reason),
                         ("escalate", ESCALATE_SENSITIVE))
        self.assertTrue(unobserved.sensitive)

    def test_sensitive_failure_escalates(self):
        decision = recovery.decide(
            failed_observation(sensitive=True), now=T0
        )
        self.assertEqual((decision.action, decision.reason),
                         ("escalate", ESCALATE_SENSITIVE))
        self.assertIsNone(decision.retry)


class FailureDecisionTests(unittest.TestCase):
    def test_confirmed_transient_failure_retries_once(self):
        decision = recovery.decide(failed_observation(), now=T0)
        self.assertEqual(decision.action, "retry")
        self.assertEqual(decision.reason, RETRY_TRANSIENT)
        self.assertEqual(decision.trigger, "failure")
        self.assertEqual(decision.eligible_at, at(60))
        self.assertEqual(decision.retry.retry_index, 1)
        self.assertEqual(decision.retry.delay_seconds, 60)
        self.assertEqual(decision.retry.failed_run_id, "run-1")
        self.assertEqual(decision.retry.failed_thread_id, "thread-1")
        self.assertEqual(decision.retry.base_identity, decision.identity)
        self.assertFalse(decision.retry_allowed(at(59)))
        self.assertTrue(decision.retry_allowed(at(60)))

    def test_permanent_failure_never_retries(self):
        decision = recovery.decide(
            failed_observation(
                failure=Failure("bad_request", "permanent", True, "run-1")
            ),
            now=T0,
        )
        self.assertEqual(decision.action, "escalate")
        self.assertEqual(decision.reason, ESCALATE_PERMANENT)
        self.assertIsNone(decision.retry)

    def test_unconfirmed_failure_never_retries(self):
        for failure in (
            Failure("timeout", "transient", False, "run-1"),
            None,
        ):
            with self.subTest(failure=failure):
                decision = recovery.decide(
                    failed_observation(failure=failure), now=T0
                )
                self.assertEqual(decision.action, "escalate")
                self.assertEqual(decision.reason, ESCALATE_UNCONFIRMED)
                self.assertIsNone(decision.retry)

    def test_sensitive_permanent_failure_keeps_the_specific_reason(self):
        decision = recovery.decide(
            failed_observation(
                sensitive=True,
                failure=Failure("denied", "permanent", True, "run-1"),
            ),
            now=T0,
        )
        self.assertEqual(decision.reason, ESCALATE_PERMANENT)
        self.assertTrue(decision.sensitive)


class LedgerTests(unittest.TestCase):
    def test_defaults(self):
        item = ledger()
        self.assertEqual(item.retries_used, 0)
        self.assertEqual(item.retried_runs, ())
        self.assertIsNone(item.backoff_until(Policy()))

    def test_inconsistent_ledgers_are_rejected(self):
        cases = (
            dict(retries_used=1, retried_runs=()),
            dict(retries_used=1, retried_runs=("r",), last_retry_at=None),
            dict(retries_used=0, retried_runs=(), last_retry_at=T0),
            dict(retries_used=3, retried_runs=("a", "b", "c"), last_retry_at=T0),
            dict(retries_used=2, retried_runs=("a", "a"), last_retry_at=T0),
            dict(last_action="retry"),
            dict(last_action="retry", last_reason="transient_failure"),
            dict(last_reason="transient_failure", last_decided_at=T0),
            dict(last_action="launch", last_reason="transient_failure",
                 last_decided_at=T0),
        )
        for values in cases:
            with self.subTest(values=values):
                with self.assertRaises(InvalidLedger):
                    ledger(**values)

    def test_after_records_a_retry_once(self):
        decision = recovery.decide(failed_observation(), now=T0)
        updated = ledger().after(decision)
        self.assertEqual(updated.retries_used, 1)
        self.assertEqual(updated.retried_runs, ("run-1",))
        self.assertEqual(updated.last_retry_at, T0)
        self.assertEqual(updated.last_action, "retry")
        self.assertEqual(updated.last_decided_at, T0)
        self.assertEqual(updated.revision, 3)
        with self.assertRaises(DuplicateRetry):
            updated.after(decision)

    def test_after_does_not_count_waits_or_escalations(self):
        for item, now in (
            (observation(), T0),
            (observation(last_progress_at=None), T0),
            (observation(thread_status="completed"), T0),
        ):
            with self.subTest(item=item):
                decision = recovery.decide(item, now=now)
                updated = ledger().after(decision)
                self.assertEqual(updated.retries_used, 0)
                self.assertIsNone(updated.last_retry_at)
                self.assertEqual(updated.last_action, decision.action)

    def test_after_rejects_foreign_or_stale_decisions(self):
        decision = recovery.decide(failed_observation(), now=T0)
        with self.assertRaises(InvalidLedger):
            ledger(task_id="OTHER").after(decision)
        with self.assertRaises(InvalidLedger):
            ledger(revision=4).after(decision)
        with self.assertRaises(InvalidLedger):
            ledger(revision=3, attempt=2).after(decision)
        with self.assertRaises(InvalidLedger):
            ledger(last_decided_at=at(5), last_action="wait",
                   last_reason="progressing").after(decision)

    def test_after_advances_revision_and_attempt(self):
        decision = recovery.decide(failed_observation(), now=T0)
        updated = ledger(revision=2, attempt=1).after(decision)
        self.assertEqual((updated.revision, updated.attempt), (3, 1))

    def test_check_rejects_stale_and_foreign_observations(self):
        with self.assertRaises(InvalidObservation):
            ledger().check(observation(project="other"))
        with self.assertRaises(InvalidObservation):
            ledger().check(observation(task_id="OTHER"))
        with self.assertRaises(InvalidObservation):
            ledger(revision=4).check(observation())
        with self.assertRaises(InvalidObservation):
            ledger(attempt=2).check(observation())
        ledger(revision=2, attempt=1).check(observation())

    def test_backoff_until(self):
        item = ledger(retries_used=1)
        self.assertEqual(item.backoff_until(Policy()), at(60))
        self.assertIsNone(item.backoff_until(Policy(max_retries=0)))

    def test_frozen(self):
        item = ledger()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            item.retries_used = 2  # type: ignore[misc]


class RetryBudgetTests(unittest.TestCase):
    def test_backoff_wait_then_duplicate_escalation(self):
        decision = recovery.decide(failed_observation(), now=T0)
        recorded = ledger().after(decision)
        during = recovery.decide(failed_observation(), now=at(10), ledger=recorded)
        self.assertEqual((during.action, during.reason), ("wait", WAIT_BACKOFF))
        self.assertEqual(during.eligible_at, at(60))
        self.assertFalse(during.retry_allowed(at(10)))
        after = recovery.decide(failed_observation(), now=at(60), ledger=recorded)
        self.assertEqual((after.action, after.reason),
                         ("escalate", ESCALATE_DUPLICATE))
        self.assertIsNone(after.retry)

    def test_second_retry_uses_the_next_backoff_step(self):
        first = recovery.decide(failed_observation(), now=T0)
        recorded = ledger().after(first)
        second_observation = failed_observation(run_id="run-2")
        second = recovery.decide(second_observation, now=at(30), ledger=recorded)
        self.assertEqual(second.action, "retry")
        self.assertEqual(second.retry.retry_index, 2)
        self.assertEqual(second.retry.delay_seconds, 240)
        self.assertEqual(second.eligible_at, at(270))
        recorded = recorded.after(second)
        self.assertEqual(recorded.retried_runs, ("run-1", "run-2"))

    def test_third_failure_exhausts_the_budget(self):
        first = recovery.decide(failed_observation(), now=T0)
        recorded = ledger().after(first)
        second = recovery.decide(
            failed_observation(run_id="run-2"), now=at(60), ledger=recorded
        )
        recorded = recorded.after(second)
        third = recovery.decide(
            failed_observation(run_id="run-3"), now=at(300), ledger=recorded
        )
        self.assertEqual(third.action, "escalate")
        self.assertEqual(third.reason, ESCALATE_EXHAUSTED)
        self.assertIsNone(third.retry)
        self.assertIn("2 of 2", " ".join(third.notes))

    def test_max_retries_zero_escalates_immediately(self):
        decision = recovery.decide(
            failed_observation(), now=T0, policy=Policy(max_retries=0)
        )
        self.assertEqual(decision.reason, ESCALATE_EXHAUSTED)

    def test_max_retries_one_allows_a_single_retry(self):
        decision = recovery.decide(
            failed_observation(), now=T0, policy=Policy(max_retries=1)
        )
        self.assertEqual(decision.action, "retry")
        recorded = ledger().after(decision)
        second = recovery.decide(
            failed_observation(run_id="run-2"), now=at(60),
            ledger=recorded, policy=Policy(max_retries=1),
        )
        self.assertEqual(second.reason, ESCALATE_EXHAUSTED)

    def test_many_failures_never_exceed_two_launches(self):
        policy = Policy()
        recorded = ledger()
        retries = []
        now = T0
        for index in range(1, 7):
            observation_item = failed_observation(run_id=f"run-{index}")
            decision = recovery.decide(observation_item, now=now, ledger=recorded)
            if decision.action == "retry":
                self.assertTrue(decision.retry_allowed(decision.eligible_at))
                retries.append(decision.retry.retry_index)
                recorded = recorded.after(decision)
            else:
                self.assertEqual(decision.reason, ESCALATE_EXHAUSTED)
            now = now + timedelta(seconds=policy.backoff_base_seconds)
        self.assertEqual(retries, [1, 2])
        self.assertEqual(recorded.retries_used, 2)
        self.assertEqual(len(set(recorded.retried_runs)), 2)

    def test_budget_survives_revision_and_attempt_bumps(self):
        first = recovery.decide(failed_observation(), now=T0)
        recorded = ledger().after(first)
        later = failed_observation(run_id="run-2", revision=5, attempt=2)
        decision = recovery.decide(later, now=at(60), ledger=recorded)
        self.assertEqual(decision.action, "retry")
        self.assertEqual(decision.retry.retry_index, 2)
        self.assertEqual(decision.retry.base_identity[2:4], (5, 2))

    def test_lowered_policy_does_not_break_the_duplicate_guard(self):
        first = recovery.decide(failed_observation(), now=T0)
        recorded = ledger().after(first)
        second = recovery.decide(
            failed_observation(run_id="run-2"), now=at(60), ledger=recorded
        )
        recorded = recorded.after(second)
        decision = recovery.decide(
            failed_observation(run_id="run-2"), now=at(300), ledger=recorded,
            policy=Policy(max_retries=1),
        )
        self.assertEqual(decision.action, "escalate")

    def test_retry_plan_rejects_impossible_values(self):
        base = observation().identity()
        cases = (
            dict(retry_index=3),
            dict(retry_index=0),
            dict(delay_seconds=-1),
            dict(failed_run_id=""),
            dict(base_identity=("demo", "T")),
            dict(failed_run_id="run-2"),
        )
        for overrides in cases:
            values = dict(
                retry_index=1, delay_seconds=60, base_identity=base,
                failed_run_id="run-1", failed_thread_id="thread-1",
            )
            values.update(overrides)
            with self.subTest(overrides=overrides):
                with self.assertRaises(InvalidRecovery):
                    RetryPlan(**values)

    def test_decision_cannot_carry_a_retry_without_action(self):
        with self.assertRaises(InvalidRecovery):
            Decision(
                action="wait", reason="progressing", identity=observation().identity(),
                decided_at=T0, bucket="running", trigger="progress",
                retry=RetryPlan(
                    1, 60, observation().identity(), "run-1", "thread-1"
                ),
            )


class PurityTests(unittest.TestCase):
    def test_same_inputs_give_equal_decisions(self):
        item = observation()
        first = recovery.decide(item, now=T0)
        second = recovery.decide(item, now=T0)
        self.assertEqual(first, second)
        self.assertEqual(first.identity, item.identity())

    def test_decide_does_not_mutate_its_inputs(self):
        item = observation()
        policy = Policy()
        record = ledger(retries_used=1)
        before = (item, policy, record, record.retried_runs)
        recovery.decide(failed_observation(), now=T0, policy=policy, ledger=record)
        self.assertEqual(before, (item, policy, record, record.retried_runs))
        self.assertEqual(record.retries_used, 1)

    def test_no_wall_clock_in_the_module(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        forbidden_calls = {"now", "utcnow", "today", "time"}
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr in forbidden_calls:
                self.fail(f"wall clock call: {node.attr}")
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id in {
                    "open", "exec", "eval", "__import__"
                }:
                    self.fail(f"forbidden call: {node.func.id}")

    def test_module_imports_only_stdlib_and_the_v1_store(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        modules = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.add(node.module.split(".")[0] or node.module)
        forbidden = {
            "subprocess", "socket", "os", "time", "requests", "urllib",
            "http", "shutil", "random", "sqlite3",
        }
        self.assertEqual(modules & forbidden, set())
        self.assertTrue(modules <= {"collections", "dataclasses", "datetime", "store"})

    def test_no_decision_accepts_or_finishes_anything(self):
        action_words = {action.upper() for action in recovery.ACTIONS}
        self.assertNotIn("DONE", action_words)
        self.assertNotIn("ACCEPT", action_words)
        self.assertNotIn("RELEASE", action_words)
        self.assertNotIn("LAUNCH", action_words)
        for state in ("DONE", "SUPERSEDED", "ROLLED_BACK"):
            decision = recovery.decide(observation(state=state), now=T0)
            self.assertEqual(decision.action, "idle")
        for state in ("ACCEPTED", "RELEASED", "LIVE_VERIFIED"):
            decision = recovery.decide(
                observation(state=state, thread_status="completed"), now=T0
            )
            self.assertNotIn(decision.action, ("retry", "escalate"))
            self.assertIsNone(decision.retry)

    def test_decide_requires_a_real_observation(self):
        with self.assertRaises(InvalidObservation):
            recovery.decide({"state": "IMPLEMENTING"}, now=T0)
        with self.assertRaises(InvalidPolicy):
            recovery.decide(observation(), now=T0, policy={"max_retries": 2})
        with self.assertRaises(InvalidLedger):
            recovery.decide(observation(), now=T0, ledger={"retries_used": 1})

    def test_now_must_be_timezone_aware(self):
        with self.assertRaises(InvalidRecovery):
            recovery.decide(observation(), now=datetime(2024, 5, 1, 12, 0, 0))
        with self.assertRaises(InvalidRecovery):
            recovery.decide(observation(), now="2024-05-01T12:00:00+00:00")

    def test_future_progress_is_refused(self):
        with self.assertRaises(InvalidObservation):
            recovery.decide(observation(last_progress_at=at(1)), now=T0)

    def test_backwards_clock_is_refused(self):
        recorded = ledger(
            last_action="wait", last_reason="progressing", last_decided_at=at(30)
        )
        with self.assertRaises(InvalidRecovery):
            recovery.decide(observation(), now=at(29), ledger=recorded)


class StoreHandoffTests(unittest.TestCase):
    """The documented dispatch handoff, exercised against a temporary store."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.store = Store(self.root / "slp.sqlite3", evidence_root=self.root)
        self.addCleanup(self.store.close)
        task = self.store.create_task(
            "RUN", project="demo", goal="recover", scope="core", checks=("unit",)
        )
        task = self.store.plan("RUN", expected_revision=task.revision, actor="lead")
        task = self.store.mark_ready(
            "RUN", expected_revision=task.revision, actor="lead"
        )
        task = self.store.claim("RUN", "writer", expected_revision=task.revision)
        self.task = self.store.set_build(
            "RUN", "b1", expected_revision=task.revision, actor="writer"
        )
        self.clock = FakeClock(T0)
        self.ledger = Ledger(task_id=self.task.id, project=self.task.project)
        self.starts = []

    def launch(self, run_id, *, thread_id=None, status="running"):
        assignment = self.store.prepare_assignment(
            self.task.id, expected_revision=self.task.revision, actor="writer"
        )
        self.task = self.store.bind_run(
            self.task.id,
            revision=assignment.revision,
            attempt=assignment.attempt,
            thread_id=thread_id or f"thread-{assignment.attempt}",
            latest_run_id=run_id,
            actor="writer",
        )
        self.starts.append((self.task.revision, self.task.attempt, run_id))
        return Observation.from_task(
            self.task,
            launch_state="confirmed",
            thread_status=status,
            last_progress_at=self.clock.now(),
        )

    def observe(self, *, run_id, status="failed", failure=None, **overrides):
        item = Observation.from_task(
            self.task,
            launch_state="confirmed",
            thread_status=status,
            last_progress_at=self.clock.now(),
            **overrides,
        )
        if failure is not None:
            item = dataclasses.replace(item, failure=failure)
        return item

    def decide(self, item):
        decision = recovery.decide(
            item, now=self.clock.now(), ledger=self.ledger
        )
        return decision

    def record(self, decision):
        self.ledger = self.ledger.after(decision)

    def test_first_launch_identity_matches_the_store(self):
        item = self.launch("run-1")
        self.assertEqual(
            item.identity(),
            (
                "demo",
                "RUN",
                self.task.revision,
                self.task.attempt,
                self.task.thread_id,
                self.task.latest_run_id,
                "b1",
            ),
        )
        decision = self.decide(item)
        self.assertEqual((decision.action, decision.reason),
                         ("wait", WAIT_PROGRESSING))
        self.record(decision)

    def test_stall_escalates_without_touching_the_store(self):
        item = self.launch("run-1")
        snapshot_before = self.store.snapshot("RUN")
        clock_before = self.clock.now()
        self.clock.advance(STALL)
        decision = self.decide(item)
        self.assertEqual((decision.action, decision.reason),
                         ("escalate", ESCALATE_STALLED))
        self.assertIsNone(decision.retry)
        snapshot_after = self.store.snapshot("RUN")
        self.assertEqual(snapshot_before["task"], snapshot_after["task"])
        self.assertEqual(
            len(snapshot_before["assignments"]),
            len(snapshot_after["assignments"]),
        )
        self.assertGreater(self.clock.now(), clock_before)

    def test_unknown_launch_and_waiting_never_start_a_run(self):
        item = self.launch("run-1")
        assignments_before = len(self.store.assignments("RUN"))
        unknown = dataclasses.replace(
            item, launch_state="unknown", thread_status=None
        )
        decision = self.decide(unknown)
        self.assertEqual(decision.reason, ESCALATE_UNKNOWN_LAUNCH)
        self.record(decision)
        waiting = dataclasses.replace(
            self.observe(run_id="run-1", status="running"),
            waiting_for_input=True,
        )
        decision = self.decide(waiting)
        self.assertEqual(decision.reason, ESCALATE_WAITING)
        self.record(decision)
        self.assertEqual(len(self.store.assignments("RUN")), assignments_before)
        self.assertEqual(self.starts, [(item.revision, item.attempt, "run-1")])

    def test_two_bounded_retries_then_escalation(self):
        self.launch("run-1")
        first_revision = self.task.revision
        self.clock.advance(30)
        failed = self.observe(run_id="run-1", failure=transient("run-1"))
        first = self.decide(failed)
        self.assertEqual((first.action, first.retry.retry_index), ("retry", 1))
        self.assertFalse(first.retry_allowed(self.clock.now()))
        self.assertTrue(first.retry_allowed(at(90)))
        self.record(first)
        after_retry = self.decide(failed)
        self.assertEqual(after_retry.reason, WAIT_BACKOFF)

        self.clock.advance(60)
        self.assertTrue(first.retry_allowed(self.clock.now()))
        fresh = self.launch("run-2")
        self.assertEqual(fresh.attempt, 2)
        self.assertEqual(fresh.revision, first_revision + 1)
        self.clock.advance(60)
        failed = self.observe(run_id="run-2", failure=transient("run-2"))
        second = self.decide(failed)
        self.assertEqual((second.action, second.retry.retry_index), ("retry", 2))
        self.assertEqual(second.retry.delay_seconds, 240)
        self.record(second)

        self.clock.advance(240)
        self.launch("run-3")
        self.clock.advance(60)
        failed = self.observe(run_id="run-3", failure=transient("run-3"))
        third = self.decide(failed)
        self.assertEqual((third.action, third.reason),
                         ("escalate", ESCALATE_EXHAUSTED))
        self.assertIsNone(third.retry)

        self.assertEqual([start[2] for start in self.starts],
                         ["run-1", "run-2", "run-3"])
        self.assertEqual(self.task.attempt, 3)
        self.assertEqual(len(self.store.assignments("RUN")), 3)
        self.assertEqual(self.ledger.retries_used, 2)

    def test_retry_requires_an_explicit_launch_step(self):
        self.launch("run-1")
        failed = self.observe(run_id="run-1", failure=transient("run-1"))
        decision = self.decide(failed)
        self.assertEqual(decision.action, "retry")
        self.record(decision)
        assignments_after_decision = len(self.store.assignments("RUN"))
        self.assertEqual(assignments_after_decision, 1)
        self.assertEqual(len(self.starts), 1)
        self.assertFalse(decision.retry_allowed(at(59)))
        self.assertTrue(decision.retry_allowed(at(60)))

    def test_sensitive_failure_escalates_without_launch(self):
        self.launch("run-1")
        failed = self.observe(
            run_id="run-1", failure=transient("run-1"), sensitive=True
        )
        assignments_before = len(self.store.assignments("RUN"))
        decision = self.decide(failed)
        self.assertEqual((decision.action, decision.reason),
                         ("escalate", ESCALATE_SENSITIVE))
        self.record(decision)
        self.assertEqual(len(self.store.assignments("RUN")), assignments_before)
        self.assertEqual(len(self.starts), 1)

    def test_failed_task_state_is_not_restarted(self):
        self.launch("run-1")
        self.task = self.store.hold(
            "RUN", "FAILED", reason="run failed", expected_revision=self.task.revision,
            actor="writer",
        )
        item = self.observe(run_id="run-1", failure=transient("run-1"))
        assignments_before = len(self.store.assignments("RUN"))
        decision = self.decide(item)
        self.assertEqual((decision.action, decision.reason),
                         ("idle", IDLE_TASK_HOLD))
        self.record(decision)
        self.assertEqual(len(self.store.assignments("RUN")), assignments_before)

    def test_stale_ledger_is_refused_after_a_reworks(self):
        self.launch("run-1")
        decision = self.decide(
            self.observe(run_id="run-1", failure=transient("run-1"))
        )
        self.record(decision)
        item = self.observe(run_id="run-1", failure=transient("run-1"))
        previous = self.task
        self.task = self.store.rework(
            "RUN", reason="retry", expected_revision=self.task.revision,
            actor="writer",
        )
        self.assertGreater(self.task.revision, previous.revision)
        self.assertGreater(self.task.attempt, previous.attempt)
        with self.assertRaises(InvalidObservation):
            recovery.decide(
                dataclasses.replace(item, revision=previous.revision - 1),
                now=self.clock.now(), ledger=self.ledger,
            )


if __name__ == "__main__":
    unittest.main()
