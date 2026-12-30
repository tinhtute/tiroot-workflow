#!/usr/bin/env python3
"""Tests for slp/close_receipt.py: durable closeout outbox and receipts.

Stdlib only.  Every SQLite database lives in a temporary directory, every
clock value is supplied by the test, and every transport is a local fake.  No
test opens a socket, runs a subprocess, calls T3/Telegram, reads the
repository's ``state/`` directory or sends a message.
"""

import ast
import json
import re
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from slp.close_batch import (
    BatchStore,
    Member,
    ObservedMember,
)
from slp.close_receipt import (
    ACTIVE,
    DELIVERED,
    DRY_RUN,
    EVENT_DELIVERED,
    EVENT_FAILED,
    EVENT_KEYS,
    EVENT_KINDS,
    EVENT_QUEUED,
    EVENT_RETRY,
    EVENT_UNCERTAIN,
    FAILED,
    INACTIVE,
    MAX_ATTEMPTS,
    MAX_MESSAGE_CHARS,
    OUTCOME_DELIVERED,
    OUTCOME_DUPLICATE,
    OUTCOME_FAILED,
    OUTCOME_IN_FLIGHT,
    OUTCOME_NOT_DUE,
    OUTCOME_RETRY,
    OUTCOME_UNCERTAIN,
    PENDING,
    RETRY,
    SENDING,
    UNCERTAIN,
    Envelope,
    InvalidDelivery,
    InvalidSummary,
    InvalidTransition,
    Receipt,
    ReceiptConflict,
    ReceiptOutbox,
    ReceiptRecord,
    Summary,
    TransportAmbiguous,
    TransportRejected,
    TransportUnavailable,
    UnknownReceipt,
    UnverifiedReceipt,
    render_message,
    utc_at,
    verify_receipt,
)

PROJECT = "tiroot-workflow"
BATCH = "closeout-2026-12-30"
REV = 1
CHAT = "33042"
T0 = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
REF_RE = re.compile(r"^slp-rcpt-[0-9a-f]{16}$")
REPO_ROOT = Path(__file__).resolve().parents[1]
MODULE = REPO_ROOT / "slp" / "close_receipt.py"


def stamp(seconds=0):
    return (T0 + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


class FakeTransport:
    """Local fake with scripted sends/lookups and a message ledger."""

    def __init__(
        self,
        *,
        message_id=100,
        send_script=None,
        lookup_script=None,
    ):
        self.message_id = message_id
        self.send_script = list(send_script or ())
        self.lookup_script = list(lookup_script or ())
        self.envelopes = []
        self.lookups = []
        self.ledger = {}

    def receipt(self, envelope, *, message_id=None):
        return {
            "reference": envelope.reference,
            "chat_id": envelope.chat_id,
            "message_id": self.message_id if message_id is None else message_id,
            "at": stamp(0),
        }

    def send(self, envelope):
        self.envelopes.append(envelope)
        if self.send_script:
            action = self.send_script.pop(0)
            if isinstance(action, BaseException):
                raise action
            if callable(action):
                return action(envelope)
            return action
        self.message_id += 1
        value = self.receipt(envelope)
        self.ledger[envelope.reference] = value
        return value

    def lookup(self, envelope):
        self.lookups.append(envelope)
        if self.lookup_script:
            action = self.lookup_script.pop(0)
            if isinstance(action, BaseException):
                raise action
            if callable(action):
                return action(envelope)
            return action
        return self.ledger.get(envelope.reference)


class AmbiguousSentTransport(FakeTransport):
    """Records the message, then reports that the outcome is unknown."""

    def send(self, envelope):
        value = super().send(envelope)
        raise TransportAmbiguous("timeout after the send call")


class BaseCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        self.db = self.root / "receipt.sqlite3"
        self.outbox = ReceiptOutbox(self.db)
        self.addCleanup(self.outbox.close)

    def summary(self, **overrides):
        values = {
            "status": "complete",
            "passed": 60,
            "failed": 0,
            "skipped": 2,
            "errors": 0,
            "activation": INACTIVE,
            "expected": 8,
            "done": 8,
            "observed": 15,
            "suite": "tests/test_closeout_suite.py",
        }
        values.update(overrides)
        return Summary(**values)

    def publish(self, *, revision=REV, summary=None, chat_id=CHAT, **kwargs):
        kwargs.setdefault("now", stamp(0))
        return self.outbox.publish(
            PROJECT,
            BATCH,
            revision,
            self.summary() if summary is None else summary,
            chat_id=chat_id,
            **kwargs,
        )

    def key(self, revision=REV):
        return (PROJECT, BATCH, revision)

    def events(self, revision=None):
        return self.outbox.events(
            PROJECT, BATCH, REV if revision is None else revision
        )

    def kinds(self, revision=None):
        return [event["kind"] for event in self.events(revision)]


# --------------------------------------------------------------------------
# publish


class PublishTests(BaseCase):
    def test_publish_creates_one_pending_row_and_queued_event(self):
        record = self.publish()
        self.assertIsInstance(record, ReceiptRecord)
        self.assertEqual(record.status, PENDING)
        self.assertEqual(record.attempts, 0)
        self.assertEqual(record.max_attempts, 3)
        self.assertEqual(record.next_attempt_at, stamp(0))
        self.assertRegex(record.reference, REF_RE)
        self.assertEqual(len(record.payload_sha256), 64)
        self.assertEqual(record.key, self.key())
        self.assertEqual(record.summary.activation, INACTIVE)
        self.assertEqual(record.summary.total, 62)

        events = self.events()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["kind"], EVENT_QUEUED)
        self.assertEqual(events[0]["at"], stamp(0))
        self.assertEqual(tuple(events[0]), EVENT_KEYS)
        for field in ("task_id", "thread_id", "run_id", "build"):
            self.assertIsNone(events[0][field])

    def test_message_reports_tests_skips_activation_and_batch_progress(self):
        record = self.publish()
        text = record.text()
        self.assertEqual(text, render_message(
            PROJECT, BATCH, REV, record.summary, record.reference
        ))
        self.assertIn("progress 8/8", text)
        self.assertIn("observed 15", text)
        self.assertIn("62 total, 60 passed, 0 failed, 2 skipped, 0 errors", text)
        self.assertIn("activation: inactive", text)
        self.assertIn("tests/test_closeout_suite.py", text)
        self.assertIn(record.reference, text)
        self.assertNotIn(CHAT, text)
        self.assertNotIn("15/15", text)
        self.assertLessEqual(len(text), MAX_MESSAGE_CHARS)
        self.assertNotIn("\r", text)
        self.assertNotIn("\x00", text)

    def test_publish_is_idempotent(self):
        first = self.publish()
        second = self.publish()
        self.assertEqual(first.reference, second.reference)
        self.assertEqual(first.created_at, second.created_at)
        self.assertEqual(second.status, PENDING)
        self.assertEqual(self.kinds(), [EVENT_QUEUED])
        self.assertEqual(len(self.events()), 1)

    def test_publish_conflicts_on_changed_summary(self):
        self.publish()
        with self.assertRaises(ReceiptConflict):
            self.publish(summary=self.summary(passed=59, skipped=3))
        self.assertEqual(self.kinds(), [EVENT_QUEUED])
        self.assertEqual(self.outbox.get(self.key()).summary.passed, 60)

    def test_publish_conflicts_on_changed_chat_or_budget(self):
        self.publish()
        with self.assertRaises(ReceiptConflict):
            self.publish(chat_id="-1001234567890")
        with self.assertRaises(ReceiptConflict):
            self.publish(max_attempts=5)
        self.assertEqual(self.kinds(), [EVENT_QUEUED])

    def test_publish_keeps_revisions_independent(self):
        one = self.publish(revision=1)
        two = self.publish(
            revision=2,
            summary=self.summary(done=7, status="incomplete", observed=8),
        )
        self.assertNotEqual(one.reference, two.reference)
        self.assertEqual(two.summary.progress, "7/8")
        self.assertEqual(
            self.kinds(1), [EVENT_QUEUED]
        )
        self.assertEqual(
            self.kinds(2), [EVENT_QUEUED]
        )
        self.assertEqual(self.outbox.get(self.key(1)).summary.done, 8)
        self.assertEqual(self.outbox.get(self.key(2)).summary.done, 7)

    def test_summary_mapping_is_accepted_and_round_trips(self):
        values = self.summary().to_dict()
        record = self.publish(summary=values)
        self.assertEqual(record.summary, Summary.from_dict(values))
        self.assertEqual(record.summary.to_dict(), values)

    def test_summary_validation_is_fail_closed(self):
        bad = [
            dict(status="done"),
            dict(passed=-1),
            dict(passed=True),
            dict(skipped=-1),
            dict(errors=-1),
            dict(expected=0),
            dict(done=9),
            dict(done=7),
            dict(activation="enabled"),
            dict(observed=-1),
            dict(suite="bad\nsuite"),
            dict(suite="x" * 513),
        ]
        for overrides in bad:
            with self.subTest(overrides=overrides):
                with self.assertRaises(InvalidSummary):
                    self.summary(**overrides)
        data = self.summary().to_dict()
        data["tests"] = 61
        with self.assertRaises(InvalidSummary):
            Summary.from_dict(data)
        data["tests"] = True
        with self.assertRaises(InvalidSummary):
            Summary.from_dict(data)
        data = self.summary().to_dict()
        data["extra"] = True
        with self.assertRaises(InvalidSummary):
            Summary.from_dict(data)
        with self.assertRaises(InvalidSummary):
            self.summary(
                status="complete", expected=8, done=8, observed=7
            )

    def test_summary_ok_requires_complete_and_clean_tests(self):
        self.assertTrue(self.summary().ok)
        self.assertFalse(self.summary(status="incomplete", done=7).ok)
        self.assertFalse(self.summary(failed=1).ok)
        self.assertFalse(self.summary(errors=1).ok)
        self.assertTrue(self.summary(skipped=3).ok)  # skips alone are fine

    def test_configuration_bounds_are_validated(self):
        for kwargs in (
            {"max_attempts": 0},
            {"max_attempts": MAX_ATTEMPTS + 1},
            {"backoff_seconds": -1},
            {"backoff_seconds": 100, "backoff_max_seconds": 10},
            {"send_timeout_seconds": 0},
            {"timeout": -1},
        ):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    ReceiptOutbox(self.root / "invalid.sqlite3", **kwargs)

    def test_summary_from_final_report_maps_counts_and_observed_total(self):
        final = {
            "project": PROJECT,
            "batch_id": BATCH,
            "revision": REV,
            "suite": "tests/suite.py",
            "status": "complete",
            "counts": {"expected": 8, "done": 8, "failed": 0, "pending": 0},
            "membership": {"observed_count": 15, "progress": "8/8"},
        }
        summary = Summary.from_final_report(
            final, passed=60, skipped=2, activation=INACTIVE
        )
        self.assertEqual(summary.status, "complete")
        self.assertEqual(summary.progress, "8/8")
        self.assertEqual(summary.observed, 15)
        self.assertEqual(summary.total, 62)
        self.assertEqual(summary.suite, "tests/suite.py")

    def test_key_and_chat_validation(self):
        with self.assertRaises(InvalidSummary):
            self.outbox.publish("../bad", BATCH, 1, self.summary(), chat_id=CHAT)
        with self.assertRaises(InvalidSummary):
            self.outbox.publish(PROJECT, "bad\nbatch", 1, self.summary(), chat_id=CHAT)
        for revision in (0, -1, True, "1"):
            with self.subTest(revision=revision):
                with self.assertRaises(InvalidSummary):
                    self.outbox.publish(PROJECT, BATCH, revision, self.summary(), chat_id=CHAT)
        for chat in (1.5, "", "has space", "@", True):
            with self.subTest(chat=chat):
                with self.assertRaises(InvalidSummary):
                    self.outbox.publish(PROJECT, BATCH, 1, self.summary(), chat_id=chat)

    def test_numeric_chat_ids_are_normalised(self):
        record = self.publish(chat_id=33042)
        self.assertEqual(record.chat_id, "33042")
        record = self.publish(revision=2, chat_id="@closeout_channel")
        self.assertEqual(record.chat_id, "@closeout_channel")

    def test_unknown_receipt_is_not_created_by_lookup(self):
        with self.assertRaises(UnknownReceipt):
            self.outbox.get(self.key())
        self.assertFalse(self.outbox.exists(self.key()))

    def test_invalid_event_filter_is_rejected(self):
        self.publish()
        with self.assertRaises(InvalidDelivery):
            self.outbox.events(kind="receipt_unknown")
        with self.assertRaises(InvalidSummary):
            self.outbox.events(after=-1)
        with self.assertRaises(InvalidSummary):
            self.outbox.events(limit=0)


# --------------------------------------------------------------------------
# delivery


class DeliveryTests(BaseCase):
    def test_verified_receipt_delivers_once_and_persists_receipt(self):
        record = self.publish()
        transport = FakeTransport()
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertTrue(result.ok)
        self.assertTrue(result.delivered)
        self.assertEqual(result.record.status, DELIVERED)
        self.assertEqual(result.record.attempts, 1)
        self.assertIsNotNone(result.record.receipt)
        self.assertEqual(result.record.receipt.chat_id, CHAT)
        self.assertEqual(result.record.receipt.reference, record.reference)
        self.assertGreaterEqual(result.record.receipt.message_id, 1)
        self.assertEqual(result.record.delivered_at, stamp(0))
        self.assertEqual(result.event["kind"], EVENT_DELIVERED)
        self.assertEqual(tuple(result.event), EVENT_KEYS)
        self.assertEqual(len(transport.envelopes), 1)
        self.assertEqual(transport.envelopes[0].attempt, 1)
        self.assertEqual(transport.envelopes[0].text, record.text())
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_DELIVERED])
        attempts = self.outbox.attempts(record.key)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0].outcome, DELIVERED)
        self.assertTrue(attempts[0].delivered)
        self.assertEqual(attempts[0].receipt.message_id, result.record.receipt.message_id)

    def test_reports_are_json_native(self):
        record = self.publish()
        transport = FakeTransport()
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        for value in (
            result.to_dict(),
            result.record.to_dict(),
            self.outbox.attempts(record.key)[0].to_dict(),
            {"events": list(self.events())},
        ):
            json_text = json.dumps(value, sort_keys=True)
            self.assertIsInstance(json_text, str)

    def test_second_delivery_is_a_duplicate_without_sending(self):
        record = self.publish()
        transport = FakeTransport()
        self.outbox.deliver(record.key, transport, now=stamp(0))
        second = self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(second.outcome, OUTCOME_DUPLICATE)
        self.assertEqual(second.record.status, DELIVERED)
        self.assertEqual(len(transport.envelopes), 1)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_DELIVERED])

    def test_nested_result_receipt_is_accepted(self):
        record = self.publish()

        def nested(envelope):
            return {
                "ok": True,
                "result": {
                    "message_id": 777,
                    "chat": {"id": int(envelope.chat_id)},
                    "reference": envelope.reference,
                },
            }

        transport = FakeTransport(send_script=[nested])
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertEqual(result.record.receipt.message_id, 777)
        self.assertEqual(result.record.receipt.at, stamp(0))

    def test_unavailable_schedules_a_bounded_retry_and_then_delivers(self):
        record = self.publish()
        transport = FakeTransport(
            send_script=[TransportUnavailable("temporarily down")]
        )
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_RETRY)
        self.assertEqual(result.record.status, RETRY)
        self.assertEqual(result.record.attempts, 1)
        self.assertEqual(result.record.next_attempt_at, stamp(30))
        self.assertIn("TransportUnavailable", result.error)
        self.assertEqual(result.event["kind"], EVENT_RETRY)

        early = self.outbox.deliver(record.key, transport, now=stamp(10))
        self.assertEqual(early.outcome, OUTCOME_NOT_DUE)
        self.assertEqual(len(transport.envelopes), 1)

        delivered = self.outbox.deliver(record.key, transport, now=stamp(30))
        self.assertEqual(delivered.outcome, OUTCOME_DELIVERED)
        self.assertEqual(delivered.record.attempts, 2)
        self.assertEqual(len(transport.envelopes), 2)
        self.assertEqual(
            self.kinds(), [EVENT_QUEUED, EVENT_RETRY, EVENT_DELIVERED]
        )
        self.assertEqual(
            [item.outcome for item in self.outbox.attempts(record.key)],
            [RETRY, DELIVERED],
        )

    def test_retry_budget_is_exhausted_after_max_attempts(self):
        record = self.publish(max_attempts=2)
        transport = FakeTransport(
            send_script=[
                TransportUnavailable("down"),
                TransportUnavailable("still down"),
            ]
        )
        first = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(first.outcome, OUTCOME_RETRY)
        second = self.outbox.deliver(record.key, transport, now=stamp(30))
        self.assertEqual(second.outcome, OUTCOME_FAILED)
        self.assertEqual(second.record.status, FAILED)
        self.assertEqual(second.record.attempts, 2)
        self.assertIsNone(second.record.sending_at)
        self.assertIsNone(second.record.token)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_RETRY, EVENT_FAILED])
        third = self.outbox.deliver(record.key, transport, now=stamp(3600))
        self.assertEqual(third.outcome, OUTCOME_FAILED)
        self.assertEqual(len(transport.envelopes), 2)
        self.assertEqual(
            [item.outcome for item in self.outbox.attempts(record.key)],
            [RETRY, FAILED],
        )

    def test_permanent_rejection_fails_immediately(self):
        record = self.publish(max_attempts=5)
        transport = FakeTransport(
            send_script=[TransportRejected("bot blocked by user")]
        )
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_FAILED)
        self.assertEqual(result.record.status, FAILED)
        self.assertEqual(result.event["kind"], EVENT_FAILED)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_FAILED])
        again = self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(again.outcome, OUTCOME_FAILED)
        self.assertEqual(len(transport.envelopes), 1)

    def test_backoff_is_exponential_and_capped(self):
        outbox = ReceiptOutbox(
            self.root / "backoff.sqlite3",
            backoff_seconds=10,
            backoff_max_seconds=15,
        )
        self.addCleanup(outbox.close)
        record = outbox.publish(
            PROJECT, BATCH, REV, self.summary(), chat_id=CHAT,
            max_attempts=3, now=stamp(0),
        )
        transport = FakeTransport(
            send_script=[
                TransportUnavailable("down"),
                TransportUnavailable("down"),
                TransportUnavailable("down"),
            ]
        )
        first = outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(first.record.next_attempt_at, stamp(10))
        second = outbox.deliver(record.key, transport, now=stamp(10))
        self.assertEqual(second.record.next_attempt_at, stamp(25))
        third = outbox.deliver(record.key, transport, now=stamp(25))
        self.assertEqual(third.outcome, OUTCOME_FAILED)

    def test_unverified_responses_are_never_delivered(self):
        cases = [
            ({"ok": True}, "bare ok"),
            ({"message_id": 5, "chat_id": CHAT}, "missing reference"),
            ({"reference": "wrong-reference", "chat_id": CHAT, "message_id": 5}, "wrong reference"),
            ({"reference": None, "chat_id": CHAT, "message_id": 5}, "null reference"),
            ({"message_id": 0, "chat_id": CHAT, "reference": "x"}, "zero id"),
            ({"message_id": True, "chat_id": CHAT, "reference": "x"}, "bool id"),
            ("not-a-mapping", "string response"),
        ]
        for raw, label in cases:
            with self.subTest(label=label):
                name = f"unverified-{re.sub(r'[^a-z]', '', label)}.sqlite3"
                outbox = ReceiptOutbox(self.root / name)
                self.addCleanup(outbox.close)
                record = outbox.publish(
                    PROJECT, BATCH, REV, self.summary(), chat_id=CHAT, now=stamp(0)
                )
                transport = FakeTransport(send_script=[raw])
                result = outbox.deliver(record.key, transport, now=stamp(0))
                self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)
                self.assertEqual(result.record.status, UNCERTAIN)
                self.assertIsNone(result.record.receipt)
                self.assertEqual(
                    [event["kind"] for event in outbox.events()],
                    [EVENT_QUEUED, EVENT_UNCERTAIN],
                )
                self.assertEqual(len(transport.envelopes), 1)

    def test_unverified_receipt_can_be_reconciled_with_a_verified_one(self):
        record = self.publish()
        transport = FakeTransport(send_script=[{"ok": True}])
        first = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(first.outcome, OUTCOME_UNCERTAIN)
        receipt = Receipt(record.reference, 4242, CHAT)
        result = self.outbox.reconcile(record.key, receipt=receipt, now=stamp(60))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertEqual(result.record.receipt.message_id, 4242)
        self.assertEqual(
            self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN, EVENT_DELIVERED]
        )
        self.assertEqual(len(transport.envelopes), 1)

    def test_publish_after_delivery_is_idempotent(self):
        record = self.publish()
        transport = FakeTransport()
        self.outbox.deliver(record.key, transport, now=stamp(0))
        again = self.publish()
        self.assertEqual(again.reference, record.reference)
        self.assertEqual(again.status, DELIVERED)
        self.assertEqual(again.receipt.message_id, 101)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_DELIVERED])

    def test_wrong_chat_receipt_is_unverified(self):
        record = self.publish()
        transport = FakeTransport(
            send_script=[
                {"reference": record.reference, "chat_id": "999", "message_id": 1}
            ]
        )
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)

    def test_message_id_reuse_for_another_revision_is_blocked(self):
        one = self.publish(revision=1)
        two = self.publish(revision=2)
        transport = FakeTransport()
        fixed = transport.receipt

        def same_id(envelope):
            value = fixed(envelope, message_id=500)
            transport.ledger[envelope.reference] = value
            return value

        transport.send_script = [same_id, same_id]
        first = self.outbox.deliver(one.key, transport, now=stamp(0))
        self.assertEqual(first.outcome, OUTCOME_DELIVERED)
        second = self.outbox.deliver(two.key, transport, now=stamp(0))
        self.assertEqual(second.outcome, OUTCOME_UNCERTAIN)
        self.assertEqual(second.record.status, UNCERTAIN)
        self.assertIsNone(second.record.receipt)
        self.assertEqual(self.kinds(2), [EVENT_QUEUED, EVENT_UNCERTAIN])

    def test_unexpected_transport_exception_is_uncertain(self):
        record = self.publish()
        transport = FakeTransport(send_script=[RuntimeError("boom")])
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)
        self.assertEqual(result.record.status, UNCERTAIN)
        self.assertIn("RuntimeError", result.error)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN])

    def test_invalid_transport_is_a_definite_failure_not_uncertain(self):
        record = self.publish()
        result = self.outbox.deliver(record.key, object(), now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_RETRY)
        self.assertEqual(result.record.status, RETRY)
        self.assertIn("InvalidDelivery", result.error)
        delivered = self.outbox.deliver(
            record.key, FakeTransport(), now=stamp(30)
        )
        self.assertEqual(delivered.outcome, OUTCOME_DELIVERED)

    def test_callable_transport_is_supported(self):
        record = self.publish()

        def send(envelope):
            return {
                "reference": envelope.reference,
                "chat_id": envelope.chat_id,
                "message_id": 42,
            }

        result = self.outbox.deliver(record.key, send, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)

    def test_deliver_due_processes_due_rows_oldest_first(self):
        one = self.publish(revision=1)
        two = self.publish(
            revision=2, summary=self.summary(done=7, status="incomplete")
        )
        transport = FakeTransport()
        results = self.outbox.deliver_due(transport, now=stamp(0), limit=1)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].record.revision, 1)
        self.assertEqual(self.outbox.get(one.key).status, DELIVERED)
        self.assertEqual(self.outbox.get(two.key).status, PENDING)
        self.assertEqual(len(transport.envelopes), 1)
        results = self.outbox.deliver_due(transport, now=stamp(1))
        self.assertEqual(results[0].record.revision, 2)
        self.assertEqual(self.outbox.get(two.key).status, DELIVERED)
        self.assertEqual(len(transport.envelopes), 2)

    def test_events_can_be_filtered_and_paginated(self):
        one = self.publish(revision=1)
        self.publish(revision=2)
        transport = FakeTransport()
        self.outbox.deliver(one.key, transport, now=stamp(0))
        all_events = self.outbox.events(limit=10)
        self.assertEqual(len(all_events), 3)
        first_page = self.outbox.events(limit=1)
        self.assertEqual(first_page[0]["kind"], EVENT_QUEUED)
        second_page = self.outbox.events(after=1, limit=10)
        self.assertEqual([event["kind"] for event in second_page], [EVENT_QUEUED, EVENT_DELIVERED])
        delivered = self.outbox.events(kind=EVENT_DELIVERED)
        self.assertEqual(len(delivered), 1)
        self.assertEqual(delivered[0]["revision"], 1)
        self.assertEqual(self.outbox.events(project=PROJECT), tuple(self.outbox.events()))


# --------------------------------------------------------------------------
# uncertain / reconcile


class ReconcileTests(BaseCase):
    def ambiguous(self, *, sent=True, **kwargs):
        record = self.publish(**kwargs)
        transport = (
            AmbiguousSentTransport() if sent else FakeTransport(
                send_script=[TransportAmbiguous("timeout before send")]
            )
        )
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)
        return record, transport

    def test_ambiguous_send_is_not_retried_automatically(self):
        record, transport = self.ambiguous()
        self.assertEqual(self.outbox.get(record.key).status, UNCERTAIN)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN])
        again = self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(again.outcome, OUTCOME_UNCERTAIN)
        self.assertEqual(len(transport.envelopes), 1)
        self.assertEqual(self.outbox.deliver_due(transport, now=stamp(3600)), ())
        self.assertEqual(len(transport.envelopes), 1)

    def test_reconcile_finds_the_sent_message_without_resending(self):
        record, transport = self.ambiguous()
        result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(60))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertEqual(result.record.status, DELIVERED)
        self.assertEqual(result.record.receipt.message_id, 101)
        self.assertEqual(result.record.reconciled_at, stamp(60))
        self.assertEqual(len(transport.envelopes), 1)
        self.assertEqual(len(transport.lookups), 1)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN, EVENT_DELIVERED])

    def test_reconcile_with_explicit_verified_receipt(self):
        record, _ = self.ambiguous(sent=False)
        receipt = Receipt(
            reference=record.reference,
            message_id=9001,
            chat_id=CHAT,
        )
        result = self.outbox.reconcile(record.key, receipt=receipt, now=stamp(60))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertEqual(result.record.receipt.message_id, 9001)
        self.assertEqual(result.record.receipt.at, stamp(60))
        self.assertEqual(result.record.reconciled_at, stamp(60))

    def test_reconcile_rejects_wrong_receipt_and_keeps_uncertain(self):
        record, _ = self.ambiguous(sent=False)
        wrong = [
            Receipt(reference=record.reference, message_id=1, chat_id="999"),
            Receipt(reference="slp-rcpt-0000000000000000", message_id=1, chat_id=CHAT),
        ]
        for receipt in wrong:
            with self.subTest(receipt=receipt):
                with self.assertRaises(UnverifiedReceipt):
                    self.outbox.reconcile(record.key, receipt=receipt, now=stamp(60))
                self.assertEqual(self.outbox.get(record.key).status, UNCERTAIN)
        with self.assertRaises(UnverifiedReceipt):
            self.outbox.reconcile(
                record.key, receipt={"ok": True}, now=stamp(60)
            )
        self.assertEqual(self.outbox.get(record.key).status, UNCERTAIN)

    def test_reconcile_absent_returns_to_retry_then_delivers(self):
        record, transport = self.ambiguous(sent=False)
        result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(60))
        self.assertEqual(result.outcome, OUTCOME_RETRY)
        self.assertEqual(result.record.status, RETRY)
        self.assertEqual(result.record.next_attempt_at, stamp(60))
        self.assertEqual(result.event["kind"], EVENT_RETRY)
        self.assertEqual(len(transport.envelopes), 1)

        delivered = self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(delivered.outcome, OUTCOME_DELIVERED)
        self.assertEqual(delivered.record.attempts, 2)
        self.assertEqual(len(transport.envelopes), 2)
        self.assertEqual(
            self.kinds(),
            [EVENT_QUEUED, EVENT_UNCERTAIN, EVENT_RETRY, EVENT_DELIVERED],
        )

    def test_reconcile_absent_exhausts_the_attempt_budget(self):
        record, transport = self.ambiguous(sent=False, max_attempts=1)
        result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(60))
        self.assertEqual(result.outcome, OUTCOME_FAILED)
        self.assertEqual(result.record.status, FAILED)
        self.assertEqual(result.event["kind"], EVENT_FAILED)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN, EVENT_FAILED])
        with self.assertRaises(InvalidTransition):
            self.outbox.reconcile(record.key, lookup=transport, now=stamp(61))

    def test_reconcile_ambiguous_lookup_keeps_uncertain(self):
        record, transport = self.ambiguous(sent=False)
        transport.lookup_script = [
            TransportAmbiguous("lookup timed out"),
            RuntimeError("lookup exploded"),
        ]
        for _ in range(2):
            result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(60))
            self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)
            self.assertEqual(result.record.status, UNCERTAIN)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN])
        delivered = self.outbox.reconcile(
            record.key,
            receipt=Receipt(record.reference, 1, CHAT),
            now=stamp(61),
        )
        self.assertEqual(delivered.outcome, OUTCOME_DELIVERED)

    def test_reconcile_requires_an_uncertain_row(self):
        record = self.publish()
        transport = FakeTransport()
        with self.assertRaises(InvalidTransition):
            self.outbox.reconcile(record.key, lookup=transport, now=stamp(0))
        self.outbox.deliver(record.key, transport, now=stamp(0))
        duplicate = self.outbox.reconcile(record.key, lookup=transport, now=stamp(60))
        self.assertEqual(duplicate.outcome, OUTCOME_DUPLICATE)
        self.assertEqual(len(transport.lookups), 0)

    def test_reconcile_argument_validation(self):
        record = self.publish()
        with self.assertRaises(InvalidDelivery):
            self.outbox.reconcile(record.key, now=stamp(0))
        with self.assertRaises(InvalidDelivery):
            self.outbox.reconcile(
                record.key, receipt=Receipt(record.reference, 1, CHAT),
                lookup=FakeTransport(), now=stamp(0),
            )
        with self.assertRaises(UnknownReceipt):
            self.outbox.reconcile(self.key(9), lookup=FakeTransport(), now=stamp(0))

    def test_reconcile_already_delivered_with_same_receipt_is_duplicate(self):
        record = self.publish()
        transport = FakeTransport()
        delivered = self.outbox.deliver(record.key, transport, now=stamp(0))
        receipt = delivered.record.receipt
        duplicate = self.outbox.reconcile(record.key, receipt=receipt, now=stamp(60))
        self.assertEqual(duplicate.outcome, OUTCOME_DUPLICATE)
        different = Receipt(record.reference, receipt.message_id + 1, CHAT)
        with self.assertRaises(ReceiptConflict):
            self.outbox.reconcile(record.key, receipt=different, now=stamp(60))

    def test_reconcile_survives_restart(self):
        record, transport = self.ambiguous()
        self.outbox.close()
        with ReceiptOutbox(self.db) as reopened:
            self.assertEqual(reopened.get(record.key).status, UNCERTAIN)
            result = reopened.reconcile(record.key, lookup=transport, now=stamp(60))
            self.assertEqual(result.outcome, OUTCOME_DELIVERED)
            self.assertEqual(
                [event["kind"] for event in reopened.events()],
                [EVENT_QUEUED, EVENT_UNCERTAIN, EVENT_DELIVERED],
            )

    def test_reconcile_on_stale_sending_is_in_flight(self):
        record = self.publish()
        transport = FakeTransport()

        class Crash(FakeTransport):
            def send(self, envelope):
                raise KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):
            self.outbox.deliver(record.key, Crash(), now=stamp(0))
        self.assertEqual(self.outbox.get(record.key).status, SENDING)
        result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(1))
        self.assertEqual(result.outcome, OUTCOME_IN_FLIGHT)
        self.assertEqual(len(transport.lookups), 0)


# --------------------------------------------------------------------------
# recovery


class RecoveryTests(BaseCase):
    def crash(self, record, *, now=stamp(0)):
        with self.assertRaises(KeyboardInterrupt):
            self.outbox.deliver(
                record.key,
                FakeTransport(send_script=[KeyboardInterrupt()]),
                now=now,
            )
        self.assertEqual(self.outbox.get(record.key).status, SENDING)

    def test_recover_waits_for_send_timeout_then_marks_uncertain(self):
        record = self.publish()
        self.crash(record)
        self.assertEqual(self.outbox.recover(now=stamp(299)), ())
        self.assertEqual(self.outbox.get(record.key).status, SENDING)
        recovered = self.outbox.recover(now=stamp(300))
        self.assertEqual(len(recovered), 1)
        self.assertEqual(recovered[0].status, UNCERTAIN)
        self.assertEqual(recovered[0].uncertain_at, stamp(300))
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN])
        self.assertEqual(self.outbox.recover(now=stamp(600)), ())
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_UNCERTAIN])
        attempts = self.outbox.attempts(record.key)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0].outcome, UNCERTAIN)
        self.assertEqual(attempts[0].note, "recovered after send timeout")

    def test_recover_never_resends_and_reconcile_can_find_the_message(self):
        record = self.publish()
        transport = FakeTransport()
        original_send = transport.send

        def send_then_crash(envelope):
            original_send(envelope)
            raise KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):
            self.outbox.deliver(record.key, send_then_crash, now=stamp(0))
        self.outbox.recover(now=stamp(301))
        self.assertEqual(len(transport.envelopes), 1)
        # A new delivery attempt does not happen while UNCERTAIN.
        blocked = self.outbox.deliver(record.key, transport, now=stamp(302))
        self.assertEqual(blocked.outcome, OUTCOME_UNCERTAIN)
        self.assertEqual(len(transport.envelopes), 1)
        found = self.outbox.reconcile(record.key, lookup=transport, now=stamp(303))
        self.assertEqual(found.outcome, OUTCOME_DELIVERED)
        self.assertEqual(found.record.receipt.message_id, 101)
        self.assertEqual(len(transport.envelopes), 1)

    def test_recover_then_confirmed_absent_retries(self):
        record = self.publish()
        transport = FakeTransport()
        with self.assertRaises(KeyboardInterrupt):
            self.outbox.deliver(
                record.key,
                FakeTransport(send_script=[KeyboardInterrupt()]),
                now=stamp(0),
            )
        self.outbox.recover(now=stamp(300))
        result = self.outbox.reconcile(record.key, lookup=transport, now=stamp(301))
        self.assertEqual(result.outcome, OUTCOME_RETRY)
        delivered = self.outbox.deliver(record.key, transport, now=stamp(301))
        self.assertEqual(delivered.outcome, OUTCOME_DELIVERED)
        self.assertEqual(delivered.record.attempts, 2)

    def test_deliver_recovers_stale_send_but_does_not_claim_a_new_attempt(self):
        record = self.publish()
        self.crash(record)
        transport = FakeTransport()
        result = self.outbox.deliver(record.key, transport, now=stamp(300))
        self.assertEqual(result.outcome, OUTCOME_UNCERTAIN)
        self.assertEqual(result.record.status, UNCERTAIN)
        self.assertEqual(len(transport.envelopes), 0)
        self.assertEqual(self.outbox.get(record.key).attempts, 1)

    def test_deliver_due_recovers_stale_rows_before_sending(self):
        record = self.publish()
        self.crash(record)
        transport = FakeTransport()
        results = self.outbox.deliver_due(transport, now=stamp(300))
        self.assertEqual(len(results), 0)
        self.assertEqual(self.outbox.get(record.key).status, UNCERTAIN)
        self.assertEqual(len(transport.envelopes), 0)

    def test_fresh_sending_row_is_not_recovered(self):
        record = self.publish()
        self.crash(record)
        self.assertEqual(self.outbox.recover(now=stamp(100)), ())
        self.assertEqual(self.outbox.get(record.key).status, SENDING)
        self.assertEqual(self.outbox.get(record.key).token is not None, True)


# --------------------------------------------------------------------------
# durability and concurrency


class DurabilityTests(BaseCase):
    def test_pending_row_events_and_attempts_survive_restart(self):
        record = self.publish()
        transport = FakeTransport(
            send_script=[TransportUnavailable("down")]
        )
        self.outbox.deliver(record.key, transport, now=stamp(0))
        before = self.outbox.get(record.key).to_dict()
        events_before = self.events()
        attempts_before = [item.to_dict() for item in self.outbox.attempts(record.key)]
        self.outbox.close()
        with ReceiptOutbox(self.db) as reopened:
            self.assertEqual(reopened.get(record.key).to_dict(), before)
            self.assertEqual(reopened.events(), events_before)
            self.assertEqual(
                [item.to_dict() for item in reopened.attempts(record.key)],
                attempts_before,
            )
            result = reopened.deliver(record.key, transport, now=stamp(30))
            self.assertEqual(result.outcome, OUTCOME_DELIVERED)

    def test_delivered_receipt_and_summary_survive_restart(self):
        record = self.publish()
        transport = FakeTransport()
        delivered = self.outbox.deliver(record.key, transport, now=stamp(0))
        receipt_id = delivered.record.receipt.message_id
        self.outbox.close()
        with ReceiptOutbox(self.db) as reopened:
            restored = reopened.get(record.key)
            self.assertEqual(restored.status, DELIVERED)
            self.assertEqual(restored.receipt.message_id, receipt_id)
            self.assertEqual(restored.summary, record.summary)
            self.assertEqual(restored.text(), record.text())
            self.assertEqual(len(reopened.events()), 2)

    def test_publish_is_idempotent_after_restart(self):
        first = self.publish()
        self.outbox.close()
        with ReceiptOutbox(self.db) as reopened:
            second = reopened.publish(
                PROJECT, BATCH, REV, self.summary(), chat_id=CHAT, now=stamp(60)
            )
            self.assertEqual(second.reference, first.reference)
            self.assertEqual(second.created_at, first.created_at)
            self.assertEqual(
                [event["kind"] for event in reopened.events()], [EVENT_QUEUED]
            )

    def test_two_connections_share_one_outbox(self):
        record = self.publish()
        other = ReceiptOutbox(self.db)
        self.addCleanup(other.close)
        transport = FakeTransport()
        result = other.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertEqual(self.outbox.get(record.key).status, DELIVERED)
        duplicate = self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(duplicate.outcome, OUTCOME_DUPLICATE)
        self.assertEqual(len(transport.envelopes), 1)

    def test_concurrent_delivery_claims_only_one_send(self):
        record = self.publish()
        other = ReceiptOutbox(self.db)
        self.addCleanup(other.close)
        transport = FakeTransport()
        entered = threading.Event()
        release = threading.Event()

        class Blocking(FakeTransport):
            def send(self, envelope):
                entered.set()
                release.wait(5)
                return super().send(envelope)

        blocking = Blocking()
        result = {}

        def worker():
            worker_outbox = ReceiptOutbox(self.db)
            try:
                result["first"] = worker_outbox.deliver(
                    record.key, blocking, now=stamp(0)
                )
            finally:
                worker_outbox.close()

        thread = threading.Thread(target=worker)
        thread.start()
        self.assertTrue(entered.wait(5))
        second = other.deliver(record.key, FakeTransport(), now=stamp(1))
        self.assertEqual(second.outcome, OUTCOME_IN_FLIGHT)
        self.assertEqual(second.record.status, SENDING)
        release.set()
        thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result["first"].outcome, OUTCOME_DELIVERED)
        self.assertEqual(len(blocking.envelopes), 1)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_DELIVERED])


# --------------------------------------------------------------------------
# events and schema


class EventTests(BaseCase):
    def test_event_schema_is_exact_and_utc(self):
        record = self.publish()
        transport = FakeTransport(
            send_script=[TransportUnavailable("down")]
        )
        self.outbox.deliver(record.key, transport, now=stamp(0))
        self.outbox.deliver(record.key, transport, now=stamp(30))
        for event in self.events():
            self.assertEqual(tuple(event), EVENT_KEYS)
            self.assertIn(event["kind"], EVENT_KINDS)
            self.assertTrue(event["at"].endswith("Z"))
            self.assertEqual(event["project"], PROJECT)
            self.assertEqual(event["batch_id"], BATCH)
            self.assertEqual(event["revision"], REV)
            for field in ("task_id", "thread_id", "run_id", "build"):
                self.assertIsNone(event[field])

    def test_event_kinds_are_the_documented_five(self):
        self.assertEqual(
            EVENT_KINDS,
            (
                "receipt_queued",
                "receipt_delivered",
                "receipt_retry_scheduled",
                "receipt_uncertain",
                "receipt_failed",
            ),
        )
        self.assertEqual(len(set(EVENT_KINDS)), len(EVENT_KINDS))

    def test_dedup_keys_do_not_collide_when_ids_contain_colons(self):
        one = self.outbox.publish(
            "a:b", "c", 1, self.summary(), chat_id=CHAT, now=stamp(0)
        )
        two = self.outbox.publish(
            "a", "b:c", 1, self.summary(), chat_id=CHAT, now=stamp(0)
        )
        transport = FakeTransport()
        self.outbox.deliver(one.key, transport, now=stamp(0))
        self.outbox.deliver(two.key, transport, now=stamp(0))
        self.assertEqual(len(self.outbox.events()), 4)
        self.assertEqual(
            [event["kind"] for event in self.outbox.events()],
            [EVENT_QUEUED, EVENT_QUEUED, EVENT_DELIVERED, EVENT_DELIVERED],
        )

    def test_event_sequence_is_stable_and_deduplicated(self):
        record = self.publish()
        self.publish()
        transport = FakeTransport()
        self.outbox.deliver(record.key, transport, now=stamp(0))
        self.outbox.deliver(record.key, transport, now=stamp(60))
        self.assertEqual(
            self.kinds(),
            [EVENT_QUEUED, EVENT_DELIVERED],
        )
        seq = [event for event in self.events()]
        self.assertEqual(self.events(), tuple(seq))

    def test_utc_at_normalises_offsets_and_rejects_naive_values(self):
        self.assertEqual(utc_at("2026-12-30T19:00:00+07:00"), stamp(0))
        self.assertEqual(utc_at(T0), stamp(0))
        with self.assertRaises(InvalidSummary):
            utc_at("2026-12-30T12:00:00")
        with self.assertRaises(InvalidSummary):
            utc_at(None)
        self.assertEqual(Envelope(
            PROJECT, BATCH, REV, CHAT, "slp-rcpt-0000000000000000",
            "line one\nline two", 1,
        ).text, "line one\nline two")

    def test_envelope_rejects_control_characters_except_newlines(self):
        with self.assertRaises(InvalidSummary):
            Envelope(
                PROJECT, BATCH, REV, CHAT, "slp-rcpt-0000000000000000",
                "bad\x00text", 1,
            )
        with self.assertRaises(InvalidSummary):
            Envelope(
                PROJECT, BATCH, REV, CHAT, "not-a-ref", "text", 1,
            )

    def test_receipt_validation(self):
        good = Receipt("slp-rcpt-0000000000000000", 1, CHAT, stamp(0))
        self.assertEqual(good.at, stamp(0))
        self.assertEqual(good.to_dict()["message_id"], 1)
        for message_id in (0, -1, True, "1", 1.0):
            with self.subTest(message_id=message_id):
                with self.assertRaises(UnverifiedReceipt):
                    Receipt("slp-rcpt-0000000000000000", message_id, CHAT)
        with self.assertRaises(UnverifiedReceipt):
            Receipt.from_mapping({"ok": True})
        with self.assertRaises(UnverifiedReceipt):
            Receipt.from_mapping({"reference": "x", "chat_id": CHAT})
        nested = Receipt.from_mapping({
            "result": {
                "message_id": 9,
                "chat": {"id": 33042},
                "reference": "slp-rcpt-0000000000000000",
            }
        })
        self.assertEqual(nested.chat_id, CHAT)
        self.assertEqual(nested.message_id, 9)

    def test_verify_receipt_binds_reference_and_chat(self):
        envelope = Envelope(
            PROJECT, BATCH, REV, CHAT, "slp-rcpt-0000000000000000",
            "text", 1,
        )
        good = verify_receipt(
            {"reference": envelope.reference, "chat_id": CHAT, "message_id": 1},
            envelope,
            now=stamp(0),
        )
        self.assertEqual(good.at, stamp(0))
        for value in (
            {"reference": "slp-rcpt-1111111111111111", "chat_id": CHAT, "message_id": 1},
            {"reference": envelope.reference, "chat_id": "999", "message_id": 1},
            {"ok": True},
        ):
            with self.subTest(value=value):
                with self.assertRaises(UnverifiedReceipt):
                    verify_receipt(value, envelope, now=stamp(0))


# --------------------------------------------------------------------------
# integration with the batch final report


class IntegrationTests(BaseCase):
    def test_final_report_flows_into_one_verified_summary(self):
        store = BatchStore(self.root / "batch.sqlite3")
        self.addCleanup(store.close)
        members = tuple(
            Member(f"T{index:02d}", f"thread-{index}", f"run-{index}", "build-1")
            for index in range(8)
        )
        store.open_batch(
            PROJECT, BATCH, REV, suite="tests/test_closeout_suite.py",
            members=members,
        )
        for member in members:
            claim = store.claim_next(
                PROJECT, BATCH, REV, worker="worker",
                idempotency_key=f"claim-{member.task_id}",
            )
            self.assertIsNotNone(claim)
            store.complete(
                PROJECT, BATCH, REV, member.task_id,
                token=claim.token,
                thread_id=member.thread_id,
                run_id=member.run_id,
                build=member.build,
                idempotency_key=f"done-{member.task_id}",
            )
        observed = [
            ObservedMember(
                member.thread_id, member.run_id, member.task_id, member.build
            )
            for member in members
        ] + [
            ObservedMember(f"extra-{index}", f"extra-run-{index}", f"X{index}", "build-1")
            for index in range(7)
        ]
        report = store.finalize(PROJECT, BATCH, REV, observed=observed)
        self.assertEqual(report.status, "complete")
        self.assertEqual(report.progress, "8/8")
        summary = Summary.from_final_report(
            report, passed=60, skipped=2, activation=INACTIVE
        )
        self.assertEqual(summary.progress, "8/8")
        self.assertEqual(summary.observed, 15)
        record = self.publish(summary=summary)
        transport = FakeTransport()
        result = self.outbox.deliver(record.key, transport, now=stamp(0))
        self.assertEqual(result.outcome, OUTCOME_DELIVERED)
        self.assertIn("progress 8/8", transport.envelopes[0].text)
        self.assertIn("observed 15", transport.envelopes[0].text)
        self.assertNotIn("15/15", transport.envelopes[0].text)
        self.assertIn("activation: inactive", transport.envelopes[0].text)
        self.assertEqual(self.kinds(), [EVENT_QUEUED, EVENT_DELIVERED])
        self.assertEqual(len(transport.envelopes), 1)


# --------------------------------------------------------------------------
# safety


class SafetyTests(unittest.TestCase):
    def test_module_imports_only_stdlib_and_has_no_live_paths(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        imports = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    imports.add("." * node.level + (node.module or ""))
                elif node.module:
                    imports.add(node.module.split(".")[0])
        forbidden = {
            "subprocess",
            "socket",
            "ssl",
            "http",
            "urllib",
            "requests",
            "webbrowser",
            "slp",
        }
        self.assertEqual(imports & forbidden, set())
        source = MODULE.read_text(encoding="utf-8")
        for needle in (
            "api.telegram.org",
            "requests.",
            "urlopen",
            "run_t3",
            "T3Adapter",
            "tiroot-supervisor",
            "crontab",
            "deploy(",
        ):
            self.assertNotIn(needle, source)

    def test_no_accept_done_or_deploy_surface(self):
        for forbidden in ("accept", "finish", "done", "release", "deploy"):
            self.assertFalse(hasattr(ReceiptOutbox, forbidden))
        self.assertNotIn("ACCEPTED", EVENT_KINDS)
        self.assertNotIn("DONE", EVENT_KINDS)

    def test_no_randomness_or_wall_clock_imports(self):
        tree = ast.parse(MODULE.read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        for name in ("random", "uuid", "secrets", "socket", "subprocess"):
            self.assertNotIn(name, imported)
        self.assertIn("datetime.now(timezone.utc)", MODULE.read_text(encoding="utf-8"))

    def test_event_contract_constant_is_exact(self):
        self.assertEqual(
            EVENT_KEYS,
            (
                "project",
                "batch_id",
                "revision",
                "task_id",
                "thread_id",
                "run_id",
                "build",
                "kind",
                "at",
            ),
        )
        self.assertEqual(len(set(EVENT_KEYS)), len(EVENT_KEYS))

    def test_public_constants_match_the_report(self):
        self.assertEqual(
            (ACTIVE, INACTIVE, DRY_RUN, "unknown"),
            ("active", "inactive", "dry-run", "unknown"),
        )
        self.assertEqual(MAX_ATTEMPTS, 10)
        self.assertEqual(MAX_MESSAGE_CHARS, 3500)


if __name__ == "__main__":
    unittest.main()
