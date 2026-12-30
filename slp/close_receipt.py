#!/usr/bin/env python3
"""SLP closeout: durable final-summary outbox with verified Telegram receipts.

Scope (``plans/closeout/receipt.md``): emit exactly one evidenced closeout
summary per ``(project, batch_id, revision)``, persist it in a SQLite outbox,
deliver it through a caller-supplied transport, and accept the message as
delivered only when that transport returns a *verified* receipt carrying the
exact reference, chat id and message id.  This module owns no live operation:

  * no network, socket, HTTP, subprocess, T3 call, cron, profile or supervisor
    state; ``telegram`` is only the shape of the receipt that is accepted
  * no message is sent unless the caller passes a transport object or callable;
    tests and callers use fakes, and a production adapter lives elsewhere
  * no task ``DONE``/``ACCEPTED`` transition and no deployment: this layer only
    records that a summary message was delivered, never that work passed
  * the only database is the caller-supplied outbox path

Why an outbox
-------------

The retro incident (``plans/slp-v2/notification-retro.md``) had two delivery
problems: a batch summary could be silently skipped, and an ambiguous send had
no way to distinguish "not sent" from "sent but unacknowledged".  A summary is
therefore frozen into the outbox before any send.  Delivery is a bounded state
machine: each attempt is claimed atomically, the transport call happens outside
the transaction, and only a verified receipt moves the row to ``DELIVERED``.

An ambiguous outcome is **not** retried automatically.  It becomes
``UNCERTAIN`` and must be reconciled.  Reconciliation either records the
verified receipt that was found, or -- only after the lookup *confirms* the
message is absent -- returns the row to ``RETRY``.  A crash after the send call
is treated the same way, so a report can never be duplicated by a blind retry.

Summary evidence
----------------

The summary is not a worker transition.  It carries the batch final status,
expected/completed/observed member counts and the final suite's pass, fail,
skip and error counts, plus an explicit activation state (``active``,
``inactive``, ``dry-run`` or ``unknown``).  The 8-vs-15 incident is kept
visible: the message reports batch progress as ``done/expected`` (for example
``8/8``) and reports repository observations separately (``observed 15``);
an observation total is never substituted for the expected batch size.

Canonical events
----------------

Every emitted event is a plain ``dict`` with exactly these keys::

    project, batch_id, revision, task_id, thread_id, run_id, build, kind, at

Receipt events are batch-level: ``task_id``, ``thread_id``, ``run_id`` and
``build`` are ``None``.  ``at`` is a canonical UTC timestamp ending in ``Z``.
The event vocabulary is deliberately small::

    receipt_queued, receipt_delivered, receipt_retry_scheduled,
    receipt_uncertain, receipt_failed

Details such as the transport error, attempt number and receipt message id live
in the durable row, the delivery-attempt ledger and the returned
:class:`DeliveryResult`; an event never grows extra keys.

Minimal use::

    from slp.close_receipt import ReceiptOutbox, Summary

    outbox = ReceiptOutbox("state/closeout/receipt.sqlite3")
    summary = Summary.from_final_report(
        final_report.to_dict(),       # slp.close_batch.FinalReport.to_dict()
        passed=60, skipped=2, activation="inactive",
    )
    outbox.publish(
        report["project"], report["batch_id"], report["revision"],
        summary, chat_id="33042",
    )
    result = outbox.deliver(
        (report["project"], report["batch_id"], report["revision"]),
        transport,                    # caller adapter with .send(envelope)
    )
    if result.outcome == "uncertain":
        outbox.reconcile(key, lookup=transport.lookup)

Import style: relative (``slp`` is a namespace package).  No import-time I/O.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

VERSION = 1
SCHEMA_VERSION = 1

#: Persisted event keys, in canonical order.  No event may add or omit a key.
EVENT_KEYS = (
    "project",
    "batch_id",
    "revision",
    "task_id",
    "thread_id",
    "run_id",
    "build",
    "kind",
    "at",
)

EVENT_QUEUED = "receipt_queued"
EVENT_DELIVERED = "receipt_delivered"
EVENT_RETRY = "receipt_retry_scheduled"
EVENT_UNCERTAIN = "receipt_uncertain"
EVENT_FAILED = "receipt_failed"

EVENT_KINDS = (
    EVENT_QUEUED,
    EVENT_DELIVERED,
    EVENT_RETRY,
    EVENT_UNCERTAIN,
    EVENT_FAILED,
)

#: Outbox states.  ``DELIVERED`` is only reachable with a verified receipt.
PENDING = "PENDING"
SENDING = "SENDING"
RETRY = "RETRY"
UNCERTAIN = "UNCERTAIN"
DELIVERED = "DELIVERED"
FAILED = "FAILED"
STATUSES = (PENDING, SENDING, RETRY, UNCERTAIN, DELIVERED, FAILED)
TERMINAL = (DELIVERED, FAILED)

#: Delivery result outcomes.
OUTCOME_DELIVERED = "delivered"
OUTCOME_DUPLICATE = "duplicate"
OUTCOME_RETRY = "retry"
OUTCOME_UNCERTAIN = "uncertain"
OUTCOME_FAILED = "failed"
OUTCOME_NOT_DUE = "not_due"
OUTCOME_IN_FLIGHT = "in_flight"
OUTCOMES = (
    OUTCOME_DELIVERED,
    OUTCOME_DUPLICATE,
    OUTCOME_RETRY,
    OUTCOME_UNCERTAIN,
    OUTCOME_FAILED,
    OUTCOME_NOT_DUE,
    OUTCOME_IN_FLIGHT,
)

#: Attempt-ledger outcomes.
ATTEMPT_SENDING = "SENDING"
ATTEMPT_OUTCOMES = (
    ATTEMPT_SENDING,
    DELIVERED,
    RETRY,
    UNCERTAIN,
    FAILED,
)

#: Batch final statuses, matching ``slp.close_batch.FinalReport``.
SUMMARY_COMPLETE = "complete"
SUMMARY_INCOMPLETE = "incomplete"
SUMMARY_BLOCKED = "blocked"
SUMMARY_STATUSES = (SUMMARY_COMPLETE, SUMMARY_INCOMPLETE, SUMMARY_BLOCKED)

#: Explicit activation state carried by every summary.
ACTIVE = "active"
INACTIVE = "inactive"
DRY_RUN = "dry-run"
UNKNOWN = "unknown"
ACTIVATION_STATES = (ACTIVE, INACTIVE, DRY_RUN, UNKNOWN)

MAX_ATTEMPTS = 10
MAX_COUNT = 10_000_000
MAX_EXPECTED = 100_000
MAX_MESSAGE_CHARS = 3500
MAX_ERROR_CHARS = 1024
MAX_BACKOFF_SECONDS = 7 * 24 * 3600
MAX_SEND_TIMEOUT_SECONDS = 7 * 24 * 3600
_ID_RE = re.compile(r"^(?:mcp:)?[A-Za-z0-9][A-Za-z0-9._:-]{0,199}$")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}$")
_CHAT_RE = re.compile(r"^(?:-?[0-9]{1,32}|@[A-Za-z][A-Za-z0-9_]{0,63})$")
_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_REFERENCE_RE = re.compile(r"^slp-rcpt-[0-9a-f]{16}$")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS receipts (
    project             TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    revision            INTEGER NOT NULL CHECK (revision >= 1),
    chat_id             TEXT NOT NULL,
    reference           TEXT NOT NULL UNIQUE,
    payload_sha256      TEXT NOT NULL,
    summary_json        TEXT NOT NULL,
    status              TEXT NOT NULL
                        CHECK (status IN
                        ('PENDING','SENDING','RETRY','UNCERTAIN',
                         'DELIVERED','FAILED')),
    attempts            INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts        INTEGER NOT NULL CHECK (max_attempts >= 1),
    next_attempt_at     TEXT NOT NULL,
    sending_at          TEXT,
    token               TEXT,
    receipt_json        TEXT,
    receipt_message_id  INTEGER,
    receipt_chat_id     TEXT,
    uncertain_at        TEXT,
    reconciled_at       TEXT,
    last_error          TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    delivered_at        TEXT,
    PRIMARY KEY (project, batch_id, revision)
);

CREATE UNIQUE INDEX IF NOT EXISTS receipts_message
    ON receipts(receipt_chat_id, receipt_message_id)
    WHERE receipt_message_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS delivery_attempts (
    project      TEXT NOT NULL,
    batch_id     TEXT NOT NULL,
    revision     INTEGER NOT NULL,
    attempt      INTEGER NOT NULL CHECK (attempt >= 1),
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    outcome      TEXT NOT NULL
                 CHECK (outcome IN
                 ('SENDING','DELIVERED','RETRY','UNCERTAIN','FAILED')),
    error        TEXT,
    receipt_json TEXT,
    note         TEXT,
    PRIMARY KEY (project, batch_id, revision, attempt),
    FOREIGN KEY (project, batch_id, revision)
        REFERENCES receipts(project, batch_id, revision) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS events (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    project   TEXT NOT NULL,
    batch_id  TEXT NOT NULL,
    revision  INTEGER NOT NULL,
    task_id   TEXT,
    thread_id TEXT,
    run_id    TEXT,
    build     TEXT,
    kind      TEXT NOT NULL,
    at        TEXT NOT NULL,
    dedup_key TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS events_receipt
    ON events(project, batch_id, revision, seq);
"""


# --------------------------------------------------------------------------
# errors


class ReceiptError(Exception):
    """Base class for every fail-closed receipt/outbox rejection."""


class InvalidSummary(ReceiptError, ValueError):
    """The summary evidence, key, chat id or value is malformed."""


class InvalidDelivery(ReceiptError, ValueError):
    """A delivery/reconciliation request is malformed or out of order."""


class UnknownReceipt(ReceiptError, KeyError):
    """No outbox row exists for the requested batch revision."""


class ReceiptConflict(ReceiptError):
    """A key or receipt was reused with different content or identity."""


class InvalidTransition(ReceiptError):
    """The outbox row cannot take the requested action in its current state."""


class StaleDelivery(ReceiptError):
    """A send result belongs to an attempt that is no longer current."""


class UnverifiedReceipt(ReceiptError):
    """A transport response is not a verifiable Telegram receipt."""


class TransportError(Exception):
    """Base class for caller-supplied transport failures."""


class TransportUnavailable(TransportError):
    """The transport proves it did not send the message; retry is safe."""


class TransportRejected(TransportError):
    """The transport/server permanently rejected the message; do not retry."""


class TransportAmbiguous(TransportError):
    """The send may have happened; reconcile, never retry blindly."""


# --------------------------------------------------------------------------
# validation and canonical values


def _has_control(text: str) -> bool:
    return any(ord(char) < 32 or ord(char) == 127 for char in text)


def _text(
    value: object,
    field: str,
    *,
    optional: bool = False,
    limit: int = 512,
) -> str | None:
    if value is None and optional:
        return None
    if not isinstance(value, str):
        raise InvalidSummary(f"{field} must be a string")
    if not value.strip():
        raise InvalidSummary(f"{field} must not be empty")
    if len(value) > limit:
        raise InvalidSummary(f"{field} must be at most {limit} characters")
    if _has_control(value):
        raise InvalidSummary(f"{field} must not contain control characters")
    return value


def _message_text(value: object) -> str:
    """Validate a plain-text message; newlines are the only allowed control."""
    if not isinstance(value, str):
        raise InvalidSummary("text must be a string")
    if not value.strip():
        raise InvalidSummary("text must not be empty")
    if len(value) > MAX_MESSAGE_CHARS:
        raise InvalidSummary(
            f"text must be at most {MAX_MESSAGE_CHARS} characters"
        )
    if any(
        (ord(char) < 32 and char != "\n") or ord(char) == 127
        for char in value
    ):
        raise InvalidSummary("text must not contain control characters")
    return value


def _identifier(value: object, field: str) -> str:
    text = _text(value, field, limit=200)
    if not _ID_RE.match(text) or ".." in text:
        raise InvalidSummary(f"{field} is not a safe identifier: {text!r}")
    return text


def _token(value: object, field: str, *, limit: int = 128) -> str:
    text = _text(value, field, limit=limit)
    if not _TOKEN_RE.match(text):
        raise InvalidSummary(f"{field} is not a short machine token")
    return text


def _chat_id(value: object) -> str:
    if isinstance(value, bool):
        raise InvalidSummary("chat_id must be a Telegram chat id or @username")
    if isinstance(value, int):
        text = str(value)
    elif isinstance(value, str):
        text = value.strip()
    else:
        raise InvalidSummary("chat_id must be a Telegram chat id or @username")
    if not _CHAT_RE.match(text):
        raise InvalidSummary(f"chat_id is not a Telegram chat id or @username: {value!r}")
    return text


def _integer(
    value: object,
    field: str,
    *,
    minimum: int = 0,
    maximum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidSummary(f"{field} must be an integer")
    if value < minimum:
        raise InvalidSummary(f"{field} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise InvalidSummary(f"{field} must be <= {maximum}")
    return value


def utc_at(value: object) -> str:
    """Return a canonical ``YYYY-MM-DDTHH:MM:SSZ`` UTC timestamp.

    ``value`` may be a timezone-aware :class:`datetime` or an ISO-8601 string
    with an explicit offset (``Z`` is accepted).  Naive timestamps are
    rejected: a local wall clock must never be treated as UTC.
    """
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise InvalidSummary("at must not be empty")
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            moment = datetime.fromisoformat(text)
        except ValueError as exc:
            raise InvalidSummary(f"at is not an ISO-8601 timestamp: {value!r}") from exc
    else:
        raise InvalidSummary("at must be an ISO-8601 string or datetime")
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise InvalidSummary("at must include an explicit UTC offset")
    moment = moment.astimezone(timezone.utc).replace(microsecond=0)
    return moment.isoformat().replace("+00:00", "Z")


def _parse_at(value: str) -> datetime:
    """Parse a stored canonical timestamp back into an aware UTC datetime."""
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:  # pragma: no cover - defensive
        raise ReceiptError(f"corrupt stored timestamp: {value!r}") from exc


def _now(now: object) -> str:
    """Canonicalise a caller clock; ``None`` means the real UTC clock."""
    if now is None:
        return utc_at(datetime.now(timezone.utc))
    return utc_at(now)


def _default_clock() -> datetime:
    return datetime.now(timezone.utc)


def _digest(*parts: object) -> str:
    payload = "\x00".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _event_dedup(
    kind: str,
    key: tuple[str, str, int],
    attempt: int | None = None,
) -> str:
    """Stable dedup key that cannot collide when ids contain separators."""
    return _digest("event", kind, key[0], key[1], key[2], attempt)


def _safe_error(exc: BaseException) -> str:
    text = f"{type(exc).__name__}: {exc}".replace("\x00", " ")
    text = "".join(" " if _has_control(char) else char for char in text)
    text = " ".join(text.split())
    return text[:MAX_ERROR_CHARS] or type(exc).__name__


# --------------------------------------------------------------------------
# summary


@dataclass(frozen=True)
class Summary:
    """One evidenced closeout summary for a batch revision.

    ``status`` is the batch final status, never a worker transition.  The test
    counts are the final suite's own numbers; ``expected``/``done`` are batch
    membership progress and ``observed`` is the repository observation, kept
    separate so an 8-member batch cannot be reported as 15/15.
    """

    status: str
    passed: int
    failed: int
    skipped: int
    errors: int
    activation: str
    expected: int
    done: int
    observed: int | None = None
    suite: str | None = None

    def __post_init__(self) -> None:
        if self.status not in SUMMARY_STATUSES:
            raise InvalidSummary(
                f"status must be one of {list(SUMMARY_STATUSES)}, got {self.status!r}"
            )
        object.__setattr__(
            self, "passed", _integer(self.passed, "passed", maximum=MAX_COUNT)
        )
        object.__setattr__(
            self, "failed", _integer(self.failed, "failed", maximum=MAX_COUNT)
        )
        object.__setattr__(
            self, "skipped", _integer(self.skipped, "skipped", maximum=MAX_COUNT)
        )
        object.__setattr__(
            self, "errors", _integer(self.errors, "errors", maximum=MAX_COUNT)
        )
        if self.total > MAX_COUNT:
            raise InvalidSummary(f"total test count must be <= {MAX_COUNT}")
        if self.activation not in ACTIVATION_STATES:
            raise InvalidSummary(
                "activation must be one of "
                f"{list(ACTIVATION_STATES)}, got {self.activation!r}"
            )
        object.__setattr__(
            self,
            "expected",
            _integer(self.expected, "expected", minimum=1, maximum=MAX_EXPECTED),
        )
        object.__setattr__(
            self, "done", _integer(self.done, "done", maximum=self.expected)
        )
        if self.status == SUMMARY_COMPLETE and self.done != self.expected:
            raise InvalidSummary(
                "a complete batch summary must report done == expected"
            )
        if (
            self.status == SUMMARY_COMPLETE
            and self.observed is not None
            and self.observed < self.expected
        ):
            raise InvalidSummary(
                "a complete batch summary cannot observe fewer members than expected"
            )
        if self.observed is not None:
            object.__setattr__(
                self, "observed", _integer(self.observed, "observed", maximum=MAX_COUNT)
            )
        if self.suite is not None:
            object.__setattr__(self, "suite", _text(self.suite, "suite", limit=512))

    @property
    def total(self) -> int:
        return self.passed + self.failed + self.skipped + self.errors

    @property
    def progress(self) -> str:
        """Batch-scoped progress; never a repository total."""
        return f"{self.done}/{self.expected}"

    @property
    def ok(self) -> bool:
        """A complete batch whose final suite had no failure or error."""
        return self.status == SUMMARY_COMPLETE and self.failed == 0 and self.errors == 0

    def to_dict(self) -> dict:
        return {
            "status": self.status,
            "tests": self.total,
            "passed": self.passed,
            "failed": self.failed,
            "skipped": self.skipped,
            "errors": self.errors,
            "activation": self.activation,
            "expected": self.expected,
            "done": self.done,
            "observed": self.observed,
            "suite": self.suite,
        }

    @classmethod
    def from_dict(cls, value: Mapping) -> "Summary":
        """Rebuild a summary from :meth:`to_dict` output, failing closed."""
        if not isinstance(value, Mapping):
            raise InvalidSummary("summary must be a Summary or a mapping")
        allowed = {
            "status",
            "tests",
            "passed",
            "failed",
            "skipped",
            "errors",
            "activation",
            "expected",
            "done",
            "observed",
            "suite",
        }
        unknown = set(value) - allowed
        if unknown:
            raise InvalidSummary(f"summary has unknown keys: {sorted(unknown)}")
        summary = cls(
            status=value.get("status"),
            passed=value.get("passed"),
            failed=value.get("failed", 0),
            skipped=value.get("skipped", 0),
            errors=value.get("errors", 0),
            activation=value.get("activation"),
            expected=value.get("expected"),
            done=value.get("done"),
            observed=value.get("observed"),
            suite=value.get("suite"),
        )
        total = value.get("tests")
        if total is not None:
            total = _integer(total, "tests", maximum=MAX_COUNT)
            if total != summary.total:
                raise InvalidSummary(
                    f"summary tests total {total!r} does not equal the counted "
                    f"total {summary.total}"
                )
        return summary

    @classmethod
    def from_final_report(
        cls,
        final: object,
        *,
        passed: int,
        failed: int = 0,
        skipped: int = 0,
        errors: int = 0,
        activation: str = UNKNOWN,
    ) -> "Summary":
        """Build the summary from a ``close_batch.FinalReport`` mapping.

        ``final`` may be ``FinalReport`` or its ``to_dict()`` mapping.  Project,
        batch id and revision stay in the outbox key; only the reported status,
        suite, expected/done counts and observed total are copied.  The final
        suite counts are supplied explicitly because the batch final report
        does not execute the suite.
        """
        data = final.to_dict() if callable(getattr(final, "to_dict", None)) else final
        if not isinstance(data, Mapping):
            raise InvalidSummary("final report must be a mapping or FinalReport")
        counts = data.get("counts")
        if not isinstance(counts, Mapping):
            raise InvalidSummary("final report is missing counts")
        membership = data.get("membership")
        observed: object = None
        if isinstance(membership, Mapping):
            observed = membership.get("observed_count")
        elif "observed" in data:
            observed = data.get("observed")
        return cls(
            status=data.get("status"),
            passed=passed,
            failed=failed,
            skipped=skipped,
            errors=errors,
            activation=activation,
            expected=counts.get("expected"),
            done=counts.get("done"),
            observed=observed,
            suite=data.get("suite"),
        )


def _coerce_summary(value: object) -> Summary:
    if isinstance(value, Summary):
        return value
    if isinstance(value, Mapping):
        return Summary.from_dict(value)
    raise InvalidSummary("summary must be a Summary or a mapping")


def render_message(
    project: str,
    batch_id: str,
    revision: int,
    summary: Summary,
    reference: str,
) -> str:
    """Render the deterministic plain-text Telegram payload.

    The reference is part of the text so a transport adapter can reconcile an
    ambiguous send by searching the chat for it.  No secrets, chat ids or
    transport details appear in the message.
    """
    project = _identifier(project, "project")
    batch_id = _token(batch_id, "batch_id")
    revision = _integer(revision, "revision", minimum=1)
    if not isinstance(summary, Summary):
        raise InvalidSummary("summary must be a Summary")
    if not _REFERENCE_RE.match(reference):
        raise InvalidSummary(f"reference is not an outbox reference: {reference!r}")
    batch_line = f"batch: {summary.status} | progress {summary.progress}"
    if summary.observed is not None:
        batch_line += f" | observed {summary.observed}"
    lines = [
        f"SLP closeout | {project}/{batch_id} r{revision}",
        batch_line,
        "tests: "
        f"{summary.total} total, {summary.passed} passed, {summary.failed} failed, "
        f"{summary.skipped} skipped, {summary.errors} errors",
        f"activation: {summary.activation}",
    ]
    if summary.suite is not None:
        lines.append(f"suite: {summary.suite}")
    lines.append(f"receipt: {reference}")
    text = "\n".join(lines)
    if len(text) > MAX_MESSAGE_CHARS:
        raise InvalidSummary(f"message is longer than {MAX_MESSAGE_CHARS} characters")
    return text


# --------------------------------------------------------------------------
# transport-facing values


@dataclass(frozen=True)
class Envelope:
    """One message handed to a caller-supplied transport adapter."""

    project: str
    batch_id: str
    revision: int
    chat_id: str
    reference: str
    text: str
    attempt: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _identifier(self.project, "project"))
        object.__setattr__(self, "batch_id", _token(self.batch_id, "batch_id"))
        object.__setattr__(
            self, "revision", _integer(self.revision, "revision", minimum=1)
        )
        object.__setattr__(self, "chat_id", _chat_id(self.chat_id))
        object.__setattr__(self, "reference", _text(self.reference, "reference", limit=128))
        if not _REFERENCE_RE.match(self.reference):
            raise InvalidSummary(f"reference is not an outbox reference: {self.reference!r}")
        object.__setattr__(self, "text", _message_text(self.text))
        object.__setattr__(
            self, "attempt", _integer(self.attempt, "attempt", minimum=1)
        )

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "chat_id": self.chat_id,
            "reference": self.reference,
            "text": self.text,
            "attempt": self.attempt,
        }


@dataclass(frozen=True)
class Receipt:
    """A verified delivery receipt, matching Telegram's message identity."""

    reference: str
    message_id: int
    chat_id: str
    at: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "reference", _text(self.reference, "reference", limit=128))
        if not _TOKEN_RE.match(self.reference):
            raise UnverifiedReceipt("receipt reference is not a machine token")
        if isinstance(self.message_id, bool) or not isinstance(self.message_id, int):
            raise UnverifiedReceipt("receipt message_id must be an integer")
        if self.message_id < 1:
            raise UnverifiedReceipt("receipt message_id must be >= 1")
        object.__setattr__(self, "chat_id", _chat_id(self.chat_id))
        if self.at is not None:
            object.__setattr__(self, "at", utc_at(self.at))

    @classmethod
    def from_mapping(cls, value: Mapping) -> "Receipt":
        """Parse a transport response, accepting Telegram's ``result`` shape.

        Required identity: a reference, a positive integer message id and a
        chat id.  A bare ``{"ok": true}`` is not a receipt and is rejected, so
        an unacknowledged send can never be marked delivered.
        """
        if not isinstance(value, Mapping):
            raise UnverifiedReceipt("transport response must be a mapping")
        core = value.get("result", value)
        if not isinstance(core, Mapping):
            raise UnverifiedReceipt("transport result must be a mapping")
        message_id = core.get("message_id", core.get("id"))
        chat = core.get("chat_id", core.get("chat"))
        if isinstance(chat, Mapping):
            chat = chat.get("id")
        reference = core.get("reference", value.get("reference"))
        at = core.get("at", value.get("at"))
        if message_id is None or chat is None or reference is None:
            raise UnverifiedReceipt(
                "transport response is missing reference, chat_id or message_id"
            )
        return cls(
            reference=reference,
            message_id=message_id,
            chat_id=chat,
            at=at,
        )

    def to_dict(self) -> dict:
        return {
            "reference": self.reference,
            "message_id": self.message_id,
            "chat_id": self.chat_id,
            "at": self.at,
        }


def verify_receipt(value: object, envelope: Envelope, *, now: object) -> Receipt:
    """Return a receipt bound to ``envelope`` or raise :class:`UnverifiedReceipt`."""
    if isinstance(value, Receipt):
        receipt = value
    elif isinstance(value, Mapping):
        receipt = Receipt.from_mapping(value)
    else:
        raise UnverifiedReceipt("transport did not return a receipt mapping")
    if receipt.reference != envelope.reference:
        raise UnverifiedReceipt(
            f"receipt reference {receipt.reference!r} does not match "
            f"{envelope.reference!r}"
        )
    if receipt.chat_id != envelope.chat_id:
        raise UnverifiedReceipt(
            f"receipt chat {receipt.chat_id!r} does not match {envelope.chat_id!r}"
        )
    if receipt.at is None:
        receipt = replace(receipt, at=_now(now))
    return receipt


# --------------------------------------------------------------------------
# durable values


@dataclass(frozen=True)
class DeliveryAttempt:
    """One persisted send attempt and its outcome."""

    project: str
    batch_id: str
    revision: int
    attempt: int
    started_at: str
    outcome: str
    finished_at: str | None = None
    error: str | None = None
    receipt: Receipt | None = None
    note: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _identifier(self.project, "project"))
        object.__setattr__(self, "batch_id", _token(self.batch_id, "batch_id"))
        object.__setattr__(
            self, "revision", _integer(self.revision, "revision", minimum=1)
        )
        object.__setattr__(
            self, "attempt", _integer(self.attempt, "attempt", minimum=1)
        )
        object.__setattr__(self, "started_at", utc_at(self.started_at))
        if self.outcome not in ATTEMPT_OUTCOMES:
            raise InvalidDelivery(f"unknown attempt outcome: {self.outcome!r}")
        if self.outcome == DELIVERED and self.receipt is None:
            raise InvalidDelivery("a delivered attempt must carry a receipt")
        if self.outcome != DELIVERED and self.receipt is not None:
            raise InvalidDelivery("only a delivered attempt may carry a receipt")
        if self.outcome == ATTEMPT_SENDING and self.finished_at is not None:
            raise InvalidDelivery("an in-flight attempt cannot have finished_at")
        if self.outcome != ATTEMPT_SENDING and self.finished_at is None:
            raise InvalidDelivery("a finished attempt must have finished_at")
        if self.finished_at is not None:
            object.__setattr__(self, "finished_at", utc_at(self.finished_at))
        if self.error is not None:
            object.__setattr__(self, "error", _text(self.error, "error", limit=MAX_ERROR_CHARS))
        if self.receipt is not None and not isinstance(self.receipt, Receipt):
            raise InvalidDelivery("attempt receipt must be a Receipt")
        if self.note is not None:
            object.__setattr__(self, "note", _text(self.note, "note", limit=MAX_ERROR_CHARS))

    @property
    def delivered(self) -> bool:
        return self.outcome == DELIVERED

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "attempt": self.attempt,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "outcome": self.outcome,
            "error": self.error,
            "receipt": self.receipt.to_dict() if self.receipt is not None else None,
            "note": self.note,
        }


@dataclass(frozen=True)
class ReceiptRecord:
    """The durable outbox row for one batch revision."""

    project: str
    batch_id: str
    revision: int
    chat_id: str
    reference: str
    payload_sha256: str
    summary: Summary
    status: str
    attempts: int
    max_attempts: int
    next_attempt_at: str
    created_at: str
    updated_at: str
    sending_at: str | None = None
    token: str | None = None
    uncertain_at: str | None = None
    reconciled_at: str | None = None
    last_error: str | None = None
    receipt: Receipt | None = None
    delivered_at: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "project", _identifier(self.project, "project"))
        object.__setattr__(self, "batch_id", _token(self.batch_id, "batch_id"))
        object.__setattr__(
            self, "revision", _integer(self.revision, "revision", minimum=1)
        )
        object.__setattr__(self, "chat_id", _chat_id(self.chat_id))
        object.__setattr__(self, "reference", _text(self.reference, "reference", limit=128))
        if not _REFERENCE_RE.match(self.reference):
            raise InvalidSummary(f"reference is not an outbox reference: {self.reference!r}")
        if not _HEX_RE.match(self.payload_sha256):
            raise InvalidSummary("payload_sha256 must be 64 lowercase hex characters")
        if not isinstance(self.summary, Summary):
            raise InvalidSummary("record summary must be a Summary")
        if self.status not in STATUSES:
            raise InvalidDelivery(f"unknown outbox status: {self.status!r}")
        object.__setattr__(
            self,
            "attempts",
            _integer(self.attempts, "attempts", maximum=MAX_ATTEMPTS),
        )
        object.__setattr__(
            self,
            "max_attempts",
            _integer(self.max_attempts, "max_attempts", minimum=1, maximum=MAX_ATTEMPTS),
        )
        if self.attempts > self.max_attempts:
            raise InvalidDelivery("attempts cannot exceed max_attempts")
        if self.status != PENDING and self.attempts < 1:
            raise InvalidDelivery("a non-PENDING record must have at least one attempt")
        object.__setattr__(self, "next_attempt_at", utc_at(self.next_attempt_at))
        object.__setattr__(self, "created_at", utc_at(self.created_at))
        object.__setattr__(self, "updated_at", utc_at(self.updated_at))
        for field in ("sending_at", "uncertain_at", "reconciled_at", "delivered_at"):
            value = getattr(self, field)
            if value is not None:
                object.__setattr__(self, field, utc_at(value))
        if self.last_error is not None:
            object.__setattr__(
                self, "last_error", _text(self.last_error, "last_error", limit=MAX_ERROR_CHARS)
            )
        if self.receipt is not None and not isinstance(self.receipt, Receipt):
            raise InvalidDelivery("record receipt must be a Receipt")
        if self.status == SENDING and self.sending_at is None:
            raise InvalidDelivery("a SENDING record must have sending_at")
        if self.status != SENDING and self.sending_at is not None:
            raise InvalidDelivery("only a SENDING record may have sending_at")
        if self.token is not None:
            object.__setattr__(self, "token", _text(self.token, "token", limit=128))
            if not _TOKEN_RE.match(self.token):
                raise InvalidDelivery("token is not a machine token")
        if self.status != SENDING and self.token is not None:
            raise InvalidDelivery("only a SENDING record may carry a fencing token")
        if self.status == DELIVERED:
            if self.receipt is None or self.delivered_at is None:
                raise InvalidDelivery("a DELIVERED record must carry receipt and time")
            if self.receipt.reference != self.reference:
                raise InvalidDelivery("delivered receipt reference does not match")
            if self.receipt.chat_id != self.chat_id:
                raise InvalidDelivery("delivered receipt chat does not match")
        elif self.receipt is not None or self.delivered_at is not None:
            raise InvalidDelivery("only a DELIVERED record may carry a receipt")

    @property
    def key(self) -> tuple[str, str, int]:
        return (self.project, self.batch_id, self.revision)

    @property
    def delivered(self) -> bool:
        return self.status == DELIVERED

    @property
    def terminal(self) -> bool:
        return self.status in TERMINAL

    @property
    def due_at(self) -> datetime:
        return _parse_at(self.next_attempt_at)

    def text(self) -> str:
        return render_message(
            self.project, self.batch_id, self.revision, self.summary, self.reference
        )

    def to_dict(self) -> dict:
        return {
            "project": self.project,
            "batch_id": self.batch_id,
            "revision": self.revision,
            "chat_id": self.chat_id,
            "reference": self.reference,
            "payload_sha256": self.payload_sha256,
            "summary": self.summary.to_dict(),
            "status": self.status,
            "attempts": self.attempts,
            "max_attempts": self.max_attempts,
            "next_attempt_at": self.next_attempt_at,
            "sending_at": self.sending_at,
            "token": self.token,
            "uncertain_at": self.uncertain_at,
            "reconciled_at": self.reconciled_at,
            "last_error": self.last_error,
            "receipt": self.receipt.to_dict() if self.receipt is not None else None,
            "delivered_at": self.delivered_at,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "text": self.text(),
        }


@dataclass(frozen=True)
class DeliveryResult:
    """The outcome of one delivery or reconciliation action."""

    record: ReceiptRecord
    outcome: str
    event: dict | None = None
    error: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.record, ReceiptRecord):
            raise InvalidDelivery("result record must be a ReceiptRecord")
        if self.outcome not in OUTCOMES:
            raise InvalidDelivery(f"unknown delivery outcome: {self.outcome!r}")
        if self.event is not None and tuple(self.event) != EVENT_KEYS:
            raise InvalidDelivery("result event does not match the canonical schema")
        if self.error is not None:
            object.__setattr__(self, "error", _text(self.error, "error", limit=MAX_ERROR_CHARS))

    @property
    def delivered(self) -> bool:
        return self.record.status == DELIVERED

    @property
    def ok(self) -> bool:
        return self.outcome in (OUTCOME_DELIVERED, OUTCOME_DUPLICATE)

    def to_dict(self) -> dict:
        return {
            "record": self.record.to_dict(),
            "outcome": self.outcome,
            "delivered": self.delivered,
            "ok": self.ok,
            "event": dict(self.event) if self.event is not None else None,
            "error": self.error,
        }


# --------------------------------------------------------------------------
# outbox


class ReceiptOutbox:
    """SQLite final-summary outbox with bounded, verified delivery.

    Use one instance per thread or process, like ``slp.store.Store``:
    cross-process actions are serialised by ``BEGIN IMMEDIATE`` and WAL.  The
    connection is opened in autocommit mode and every mutator uses an explicit
    transaction.  The clock is injectable; every mutating call also accepts an
    explicit ``now`` so replay is deterministic.
    """

    def __init__(
        self,
        db_path: str | Path,
        *,
        clock: Callable[[], datetime] | None = None,
        timeout: float = 5.0,
        max_attempts: int = 3,
        backoff_seconds: int = 30,
        backoff_max_seconds: int = 3600,
        send_timeout_seconds: int = 300,
    ) -> None:
        self.path = str(db_path)
        self.timeout = float(timeout)
        if self.timeout <= 0:
            raise InvalidDelivery("timeout must be > 0")
        self.clock = clock or _default_clock
        if not callable(self.clock):
            raise InvalidDelivery("clock must be callable")
        self.max_attempts = _integer(
            max_attempts, "max_attempts", minimum=1, maximum=MAX_ATTEMPTS
        )
        self.backoff_seconds = _integer(
            backoff_seconds, "backoff_seconds", maximum=MAX_BACKOFF_SECONDS
        )
        self.backoff_max_seconds = _integer(
            backoff_max_seconds, "backoff_max_seconds", maximum=MAX_BACKOFF_SECONDS
        )
        if self.backoff_max_seconds < self.backoff_seconds:
            raise InvalidDelivery("backoff_max_seconds must be >= backoff_seconds")
        self.send_timeout_seconds = _integer(
            send_timeout_seconds,
            "send_timeout_seconds",
            minimum=1,
            maximum=MAX_SEND_TIMEOUT_SECONDS,
        )
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            self.path, timeout=self.timeout, isolation_level=None
        )
        self._conn.row_factory = sqlite3.Row
        try:
            self._conn.execute(f"PRAGMA busy_timeout={int(self.timeout * 1000)}")
            self._conn.execute("PRAGMA foreign_keys=ON")
            try:
                self._exec_retry("PRAGMA journal_mode=WAL")
                self._exec_retry("PRAGMA synchronous=NORMAL")
            except ReceiptError:
                pass
            self._script_retry(_SCHEMA)
            with self._tx():
                row = self._conn.execute(
                    "SELECT value FROM meta WHERE key='schema_version'"
                ).fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO meta(key, value) VALUES('schema_version', ?)",
                        (str(SCHEMA_VERSION),),
                    )
                elif int(row["value"]) != SCHEMA_VERSION:
                    raise InvalidDelivery(
                        f"unsupported receipt schema version {row['value']} "
                        f"(expected {SCHEMA_VERSION})"
                    )
        except Exception:
            self._conn.close()
            raise

    # -- connection / clock -------------------------------------------------

    def _exec_retry(self, sql: str, params: tuple = ()) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.execute(sql, params)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise ReceiptError(str(exc)) from exc
                time.sleep(0.01)

    def _script_retry(self, script: str) -> None:
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.executescript(script)
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise ReceiptError(str(exc)) from exc
                time.sleep(0.01)

    @contextmanager
    def _tx(self):
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or time.monotonic() >= deadline:
                    raise ReceiptError(str(exc)) from exc
                time.sleep(0.01)
        try:
            yield
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        else:
            self._conn.execute("COMMIT")

    def now(self) -> datetime:
        moment = self.clock()
        if not isinstance(moment, datetime):
            raise InvalidDelivery("clock must return a datetime")
        if moment.tzinfo is None or moment.utcoffset() is None:
            raise InvalidDelivery("clock must return a timezone-aware datetime")
        return moment.astimezone(timezone.utc)

    def _now_iso(self) -> str:
        return utc_at(self.now())

    def _at(self, now: object) -> str:
        return self._now_iso() if now is None else _now(now)

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "ReceiptOutbox":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # -- keys and row conversion -------------------------------------------

    @staticmethod
    def _key(value: object) -> tuple[str, str, int]:
        if isinstance(value, ReceiptRecord):
            return value.key
        if isinstance(value, Mapping):
            project = value.get("project")
            batch_id = value.get("batch_id")
            revision = value.get("revision")
        elif isinstance(value, (tuple, list)):
            if len(value) != 3:
                raise InvalidDelivery("key must be (project, batch_id, revision)")
            project, batch_id, revision = value
        else:
            raise InvalidDelivery("key must be a tuple or mapping")
        return (
            _identifier(project, "project"),
            _token(batch_id, "batch_id"),
            _integer(revision, "revision", minimum=1),
        )

    def key_of(self, value: object) -> tuple[str, str, int]:
        """Validate and return a public outbox key."""
        return self._key(value)

    def _row(self, key: tuple[str, str, int]) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM receipts WHERE project=? AND batch_id=? AND revision=?",
            key,
        ).fetchone()
        if row is None:
            raise UnknownReceipt(f"unknown receipt {key[0]}/{key[1]}@{key[2]}")
        return row

    @staticmethod
    def _receipt_from_json(value: str | None) -> Receipt | None:
        if value is None:
            return None
        try:
            data = json.loads(value)
        except (TypeError, ValueError) as exc:
            raise ReceiptError("corrupt stored receipt JSON") from exc
        if not isinstance(data, Mapping):
            raise ReceiptError("corrupt stored receipt JSON")
        return Receipt.from_mapping(data)

    def _record(self, row: sqlite3.Row) -> ReceiptRecord:
        try:
            summary_data = json.loads(row["summary_json"])
        except (TypeError, ValueError) as exc:
            raise ReceiptError("corrupt stored summary JSON") from exc
        summary = Summary.from_dict(summary_data)
        return ReceiptRecord(
            project=row["project"],
            batch_id=row["batch_id"],
            revision=row["revision"],
            chat_id=row["chat_id"],
            reference=row["reference"],
            payload_sha256=row["payload_sha256"],
            summary=summary,
            status=row["status"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            next_attempt_at=row["next_attempt_at"],
            sending_at=row["sending_at"],
            token=row["token"],
            uncertain_at=row["uncertain_at"],
            reconciled_at=row["reconciled_at"],
            last_error=row["last_error"],
            receipt=self._receipt_from_json(row["receipt_json"]),
            delivered_at=row["delivered_at"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    @staticmethod
    def _event(row: sqlite3.Row) -> dict:
        return {
            "project": row["project"],
            "batch_id": row["batch_id"],
            "revision": row["revision"],
            "task_id": row["task_id"],
            "thread_id": row["thread_id"],
            "run_id": row["run_id"],
            "build": row["build"],
            "kind": row["kind"],
            "at": row["at"],
        }

    def _emit(
        self,
        key: tuple[str, str, int],
        kind: str,
        at: str,
        dedup_key: str,
    ) -> dict | None:
        if kind not in EVENT_KINDS:
            raise InvalidDelivery(f"unknown event kind: {kind!r}")
        cursor = self._conn.execute(
            "INSERT OR IGNORE INTO events("
            "project, batch_id, revision, task_id, thread_id, run_id, build, "
            "kind, at, dedup_key) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                key[0],
                key[1],
                key[2],
                None,
                None,
                None,
                None,
                kind,
                at,
                dedup_key,
            ),
        )
        if cursor.rowcount != 1:
            return None
        row = self._conn.execute(
            "SELECT * FROM events WHERE dedup_key=?", (dedup_key,)
        ).fetchone()
        return self._event(row)

    # -- publish ------------------------------------------------------------

    def publish(
        self,
        project: str,
        batch_id: str,
        revision: int,
        summary: Summary | Mapping,
        *,
        chat_id: object,
        max_attempts: int | None = None,
        now: object = None,
    ) -> ReceiptRecord:
        """Freeze one summary for a batch revision and queue it for delivery.

        Replaying the identical summary/chat/attempt budget is a no-op and
        emits no second event.  Reusing the same revision with different
        content fails closed with :class:`ReceiptConflict`; a final summary is
        never silently replaced after it may have been sent.
        """
        key = self._key((project, batch_id, revision))
        summary = _coerce_summary(summary)
        chat = _chat_id(chat_id)
        limit = (
            self.max_attempts
            if max_attempts is None
            else _integer(max_attempts, "max_attempts", minimum=1, maximum=MAX_ATTEMPTS)
        )
        at = self._at(now)
        summary_json = json.dumps(
            summary.to_dict(), sort_keys=True, separators=(",", ":")
        )
        payload_sha256 = _digest(key[0], key[1], key[2], summary_json)
        reference = "slp-rcpt-" + _digest(
            key[0], key[1], key[2], payload_sha256
        )[:16]
        # Rendering validates the final message length before any write.
        render_message(key[0], key[1], key[2], summary, reference)
        with self._tx():
            row = self._conn.execute(
                "SELECT * FROM receipts WHERE project=? AND batch_id=? AND revision=?",
                key,
            ).fetchone()
            if row is not None:
                existing = self._record(row)
                if (
                    existing.chat_id != chat
                    or existing.payload_sha256 != payload_sha256
                    or existing.max_attempts != limit
                    or existing.reference != reference
                ):
                    raise ReceiptConflict(
                        "receipt revision already exists with different summary, "
                        "chat or attempt budget"
                    )
                return existing
            self._conn.execute(
                "INSERT INTO receipts("
                "project, batch_id, revision, chat_id, reference, payload_sha256, "
                "summary_json, status, attempts, max_attempts, next_attempt_at, "
                "created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    key[0],
                    key[1],
                    key[2],
                    chat,
                    reference,
                    payload_sha256,
                    summary_json,
                    PENDING,
                    0,
                    limit,
                    at,
                    at,
                    at,
                ),
            )
            self._emit(key, EVENT_QUEUED, at, _event_dedup(EVENT_QUEUED, key))
            return self._record(self._row(key))

    # -- read views ---------------------------------------------------------

    def get(self, key: object) -> ReceiptRecord:
        """Return the outbox row for one batch revision."""
        return self._record(self._row(self._key(key)))

    def exists(self, key: object) -> bool:
        try:
            self.get(key)
        except UnknownReceipt:
            return False
        return True

    def due(self, *, now: object = None) -> tuple[ReceiptRecord, ...]:
        """Rows eligible for a send attempt at ``now``, oldest first."""
        at = self._at(now)
        rows = self._conn.execute(
            "SELECT * FROM receipts "
            "WHERE status IN ('PENDING','RETRY') AND next_attempt_at <= ? "
            "ORDER BY next_attempt_at, created_at, project, batch_id, revision",
            (at,),
        ).fetchall()
        return tuple(self._record(row) for row in rows)

    def attempts(self, key: object) -> tuple[DeliveryAttempt, ...]:
        """Persisted attempt ledger for one batch revision, in order."""
        project, batch_id, revision = self._key(key)
        rows = self._conn.execute(
            "SELECT * FROM delivery_attempts "
            "WHERE project=? AND batch_id=? AND revision=? ORDER BY attempt",
            (project, batch_id, revision),
        ).fetchall()
        result = []
        for row in rows:
            result.append(
                DeliveryAttempt(
                    project=row["project"],
                    batch_id=row["batch_id"],
                    revision=row["revision"],
                    attempt=row["attempt"],
                    started_at=row["started_at"],
                    outcome=row["outcome"],
                    finished_at=row["finished_at"],
                    error=row["error"],
                    receipt=self._receipt_from_json(row["receipt_json"]),
                    note=row["note"],
                )
            )
        return tuple(result)

    def events(
        self,
        project: str | None = None,
        batch_id: str | None = None,
        revision: int | None = None,
        *,
        kind: str | None = None,
        after: int = 0,
        limit: int = 100,
    ) -> tuple[dict, ...]:
        """Return canonical events in sequence order, with optional filters."""
        after = _integer(after, "after", maximum=2**63 - 1)
        limit = _integer(limit, "limit", minimum=1, maximum=1000)
        clauses: list[str] = ["seq > ?"]
        params: list[object] = [after]
        if project is not None:
            clauses.append("project = ?")
            params.append(_identifier(project, "project"))
        if batch_id is not None:
            clauses.append("batch_id = ?")
            params.append(_token(batch_id, "batch_id"))
        if revision is not None:
            clauses.append("revision = ?")
            params.append(_integer(revision, "revision", minimum=1))
        if kind is not None:
            if kind not in EVENT_KINDS:
                raise InvalidDelivery(f"unknown event kind: {kind!r}")
            clauses.append("kind = ?")
            params.append(kind)
        params.append(limit)
        rows = self._conn.execute(
            "SELECT * FROM events WHERE " + " AND ".join(clauses) + " ORDER BY seq LIMIT ?",
            tuple(params),
        ).fetchall()
        return tuple(self._event(row) for row in rows)

    # -- delivery -----------------------------------------------------------

    def _envelope(self, record: ReceiptRecord, attempt: int) -> Envelope:
        return Envelope(
            project=record.project,
            batch_id=record.batch_id,
            revision=record.revision,
            chat_id=record.chat_id,
            reference=record.reference,
            text=record.text(),
            attempt=attempt,
        )

    def _backoff(self, attempt: int) -> int:
        seconds = self.backoff_seconds * (2 ** (attempt - 1))
        return min(seconds, self.backoff_max_seconds)

    @staticmethod
    def _send(transport: object, envelope: Envelope) -> object:
        sender = getattr(transport, "send", None)
        if sender is None:
            if not callable(transport):
                raise InvalidDelivery(
                    "transport must be callable or provide a callable send()"
                )
            sender = transport
        if not callable(sender):
            raise InvalidDelivery("transport.send must be callable")
        return sender(envelope)

    @staticmethod
    def _lookup(transport: object, envelope: Envelope) -> object:
        lookup = getattr(transport, "lookup", None)
        if lookup is None:
            if callable(transport):
                lookup = transport
            else:
                raise InvalidDelivery(
                    "lookup transport must be callable or provide lookup()"
                )
        if not callable(lookup):
            raise InvalidDelivery("transport.lookup must be callable")
        return lookup(envelope)

    def _claim(
        self,
        key: tuple[str, str, int],
        at: str,
    ) -> tuple[int, str, Envelope] | DeliveryResult:
        """Claim one attempt atomically or return the non-send result."""
        with self._tx():
            record = self._record(self._row(key))
            if record.status == DELIVERED:
                return DeliveryResult(record, OUTCOME_DUPLICATE)
            if record.status == UNCERTAIN:
                return DeliveryResult(
                    record,
                    OUTCOME_UNCERTAIN,
                    error="ambiguous send; reconcile before retrying",
                )
            if record.status == FAILED:
                return DeliveryResult(record, OUTCOME_FAILED, error=record.last_error)
            if record.status == SENDING:
                return DeliveryResult(
                    record,
                    OUTCOME_IN_FLIGHT,
                    error="another send attempt is in flight",
                )
            if record.next_attempt_at > at:
                return DeliveryResult(record, OUTCOME_NOT_DUE)
            if record.attempts >= record.max_attempts:
                self._conn.execute(
                    "UPDATE receipts SET status=?, next_attempt_at=?, "
                    "last_error=?, updated_at=? "
                    "WHERE project=? AND batch_id=? AND revision=?",
                    (
                        FAILED,
                        at,
                        "attempt budget exhausted before send",
                        at,
                        *key,
                    ),
                )
                event = self._emit(
                    key,
                    EVENT_FAILED,
                    at,
                    _event_dedup(EVENT_FAILED, key),
                )
                updated = self._record(self._row(key))
                return DeliveryResult(
                    updated,
                    OUTCOME_FAILED,
                    event=event,
                    error="attempt budget exhausted before send",
                )
            attempt = record.attempts + 1
            token = _digest(*key, attempt, record.reference)[:32]
            self._conn.execute(
                "UPDATE receipts SET status=?, attempts=?, sending_at=?, token=?, "
                "updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=?",
                (SENDING, attempt, at, token, at, *key),
            )
            self._conn.execute(
                "INSERT INTO delivery_attempts("
                "project, batch_id, revision, attempt, started_at, outcome) "
                "VALUES (?,?,?,?,?,?)",
                (*key, attempt, at, ATTEMPT_SENDING),
            )
            envelope = self._envelope(record, attempt)
            return attempt, token, envelope

    def deliver(
        self,
        key: object,
        transport: object,
        *,
        now: object = None,
    ) -> DeliveryResult:
        """Make one bounded send attempt through ``transport``.

        The transport is called outside the SQLite transaction and only after
        the attempt is durably claimed.  A verified receipt is required to
        reach ``DELIVERED``; an unavailable transport schedules a retry, a
        permanent rejection fails the row, and any ambiguous/unverified result
        becomes ``UNCERTAIN`` without an automatic resend.
        """
        key = self._key(key)
        at = self._at(now)
        self.recover(now=at)
        claimed = self._claim(key, at)
        if isinstance(claimed, DeliveryResult):
            return claimed
        attempt, token, envelope = claimed
        try:
            raw = self._send(transport, envelope)
            receipt = verify_receipt(raw, envelope, now=at)
        except TransportRejected as exc:
            return self._finish_retry(
                key, attempt, token, _safe_error(exc), at, terminal=True
            )
        except TransportUnavailable as exc:
            return self._finish_retry(
                key, attempt, token, _safe_error(exc), at, terminal=False
            )
        except (TransportAmbiguous, UnverifiedReceipt, ReceiptConflict) as exc:
            return self._finish_uncertain(key, attempt, token, _safe_error(exc), at)
        except InvalidDelivery as exc:
            # The transport object itself is unusable, so nothing was sent.
            return self._finish_retry(
                key, attempt, token, _safe_error(exc), at, terminal=False
            )
        except Exception as exc:  # noqa: BLE001 - unknown outcome is never retried
            return self._finish_uncertain(key, attempt, token, _safe_error(exc), at)
        try:
            return self._finish_delivered(key, attempt, token, receipt, at)
        except ReceiptConflict as exc:
            return self._finish_uncertain(key, attempt, token, _safe_error(exc), at)
        except StaleDelivery as exc:
            current = self.get(key)
            if current.status == DELIVERED:
                return DeliveryResult(current, OUTCOME_DUPLICATE)
            return DeliveryResult(current, OUTCOME_UNCERTAIN, error=_safe_error(exc))

    def deliver_due(
        self,
        transport: object,
        *,
        now: object = None,
        limit: int = 10,
    ) -> tuple[DeliveryResult, ...]:
        """Recover stale sends, then attempt every due row, oldest first."""
        at = self._at(now)
        limit = _integer(limit, "limit", minimum=1, maximum=100)
        self.recover(now=at)
        results = []
        for record in self.due(now=at)[:limit]:
            results.append(self.deliver(record.key, transport, now=at))
        return tuple(results)

    def _finish_retry(
        self,
        key: tuple[str, str, int],
        attempt: int,
        token: str,
        error: str,
        at: str,
        *,
        terminal: bool,
    ) -> DeliveryResult:
        with self._tx():
            record = self._record(self._row(key))
            if record.status == UNCERTAIN and record.attempts == attempt:
                return DeliveryResult(record, OUTCOME_UNCERTAIN, error=error)
            if record.status != SENDING or record.attempts != attempt:
                raise InvalidTransition("send attempt is no longer current")
            if record.token != token:
                raise InvalidTransition("send attempt fencing token does not match")
            failed = terminal or attempt >= record.max_attempts
            if failed:
                next_at = at
                status = FAILED
                event = self._emit(
                    key, EVENT_FAILED, at, _event_dedup(EVENT_FAILED, key)
                )
                note = "permanent rejection" if terminal else "attempt budget exhausted"
            else:
                next_at = utc_at(_parse_at(at) + timedelta(seconds=self._backoff(attempt)))
                status = RETRY
                event = self._emit(
                    key,
                    EVENT_RETRY,
                    at,
                    _event_dedup(EVENT_RETRY, key, attempt),
                )
                note = None
            self._conn.execute(
                "UPDATE receipts SET status=?, next_attempt_at=?, sending_at=NULL, "
                "token=NULL, last_error=?, updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=?",
                (status, next_at, error, at, *key),
            )
            self._conn.execute(
                "UPDATE delivery_attempts SET finished_at=?, outcome=?, error=?, note=? "
                "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                (at, status, error, note, *key, attempt),
            )
            updated = self._record(self._row(key))
            return DeliveryResult(
                updated,
                OUTCOME_FAILED if failed else OUTCOME_RETRY,
                event=event,
                error=error,
            )

    def _finish_uncertain(
        self,
        key: tuple[str, str, int],
        attempt: int,
        token: str | None,
        error: str,
        at: str,
    ) -> DeliveryResult:
        with self._tx():
            record = self._record(self._row(key))
            if record.status == UNCERTAIN and record.attempts == attempt:
                return DeliveryResult(record, OUTCOME_UNCERTAIN, error=error)
            if record.status == DELIVERED:
                return DeliveryResult(record, OUTCOME_DUPLICATE)
            if record.status != SENDING or record.attempts != attempt:
                raise InvalidTransition("send attempt is no longer current")
            if token is not None and record.token != token:
                raise InvalidTransition("send attempt fencing token does not match")
            self._conn.execute(
                "UPDATE receipts SET status=?, next_attempt_at=?, sending_at=NULL, "
                "token=NULL, uncertain_at=?, last_error=?, updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=?",
                (UNCERTAIN, at, at, error, at, *key),
            )
            self._conn.execute(
                "UPDATE delivery_attempts SET finished_at=?, outcome=?, error=?, note=? "
                "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                (at, UNCERTAIN, error, "outcome unknown; reconcile before retrying", *key, attempt),
            )
            event = self._emit(
                key,
                EVENT_UNCERTAIN,
                at,
                _event_dedup(EVENT_UNCERTAIN, key, attempt),
            )
            updated = self._record(self._row(key))
            return DeliveryResult(updated, OUTCOME_UNCERTAIN, event=event, error=error)

    def _finish_delivered(
        self,
        key: tuple[str, str, int],
        attempt: int,
        token: str | None,
        receipt: Receipt,
        at: str,
        *,
        source: str = "send",
    ) -> DeliveryResult:
        if not isinstance(receipt, Receipt):
            raise UnverifiedReceipt("delivery requires a verified Receipt")
        with self._tx():
            record = self._record(self._row(key))
            if record.status == DELIVERED:
                if (
                    record.receipt is not None
                    and record.receipt.message_id == receipt.message_id
                    and record.receipt.chat_id == receipt.chat_id
                    and record.receipt.reference == receipt.reference
                ):
                    return DeliveryResult(record, OUTCOME_DUPLICATE)
                raise ReceiptConflict("row is already delivered with another receipt")
            if record.attempts != attempt:
                raise StaleDelivery("a newer send attempt exists")
            if record.status == SENDING and token is not None and record.token != token:
                raise StaleDelivery("send attempt fencing token does not match")
            if record.status not in (SENDING, UNCERTAIN):
                raise StaleDelivery(f"row is {record.status}, not awaiting a receipt")
            other = self._conn.execute(
                "SELECT project, batch_id, revision FROM receipts "
                "WHERE receipt_chat_id=? AND receipt_message_id=? "
                "AND NOT (project=? AND batch_id=? AND revision=?)",
                (
                    receipt.chat_id,
                    receipt.message_id,
                    key[0],
                    key[1],
                    key[2],
                ),
            ).fetchone()
            if other is not None:
                raise ReceiptConflict(
                    "receipt message_id is already recorded for "
                    f"{other['project']}/{other['batch_id']}@{other['revision']}"
                )
            receipt_json = json.dumps(
                receipt.to_dict(), sort_keys=True, separators=(",", ":")
            )
            reconciled_at = at if source == "reconcile" else record.reconciled_at
            self._conn.execute(
                "UPDATE receipts SET status=?, sending_at=NULL, token=NULL, "
                "receipt_json=?, receipt_message_id=?, receipt_chat_id=?, "
                "delivered_at=?, reconciled_at=?, updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=?",
                (
                    DELIVERED,
                    receipt_json,
                    receipt.message_id,
                    receipt.chat_id,
                    at,
                    reconciled_at,
                    at,
                    *key,
                ),
            )
            self._conn.execute(
                "UPDATE delivery_attempts SET finished_at=?, outcome=?, error=NULL, "
                "receipt_json=?, note=? "
                "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                (
                    at,
                    DELIVERED,
                    receipt_json,
                    "verified receipt recorded"
                    if source == "send"
                    else "verified receipt found by reconciliation",
                    *key,
                    attempt,
                ),
            )
            event = self._emit(
                key,
                EVENT_DELIVERED,
                at,
                _event_dedup(EVENT_DELIVERED, key),
            )
            updated = self._record(self._row(key))
            return DeliveryResult(updated, OUTCOME_DELIVERED, event=event)

    # -- recovery and reconciliation ---------------------------------------

    def recover(self, *, now: object = None) -> tuple[ReceiptRecord, ...]:
        """Turn stale in-flight sends into ``UNCERTAIN``; never resend.

        A send that was claimed but did not finish within
        ``send_timeout_seconds`` may have reached Telegram.  It must be
        reconciled, not retried.  Repeating ``recover`` is idempotent.
        """
        at = self._at(now)
        cutoff = utc_at(
            _parse_at(at) - timedelta(seconds=self.send_timeout_seconds)
        )
        rows = self._conn.execute(
            "SELECT * FROM receipts WHERE status=? AND sending_at <= ? "
            "ORDER BY sending_at, project, batch_id, revision",
            (SENDING, cutoff),
        ).fetchall()
        recovered: list[ReceiptRecord] = []
        for row in rows:
            project, batch_id, revision = (
                row["project"],
                row["batch_id"],
                row["revision"],
            )
            key = (project, batch_id, revision)
            attempt = row["attempts"]
            with self._tx():
                current = self._conn.execute(
                    "SELECT * FROM receipts WHERE project=? AND batch_id=? "
                    "AND revision=? AND status=? AND sending_at <= ?",
                    (*key, SENDING, cutoff),
                ).fetchone()
                if current is None:
                    continue
                error = "send did not finish; outcome unknown, reconcile before retrying"
                self._conn.execute(
                    "UPDATE receipts SET status=?, next_attempt_at=?, sending_at=NULL, "
                    "token=NULL, uncertain_at=?, last_error=?, updated_at=? "
                    "WHERE project=? AND batch_id=? AND revision=?",
                    (UNCERTAIN, at, at, error, at, *key),
                )
                self._conn.execute(
                    "UPDATE delivery_attempts SET finished_at=?, outcome=?, error=?, "
                    "note=? "
                    "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                    (at, UNCERTAIN, error, "recovered after send timeout", *key, attempt),
                )
                self._emit(
                    key,
                    EVENT_UNCERTAIN,
                    at,
                    _event_dedup(EVENT_UNCERTAIN, key, attempt),
                )
                recovered.append(self._record(self._row(key)))
        return tuple(recovered)

    def reconcile(
        self,
        key: object,
        *,
        receipt: Receipt | Mapping | None = None,
        lookup: object | None = None,
        now: object = None,
    ) -> DeliveryResult:
        """Resolve one ``UNCERTAIN`` send with verified evidence.

        Pass exactly one of:

        ``receipt``
            A verified receipt that was found out of band.  It is checked
            against the row's exact reference and chat before ``DELIVERED``.
        ``lookup``
            A callable or object with ``lookup(envelope)``.  It must return a
            verified receipt, or ``None`` to *prove* the message is absent.
            Only a proven-absent result returns the row to ``RETRY`` (bounded
            by the attempt budget); any other error leaves it ``UNCERTAIN``.

        A row is never reconciled from ``PENDING``/``RETRY``/``FAILED`` and no
        new attempt is claimed by reconciliation itself.
        """
        if (receipt is None) == (lookup is None):
            raise InvalidDelivery("pass exactly one of receipt= or lookup=")
        key = self._key(key)
        at = self._at(now)
        self.recover(now=at)
        record = self.get(key)
        if record.status == DELIVERED:
            if receipt is None:
                return DeliveryResult(record, OUTCOME_DUPLICATE)
            envelope = self._envelope(record, record.attempts)
            given = verify_receipt(receipt, envelope, now=at)
            if (
                record.receipt is not None
                and record.receipt.message_id == given.message_id
                and record.receipt.chat_id == given.chat_id
                and record.receipt.reference == given.reference
            ):
                return DeliveryResult(record, OUTCOME_DUPLICATE)
            raise ReceiptConflict("row is already delivered with another receipt")
        if record.status == SENDING:
            return DeliveryResult(
                record, OUTCOME_IN_FLIGHT, error="send attempt is still in flight"
            )
        if record.status != UNCERTAIN:
            raise InvalidTransition(
                f"only UNCERTAIN sends can be reconciled, row is {record.status}"
            )
        envelope = self._envelope(record, record.attempts)
        if receipt is not None:
            verified = verify_receipt(receipt, envelope, now=at)
            try:
                return self._finish_delivered(
                    key,
                    record.attempts,
                    None,
                    verified,
                    at,
                    source="reconcile",
                )
            except (ReceiptConflict, StaleDelivery) as exc:
                current = self.get(key)
                return DeliveryResult(
                    current, OUTCOME_UNCERTAIN, error=_safe_error(exc)
                )
        # lookup is not None
        try:
            found = self._lookup(lookup, envelope)
        except (TransportAmbiguous, TransportUnavailable, TransportRejected) as exc:
            return DeliveryResult(record, OUTCOME_UNCERTAIN, error=_safe_error(exc))
        except Exception as exc:  # noqa: BLE001 - a failed lookup proves nothing
            return DeliveryResult(record, OUTCOME_UNCERTAIN, error=_safe_error(exc))
        if found is None:
            return self._finish_absent(key, record.attempts, at)
        try:
            verified = verify_receipt(found, envelope, now=at)
            return self._finish_delivered(
                key,
                record.attempts,
                None,
                verified,
                at,
                source="reconcile",
            )
        except (UnverifiedReceipt, TransportAmbiguous) as exc:
            current = self.get(key)
            return DeliveryResult(current, OUTCOME_UNCERTAIN, error=_safe_error(exc))
        except (ReceiptConflict, StaleDelivery) as exc:
            current = self.get(key)
            return DeliveryResult(current, OUTCOME_UNCERTAIN, error=_safe_error(exc))

    def _finish_absent(
        self,
        key: tuple[str, str, int],
        attempt: int,
        at: str,
    ) -> DeliveryResult:
        with self._tx():
            record = self._record(self._row(key))
            if record.status == DELIVERED:
                return DeliveryResult(record, OUTCOME_DUPLICATE)
            if record.status == SENDING:
                return DeliveryResult(record, OUTCOME_IN_FLIGHT)
            if record.status != UNCERTAIN or record.attempts != attempt:
                raise InvalidTransition("send is no longer uncertain")
            error = "reconciliation confirmed the message was not sent"
            if attempt >= record.max_attempts:
                self._conn.execute(
                    "UPDATE receipts SET status=?, next_attempt_at=?, last_error=?, "
                    "updated_at=? "
                    "WHERE project=? AND batch_id=? AND revision=?",
                    (FAILED, at, error, at, *key),
                )
                self._conn.execute(
                    "UPDATE delivery_attempts SET outcome=?, error=?, note=? "
                    "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                    (FAILED, error, "reconciled absent; attempt budget exhausted", *key, attempt),
                )
                event = self._emit(
                    key, EVENT_FAILED, at, _event_dedup(EVENT_FAILED, key)
                )
                updated = self._record(self._row(key))
                return DeliveryResult(updated, OUTCOME_FAILED, event=event, error=error)
            self._conn.execute(
                "UPDATE receipts SET status=?, next_attempt_at=?, last_error=?, "
                "updated_at=? "
                "WHERE project=? AND batch_id=? AND revision=?",
                (RETRY, at, error, at, *key),
            )
            self._conn.execute(
                "UPDATE delivery_attempts SET outcome=?, error=?, note=? "
                "WHERE project=? AND batch_id=? AND revision=? AND attempt=?",
                (RETRY, error, "reconciled absent; safe to retry", *key, attempt),
            )
            event = self._emit(
                key,
                EVENT_RETRY,
                at,
                _event_dedup(EVENT_RETRY, key, attempt),
            )
            updated = self._record(self._row(key))
            return DeliveryResult(updated, OUTCOME_RETRY, event=event, error=error)
