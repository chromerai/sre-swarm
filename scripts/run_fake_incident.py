"""
End-to-end happy-path smoke test for Phase 1.

Plays Observer: mints a candidate incident_id, publishes one INCIDENT_DETECTED
message, and observes every downstream hop. The script asserts that:

- every hop uses the same incident_id and correlation_id
- the happy-path subjects and message types arrive in the expected order
- every agent type has a healthy heartbeat entry in the agent_heartbeats KV bucket
- the Orchestrator persists the incident in Postgres and reaches `closed`
- the persisted TimelineEvent rows match the FSM happy path

Prerequisites:
    make dev            # NATS + Postgres
    make init           # JetStream streams + heartbeat KV bucket
    alembic upgrade head (from shared/)
    all six agents running

Run with the shared environment, for example:
    cd shared && uv run python ../scripts/run_fake_incident.py
"""

from __future__ import annotations

import asyncio
import json
import sys
import traceback
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import nats
from nats.js.api import DeliverPolicy
from nats.js.errors import (
    BucketNotFoundError,
    KeyDeletedError,
    KeyNotFoundError,
    NoKeysError,
)
from sqlalchemy import select

from sre_shared.config.settings import settings
from sre_shared.db.models import DetectionMode, Incident, IncidentState, TimelineEvent
from sre_shared.db.sessions import dispose_engine, get_session
from sre_shared.logging.logger import configure_logging
from sre_shared.messaging.nats_client import AgentMessage, NatsClient, build_message
from sre_shared.messaging.streams import AGENT_HEARTBEAT_BUCKET
from sre_shared.messaging.subjects import (
    APPROVAL_RECEIVED,
    APPROVAL_REQUESTED,
    DIAGNOSIS_COMPLETE,
    DIAGNOSIS_REQUESTED,
    EXECUTION_COMPLETE,
    EXECUTION_FAILED,
    EXECUTION_REQUESTED,
    INCIDENT_DETECTED,
    INCIDENT_ESCALATED,
    INCIDENT_RESOLVED,
    LEARNING_RECORDED,
    PREFLIGHT_FAILED,
    PREFLIGHT_PASSED,
    REMEDIATION_READY,
    REMEDIATION_REQUESTED,
    SAFETY_APPROVAL_REQUIRED,
    SAFETY_REVIEW_FAILED,
    SAFETY_REVIEW_PASSED,
    SAFETY_REVIEW_REQUESTED,
    VALIDATION_FAILED,
    VALIDATION_PASSED,
    VALIDATION_REQUESTED,
)

MESSAGE_TIMEOUT_SECONDS = 30.0
QUIET_PERIOD_SECONDS = 0.5
DB_CLOSE_TIMEOUT_SECONDS = 10.0
DB_POLL_INTERVAL_SECONDS = 0.1
HEARTBEAT_TIMEOUT_SECONDS = 5.0
HEARTBEAT_POLL_INTERVAL_SECONDS = 0.2

EXPECTED_AGENT_TYPES: frozenset[str] = frozenset(
    {"observer", "orchestrator", "diagnoser", "remediator", "safety", "learner"}
)

# (subject, expected AgentMessage.type) in FSM order.
HAPPY_PATH: tuple[tuple[str, str], ...] = (
    (DIAGNOSIS_REQUESTED, "diagnosis_requested"),
    (DIAGNOSIS_COMPLETE, "diagnosis_complete"),
    (REMEDIATION_REQUESTED, "remediation_requested"),
    (REMEDIATION_READY, "remediation_ready"),
    (PREFLIGHT_PASSED, "preflight_passed"),
    (SAFETY_REVIEW_REQUESTED, "safety_review_requested"),
    (SAFETY_REVIEW_PASSED, "safety_review_passed"),
    (EXECUTION_REQUESTED, "execution_requested"),
    (EXECUTION_COMPLETE, "execution_complete"),
    (VALIDATION_REQUESTED, "validation_requested"),
    (VALIDATION_PASSED, "validation_passed"),
    (INCIDENT_RESOLVED, "incident_resolved"),
    (LEARNING_RECORDED, "learning_recorded"),
)

EXPECTED_SUBJECTS: tuple[str, ...] = tuple(subject for subject, _ in HAPPY_PATH)
SUBJECT_ORDER: dict[str, int] = {
    subject: index for index, (subject, _) in enumerate(HAPPY_PATH)
}

# Subscribed only so an unexpected failure/approval branch fails loudly instead
# of surfacing as a generic timeout.
UNEXPECTED_SUBJECTS: frozenset[str] = frozenset(
    {
        PREFLIGHT_FAILED,
        SAFETY_REVIEW_FAILED,
        SAFETY_APPROVAL_REQUIRED,
        APPROVAL_REQUESTED,
        APPROVAL_RECEIVED,
        EXECUTION_FAILED,
        VALIDATION_FAILED,
        INCIDENT_ESCALATED,
    }
)

OBSERVED_SUBJECTS: tuple[str, ...] = EXPECTED_SUBJECTS + tuple(UNEXPECTED_SUBJECTS)

EXPECTED_TIMELINE_TRANSITIONS: tuple[tuple[str | None, str], ...] = (
    (None, "diagnosing"),
    ("diagnosing", "proposing_remediation"),
    ("proposing_remediation", "preflight"),
    ("preflight", "safety_review"),
    ("safety_review", "executing"),
    ("executing", "validating"),
    ("validating", "resolved"),
    ("resolved", "closed"),
)


class FlowAssertionError(AssertionError):
    """Raised when the fake incident does not follow the expected happy path."""


@dataclass(frozen=True)
class ObservedMessage:
    subject: str
    message: AgentMessage


@dataclass(frozen=True)
class FlowResult:
    initial: AgentMessage
    observed: list[ObservedMessage]
    incident: Incident
    timeline: list[TimelineEvent]
    heartbeats: dict[str, str]


def _state_value(state: IncidentState | None) -> str | None:
    return state.value if state is not None else None


async def _wait_for_agent_heartbeats() -> dict[str, str]:
    """Wait until every agent type has a healthy key in the heartbeat KV bucket."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + HEARTBEAT_TIMEOUT_SECONDS
    nc = await nats.connect(settings.nats_url)

    try:
        js = nc.jetstream()
        try:
            kv = await js.key_value(AGENT_HEARTBEAT_BUCKET)
        except BucketNotFoundError as exc:
            raise FlowAssertionError(
                f"heartbeat KV bucket {AGENT_HEARTBEAT_BUCKET!r} not found; run 'make init'"
            ) from exc

        while True:
            found: dict[str, str] = {}
            try:
                keys = await kv.keys()
            except NoKeysError:
                keys = []

            for key in keys:
                try:
                    entry = await kv.get(key)
                except (KeyNotFoundError, KeyDeletedError):
                    continue
                if entry is None:
                    continue
                try:
                    assert entry.value is not None
                    payload = json.loads(entry.value)
                except (json.JSONDecodeError, TypeError):
                    continue

                agent_type = payload.get("agent_type")
                if (
                    isinstance(agent_type, str)
                    and agent_type in EXPECTED_AGENT_TYPES
                    and payload.get("status") == "healthy"
                ):
                    found[agent_type] = key

            missing = EXPECTED_AGENT_TYPES - set(found)
            if not missing:
                return dict(found)

            if loop.time() >= deadline:
                raise FlowAssertionError(
                    f"missing healthy heartbeat KV entries in {AGENT_HEARTBEAT_BUCKET!r}: "
                    f"missing={sorted(missing)} found={sorted(found)}; "
                    "is every agent running?"
                )
            await asyncio.sleep(HEARTBEAT_POLL_INTERVAL_SECONDS)
    finally:
        await nc.close()


def _build_incident_payload() -> dict[str, Any]:
    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "namespace": "production",
        "service": "payment-service",
        "primary_reason": "OOMKilled",
        "severity": "CRITICAL",
        "detection_mode": DetectionMode.FULL.value,
        "correlated_anomalies": [
            {
                "source_strategy": "k8s_events",
                "reason": "OOMKilled",
                "timestamp": "2026-08-21T17:12:36Z",
            },
            {
                "source_strategy": "metrics",
                "reason": "MemoryUsageNearLimit",
                "timestamp": "2026-08-21T17:12:30Z",
            },
            {
                "source_strategy": "logs",
                "reason": "java.lang.OutOfMemoryError",
                "timestamp": "2026-08-21T17:12:32Z",
            },
        ],
        "fingerprint": "payment-service:MemoryUsageNearLimit:CRITICAL",
    }


def _sort_key(item: ObservedMessage) -> tuple[datetime, int]:
    return (
        item.message.timestamp,
        SUBJECT_ORDER.get(item.subject, len(HAPPY_PATH)),
    )


async def _collect_messages(
    queue: asyncio.Queue[ObservedMessage],
    initial: AgentMessage,
) -> list[ObservedMessage]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + MESSAGE_TIMEOUT_SECONDS
    observed: list[ObservedMessage] = []
    seen_expected: set[str] = set()
    expected = set(EXPECTED_SUBJECTS)

    while seen_expected != expected:
        remaining = deadline - loop.time()
        if remaining <= 0:
            missing = [subject for subject in EXPECTED_SUBJECTS if subject not in seen_expected]
            raise FlowAssertionError(
                "timed out waiting for happy-path flow; "
                f"missing={missing}; observed={[item.subject for item in observed]}"
            )

        try:
            item = await asyncio.wait_for(queue.get(), timeout=remaining)
        except TimeoutError:
            continue

        if item.message.incident_id != initial.incident_id:
            continue
        if item.subject in UNEXPECTED_SUBJECTS:
            raise FlowAssertionError(
                "received unexpected non-happy-path message: "
                f"subject={item.subject} type={item.message.type} "
                f"source={item.message.source_agent}"
            )

        observed.append(item)
        if item.subject in expected:
            seen_expected.add(item.subject)

    # Give late duplicates or unexpected messages a brief chance to arrive.
    quiet_deadline = loop.time() + QUIET_PERIOD_SECONDS
    while True:
        remaining = quiet_deadline - loop.time()
        if remaining <= 0:
            break

        try:
            item = await asyncio.wait_for(queue.get(), timeout=remaining)
        except TimeoutError:
            break

        if item.message.incident_id != initial.incident_id:
            continue
        if item.subject in UNEXPECTED_SUBJECTS:
            raise FlowAssertionError(
                "received unexpected non-happy-path message after flow completed: "
                f"subject={item.subject} type={item.message.type} "
                f"source={item.message.source_agent}"
            )
        observed.append(item)

    return observed


def _validate_messages(
    initial: AgentMessage,
    observed: list[ObservedMessage],
) -> list[ObservedMessage]:
    if initial.incident_id is None:
        raise FlowAssertionError("initial INCIDENT_DETECTED message has no incident_id")

    for item in observed:
        if item.message.incident_id != initial.incident_id:
            raise FlowAssertionError(
                f"incident_id drift on {item.subject}: "
                f"expected {initial.incident_id}, got {item.message.incident_id}"
            )
        if item.message.correlation_id != initial.correlation_id:
            raise FlowAssertionError(
                f"correlation_id drift on {item.subject}: "
                f"expected {initial.correlation_id}, got {item.message.correlation_id}"
            )

    ordered = sorted(observed, key=_sort_key)
    actual_subjects = tuple(item.subject for item in ordered)

    if actual_subjects != EXPECTED_SUBJECTS:
        expected_set = set(EXPECTED_SUBJECTS)
        actual_set = set(actual_subjects)
        missing = [subject for subject in EXPECTED_SUBJECTS if subject not in actual_set]
        unexpected = [subject for subject in actual_subjects if subject not in expected_set]
        counts = Counter(actual_subjects)
        duplicates = {subject: count for subject, count in counts.items() if count > 1}
        raise FlowAssertionError(
            "happy-path sequence mismatch: "
            f"missing={missing}; unexpected={unexpected}; duplicates={duplicates}; "
            f"actual={list(actual_subjects)}"
        )

    for item, (expected_subject, expected_type) in zip(ordered, HAPPY_PATH, strict=True):
        if item.subject != expected_subject:
            raise FlowAssertionError(
                f"subject order mismatch: expected {expected_subject}, got {item.subject}"
            )
        if item.message.type != expected_type:
            raise FlowAssertionError(
                f"message type mismatch on {item.subject}: "
                f"expected {expected_type!r}, got {item.message.type!r}"
            )

    return ordered


async def _wait_for_closed_incident(
    incident_id: UUID,
) -> tuple[Incident, list[TimelineEvent]]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + DB_CLOSE_TIMEOUT_SECONDS
    last_status = "missing"

    while True:
        async with get_session() as session:
            incident = await session.get(Incident, incident_id)
            if incident is not None:
                last_status = incident.status.value
                if incident.status == IncidentState.CLOSED:
                    result = await session.execute(
                        select(TimelineEvent)
                        .where(TimelineEvent.incident_id == incident_id)
                        .order_by(TimelineEvent.id)
                    )
                    timeline = list(result.scalars().all())
                    return incident, timeline

        if loop.time() >= deadline:
            raise FlowAssertionError(
                f"incident {incident_id} did not reach 'closed' in Postgres within "
                f"{DB_CLOSE_TIMEOUT_SECONDS}s (last status: {last_status}); "
                "is the Orchestrator running with migrations applied?"
            )
        await asyncio.sleep(DB_POLL_INTERVAL_SECONDS)


def _validate_persisted(incident: Incident, timeline: list[TimelineEvent]) -> None:
    if incident.status != IncidentState.CLOSED:
        raise FlowAssertionError(
            f"persisted incident status is {incident.status.value!r}, expected 'closed'"
        )
    if incident.detection_mode != DetectionMode.FULL:
        raise FlowAssertionError(
            f"persisted detection_mode is {incident.detection_mode!r}, expected 'full'"
        )
    if not incident.diagnosis:
        raise FlowAssertionError("diagnosis was not persisted on the incident")
    if not incident.resolution_summary:
        raise FlowAssertionError("resolution_summary was not persisted on the incident")
    if incident.resolved_at is None:
        raise FlowAssertionError("resolved_at was not set on the incident")
    if incident.closed_at is None:
        raise FlowAssertionError("closed_at was not set on the incident")

    transitions = tuple(
        (_state_value(event.from_state), _state_value(event.to_state))
        for event in timeline
    )
    if transitions != EXPECTED_TIMELINE_TRANSITIONS:
        raise FlowAssertionError(
            "timeline transitions mismatch: "
            f"expected={EXPECTED_TIMELINE_TRANSITIONS}; actual={transitions}"
        )


async def _run_flow() -> FlowResult:
    nats_client = NatsClient(settings)
    await nats_client.connect()

    queue: asyncio.Queue[ObservedMessage] = asyncio.Queue()
    subscriptions = []

    try:
        heartbeats = await _wait_for_agent_heartbeats()

        for subject in OBSERVED_SUBJECTS:

            async def handler(
                message: AgentMessage,
                *,
                subject: str = subject,
            ) -> None:
                await queue.put(ObservedMessage(subject=subject, message=message))

            subscription = await nats_client.subscribe(
                subject,
                handler,
                deliver_policy=DeliverPolicy.NEW,
            )
            subscriptions.append(subscription)

        incident_id = uuid4()
        initial = build_message(
            source_agent="run_fake_incident",
            type="incident_detected",
            payload=_build_incident_payload(),
            incident_id=incident_id,
        )
        await nats_client.publish(INCIDENT_DETECTED, initial)

        observed = await _collect_messages(queue, initial)
        ordered = _validate_messages(initial, observed)
        incident, timeline = await _wait_for_closed_incident(incident_id)
        _validate_persisted(incident, timeline)

        return FlowResult(
            initial=initial,
            observed=ordered,
            incident=incident,
            timeline=timeline,
            heartbeats=heartbeats,
        )
    finally:
        for subscription in subscriptions:
            try:
                await subscription.unsubscribe()
            except Exception:
                pass
        await nats_client.close()


def _print_journey(result: FlowResult) -> None:
    rows: list[tuple[str, AgentMessage]] = [(INCIDENT_DETECTED, result.initial)]
    rows.extend((item.subject, item.message) for item in result.observed)

    print()
    print("Fake incident happy-path journey")
    print(f"  incident_id:    {result.initial.incident_id}")
    print(f"  correlation_id: {result.initial.correlation_id}")
    print()
    print(f"{'#':>2}  {'timestamp':<29}  {'subject':<32}  {'type':<24}  source")
    print(f"{'-' * 2}  {'-' * 29}  {'-' * 32}  {'-' * 24}  {'-' * 24}")

    for index, (subject, message) in enumerate(rows):
        timestamp = message.timestamp.astimezone(UTC).isoformat(timespec="milliseconds")
        print(
            f"{index:>2}  {timestamp:<29}  {subject:<32}  "
            f"{message.type:<24}  {message.source_agent}"
        )

    transitions = " | ".join(
        f"{_state_value(event.from_state) or 'new'}->{_state_value(event.to_state)}"
        for event in result.timeline
    )
    print()
    resolved_at = (
        result.incident.resolved_at.isoformat()
        if result.incident.resolved_at is not None
        else "missing"
    )
    closed_at = (
        result.incident.closed_at.isoformat()
        if result.incident.closed_at is not None
        else "missing"
    )
    print(
        f"DB: status={result.incident.status.value} "
        f"timeline_events={len(result.timeline)} "
        f"resolved_at={resolved_at} "
        f"closed_at={closed_at}"
    )
    print(f"DB timeline: {transitions}")
    heartbeat_summary = ", ".join(
        f"{agent_type}={key}" for agent_type, key in sorted(result.heartbeats.items())
    )
    print(
        f"Heartbeat KV: {len(result.heartbeats)}/{len(EXPECTED_AGENT_TYPES)} healthy "
        f"({heartbeat_summary})"
    )
    print(
        "PASS: fake incident traversed all happy-path hops with stable "
        "incident_id/correlation_id, healthy agent heartbeats, and reached closed."
    )


async def main() -> int:
    configure_logging(settings)
    try:
        result = await _run_flow()
    except FlowAssertionError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1
    finally:
        await dispose_engine()

    _print_journey(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
