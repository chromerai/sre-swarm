"""Phase 1 skeleton tests for RemediatorAgent."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import build_message
from sre_shared.messaging.subjects import (
    EXECUTION_COMPLETE,
    EXECUTION_REQUESTED,
    PREFLIGHT_PASSED,
    REMEDIATION_READY,
    REMEDIATION_REQUESTED,
    VALIDATION_PASSED,
    VALIDATION_REQUESTED,
)

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from ..src.remediator_agent import RemediatorAgent  # noqa: E402


class FakeNatsClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, subject: str, message: object) -> None:
        self.published.append((subject, message))


def make_agent() -> tuple[RemediatorAgent, FakeNatsClient]:
    nats = FakeNatsClient()
    logger = MagicMock()
    logger.bind.return_value = logger
    agent = RemediatorAgent(
        settings=Settings(nats_url="nats://test:4222"),
        nats_client=nats,  # type: ignore[arg-type]
        logger=logger,
        durable_name="remediator-test",
        agent_instance_id="remediator-test-1",
    )
    return agent, nats


def test_agent_type_and_subscriptions() -> None:
    agent, _ = make_agent()

    assert agent.agent_type == "remediator"
    assert set(agent.subscriptions()) == {
        REMEDIATION_REQUESTED,
        EXECUTION_REQUESTED,
        VALIDATION_REQUESTED,
    }


def test_remediation_requested_publishes_ready_then_preflight_passed() -> None:
    agent, nats = make_agent()
    incident_id = uuid4()
    request = build_message(
        source_agent="orchestrator-test",
        type="remediation_requested",
        incident_id=incident_id,
        payload={},
    )

    asyncio.run(agent.handle_remediation_requested(request))

    assert [subject for subject, _ in nats.published] == [
        REMEDIATION_READY,
        PREFLIGHT_PASSED,
    ]
    ready = nats.published[0][1]
    passed = nats.published[1][1]
    assert ready.type == "remediation_ready"  # type: ignore[attr-defined]
    assert ready.payload["runbook_id"] == "skeleton-runbook"  # type: ignore[attr-defined]
    assert ready.incident_id == incident_id  # type: ignore[attr-defined]
    assert passed.type == "preflight_passed"  # type: ignore[attr-defined]
    assert passed.payload["passed"] is True  # type: ignore[attr-defined]
    assert passed.correlation_id == request.correlation_id  # type: ignore[attr-defined]


def test_execution_requested_publishes_complete() -> None:
    agent, nats = make_agent()
    request = build_message(
        source_agent="orchestrator-test",
        type="execution_requested",
        incident_id=uuid4(),
        payload={"plan_id": "plan-123"},
    )

    asyncio.run(agent.handle_execution_requested(request))

    assert len(nats.published) == 1
    subject, response = nats.published[0]
    assert subject == EXECUTION_COMPLETE
    assert response.type == "execution_complete"  # type: ignore[attr-defined]
    assert response.payload["plan_id"] == "plan-123"  # type: ignore[attr-defined]
    assert response.payload["success"] is True  # type: ignore[attr-defined]


def test_validation_requested_publishes_passed() -> None:
    agent, nats = make_agent()
    request = build_message(
        source_agent="orchestrator-test",
        type="validation_requested",
        incident_id=uuid4(),
        payload={"plan_id": "plan-123"},
    )

    asyncio.run(agent.handle_validation_requested(request))

    assert len(nats.published) == 1
    subject, response = nats.published[0]
    assert subject == VALIDATION_PASSED
    assert response.type == "validation_passed"  # type: ignore[attr-defined]
    assert response.payload["plan_id"] == "plan-123"  # type: ignore[attr-defined]
    assert response.payload["passed"] is True  # type: ignore[attr-defined]
