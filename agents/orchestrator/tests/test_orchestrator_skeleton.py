"""Phase 1 skeleton tests for OrchestratorAgent.

Persistence is stubbed out here; the DB-backed happy path is covered by the
live smoke check in scripts/run_fake_incident.py.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import build_message
from sre_shared.messaging.subjects import (
    DIAGNOSIS_COMPLETE,
    DIAGNOSIS_REQUESTED,
    EXECUTION_COMPLETE,
    EXECUTION_REQUESTED,
    INCIDENT_DETECTED,
    INCIDENT_RESOLVED,
    LEARNING_RECORDED,
    PREFLIGHT_PASSED,
    REMEDIATION_READY,
    REMEDIATION_REQUESTED,
    SAFETY_REVIEW_PASSED,
    SAFETY_REVIEW_REQUESTED,
    VALIDATION_PASSED,
    VALIDATION_REQUESTED,
)

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from ..src.orchestrator_agent import OrchestratorAgent  # noqa: E402


class FakeNatsClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, subject: str, message: object) -> None:
        self.published.append((subject, message))


def make_agent() -> tuple[OrchestratorAgent, FakeNatsClient]:
    nats = FakeNatsClient()
    logger = MagicMock()
    logger.bind.return_value = logger
    agent = OrchestratorAgent(
        settings=Settings(nats_url="nats://test:4222"),
        nats_client=nats,  # type: ignore[arg-type]
        logger=logger,
        durable_name="orchestrator-test",
        agent_instance_id="orchestrator-test-1",
    )
    return agent, nats


HAPPY_PATH_ROUTES = (
    (INCIDENT_DETECTED, "incident_detected", DIAGNOSIS_REQUESTED, "diagnosis_requested"),
    (DIAGNOSIS_COMPLETE, "diagnosis_complete", REMEDIATION_REQUESTED, "remediation_requested"),
    (REMEDIATION_READY, "remediation_ready", None, None),
    (PREFLIGHT_PASSED, "preflight_passed", SAFETY_REVIEW_REQUESTED, "safety_review_requested"),
    (SAFETY_REVIEW_PASSED, "safety_review_passed", EXECUTION_REQUESTED, "execution_requested"),
    (EXECUTION_COMPLETE, "execution_complete", VALIDATION_REQUESTED, "validation_requested"),
    (VALIDATION_PASSED, "validation_passed", INCIDENT_RESOLVED, "incident_resolved"),
    (LEARNING_RECORDED, "learning_recorded", None, None),
)


def test_agent_type_and_subscriptions_cover_happy_path() -> None:
    agent, _ = make_agent()

    assert agent.agent_type == "orchestrator"
    assert set(agent.subscriptions()) == {route[0] for route in HAPPY_PATH_ROUTES}


async def test_happy_path_handlers_publish_next_subject() -> None:
    for inbound, inbound_type, next_subject, next_type in HAPPY_PATH_ROUTES:
        agent, nats = make_agent()
        agent._persist_transition = AsyncMock(return_value=True)  # type: ignore[method-assign]
        incident_id = uuid4()
        message = build_message(
            source_agent="test",
            type=inbound_type,
            incident_id=incident_id,
            payload={},
        )

        handler = agent.subscriptions()[inbound]
        assert handler is not None
        await handler(message)

        agent._persist_transition.assert_awaited_once()
        if next_subject is None:
            assert nats.published == []
        else:
            assert len(nats.published) == 1
            subject, response = nats.published[0]
            assert subject == next_subject
            assert response.type == next_type  # type: ignore[attr-defined]
            assert response.incident_id == incident_id  # type: ignore[attr-defined]
            assert response.correlation_id == message.correlation_id  # type: ignore[attr-defined]


async def test_failed_persistence_suppresses_publish() -> None:
    agent, nats = make_agent()
    agent._persist_transition = AsyncMock(return_value=False)  # type: ignore[method-assign]
    message = build_message(
        source_agent="test",
        type="incident_detected",
        incident_id=uuid4(),
        payload={},
    )

    await agent.subscriptions()[INCIDENT_DETECTED](message)

    assert nats.published == []
