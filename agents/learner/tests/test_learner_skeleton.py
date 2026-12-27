"""Phase 1 skeleton tests for LearnerAgent."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import build_message
from sre_shared.messaging.subjects import INCIDENT_RESOLVED, LEARNING_RECORDED

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from ..src.learner_agent import LearnerAgent  # noqa: E402


class FakeNatsClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, subject: str, message: object) -> None:
        self.published.append((subject, message))


def make_agent() -> tuple[LearnerAgent, FakeNatsClient]:
    nats = FakeNatsClient()
    logger = MagicMock()
    logger.bind.return_value = logger
    agent = LearnerAgent(
        settings=Settings(nats_url="nats://test:4222"),
        nats_client=nats,  # type: ignore[arg-type]
        logger=logger,
        durable_name="learner-test",
        agent_instance_id="learner-test-1",
    )
    return agent, nats


def test_agent_type_and_subscriptions() -> None:
    agent, _ = make_agent()

    assert agent.agent_type == "learner"
    assert set(agent.subscriptions()) == {INCIDENT_RESOLVED}


def test_handle_incident_resolved_publishes_learning_recorded() -> None:
    agent, nats = make_agent()
    incident_id = uuid4()
    request = build_message(
        source_agent="orchestrator-test",
        type="incident_resolved",
        incident_id=incident_id,
        payload={},
    )

    asyncio.run(agent.handle_incident_resolved(request))

    assert len(nats.published) == 1
    subject, response = nats.published[0]
    assert subject == LEARNING_RECORDED
    assert response.type == "learning_recorded"  # type: ignore[attr-defined]
    assert response.incident_id == incident_id  # type: ignore[attr-defined]
    assert response.correlation_id == request.correlation_id  # type: ignore[attr-defined]
    assert response.payload["solution_trace_saved"] is True  # type: ignore[attr-defined]
