"""Phase 1 skeleton tests for DiagnoserAgent."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import build_message
from sre_shared.messaging.subjects import DIAGNOSIS_COMPLETE, DIAGNOSIS_REQUESTED

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from ..src.diagnoser_agent import DiagnoserAgent  # noqa: E402


class FakeNatsClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, subject: str, message: object) -> None:
        self.published.append((subject, message))


def make_agent() -> tuple[DiagnoserAgent, FakeNatsClient]:
    nats = FakeNatsClient()
    logger = MagicMock()
    logger.bind.return_value = logger
    agent = DiagnoserAgent(
        settings=Settings(nats_url="nats://test:4222"),
        nats_client=nats,  # type: ignore[arg-type]
        logger=logger,
        durable_name="diagnoser-test",
        agent_instance_id="diagnoser-test-1",
    )
    return agent, nats


def test_agent_type_and_subscriptions() -> None:
    agent, _ = make_agent()

    assert agent.agent_type == "diagnoser"
    assert set(agent.subscriptions()) == {DIAGNOSIS_REQUESTED}


def test_handle_diagnosis_requested_publishes_complete() -> None:
    agent, nats = make_agent()
    incident_id = uuid4()
    request = build_message(
        source_agent="orchestrator-test",
        type="diagnosis_requested",
        incident_id=incident_id,
        payload={"detection_mode": "k8s_only"},
    )

    asyncio.run(agent.handle_diagnosis_requested(request))

    assert len(nats.published) == 1
    subject, response = nats.published[0]
    assert subject == DIAGNOSIS_COMPLETE
    assert response.type == "diagnosis_complete"  # type: ignore[attr-defined]
    assert response.incident_id == incident_id  # type: ignore[attr-defined]
    assert response.correlation_id == request.correlation_id  # type: ignore[attr-defined]
    assert response.payload["confidence"] == 85  # type: ignore[attr-defined]
    assert response.payload["detection_mode"] == "k8s_only"  # type: ignore[attr-defined]
