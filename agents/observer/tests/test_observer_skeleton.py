"""Phase 1 skeleton tests for ObserverAgent."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import MagicMock

from sre_shared.config.settings import Settings
from sre_shared.messaging.subjects import INCIDENT_DETECTED

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from ..src.observer_agent import ObserverAgent  # noqa: E402


class FakeNatsClient:
    def __init__(self) -> None:
        self.published: list[tuple[str, object]] = []

    async def publish(self, subject: str, message: object) -> None:
        self.published.append((subject, message))


def make_agent() -> tuple[ObserverAgent, FakeNatsClient]:
    nats = FakeNatsClient()
    logger = MagicMock()
    logger.bind.return_value = logger
    agent = ObserverAgent(
        settings=Settings(nats_url="nats://test:4222"),
        nats_client=nats,  # type: ignore[arg-type]
        logger=logger,
        durable_name="observer-test",
        agent_instance_id="observer-test-1",
    )
    return agent, nats


def test_agent_type_and_subscriptions() -> None:
    agent, _ = make_agent()

    assert agent.agent_type == "observer"
    assert agent.subscriptions() == {}


def test_publish_skeleton_anomaly_group() -> None:
    agent, nats = make_agent()

    asyncio.run(agent.publish_skeleton_anomaly_group())

    assert len(nats.published) == 1
    subject, message = nats.published[0]
    assert subject == INCIDENT_DETECTED
    assert message.type == "incident_detected"  # type: ignore[attr-defined]
    assert message.incident_id is not None  # type: ignore[attr-defined]
    assert message.payload["service"] == "payment-service"  # type: ignore[attr-defined]
    assert message.payload["primary_reason"] == "OOMKilled"  # type: ignore[attr-defined]
    assert len(message.payload["correlated_anomalies"]) == 3  # type: ignore[attr-defined]
