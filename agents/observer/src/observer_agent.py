"""
Observer — detects anomalies and emits incident signals to the Orchestrator.

Owns:
    - Anomaly grouping and minting a candidate incident_id per group.
Does not own:
    - Persisting incidents/anomalies, correlation decisions, or any other agent's state.

Subscribes:
    - none (producer-only in the normal flow).
Publishes:
    - INCIDENT_DETECTED (one per anomaly group, summaries inline, candidate incident_id).

Persistence: none (DB-free).
Invariants: the central coordinator mints candidate incident_ids; leaf detectors
    never publish directly. Orchestrator adopts or discards the candidate id.
Phase 1 skeleton: builds one hardcoded anomaly group when
    publish_skeleton_anomaly_group() is called explicitly; no telemetry loop and
    nothing is emitted from lifecycle hooks.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import MessageHandler
from sre_shared.messaging.subjects import INCIDENT_DETECTED


class ObserverAgent(BaseAgent):
    agent_type = "observer"

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {}

    async def publish_skeleton_anomaly_group(self) -> None:
        """Publish the hardcoded Phase 1 anomaly group when a detector calls it."""
        candidate_incident_id = uuid4()
        await self.publish(
            INCIDENT_DETECTED,
            "incident_detected",
            self._build_skeleton_payload(),
            incident_id=candidate_incident_id,
        )
        self.logger.info(
            "incident_detected_published",
            incident_id=str(candidate_incident_id),
            message_type="incident_detected",
        )

    def _build_skeleton_payload(self) -> dict[str, Any]:
        return {
            "timestamp": datetime.now(UTC).isoformat(),
            "namespace": "production",
            "service": "payment-service",
            "primary_reason": "OOMKilled",
            "severity": "CRITICAL",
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
