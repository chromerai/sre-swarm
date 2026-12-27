"""
Diagnoser — turns a diagnosis request into a root-cause diagnosis and proposed action.

Owns:
    - Producing a DiagnosisResult payload from a diagnosis request.
Does not own:
    - Incident state transitions, remediation, safety, persistence, or history storage.

Subscribes:
    - DIAGNOSIS_REQUESTED -> handle_diagnosis_requested
Publishes:
    - DIAGNOSIS_COMPLETE (diagnosis, proposed_action, action_type, confidence,
      detection_mode, hypotheses_considered, root_cause_category,
      root_cause_service), correlated to the request.

Persistence: none (DB-free).
Invariants: handler exceptions propagate for JetStream redelivery; publish carries
    the request's incident_id and correlation_id via in_reply_to.
Phase 1 skeleton: payload is hardcoded; context collection, Learner enrichment,
    LLM hypothesis generation, validation, and debate are deferred.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import AgentMessage, MessageHandler
from sre_shared.messaging.subjects import DIAGNOSIS_COMPLETE, DIAGNOSIS_REQUESTED


class DiagnoserAgent(BaseAgent):
    agent_type = "diagnoser"

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {DIAGNOSIS_REQUESTED: self.handle_diagnosis_requested}

    async def handle_diagnosis_requested(self, message: AgentMessage) -> None:
        self.logger.info(
            "diagnosis_requested_received",
            message_type=message.type,
            incident_id=str(message.incident_id),
            correlation_id=str(message.correlation_id),
        )

        await self.publish(
            DIAGNOSIS_COMPLETE,
            "diagnosis_complete",
            self._build_skeleton_payload(message),
            in_reply_to=message,
        )

    def _build_skeleton_payload(self, message: AgentMessage) -> dict[str, Any]:
        return {
            "diagnosis": "skeleton diagnosis",
            "proposed_action": "skeleton remediation action",
            "action_type": "live_action",
            "confidence": 85,
            "detection_mode": message.payload.get("detection_mode", "full"),
            "hypotheses_considered": [],
            "root_cause_category": "unknown",
            "root_cause_service": "unknown",
        }
