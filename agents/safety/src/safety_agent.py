"""
Safety — stateless policy/topology decision function for proposed remediation.

Owns:
    - Discovering topology, calculating blast radius, enforcing policies, and
      emitting the safety verdict (immutable audit trail in the final design).
Does not own:
    - Human approval wait, notification delivery, incident transitions, or
      remediation execution.

Subscribes:
    - SAFETY_REVIEW_REQUESTED -> handle_safety_review_requested
Publishes:
    - SAFETY_REVIEW_PASSED (skeleton always passes)

Persistence: AuditLog and RateLimitRecord in the final design; skeleton is stateless.
Invariants: no cluster access; exactly one verdict subject per request.
Phase 1 skeleton: always publishes SAFETY_REVIEW_PASSED; topology, blast radius,
    policy engine, and audit/rate-limit persistence are deferred.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import AgentMessage, MessageHandler
from sre_shared.messaging.subjects import SAFETY_REVIEW_PASSED, SAFETY_REVIEW_REQUESTED


class SafetyAgent(BaseAgent):
    agent_type = "safety"

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {SAFETY_REVIEW_REQUESTED: self.handle_safety_review_requested}

    async def handle_safety_review_requested(self, message: AgentMessage) -> None:
        self.logger.info(
            "safety_review_requested_received",
            message_type=message.type,
            incident_id=str(message.incident_id),
            correlation_id=str(message.correlation_id),
        )

        await self.publish(
            SAFETY_REVIEW_PASSED,
            "safety_review_passed",
            self._build_skeleton_payload(message),
            in_reply_to=message,
        )

    def _build_skeleton_payload(self, message: AgentMessage) -> dict[str, Any]:
        return {
            "plan_id": message.payload.get("plan_id"),
            "reason": "skeleton safety review passed",
        }
