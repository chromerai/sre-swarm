"""
Learner — stores incident outcomes and serves historical enrichment.

Owns:
    - Persisting solution traces and publishing LEARNING_RECORDED (fast path).
Does not own:
    - Incident state transitions, diagnosis, or closing incidents.

Subscribes:
    - INCIDENT_RESOLVED -> handle_incident_resolved
Publishes:
    - LEARNING_RECORDED

Persistence: Postgres in the final design (solution trace, embeddings, postmortems,
    RunbookStats); Phase 1 skeleton writes nothing.
Invariants: the fast path stays fast (no LLM in the query path); Orchestrator closes
    incidents, Learner never does.
Phase 1 skeleton: logs the resolved event and publishes LEARNING_RECORDED;
    LEARNING_QUERY handling and slow work are deferred.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import AgentMessage, MessageHandler
from sre_shared.messaging.subjects import INCIDENT_RESOLVED, LEARNING_RECORDED


class LearnerAgent(BaseAgent):
    agent_type = "learner"

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {INCIDENT_RESOLVED: self.handle_incident_resolved}

    async def handle_incident_resolved(self, message: AgentMessage) -> None:
        self.logger.info(
            "incident_resolved_received",
            message_type=message.type,
            incident_id=str(message.incident_id),
            correlation_id=str(message.correlation_id),
        )

        await self.publish(
            LEARNING_RECORDED,
            "learning_recorded",
            self._build_skeleton_payload(message),
            in_reply_to=message,
        )

    def _build_skeleton_payload(self, message: AgentMessage) -> dict[str, Any]:
        return {"solution_trace_saved": True}
