"""
Orchestrator — owns the incident FSM and drives every agent through the workflow.

Owns:
    - State transitions, hard guards, timeline building, timeouts/retries,
      human approval wait, recovery, and terminal lifecycle publication.
Does not own:
    - Domain analysis: diagnosis, remediation planning/execution, safety verdicts,
      or learning.

Subscribes:
    - INCIDENT_DETECTED, DIAGNOSIS_COMPLETE, REMEDIATION_READY, PREFLIGHT_PASSED,
      SAFETY_REVIEW_PASSED, EXECUTION_COMPLETE, VALIDATION_PASSED, LEARNING_RECORDED
Publishes:
    - DIAGNOSIS_REQUESTED, REMEDIATION_REQUESTED, SAFETY_REVIEW_REQUESTED,
      EXECUTION_REQUESTED, VALIDATION_REQUESTED
    - INCIDENT_RESOLVED (only Orchestrator publishes lifecycle terminals)

Persistence: Postgres via injected session_factory: Incident rows and TimelineEvent
    rows are written in one transaction per message; publishing happens only after
    the transaction commits.
Invariants: hub-and-spoke (only side channel is Diagnoser -> Learner); stale or
    duplicate messages are acked and ignored; commands are idempotent.
Phase 1 skeleton: THROWAWAY in-memory subject -> next-subject happy-path map;
    full incident_fsm.py and guards are Phase 2.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from sre_shared.agents.base import BaseAgent
from sre_shared.config.settings import Settings
from sre_shared.db.models import DetectionMode, Incident, IncidentState, TimelineEvent
from sre_shared.db.sessions import SessionFactory, get_session
from sre_shared.messaging.nats_client import AgentMessage, MessageHandler, NatsClient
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


class OrchestratorAgent(BaseAgent):
    agent_type = "orchestrator"

    # inbound subject -> (next subject, next message type, next state)
    # A next subject of None means the state changes without publishing.
    _TRANSITIONS: dict[str, tuple[str | None, str | None, str]] = {
        INCIDENT_DETECTED: (DIAGNOSIS_REQUESTED, "diagnosis_requested", "diagnosing"),
        DIAGNOSIS_COMPLETE: (
            REMEDIATION_REQUESTED,
            "remediation_requested",
            "proposing_remediation",
        ),
        REMEDIATION_READY: (None, None, "preflight"),
        PREFLIGHT_PASSED: (SAFETY_REVIEW_REQUESTED, "safety_review_requested", "safety_review"),
        SAFETY_REVIEW_PASSED: (EXECUTION_REQUESTED, "execution_requested", "executing"),
        EXECUTION_COMPLETE: (VALIDATION_REQUESTED, "validation_requested", "validating"),
        VALIDATION_PASSED: (INCIDENT_RESOLVED, "incident_resolved", "resolved"),
        LEARNING_RECORDED: (None, None, "closed"),
    }

    def __init__(
        self,
        settings: Settings,
        nats_client: NatsClient,
        logger: Any,
        durable_name: str,
        agent_instance_id: str | None = None,
        session_factory: SessionFactory = get_session,
    ) -> None:
        super().__init__(settings, nats_client, logger, durable_name, agent_instance_id)
        self.session_factory = session_factory

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {subject: self._make_handler(subject) for subject in self._TRANSITIONS}

    def _make_handler(self, subject: str) -> MessageHandler:
        async def handler(message: AgentMessage) -> None:
            await self._handle_message(subject, message)

        return handler

    async def _handle_message(self, subject: str, message: AgentMessage) -> None:
        self.logger.info(
            "orchestrator_message_received",
            message_type=message.type,
            incident_id=str(message.incident_id),
            correlation_id=str(message.correlation_id),
        )

        next_subject, next_type, next_state = self._TRANSITIONS[subject]
        to_state = IncidentState(next_state)

        persisted = await self._persist_transition(subject, message, to_state)
        if not persisted or next_subject is None:
            return

        assert next_type is not None
        await self.publish(
            next_subject,
            next_type,
            self._build_skeleton_payload(subject, message),
            in_reply_to=message,
        )

    async def _persist_transition(
        self, subject: str, message: AgentMessage, to_state: IncidentState
    ) -> bool:
        """Apply one happy-path transition in a single DB transaction."""
        if message.incident_id is None:
            raise ValueError("orchestrator requires a message with incident_id")

        async with self.session_factory() as session:
            incident = await session.get(Incident, message.incident_id)

            if subject == INCIDENT_DETECTED:
                if incident is not None:
                    self.logger.info(
                        "duplicate_incident_detected_ignored",
                        incident_id=str(message.incident_id),
                    )
                    return False

                incident = Incident(
                    id=message.incident_id,
                    status=to_state,
                    detection_mode=self._detection_mode(message),
                    raw_event=dict(message.payload),
                )
                session.add(incident)
                await session.flush()
                from_state = None
            else:
                if incident is None:
                    self.logger.warning(
                        "incident_not_found",
                        incident_id=str(message.incident_id),
                        subject=subject,
                    )
                    return False
                from_state = incident.status
                incident.status = to_state

            self._apply_message_fields(subject, message, incident)
            self._apply_state_timestamps(to_state, incident)
            session.add(self._build_timeline_event(subject, message, from_state, to_state))

        return True

    def _detection_mode(self, message: AgentMessage) -> DetectionMode:
        raw = message.payload.get("detection_mode", DetectionMode.FULL.value)
        try:
            return DetectionMode(raw)
        except ValueError:
            self.logger.warning("invalid_detection_mode_fallback", value=str(raw))
            return DetectionMode.FULL

    def _apply_message_fields(
        self, subject: str, message: AgentMessage, incident: Incident
    ) -> None:
        payload = message.payload

        if subject == DIAGNOSIS_COMPLETE:
            field_map = {
                "diagnosis": "diagnosis",
                "confidence": "diagnosis_confidence",
                "root_cause_category": "root_cause_category",
                "root_cause_service": "root_cause_service",
                "proposed_action": "proposed_action",
                "action_type": "action_type",
            }
            for payload_key, column_name in field_map.items():
                if payload_key in payload:
                    setattr(incident, column_name, payload[payload_key])
        elif subject == PREFLIGHT_PASSED:
            incident.preflight_result = dict(payload)
        elif subject == VALIDATION_PASSED:
            resolution = self._build_skeleton_payload(subject, message).get(
                "resolution_summary"
            )
            if resolution is not None:
                incident.resolution_summary = resolution

    def _apply_state_timestamps(self, to_state: IncidentState, incident: Incident) -> None:
        now = datetime.now(UTC)
        if to_state == IncidentState.RESOLVED:
            incident.resolved_at = now
        elif to_state == IncidentState.CLOSED:
            incident.closed_at = now

    def _build_timeline_event(
        self,
        subject: str,
        message: AgentMessage,
        from_state: IncidentState | None,
        to_state: IncidentState,
    ) -> TimelineEvent:
        assert message.incident_id is not None
        return TimelineEvent(
            incident_id=message.incident_id,
            from_state=from_state,
            to_state=to_state,
            agent_type=self.agent_type,
            agent_instance_id=self.agent_instance_id,
            payload={
                "message_type": message.type,
                "subject": subject,
            },
        )

    def _build_skeleton_payload(self, subject: str, message: AgentMessage) -> dict[str, Any]:
        if subject == INCIDENT_DETECTED:
            return {"detection_mode": message.payload.get("detection_mode", "full")}
        if subject == VALIDATION_PASSED:
            return {"resolution_summary": "skeleton incident resolved"}
        return dict(message.payload)
