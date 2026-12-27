"""
Remediator — builds plans, preflights, executes, validates, and rolls back.

Owns:
    - Plan building, preflight checks, execution, post-execution validation,
      and rollback on execution failure.
Does not own:
    - Safety/policy approval, incident state transitions, or choosing retries.

Subscribes:
    - REMEDIATION_REQUESTED -> handle_remediation_requested (plan + preflight)
    - EXECUTION_REQUESTED -> handle_execution_requested
    - VALIDATION_REQUESTED -> handle_validation_requested
Publishes:
    - REMEDIATION_READY (plan built; preflight starting — progress signal)
    - PREFLIGHT_PASSED
    - EXECUTION_COMPLETE
    - VALIDATION_PASSED

Persistence: reads/reloads RemediationState plan rows by plan_id in the final design.
Invariants: stateless across calls; roll back before reporting EXECUTION_FAILED;
    reloads state rather than trusting cached values.
Phase 1 skeleton: hardcoded runbook_id/plan_id, stub preflight/execution/validation;
    no runbook_engine.py or real cluster access.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import AgentMessage, MessageHandler
from sre_shared.messaging.subjects import (
    EXECUTION_COMPLETE,
    EXECUTION_REQUESTED,
    PREFLIGHT_PASSED,
    REMEDIATION_READY,
    REMEDIATION_REQUESTED,
    VALIDATION_PASSED,
    VALIDATION_REQUESTED,
)

_PLAN_ID = "skeleton-plan"
_RUNBOOK_ID = "skeleton-runbook"


class RemediatorAgent(BaseAgent):
    agent_type = "remediator"

    def subscriptions(self) -> Mapping[str, MessageHandler]:
        return {
            REMEDIATION_REQUESTED: self.handle_remediation_requested,
            EXECUTION_REQUESTED: self.handle_execution_requested,
            VALIDATION_REQUESTED: self.handle_validation_requested,
        }

    async def handle_remediation_requested(self, message: AgentMessage) -> None:
        self._log_received(message)
        await self.publish(
            REMEDIATION_READY,
            "remediation_ready",
            self._build_skeleton_payload(REMEDIATION_READY, message),
            in_reply_to=message,
        )
        await asyncio.sleep(0.1)
        await self.publish(
            PREFLIGHT_PASSED,
            "preflight_passed",
            self._build_skeleton_payload(PREFLIGHT_PASSED, message),
            in_reply_to=message,
        )

    async def handle_execution_requested(self, message: AgentMessage) -> None:
        self._log_received(message)
        await self.publish(
            EXECUTION_COMPLETE,
            "execution_complete",
            self._build_skeleton_payload(EXECUTION_COMPLETE, message),
            in_reply_to=message,
        )

    async def handle_validation_requested(self, message: AgentMessage) -> None:
        self._log_received(message)
        await self.publish(
            VALIDATION_PASSED,
            "validation_passed",
            self._build_skeleton_payload(VALIDATION_PASSED, message),
            in_reply_to=message,
        )

    def _build_skeleton_payload(self, subject: str, message: AgentMessage) -> dict[str, Any]:
        plan_id = message.payload.get("plan_id", _PLAN_ID)
        if subject == REMEDIATION_READY:
            return {"plan_id": _PLAN_ID, "runbook_id": _RUNBOOK_ID}
        if subject == PREFLIGHT_PASSED:
            return {
                "plan_id": _PLAN_ID,
                "runbook_id": _RUNBOOK_ID,
                "passed": True,
                "reason": "skeleton preflight passed",
            }
        if subject == EXECUTION_COMPLETE:
            return {"plan_id": plan_id, "runbook_id": _RUNBOOK_ID, "success": True}
        if subject == VALIDATION_PASSED:
            return {"plan_id": plan_id, "passed": True}
        raise ValueError(f"unknown skeleton payload subject: {subject}")

    def _log_received(self, message: AgentMessage) -> None:
        self.logger.info(
            "remediator_message_received",
            message_type=message.type,
            incident_id=str(message.incident_id),
            correlation_id=str(message.correlation_id),
        )
