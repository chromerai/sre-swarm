"""
BaseAgent -> base class for SRE Agents

All agents (Observer, Diagnoser, Remediator, Safety, Orchestrator, Learner)
inherit from BaseAgent to get:
    - NATS connect / subscribe / publish / drain lifecycle
    -declarative subscriptions ( subject -> handler, one durable per subject )
    - tracked backgroudn tasks (spawn) wth crash detection
    - a heartbeat loop (NATS message plus KV key refresh)
    - a consistent logging convention
    - graceful shutdown
"""

from __future__ import annotations

import abc
import asyncio
import json
import socket
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sre_shared.config.settings import Settings
from sre_shared.messaging.schema import AgentMessage, HEARTBEAT_TYPE
from sre_shared.messaging.subjects import AGENT_HEARTBEAT
from sre_shared.messaging.nats_client import NatsClient, build_message, MessageHandler
from sre_shared.messaging.streams import AGENT_HEARTBEAT_BUCKET
from collections.abc import Mapping

class BaseAgent(abc.ABC):
    """
    Shared Lifecycle for all sre-swarm agents.

    Owns: Nats connect/subscribe/publish/disconnect, background tasks, heartbeat loop, structured logging convention, graceful shutdown.

    Does not own: any domain knowledge. No agent-specific business rules belong here.
    """

    # Set by each concrete subclass.
    agent_type: str = "agents.base"

    def __init__(
            self,
            settings: Settings,
            nats_client: NatsClient,
            logger: Any,
            durable_name: str,
            agent_instance_id: str | None = None,
    ) -> None:
        """
        Args:
            settings: already-constructed Settings instance (injected).
            nats_client: NatsClient instance. The runner creates it; start()/stop()
                here drive connect/close on it.
            logger: structlog BoundLogger. This class binds agent_type and
                agent_instance_id onto it.
            durable_name: PREFIX for per-subject durable consumers. Each subscription
                gets f"{durable_name}_{subject with '.' replaced by '_'}".
            agent_instance_id: identity of this replica. If omitted, a local/dev
                fallback "{agent_type}-{hostname}" is generated. That
                fallback is NOT stable across restarts. Deployments should pass an
                explicit id (e.g. the K8s pod name) so a restarted agent keeps its
                identity.
        """


        self.settings = settings
        self.nats_client = nats_client
        self.agent_instance_id = (
            agent_instance_id 
            or f"{self.agent_type}-{socket.gethostname()}"
        )
        self.logger = logger.bind(agent_type=self.agent_type, agent_instance_id=self.agent_instance_id)
        self.durable_name = durable_name
        self._tasks: dict[str, tuple[asyncio.Task, bool]] = {}
        self._degraded: set[str] = set()
        self.failed = asyncio.Event()
        self.failure_reason: str | None = None
        self._running: bool = False
        self._stopped: bool = False

    # ------------------------------------------------------------------ #
    # Abstract Interfaces - Declared By Agents                           #
    # ------------------------------------------------------------------ #

    
    @abc.abstractmethod
    def subscriptions(self) -> Mapping[str, MessageHandler]:
        """
        Map of subject -> handler. Each handler takes one AgentMessage and
        returns nothing. correlation_id / incident_id are already bound to the
        log context by nats_client; do not rebind them.
        
        Return {} for an agent that consumes nothing ( Observer ).
        """
        pass

    async def on_start(self) -> None:
        """
        Runs after connect, before subscribing. Use for recovery or starting tasks via spawn()."""

    async def on_stop(self) -> None:
       """Runs first in stop(). Must tolerate a partially started agent."""


    # ------------------------------------------------------------------ #
    # Helpers                                                            #
    # ------------------------------------------------------------------ #

    def _durable_for(self, subject) -> str:
        return f"{self.durable_name}_{subject.replace('.','_')}"

    def mark_failed(self, reason):
        """
        Flag this agent as unable to continue. The runner watches `failed`,
        stops the agent and exits non-zero so the platform restarts it.
        Idempotent: the first reason wins.
        """
        if self.failed.is_set(): return
        
        self.failure_reason = reason

        self.logger.error("agent_failed", reason=reason)
        self.failed.set()

    def spawn(self, coro, *, name, critical=True) -> asyncio.Task:
        """
        Start a tracked background task.

        If a critical task dies, the agent is marked failed. If a non-critical
        task dies, the agent is reported as degraded in its heartbeat. All tasks
        are cancelled and awaited in stop().
        """
        existing = self._tasks.get(name)
        if existing and not existing[0].done():
            coro.close()
            raise ValueError(f"task name already in use: {name}")

        task = asyncio.create_task(coro, name=name)
        self._tasks[name] = (task, critical)
        task.add_done_callback(self._on_task_done)
        return task

    def _on_task_done(self, task: asyncio.Task) -> None:

        if task.cancelled() or self._stopped: return
        
        exc = task.exception()

        name = task.get_name()
        critical = self._tasks[name][1]

        self.logger.error(
            "background_task_died",
            task=name, critical=critical,
            returned_normally=(exc is None),
            exc_info=exc if exc else False,
        )

        if critical: self.mark_failed(f"task {name} died")
        else: self._degraded.add(name)

    # ------------------------------------------------------------------ #
    # Lifecycle                                                          #
    # ------------------------------------------------------------------ #


    async def start(self) -> None:
        """
        Bring the agent online:
            1. connect Nats.
            2. subscribe to input_subject with handle_message as the callback
            3. spawn the heartbeat loop as a background task

        Returns once setup is complete - does not block. The actual message processing
        happens via Nats-driven callbacks, not a loop here.
        """

        self.logger.info(
            "agent_starting",
            agent_type=self.agent_type,
            agent_instance_id = self.agent_instance_id,
        )

        try:
            self.nats_client.set_connection_lost_callback(
                lambda: self.mark_failed("nats connection failed")
            )

            await self.nats_client.connect()

            await self.on_start()

            subs = self.subscriptions()
            for subject, handler in subs.items():
                try:
                    await self.nats_client.subscribe(
                    subject=subject,
                    durable_name=self._durable_for(subject),
                    handler = handler,
                    )
                except Exception:
                    self.logger.error(
                        "nats_subscription_failed",
                        subject=subject,
                        exc_info=True
                    )
                    raise
            

            self._running = True

            self.spawn(self._heartbeat_loop(), name="heartbeat", critical=True) #TODO pinned

            self.logger.info("agent_started", subjects=list(subs))
        except Exception:
            await self.stop()
            raise

    async def stop(self) -> None:
        """
        Graceful shutdown: stop the heartbeat loop, drain Nats ( not a hard close - drain lets in-flight messages finish; see nats_client.py's _closing flag ordering).
        """

        if self._stopped: return

        was_running = self._running
        self.logger.info("agent_stopping", agent_instance_id=self.agent_instance_id)
        self._running = False
        self._stopped = True

        try:
            await self.on_stop()
        except Exception:
            self.logger.error(
                "on_stop_failed",
                exc_info = True
            )

        tasks = [entry[0] for entry in self._tasks.values()]

        for task in tasks:
            if not task.done():
                task.cancel()

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if was_running:
            try:
                await self.nats_client.kv_delete(AGENT_HEARTBEAT_BUCKET, self.agent_instance_id)
            except Exception:
                self.logger.warning("heartbeat_key_delete_failed", exc_info=True)

        try:
            await self.nats_client.close()
        finally:
            self.logger.info("agent_stopped", agent_instance_id=self.agent_instance_id)


    # ------------------------------------------------------------------ #
    # Publishing                                                         #
    # ------------------------------------------------------------------ #
 
    async def publish(
            self, 
            subject: str,
            message_type: str,
            payload: dict[str, Any],
            *,
            incident_id: UUID | None = None,
            in_reply_to: AgentMessage | None = None,
        ) -> None:
        """
        Thin wrapper around nats_client.publish() adding consistent logging
        and error handling across all agents. Pass in_reply_to for every message
        that answers another one, so incident_id / correlation_id carry forward.
        Retries live in nats_client.publish()'s own backoff.
        """
        try:
            message = build_message(
                source_agent=self.agent_instance_id,
                type=message_type,
                incident_id=incident_id,
                payload=payload,
                in_reply_to=in_reply_to,
            )
            await self.nats_client.publish(subject, message)
        except Exception:
            self.logger.error("publish_failed", subject=subject, exc_info=True)
            raise

    # ------------------------------------------------------------------ #
    # Heartbeat                                                          #
    # ------------------------------------------------------------------ #

    async def _heartbeat_loop(self) -> None:
        """
        Runs until cancelled by stop(). Every agent_heartbeat_interval_seconds (default 30s):

            1. publish a heartbeat AgentMessage to AGENT_HEARTBEAT (NATS —
             real-time liveness signal)
            2. put a key into the agent_heartbeats KV bucket, keyed by
             agent_instance_id, with value = last-seen payload. Each put
             resets that key's TTL clock (bucket TTL is set when the bucket is created by scripts/init_nats.py).
 
        """

        interval = self.settings.agent_heartbeat_interval_seconds

        while self._running:
            now = datetime.now(timezone.utc)
            try:
                status_payload: dict[str, Any] = {
                                "agent_instance_id": self.agent_instance_id,
                                "agent_type": self.agent_type,
                                "status": "degraded" if self._degraded else "healthy",
                                "degraded_tasks": sorted(self._degraded),
                                "timestamp": now.isoformat()
                            }
                heartbeat_message = build_message(
                    source_agent=self.agent_instance_id,
                    type=HEARTBEAT_TYPE,
                    payload=status_payload,
                )
                try:
                    await self.nats_client.publish(AGENT_HEARTBEAT, heartbeat_message)
                except Exception:
                    self.logger.warning("heartbeat_publish_failed", exc_info=True)
                
                try:
                    await self.nats_client.kv_put(
                        AGENT_HEARTBEAT_BUCKET,
                        self.agent_instance_id,
                        json.dumps(status_payload).encode("utf-8")
                    )
                except Exception:
                    self.logger.warning("heartbeat_kv_write_failed", exc_info=True)
            except Exception:
                self.logger.warning("heartbeat_iteration_failed", exc_info=True)
            
            await asyncio.sleep(interval)