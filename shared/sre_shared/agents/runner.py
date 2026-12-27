"""

Shared entry-point runner for all SRE Swarm agents.
Handles lifecycle bootstrapping, signal handling, failure monitoring, 
and graceful shutdown coordination.
"""

from __future__ import annotations

import asyncio
import signal
import sys

from sre_shared.logging.logger import get_logger, configure_logging

from sre_shared.config.settings import settings
from sre_shared.messaging.nats_client import NatsClient
from sre_shared.agents.base import BaseAgent
from sre_shared.db.sessions import dispose_engine

EXIT_OK, EXIT_FAILED, EXIT_START_FAILED = 0, 1, 2

SHUTDOWN_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)

def run_agent(agent_type: str, agent_cls: type[BaseAgent], *, durable_name: str | None = None) -> None:
    """
    Sync entry point for each agent
    """

    configure_logging(settings)
    logger = get_logger(agent_type, agent_type=agent_type)
    logger.info(
        "runner_starting",
        nats_url = settings.nats_url
    )

    code = asyncio.run(_run(agent_type, agent_cls, durable_name or agent_type, settings, logger))

    logger.info(
        "runner_exiting",
        exit_code = code
    )

    sys.exit(code)

async def _run(
        agent_type,
        agent_cls,
        durable_name,
        settings,
        logger
) -> int:

    loop = asyncio.get_running_loop()

    stop_event = asyncio.Event()
    received: dict[str, str] = {}

    _install_signal_handlers(loop, stop_event, received)

    try:
        nats_client = NatsClient(settings)
        agent = agent_cls(
            settings=settings, nats_client = nats_client,
            logger = logger, durable_name = durable_name
        )

        if agent.agent_type != agent_type:
            raise ValueError(
                f"main.py says {agent_type!r}, agent class says {agent.agent_type!r}"
            )
    except Exception:
        logger.error(
            "agent_construction_failed",
            exc_info=True
        )

        return EXIT_START_FAILED

    logger = logger.bind(
        agent_instance_id=agent.agent_instance_id
    )
    timeout = settings.nats_drain_timeout_seconds + settings.agent_shutdown_margin_seconds
    code: int = EXIT_FAILED

    try:
        try:
            await agent.start()
        except Exception:
            logger.error(
                "agent_start_failed",
                exc_info=True
            )

            return EXIT_START_FAILED

        logger.info(
            "agent_running"
        )

        code = await _wait_for_exit(agent, stop_event, received, logger)
    except Exception:
        logger.error(
            "runner_unexpected_error",
            exc_info=True
        )

        code = EXIT_FAILED
    finally:
        await _shutdown(agent, timeout, logger)
        try:
            await dispose_engine()
        except Exception:
            logger.error(
                "engine_dispose_failed",
                exc_info=True
            )

    return code

async def _wait_for_exit(agent, stop_event, received, logger) -> int:
    """
     Block until a shutdown signal or an agent failure. Failure wins
    """

    signal_task = asyncio.create_task(stop_event.wait())
    failed_task = asyncio.create_task(agent.failed.wait())

    await asyncio.wait({signal_task, failed_task}, return_when=asyncio.FIRST_COMPLETED)

    tasks = [signal_task, failed_task]

    for task in tasks:
        if not task.done():
            task.cancel()

    
    await asyncio.gather(*tasks, return_exceptions=True)

    if agent.failed.is_set():
        logger.error(
            "agent_failed",
            reason=agent.failure_reason,
        )

        return EXIT_FAILED

    logger.info(
        "shutdown_signal_received",
        signal=received.get("signal")
    )

    return EXIT_OK

async def _shutdown(agent, timeout, logger) -> None:
    """Stop the agent within the timeout. Never raises."""
    try:
        await asyncio.wait_for(agent.stop(), timeout)
    except TimeoutError:
        logger.error(
            "agent_stop_timed_out",
            timeout=timeout,
            exc_info=True
        )
    except Exception:
        logger.error(
            "agent_stop_failed",
            exc_info=True
        )
    else:
        logger.info(
            "agent_stopped_by_runner",
            timeout=timeout
        )

def _install_signal_handlers(loop, stop_event, received) -> None:
    for sig in SHUTDOWN_SIGNALS:
        loop.add_signal_handler(sig, _on_signal, sig, stop_event, received)
        # FOr macOS and LINUX

def _on_signal(sig, stop_event, received) -> None:
    """Record the first signal and set the stop flag."""
    received.setdefault("signal", sig.name)
    stop_event.set()