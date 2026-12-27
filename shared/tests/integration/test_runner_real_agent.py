"""
Contract tests: runner._run driving REAL BaseAgent subclasses against a fake
NATS client (see conftest.py). Complements the mock-based test_runner.py, which
cannot notice if BaseAgent and the runner drift apart.

Only the process-level edges are replaced: NatsClient construction,
dispose_engine and signal installation. Assumes pytest-asyncio in auto mode.
"""

from __future__ import annotations

import asyncio
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from sre_shared.agents import runner
from sre_shared.agents.base import BaseAgent


# ---------------------------------------------------------------------------
# Real agents
# ---------------------------------------------------------------------------

CREATED: list[BaseAgent] = []


class NoopAgent(BaseAgent):
    agent_type = "noop"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        CREATED.append(self)

    def subscriptions(self):
        return {}


class FailingOnStartAgent(NoopAgent):
    """Reports itself failed while starting, as a crashed critical task would."""

    async def on_start(self):
        self.mark_failed("boom")


class HangingStopAgent(NoopAgent):
    async def on_stop(self):
        await asyncio.sleep(60)


class BadConstructorAgent(NoopAgent):
    def __init__(self, **kwargs):
        raise RuntimeError("bad constructor")


class WrongTypeAgent(NoopAgent):
    agent_type = "something-else"


@pytest.fixture(autouse=True)
async def _clean_agents():
    CREATED.clear()
    yield
    for agent in CREATED:  # an interrupted stop() can leave the heartbeat running
        for task, _ in agent._tasks.values():
            task.cancel()
        await asyncio.gather(*(t for t, _ in agent._tasks.values()), return_exceptions=True)
    CREATED.clear()


@pytest.fixture
def harness(monkeypatch, fake_nats):
    """Patch the runner's process-level edges; the agent itself is real."""
    dispose = AsyncMock()
    monkeypatch.setattr(runner, "dispose_engine", dispose)
    monkeypatch.setattr(runner, "NatsClient", lambda settings: fake_nats)

    h = SimpleNamespace(dispose=dispose, signal_after=None, scheduled=[])

    def fake_install(loop, stop_event, received):
        # Simulate a SIGTERM instead of installing real OS handlers.
        if h.signal_after is not None:
            loop.call_later(
                h.signal_after, runner._on_signal, signal.SIGTERM, stop_event, received
            )
        for delay, fn in h.scheduled:
            loop.call_later(delay, fn)

    monkeypatch.setattr(runner, "_install_signal_handlers", fake_install)
    return h


async def run(agent_cls, settings, logger, *, agent_type="noop", durable="noop"):
    return await asyncio.wait_for(
        runner._run(agent_type, agent_cls, durable, settings, logger), timeout=3
    )


# ---------------------------------------------------------------------------
# _run: exit codes and cleanup
# ---------------------------------------------------------------------------

class TestRunExitCodes:

    async def test_signal_stops_the_agent_and_exits_0(
        self, harness, agent_settings, logger, fake_nats
    ):
        harness.signal_after = 0.05

        code = await run(NoopAgent, agent_settings, logger)

        assert code == runner.EXIT_OK
        assert fake_nats.closed  # agent.stop() ran, including the NATS close
        harness.dispose.assert_awaited_once()
        assert logger.has("shutdown_signal_received")

    async def test_agent_failure_exits_1_and_still_shuts_down(
        self, harness, agent_settings, logger, fake_nats
    ):
        code = await run(FailingOnStartAgent, agent_settings, logger)

        assert code == runner.EXIT_FAILED
        assert fake_nats.closed
        harness.dispose.assert_awaited_once()
        assert logger.has("agent_failed")

    async def test_lost_nats_connection_exits_1(
        self, harness, agent_settings, logger, fake_nats
    ):
        harness.scheduled.append((0.05, fake_nats.simulate_connection_lost))

        code = await run(NoopAgent, agent_settings, logger)

        assert code == runner.EXIT_FAILED
        assert CREATED[0].failure_reason == "nats connection failed"
        assert fake_nats.closed

    async def test_failure_wins_over_signal(self, harness, agent_settings, logger):
        harness.signal_after = 0

        code = await run(FailingOnStartAgent, agent_settings, logger)

        assert code == runner.EXIT_FAILED

    async def test_constructor_error_exits_2(self, harness, agent_settings, logger):
        code = await run(BadConstructorAgent, agent_settings, logger)

        assert code == runner.EXIT_START_FAILED
        assert logger.has("agent_construction_failed")

    async def test_agent_type_mismatch_exits_2(self, harness, agent_settings, logger):
        code = await run(WrongTypeAgent, agent_settings, logger, agent_type="noop")

        assert code == runner.EXIT_START_FAILED
        assert logger.has("agent_construction_failed")

    async def test_start_failure_exits_2_and_still_cleans_up(
        self, harness, agent_settings, logger, fake_nats
    ):
        fake_nats.raise_on["connect"] = ConnectionError("nats unreachable")

        code = await run(NoopAgent, agent_settings, logger)

        assert code == runner.EXIT_START_FAILED
        assert fake_nats.closed
        harness.dispose.assert_awaited_once()
        assert logger.has("agent_start_failed")

    async def test_dispose_error_does_not_change_exit_code(
        self, harness, agent_settings, logger
    ):
        harness.signal_after = 0.05
        harness.dispose.side_effect = RuntimeError("db gone")

        code = await run(NoopAgent, agent_settings, logger)

        assert code == runner.EXIT_OK
        assert logger.has("engine_dispose_failed")

    async def test_hung_shutdown_is_cut_off_and_keeps_the_exit_code(
        self, harness, agent_settings, logger
    ):
        harness.signal_after = 0.05

        code = await run(HangingStopAgent, agent_settings, logger)

        assert code == runner.EXIT_OK
        assert logger.has("agent_stop_timed_out")
        harness.dispose.assert_awaited_once()


class TestRunWiring:

    async def test_agent_receives_the_runner_arguments(
        self, harness, agent_settings, logger, fake_nats
    ):
        harness.signal_after = 0.05

        await run(NoopAgent, agent_settings, logger, durable="my-durable")

        agent = CREATED[0]
        assert agent.settings is agent_settings
        assert agent.nats_client is fake_nats
        assert agent.durable_name == "my-durable"

    async def test_shutdown_timeout_is_drain_plus_margin(
        self, harness, monkeypatch, logger
    ):
        harness.signal_after = 0.05
        settings = SimpleNamespace(
            nats_url="nats://test:4222",
            nats_drain_timeout_seconds=3,
            agent_shutdown_margin_seconds=4,
            agent_heartbeat_interval_seconds=0.02,
        )
        seen = {}

        async def fake_shutdown(agent, timeout, log):
            seen["timeout"] = timeout
            await agent.stop()

        monkeypatch.setattr(runner, "_shutdown", fake_shutdown)

        await run(NoopAgent, settings, logger)

        assert seen["timeout"] == 7