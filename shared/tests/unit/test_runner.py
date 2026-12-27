"""
Unit Tests for agents/runner.py

- tests
"""
import asyncio
from types import SimpleNamespace

import pytest
from pytest_mock import MockerFixture

from sre_shared.agents import runner
from sre_shared.config.settings import Settings


@pytest.fixture
def settings() -> Settings:
    return Settings(
        nats_url="nats://example:4222",
        nats_drain_timeout_seconds=7,
        agent_shutdown_margin_seconds=4,
    )


@pytest.fixture
def logger(mocker: MockerFixture):
    return mocker.MagicMock()


@pytest.fixture
def run_env(mocker: MockerFixture, settings: Settings, logger):
    agent = mocker.MagicMock()
    agent.agent_type = "observer"
    agent.agent_instance_id = "observer-123"
    agent.start = mocker.AsyncMock()
    agent.stop = mocker.AsyncMock()

    agent_cls = mocker.MagicMock(return_value=agent)
    nats_client = mocker.MagicMock()
    nats_cls = mocker.patch.object(runner, "NatsClient", return_value=nats_client)
    install = mocker.patch.object(runner, "_install_signal_handlers")
    wait = mocker.patch.object(
        runner,
        "_wait_for_exit",
        new=mocker.AsyncMock(return_value=runner.EXIT_OK),
    )
    shutdown = mocker.patch.object(runner, "_shutdown", new=mocker.AsyncMock())
    dispose = mocker.patch.object(runner, "dispose_engine", new=mocker.AsyncMock())
    bound_logger = logger.bind.return_value

    return SimpleNamespace(
        agent=agent,
        agent_cls=agent_cls,
        nats_client=nats_client,
        nats_cls=nats_cls,
        install=install,
        wait=wait,
        shutdown=shutdown,
        dispose=dispose,
        bound_logger=bound_logger,
    )


class TestSignalHandlers:
    def test_on_signal_records_name_and_set_events(self):
        sig = SimpleNamespace(name="SIGTERM")
        stop_event = asyncio.Event()
        received = {}

        runner._on_signal(sig, stop_event, received)

        assert received == {"signal": "SIGTERM"}

        assert stop_event.is_set()

    def test_on_signal_first_signal_wins(self):
        stop_event = asyncio.Event()
        sig1 = SimpleNamespace(name="SIGTERM")
        sig2 = SimpleNamespace(name="SIGINT")

        received = {}

        runner._on_signal(sig1, stop_event, received)
        runner._on_signal(sig2, stop_event, received)

        assert received["signal"] == "SIGTERM"

    def test_install_registers_each_shutdown_signal(self, mocker:MockerFixture):
        loop = mocker.MagicMock()

        stop_event = asyncio.Event()
        received = {}

        runner._install_signal_handlers(loop, stop_event, received)

        assert loop.add_signal_handler.call_count == len(runner.SHUTDOWN_SIGNALS)

        for call, sig in zip(
            loop.add_signal_handler.call_args_list, runner.SHUTDOWN_SIGNALS
        ):
            assert call.args == (sig, runner._on_signal, sig, stop_event, received)

class TestShutdown:
    async def test_success_awaits_stop_and_logs(self, mocker: MockerFixture, logger):
        agent = mocker.MagicMock()
        agent.stop = mocker.AsyncMock()

        await runner._shutdown(agent, timeout=5, logger=logger)

        agent.stop.assert_awaited_once()
        logger.info.assert_called_once_with("agent_stopped_by_runner", timeout=5)
        logger.error.assert_not_called()

    async def test_timeout_is_logged_and_not_raised(self, mocker: MockerFixture, logger):
        async def hang():
            await asyncio.Event().wait()

        agent = mocker.MagicMock()
        agent.stop = mocker.AsyncMock(side_effect=hang)

        await runner._shutdown(agent, timeout=0.01, logger=logger)

        logger.error.assert_called_once_with("agent_stop_timed_out", timeout=0.01, exc_info=True)
        logger.info.assert_not_called()

    async def test_exception_is_logged_and_not_raised(self, mocker: MockerFixture, logger):
        agent = mocker.MagicMock()
        agent.stop = mocker.AsyncMock(side_effect=RuntimeError("boom"))

        await runner._shutdown(agent, timeout=5, logger=logger)

        logger.error.assert_called_once_with("agent_stop_failed", exc_info=True)
        logger.info.assert_not_called()

class TestWaitForExit:
    async def test_signal_returns_ok_and_logs_signal(self, logger):
        agent = SimpleNamespace(failed=asyncio.Event(), failure_reason=None)
        stop_event = asyncio.Event()
        stop_event.set()

        code = await runner._wait_for_exit(agent, stop_event, {"signal": "SIGTERM"}, logger)

        assert code == runner.EXIT_OK
        logger.info.assert_called_once_with("shutdown_signal_received", signal="SIGTERM")
        logger.error.assert_not_called()

    async def test_failure_returns_failed_and_logs_reason(self, logger):
        agent = SimpleNamespace(failed=asyncio.Event(), failure_reason="db gone")
        agent.failed.set()
        stop_event = asyncio.Event()

        code = await runner._wait_for_exit(agent, stop_event, {}, logger)

        assert code == runner.EXIT_FAILED
        logger.error.assert_called_once_with("agent_failed", reason="db gone")

    async def test_failure_wins_when_both_are_set(self, logger):
        agent = SimpleNamespace(failed=asyncio.Event(), failure_reason="db gone")
        agent.failed.set()
        stop_event = asyncio.Event()
        stop_event.set()

        code = await runner._wait_for_exit(agent, stop_event, {"signal": "SIGTERM"}, logger)

        assert code == runner.EXIT_FAILED
        logger.error.assert_called_once()
        logger.info.assert_not_called()

    async def test_cancels_losing_task_when_signal_arrives(self, logger):
        agent = SimpleNamespace(failed=asyncio.Event(), failure_reason=None)
        stop_event = asyncio.Event()
        before = asyncio.all_tasks()

        asyncio.get_running_loop().call_soon(stop_event.set)
        code = await runner._wait_for_exit(agent, stop_event, {"signal": "SIGTERM"}, logger)

        assert code == runner.EXIT_OK
        leaked = [t for t in asyncio.all_tasks() - before if not t.done()]
        assert leaked == []

    async def test_signal_without_recorded_name_logs_none(self, logger):
        agent = SimpleNamespace(failed=asyncio.Event(), failure_reason=None)
        stop_event = asyncio.Event()
        stop_event.set()

        code = await runner._wait_for_exit(agent, stop_event, {}, logger)

        assert code == runner.EXIT_OK
        logger.info.assert_called_once_with("shutdown_signal_received", signal=None)

class TestRun:
    async def test_constructs_dependencies_and_starts_agent(
        self, run_env, settings, logger
    ):
        await runner._run("observer", run_env.agent_cls, "observer_durable", settings, logger)

        run_env.nats_cls.assert_called_once_with(settings)
        run_env.agent_cls.assert_called_once_with(
            settings=settings,
            nats_client=run_env.nats_client,
            logger=logger,
            durable_name="observer_durable",
        )
        logger.bind.assert_called_once_with(agent_instance_id="observer-123")
        run_env.agent.start.assert_awaited_once()

    async def test_installs_handlers_with_running_loop_and_shares_events(
        self, run_env, settings, logger
    ):
        await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        loop, stop_event, received = run_env.install.call_args.args
        assert loop is asyncio.get_running_loop()
        assert isinstance(stop_event, asyncio.Event)
        assert isinstance(received, dict)
        wait_args = run_env.wait.call_args.args
        assert wait_args[1] is stop_event
        assert wait_args[2] is received

    async def test_type_mismatch_returns_start_failed_without_cleanup(
        self, run_env, settings, logger
    ):
        code = await runner._run("diagnoser", run_env.agent_cls, "diag", settings, logger)

        assert code == runner.EXIT_START_FAILED
        logger.error.assert_called_once_with("agent_construction_failed", exc_info=True)
        run_env.agent.start.assert_not_awaited()
        run_env.shutdown.assert_not_awaited()
        run_env.dispose.assert_not_awaited()

    async def test_constructor_exception_returns_start_failed(
        self, run_env, settings, logger
    ):
        run_env.agent_cls.side_effect = RuntimeError("bad config")

        code = await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert code == runner.EXIT_START_FAILED
        logger.error.assert_called_once_with("agent_construction_failed", exc_info=True)
        run_env.shutdown.assert_not_awaited()
        run_env.dispose.assert_not_awaited()

    async def test_start_failure_logs_and_still_cleans_up(
        self, run_env, settings, logger
    ):
        run_env.agent.start.side_effect = RuntimeError("nats down")

        code = await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert code == runner.EXIT_START_FAILED
        run_env.bound_logger.error.assert_called_once_with(
            "agent_start_failed",
            exc_info=True,
        )
        run_env.shutdown.assert_awaited_once_with(
            run_env.agent, 11, run_env.bound_logger
        )
        run_env.dispose.assert_awaited_once()

    async def test_happy_path_returns_wait_result_after_start(
        self, run_env, settings, logger
    ):
        run_env.wait.return_value = runner.EXIT_OK

        code = await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert code == runner.EXIT_OK
        run_env.bound_logger.info.assert_called_once_with("agent_running")
        run_env.wait.assert_awaited_once_with(
            run_env.agent,
            run_env.install.call_args.args[1],
            run_env.install.call_args.args[2],
            run_env.bound_logger,
        )
        run_env.shutdown.assert_awaited_once_with(
            run_env.agent, 11, run_env.bound_logger
        )
        run_env.dispose.assert_awaited_once()

    async def test_wait_failure_returns_failed_and_cleans_up(
        self, run_env, settings, logger
    ):
        run_env.wait.side_effect = RuntimeError("boom")

        code = await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert code == runner.EXIT_FAILED
        run_env.bound_logger.error.assert_called_once_with(
            "runner_unexpected_error", exc_info=True
        )
        run_env.shutdown.assert_awaited_once()
        run_env.dispose.assert_awaited_once()

    async def test_dispose_failure_is_logged_and_keeps_exit_code(
        self, run_env, settings, logger
    ):
        run_env.wait.return_value = runner.EXIT_OK
        run_env.dispose.side_effect = RuntimeError("db down")

        code = await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert code == runner.EXIT_OK
        run_env.bound_logger.error.assert_called_once_with(
            "engine_dispose_failed", exc_info=True
        )

    async def test_shutdown_runs_before_dispose(self, run_env, settings, logger):
        order = []
        run_env.shutdown.side_effect = lambda *a, **k: order.append("shutdown")
        run_env.dispose.side_effect = lambda: order.append("dispose")

        await runner._run("observer", run_env.agent_cls, "obs", settings, logger)

        assert order == ["shutdown", "dispose"]

class TestRunAgent:
    def test_wires_logging_runs_agent_and_exits(self, mocker, settings, logger):
        configure_logging = mocker.patch.object(runner, "configure_logging")
        get_logger = mocker.patch.object(runner, "get_logger", return_value=logger)
        mocker.patch.object(runner, "settings", settings)
        run = mocker.patch.object(
            runner,
            "_run",
            new=mocker.AsyncMock(return_value=runner.EXIT_OK),
        )
        agent_cls = mocker.MagicMock()

        with pytest.raises(SystemExit) as exc_info:
            runner.run_agent("observer", agent_cls)

        assert exc_info.value.code == runner.EXIT_OK
        configure_logging.assert_called_once_with(settings)
        get_logger.assert_called_once_with("observer", agent_type="observer")
        logger.info.assert_any_call(
            "runner_starting",
            nats_url=settings.nats_url,
        )
        logger.info.assert_any_call("runner_exiting", exit_code=runner.EXIT_OK)
        run.assert_awaited_once_with("observer", agent_cls, "observer", settings, logger)

    def test_explicit_durable_name_is_forwarded(self, mocker, settings, logger):
        mocker.patch.object(runner, "configure_logging")
        mocker.patch.object(runner, "get_logger", return_value=logger)
        mocker.patch.object(runner, "settings", settings)
        run = mocker.patch.object(
            runner,
            "_run",
            new=mocker.AsyncMock(return_value=runner.EXIT_OK),
        )

        with pytest.raises(SystemExit):
            runner.run_agent("observer", mocker.MagicMock(), durable_name="custom-durable")

        assert run.await_args.args[2] == "custom-durable"

    @pytest.mark.parametrize("code", [runner.EXIT_OK, runner.EXIT_FAILED, runner.EXIT_START_FAILED])
    def test_exit_code_from_run_is_passed_to_sys_exit(self, mocker, settings, logger, code):
        mocker.patch.object(runner, "configure_logging")
        mocker.patch.object(runner, "get_logger", return_value=logger)
        mocker.patch.object(runner, "settings", settings)
        mocker.patch.object(runner, "_run", new=mocker.AsyncMock(return_value=code))

        with pytest.raises(SystemExit) as exc_info:
            runner.run_agent("observer", mocker.MagicMock())

        assert exc_info.value.code == code