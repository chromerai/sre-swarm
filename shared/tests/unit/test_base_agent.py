"""
Unit-test for BaseAgent

====================================================================
HOW to RUN
====================================================================

    pytest test_base_agent.py -v
    pytest test_base_agent.py -k heartbeat
====================================================================

====================================================================
TEST SUITE OVERVIEW
====================================================================

TestConstruction
    Verifies __init__ wires injected state correctly, and that
    agent_instance_id falls back to "{agent_type}-{hostname}" only when
    not explicitly supplied.
 
TestAbstractEnforcement
    Confirms BaseAgent cannot be instantiated directly — handle_message
    must be implemented by a concrete subclass.
 
TestStart
    Validates the startup sequence: connect, subscribe with the correct
    callback/durable_name, and spawn of the heartbeat background task.
    Bucket creation is explicitly NOT this class's job (lives in
    init_nats.py) — asserted as a negative case.
 
TestStop
    Covers graceful shutdown: heartbeat task cancellation, NATS close,
    and safe no-op behavior when stop() is called before start().
 
TestPublish
    Exercises the publish() wrapper: correct AgentMessage construction
    via build_message(), in_reply_to/incident_id forwarding, delegation
    to nats_client.publish(), and failure propagation with logging.
 
TestHeartbeatLoop
    Verifies each heartbeat tick publishes to AGENT_HEARTBEAT and writes
    to the KV bucket independently — including the specific design
    requirement that one channel failing does not stop the other.
====================================================================
"""
from __future__ import annotations

import asyncio
import json
import socket
from uuid import uuid4

import pytest
from pytest_mock import MockerFixture

from sre_shared.agents.base import BaseAgent, AGENT_HEARTBEAT_BUCKET
from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import NatsClient, build_message, MessageHandler
from sre_shared.messaging.schema import AgentMessage, HEARTBEAT_TYPE
from sre_shared.messaging.subjects import AGENT_HEARTBEAT

INPUT_SUBJECT = "sre.test.diagnosis"
DURABLE_NAME = "test-agent-durable"
TEST_INCIDENT_ID = uuid4()
# ================================================================== #
# TestAgent - BaseAgent is abstract, tests need something            #
# instantiable                                                       #
# ================================================================== #

class _TestAgent(BaseAgent):
    agent_type = "test-agent"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.received: list[AgentMessage] = []

    def subscriptions(self)-> dict[str, MessageHandler]:                    # new: the only abstract method
        return {INPUT_SUBJECT: self.handle_message}

    async def handle_message(self, message: AgentMessage) -> None:   # now an ordinary method
        self.received.append(message)


async def _until(predicate, timeout=1.0):         # new helper
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)

# ================================================================== #
# Fixtures and helpers                                               #
# ================================================================== #

@pytest.fixture
def settings() -> Settings:
    return Settings(
        agent_heartbeat_interval_seconds=10,
        agent_heartbeat_timeout_seconds=30,
    )

@pytest.fixture
def mock_nats_client(mocker: MockerFixture) -> NatsClient:
    nc = mocker.MagicMock(spec=NatsClient)
    nc.connect = mocker.AsyncMock()
    nc.close = mocker.AsyncMock()
    nc.subscribe = mocker.AsyncMock()
    nc.publish = mocker.AsyncMock()
    nc.kv_put = mocker.AsyncMock()
    nc.kv_get = mocker.AsyncMock()
    nc.kv_delete = mocker.AsyncMock()
    return nc

@pytest.fixture
def mock_logger(mocker: MockerFixture):
    logger = mocker.MagicMock()
    logger.bind.return_value = logger
    return logger

@pytest.fixture
async def agent(settings, mock_nats_client, mock_logger):
    a =  _TestAgent(
        settings=settings,
        nats_client=mock_nats_client,
        logger=mock_logger,
        durable_name=DURABLE_NAME,
        agent_instance_id="test-agent-1",
    )

    yield a
    try:
        await a.stop()
    except Exception:
        pass

@pytest.fixture
async def started_agent(agent: _TestAgent):

    await agent.start()
    yield agent

@pytest.fixture
def agent_message() -> AgentMessage:

    return build_message(
        source_agent="test-agent",
        type="diagnosis_requested",
        incident_id=uuid4(),
        payload={"detail": "something_happened"}
    )


# ================================================================== #
# Construction                                                       #
# ================================================================== #

class TestConstruction:
    def test_wires_injected_state(self, settings, mock_nats_client, mock_logger):
        t = _TestAgent(
            settings=settings,
            nats_client=mock_nats_client,
            logger=mock_logger,
            durable_name=DURABLE_NAME,
            agent_instance_id="explicit-id-1",
        )

        assert t.settings is settings
        assert t.nats_client is mock_nats_client
        assert t.logger is mock_logger
        assert t.durable_name == DURABLE_NAME
        assert t.agent_instance_id == "explicit-id-1"
        assert t._running is False
        assert t._tasks == {}
        mock_logger.bind.assert_called_once_with(
            agent_type="test-agent", agent_instance_id="explicit-id-1"
        )

    def test_agent_instance_id_falls_back_to_type_and_hostname(
            self, settings, mock_nats_client, mock_logger
    ):
        t = _TestAgent(
            settings=settings,
            nats_client=mock_nats_client,
            logger=mock_logger,
            durable_name=DURABLE_NAME,
            # agent_instance_id="explicit-id-1",
        )

        assert t.agent_instance_id == f"test-agent-{socket.gethostname()}"

    def test_explicit_instance_id_is_not_overriden(
            self, settings, mock_nats_client, mock_logger
    ):
        t = _TestAgent(
                settings=settings,
                nats_client=mock_nats_client,
                logger=mock_logger,
                durable_name=DURABLE_NAME,
                agent_instance_id="pod-diagnoser-7213Df",
            )

        assert t.agent_instance_id == "pod-diagnoser-7213Df"

# ================================================================== #
# Abstract enforcement                                               #
# ================================================================== #

class TestAbstractEnforcement:
    def test_cannot_instantiate_base_agent_directly(
            self, settings, mock_nats_client, mock_logger
    ):
        with pytest.raises(TypeError):
            BaseAgent( # type: ignore
                settings=settings,
                nats_client=mock_nats_client,
                logger=mock_logger,
                durable_name=DURABLE_NAME,
                agent_instance_id="base-agent-1"
            )

    def test_subclass_missing_subscriptions_cannot_instantiate(
                self, settings, mock_nats_client, mock_logger
        ):
            class _Incomplete(BaseAgent):
                agent_type = "incomplete"

            with pytest.raises(TypeError):
                _Incomplete( # type: ignore
                    settings=settings,
                    nats_client=mock_nats_client,
                    logger=mock_logger,
                    durable_name=DURABLE_NAME,
                    agent_instance_id="base-agent-1"
                )

    def test_durable_name_is_derived_per_subject(self, settings, mock_nats_client, mock_logger):
        t = _TestAgent(settings=settings, nats_client=mock_nats_client, logger=mock_logger,
                    durable_name=DURABLE_NAME, agent_instance_id="a-1")
        assert t._durable_for("sre.diagnosis.complete") == f"{DURABLE_NAME}_sre_diagnosis_complete"

    def test_on_start_and_on_stop_are_optional(self, settings, mock_nats_client, mock_logger):
        class _Minimal(BaseAgent):
            agent_type = "minimal"

            def subscriptions(self):
                return {}
        
        _Minimal(settings=settings, nats_client=mock_nats_client, logger=mock_logger,
                durable_name=DURABLE_NAME, agent_instance_id="m-1")


# ================================================================== #
# Spawn                                                              #
# ================================================================== #

class TestSpawnAndFailure:
    async def test_critical_task_crash_marks_agent_failed(self, agent, mock_logger):
        async def boom():
            raise RuntimeError("detector exploded")
        agent.spawn(boom(), name="bg")
        await asyncio.wait_for(agent.failed.wait(), 1)
        assert agent.failure_reason == "task bg died"
        assert "background_task_died" in [c.args[0] for c in mock_logger.error.call_args_list]

    async def test_critical_task_returning_normally_also_fails_the_agent(self, agent):
        async def returns():
            return None
        agent.spawn(returns(), name="loop")
        await asyncio.wait_for(agent.failed.wait(), 1)
        assert agent.failure_reason == "task loop died"

    async def test_non_critical_task_death_degrades_instead_of_failing(self, agent):
        async def boom():
            raise RuntimeError("x")
        agent.spawn(boom(), name="bg", critical=False)
        await _until(lambda: "bg" in agent._degraded)
        assert not agent.failed.is_set()

    async def test_normal_stop_does_not_flag_failure(self, started_agent):
        await started_agent.stop()
        assert not started_agent.failed.is_set()
        assert started_agent._degraded == set()

    async def test_duplicate_live_task_name_is_rejected(self, agent):
        agent.spawn(asyncio.sleep(60), name="bg", critical=False)
        with pytest.raises(ValueError, match="already in use"):
            agent.spawn(asyncio.sleep(60), name="bg", critical=False)

    async def test_mark_failed_first_reason_wins(self, agent):
        agent.mark_failed("first")
        agent.mark_failed("second")
        assert agent.failure_reason == "first"


# ================================================================== #
# Start                                                              #
# ================================================================== #

class TestStart:
    async def test_start_connect_nats(self, agent, mock_nats_client):
        await agent.start()
        mock_nats_client.connect.assert_awaited_once()

    async def test_start_subscribes_with_correct_args(self, agent, mock_nats_client):
        await agent.start()

        mock_nats_client.subscribe.assert_awaited_once()
        call_kwargs = mock_nats_client.subscribe.call_args.kwargs
        assert call_kwargs["subject"] == INPUT_SUBJECT
        assert call_kwargs["durable_name"] == f'{DURABLE_NAME}_sre_test_diagnosis'
        assert call_kwargs["handler"] == agent.handle_message

    async def test_start_spawns_heartbeat_task(self, started_agent):
        task, _critical = started_agent._tasks["heartbeat"]
        assert isinstance(task, asyncio.Task)
        assert not task.done()
        assert started_agent._running is True

    async def test_start_connects_before_subscribing(self,agent, mock_nats_client, mocker):
        call_order = []
        mock_nats_client.set_connection_lost_callback.side_effect = lambda cb: call_order.append("callback")
        mock_nats_client.connect.side_effect = lambda: call_order.append("connect")
        mocker.patch.object(agent, "on_start", side_effect=lambda: call_order.append("on_start"))
        mock_nats_client.subscribe.side_effect = lambda **_: call_order.append("subscribe")

        await agent.start()

        assert call_order == ["callback", "connect", "on_start", "subscribe"]

    async def test_connection_loss_marks_agent_failed(self, started_agent, mock_nats_client):
        on_lost = mock_nats_client.set_connection_lost_callback.call_args.args[0]
        on_lost()
        assert started_agent.failed.is_set()
        assert started_agent.failure_reason == "nats connection failed"

    async def test_failed_subscription_raises_and_cleans_up(self, agent, mock_nats_client, mock_logger):
        mock_nats_client.subscribe.side_effect = RuntimeError("no stream")
        with pytest.raises(RuntimeError, match="no stream"):
            await agent.start()
        assert "heartbeat" not in agent._tasks
        mock_nats_client.close.assert_awaited_once()
        mock_nats_client.kv_delete.assert_not_awaited()
        assert mock_logger.error.call_args_list[0].args[0] == "nats_subscription_failed"

    async def test_connect_failure_raises_and_cleans_up(self, agent, mock_nats_client):
        mock_nats_client.connect.side_effect = ConnectionError("nats down")
        with pytest.raises(ConnectionError):
            await agent.start()
        mock_nats_client.subscribe.assert_not_awaited()
        mock_nats_client.close.assert_awaited_once()

# ================================================================== #
# Stop                                                               #
# ================================================================== #

class TestStop:
    async def test_start_without_start_is_safe(self, agent, mock_nats_client):
        await agent.stop()
        mock_nats_client.close.assert_awaited_once()
        mock_nats_client.kv_delete.assert_not_awaited()

    async def test_stop_cancels_heartbeat_task(self, started_agent):
        task = started_agent._tasks["heartbeat"][0]
        assert not task.done()

        await started_agent.stop()

        assert task.cancelled() or task.done()
        assert started_agent._running is False

    async def test_stop_nats_connection(self, started_agent, mock_nats_client):
        await started_agent.stop()
        mock_nats_client.close.assert_awaited_once()

    async def test_stop_does_not_raise_when_heartbeat_already_cancelled(self, started_agent):
        await started_agent.stop()

        await started_agent.stop()

    async def test_stop_is_idempotent(self, started_agent, mock_nats_client):
        await started_agent.stop()
        await started_agent.stop()
        mock_nats_client.close.assert_awaited_once()
        mock_nats_client.kv_delete.assert_awaited_once()

    async def test_stop_deletes_the_heartbeat_key(self, started_agent, mock_nats_client):
        await started_agent.stop()
        mock_nats_client.kv_delete.assert_awaited_once_with(AGENT_HEARTBEAT_BUCKET, "test-agent-1")

    async def test_stop_runs_in_the_documented_order(self, started_agent, mock_nats_client, mocker):
        order = []
        mocker.patch.object(started_agent, "on_stop", side_effect=lambda: order.append("on_stop"))
        mock_nats_client.kv_delete.side_effect = lambda *a: order.append("kv_delete")
        mock_nats_client.close.side_effect = lambda: order.append("close")
        task, _ = started_agent._tasks["heartbeat"]

        await started_agent.stop()

        assert order == ["on_stop", "kv_delete", "close"]
        assert task.done()

    async def test_on_stop_failure_does_not_block_shutdown(self, started_agent, mock_nats_client, mock_logger, mocker):
        mocker.patch.object(started_agent, "on_stop", side_effect=RuntimeError("cleanup failed"))
        await started_agent.stop()
        mock_nats_client.close.assert_awaited_once()
        mock_logger.error.assert_any_call("on_stop_failed", exc_info=True)

    async def test_kv_delete_failure_does_not_block_close(self, started_agent, mock_nats_client, mock_logger):
        mock_nats_client.kv_delete.side_effect = RuntimeError("kv down")
        await started_agent.stop()
        mock_nats_client.close.assert_awaited_once()
        mock_logger.warning.assert_any_call("heartbeat_key_delete_failed", exc_info=True)

# ================================================================== #
# Publish                                                            #
# ================================================================== #

class TestPublish:
    async def test_publish_builds_agent_message_and_delegates(self, agent, mock_nats_client):
        await agent.publish(
            "sre.diagnosis.complete",
            "diagnosis_complete",
            {"diagnosis": "OOMKilled"},
            incident_id = TEST_INCIDENT_ID,
        )

        mock_nats_client.publish.assert_awaited_once()
        subject_arg = mock_nats_client.publish.call_args.args[0]
        message_arg = mock_nats_client.publish.call_args.args[1]

        assert subject_arg == "sre.diagnosis.complete"
        assert isinstance(message_arg, AgentMessage)
        assert message_arg.type == "diagnosis_complete"
        assert message_arg.payload == {"diagnosis": "OOMKilled"}
        assert message_arg.source_agent == agent.agent_instance_id

    async def test_publish_carries_forward_correlation_id_and_incident_id(
            self, agent, mock_nats_client, agent_message):
        await agent.publish(
            "sre.diagnosis.complete",
            "diagnosis_complete",
            {"diagnosis": "OOMKilled"},
            in_reply_to=agent_message,
        )

        message_arg = mock_nats_client.publish.call_args.args[1]
        assert message_arg.correlation_id == agent_message.correlation_id
        assert message_arg.incident_id == agent_message.incident_id

    async def test_publish_explicit_incident_id_overrides_in_reply_to(
        self, agent, mock_nats_client, agent_message
    ):
        override_id = uuid4()
        await agent.publish(
            "sre.diagnosis.complete",
            "diagnosis_complete",
            {},
            incident_id=override_id,
            in_reply_to=agent_message,
        )
 
        message_arg = mock_nats_client.publish.call_args.args[1]
        assert message_arg.incident_id == override_id
 
    async def test_publish_without_in_reply_to_has_no_incident_id(
        self, agent, mock_nats_client
    ):
        await agent.publish("sre.agent.heartbeat", "heartbeat", {})
 
        message_arg = mock_nats_client.publish.call_args.args[1]
        assert message_arg.incident_id is None
 
    async def test_publish_failure_logs_and_reraises(
        self, agent, mock_nats_client, mock_logger
    ):
        mock_nats_client.publish.side_effect = OSError("nats down")
 
        with pytest.raises(OSError, match="nats down"):
            await agent.publish(
                "sre.diagnosis.complete", 
                "diagnosis_complete", 
                {}, 
                incident_id = TEST_INCIDENT_ID)
 
        mock_logger.error.assert_called_once()
        assert mock_logger.error.call_args.args[0] == "publish_failed"


# ================================================================== #
# HeartBeat                                                          #
# ================================================================== #

class TestHeartbeatLoop:
    async def test_single_tick_publishes_heartbeat_message(
        self, agent, mock_nats_client, mocker: MockerFixture
    ):
        # Force exactly one loop iteration then stop
        mocker.patch(
            "asyncio.sleep",
            new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)),
        )
        agent._running = True
 
        await agent._heartbeat_loop()
 
        mock_nats_client.publish.assert_awaited_once()
        subject_arg = mock_nats_client.publish.call_args.args[0]
        message_arg = mock_nats_client.publish.call_args.args[1]
        assert subject_arg == AGENT_HEARTBEAT
        assert message_arg.type == HEARTBEAT_TYPE
        assert message_arg.payload["agent_instance_id"] == agent.agent_instance_id
        assert message_arg.payload["agent_type"] == agent.agent_type
        assert message_arg.payload["status"] == "healthy"
 
    async def test_single_tick_writes_to_kv_bucket(
        self, agent, mock_nats_client, mocker: MockerFixture
    ):
        mocker.patch(
            "asyncio.sleep",
            new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)),
        )
        agent._running = True
 
        await agent._heartbeat_loop()
 
        mock_nats_client.kv_put.assert_awaited_once()
        call_args = mock_nats_client.kv_put.call_args.args
        assert call_args[0] == AGENT_HEARTBEAT_BUCKET
        assert call_args[1] == agent.agent_instance_id
 
        stored_payload = json.loads(call_args[2])
        assert stored_payload["agent_instance_id"] == agent.agent_instance_id
        assert stored_payload["status"] == "healthy"
 
    async def test_nats_publish_failure_does_not_block_kv_write(
        self, agent, mock_nats_client, mock_logger, mocker: MockerFixture
    ):
        mocker.patch(
            "asyncio.sleep",
            new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)),
        )
        agent._running = True
        mock_nats_client.publish.side_effect = OSError("nats down")
 
        await agent._heartbeat_loop()
 
        mock_logger.warning.assert_any_call("heartbeat_publish_failed", exc_info=True)
        mock_nats_client.kv_put.assert_awaited_once()
 
    async def test_kv_write_failure_does_not_block_nats_publish(
        self, agent, mock_nats_client, mock_logger, mocker: MockerFixture
    ):
        mocker.patch(
            "asyncio.sleep",
            new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)),
        )
        agent._running = True
        mock_nats_client.kv_put.side_effect = OSError("nats down")
 
        await agent._heartbeat_loop()
 
        mock_nats_client.publish.assert_awaited_once()
        mock_logger.warning.assert_any_call("heartbeat_kv_write_failed", exc_info=True)
 
    async def test_loop_sleeps_for_configured_interval(
        self, agent, settings, mocker: MockerFixture
    ):
        mock_sleep = mocker.patch(
            "asyncio.sleep",
            new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)),
        )
        agent._running = True
 
        await agent._heartbeat_loop()
 
        mock_sleep.assert_awaited_once_with(settings.agent_heartbeat_interval_seconds)
 
    async def test_loop_does_not_run_when_not_started(
        self, agent, mock_nats_client
    ):
        """_running defaults to False — a loop entered without start() should
        exit immediately without publishing anything."""
        assert agent._running is False
        await agent._heartbeat_loop()
        mock_nats_client.publish.assert_not_awaited()
        mock_nats_client.kv_put.assert_not_awaited()

    async def test_reports_degraded_status_and_task_names(self, agent, mock_nats_client, mocker):
        mocker.patch("asyncio.sleep",
                    new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)))
        agent._running = True
        agent._degraded.add("detector")

        await agent._heartbeat_loop()

        stored = json.loads(mock_nats_client.kv_put.call_args.args[2])
        assert stored["status"] == "degraded"
        assert stored["degraded_tasks"] == ["detector"]

    async def test_iteration_error_is_logged_and_the_loop_still_sleeps(self, agent, settings, mock_logger, mocker):
        mock_sleep = mocker.patch("asyncio.sleep",
                                new=mocker.AsyncMock(side_effect=lambda *_: setattr(agent, "_running", False)))
        mocker.patch("sre_shared.agents.base.build_message", side_effect=RuntimeError("cannot build"))
        agent._running = True

        await agent._heartbeat_loop()

        mock_logger.warning.assert_any_call("heartbeat_iteration_failed", exc_info=True)
        mock_sleep.assert_awaited_once_with(settings.agent_heartbeat_interval_seconds)