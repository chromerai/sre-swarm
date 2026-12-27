import asyncio
import json
from uuid import uuid4

import pytest_asyncio
import structlog

from sre_shared.agents.base import BaseAgent
from sre_shared.messaging.nats_client import NatsClient, build_message, MessageHandler
from sre_shared.messaging.streams import AGENT_HEARTBEAT_BUCKET
from sre_shared.messaging.subjects import INCIDENT_DETECTED

from .conftest import TEST_NATS_SETTINGS, TEST_HEARTBEAT_TTL, eventually, unique


# ----------------------------------------------------------------- B1: KV
class TestKeyValue:

    async def test_put_get_roundtrip(self, nats_client):
        key = unique("kv")
        await nats_client.kv_put(AGENT_HEARTBEAT_BUCKET, key, b'{"status": "healthy"}')
        assert await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, key) == b'{"status": "healthy"}'

    async def test_missing_key_returns_none(self, nats_client):
        assert await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, unique("absent")) is None

    async def test_deleted_key_returns_none(self, nats_client, raw_js):
        key = unique("kv")
        await nats_client.kv_put(AGENT_HEARTBEAT_BUCKET, key, b"x")
        kv = await raw_js.key_value(AGENT_HEARTBEAT_BUCKET)
        await kv.delete(key)
        assert await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, key) is None

    async def test_kv_delete_removes_key_and_is_idempotent(self, nats_client):
        key = unique("kv")
        await nats_client.kv_put(AGENT_HEARTBEAT_BUCKET, key, b"x")

        await nats_client.kv_delete(AGENT_HEARTBEAT_BUCKET, key)
        assert await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, key) is None

        # Deleting an already-absent key is a no-op, not an error.
        await nats_client.kv_delete(AGENT_HEARTBEAT_BUCKET, unique("absent"))


# ------------------------------------------------------------- B2: pub/sub
class TestPubSub:

    async def test_message_roundtrip(self, nats_client):
        received: asyncio.Queue = asyncio.Queue()

        async def handler(msg):
            await received.put(msg)

        await nats_client.subscribe(INCIDENT_DETECTED, handler, durable_name=unique("rt"))

        sent = build_message(source_agent="test", type="incident",
                             payload={"k": "v"}, incident_id=uuid4())
        await nats_client.publish(INCIDENT_DETECTED, sent)

        got = await asyncio.wait_for(received.get(), timeout=5)
        assert got.id == sent.id
        assert got.type == sent.type
        assert got.payload == sent.payload
        assert got.correlation_id == sent.correlation_id
        assert got.incident_id == sent.incident_id

    async def test_malformed_payload_is_terminated_and_skipped(self, nats_client, raw_js):
        received: asyncio.Queue = asyncio.Queue()

        async def handler(msg):
            await received.put(msg)

        await nats_client.subscribe(INCIDENT_DETECTED, handler, durable_name=unique("bad"))

        await raw_js.publish(INCIDENT_DETECTED, b"not json")
        good = build_message(source_agent="test", type="incident", payload={}, incident_id=uuid4())
        await nats_client.publish(INCIDENT_DETECTED, good)

        got = await asyncio.wait_for(received.get(), timeout=5)
        assert got.id == good.id          # the garbage never reached the handler
        assert received.empty()

    async def test_failed_handler_is_redelivered(self, nats_client):
        calls = []
        done = asyncio.Event()

        async def flaky(msg):
            calls.append(msg.id)
            if len(calls) == 1:
                raise RuntimeError("boom")     
            done.set()

        await nats_client.subscribe(INCIDENT_DETECTED, flaky, durable_name=unique("flaky"))
        await nats_client.publish(INCIDENT_DETECTED,
                                  build_message(source_agent="test", type="incident", payload={}, incident_id=uuid4()))

        await asyncio.wait_for(done.wait(), timeout=10)
        assert len(calls) == 2
        assert calls[0] == calls[1] 


# --------------------------------------------------------- B3: heartbeat
class _StubAgent(BaseAgent):
    agent_type = "stub"

    def subscriptions(self):
        return {}                    


@pytest_asyncio.fixture
async def stub_agent():
    agent = _StubAgent(
        settings=TEST_NATS_SETTINGS,
        nats_client=NatsClient(TEST_NATS_SETTINGS),
        logger=structlog.get_logger(),
        durable_name=unique("stub"),
        agent_instance_id=unique("stub-1"),
    )
    yield agent
    await agent.stop()


class TestAgentHeartbeat:

    async def test_start_writes_heartbeat_key(self, stub_agent, nats_client):
        await stub_agent.start()
        try:
            async def written():
                return await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, stub_agent.agent_instance_id)

            raw = await eventually(written, timeout=5)
            payload = json.loads(raw)
            assert payload["agent_instance_id"] == stub_agent.agent_instance_id
            assert payload["agent_type"] == stub_agent.agent_type
            assert payload["status"] == "healthy"
            assert "timestamp" in payload
        finally:
            await stub_agent.stop()

    async def test_bucket_ttl_matches_config(self, raw_js):
       
        kv = await raw_js.key_value(AGENT_HEARTBEAT_BUCKET)
        status = await kv.status()
        assert status.ttl == TEST_HEARTBEAT_TTL

    async def test_key_expires_after_agent_stops(self, stub_agent, nats_client):
        await stub_agent.start()
        key = stub_agent.agent_instance_id
        await eventually(lambda: nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, key), timeout=5)
        await stub_agent.stop()
        
        async def gone():
            return await nats_client.kv_get(AGENT_HEARTBEAT_BUCKET, key) is None
        await eventually(gone, timeout=10)