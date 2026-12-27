import asyncio
import os
import socket
import uuid
import nats
import subprocess
import sys
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool
from types import SimpleNamespace

from sre_shared.db.models import Incident, DetectionMode
from sre_shared.config.settings import Settings
from sre_shared.messaging.nats_client import NatsClient
from sre_shared.messaging.streams import STREAM_CONFIGS

TEST_NATS_URL = "nats://localhost:4223"
TEST_HEARTBEAT_TTL = 3
TEST_DB_NAME = "sre_agent_test"
SHARED_DIR = Path(__file__).resolve().parents[2]
ROOT_DIR = Path(__file__).resolve().parents[3]
TEST_SETTINGS = Settings(postgres_db=TEST_DB_NAME)

assert TEST_DB_NAME.endswith("_test"), "test DB name must edn with '_test'"
assert TEST_DB_NAME != Settings().postgres_db, "test DB must differe from the configured DB"

TEST_ENV = {
    k.upper(): str(v)
    for k, v in TEST_SETTINGS.model_dump(exclude={"postgres_url"}).items()
    if k.startswith("postgres_") and v is not None
}

TEST_NATS_SETTINGS = Settings(
    nats_url=TEST_NATS_URL,
    agent_heartbeat_interval_seconds=1,
    agent_heartbeat_timeout_seconds=TEST_HEARTBEAT_TTL
)

assert TEST_NATS_URL != Settings().nats_url

# ============================================================================================ #
# Nats
# ============================================================================================ #

@pytest.fixture(scope="session")
def nats_ready():
    try:
        with socket.create_connection(("localhost", 4223), timeout=1.0):
            pass
    except OSError:
        pytest.fail("NATS TEST container is not running localhost: 4223")

    env = {**os.environ, "NATS_URL": TEST_NATS_URL, "AGENT_HEARTBEAT_TIMEOUT_SECONDS": str(TEST_HEARTBEAT_TTL)}

    subprocess.run(
        [sys.executable, os.path.join(ROOT_DIR, "scripts/init_nats.py")],
        env=env,
        cwd=SHARED_DIR,
        check=True
    )

@pytest_asyncio.fixture
async def raw_js(nats_ready):
    nc = await nats.connect(TEST_NATS_URL)
    js = nc.jetstream()
    for cfg in STREAM_CONFIGS:
        assert cfg.name is not None
        await js.purge_stream(cfg.name)
    yield js
    await nc.close()

@pytest_asyncio.fixture
async def nats_client(raw_js):
    client = NatsClient(TEST_NATS_SETTINGS)
    await client.connect()
    yield client
    await client.close()

def unique(prefix:str)-> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"

async def eventually(check, timeout=10.0, interval=0.2):
    """
    Poll an async callable until it returns a truthy value ( given, not a blank).
    """

    deadline  = asyncio.get_running_loop().time() + timeout
    while True:
        result = await check()
        if result:
            return result
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(interval)

# ============================================================================================ #
# DB
# ============================================================================================ #

async def _prepare_test_db() -> None:

    conn = await asyncpg.connect(
        database="postgres",
        host=TEST_SETTINGS.postgres_host,
        port=TEST_SETTINGS.postgres_port,
        user=TEST_SETTINGS.postgres_user,
        password=TEST_SETTINGS.postgres_password
    )
    try:
        exists = await conn.fetchval(
            "SELECT 1 from pg_database WHERE datname = $1",TEST_DB_NAME 
        )

        if not exists:
            await conn.execute(
                f'CREATE DATABASE "{TEST_DB_NAME}";'
            )
    finally:
        await conn.close()

    conn = await asyncpg.connect(
        database=TEST_DB_NAME,
        host=TEST_SETTINGS.postgres_host,
        port=TEST_SETTINGS.postgres_port,
        user=TEST_SETTINGS.postgres_user,
        password=TEST_SETTINGS.postgres_password
    )

    try:
        await conn.execute("DROP SCHEMA public CASCADE")
        await conn.execute("CREATE SCHEMA public")
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def migrated_db():
    
    asyncio.run(_prepare_test_db())

    env = {**os.environ, **TEST_ENV}

    subprocess.run(
        [sys.executable, "-m", "alembic", "-c", str(SHARED_DIR / "alembic.ini"), "upgrade", "head"],
        env=env, cwd=SHARED_DIR, check=True
    )
    yield

    



@pytest_asyncio.fixture
async def db_session(migrated_db):
    engine = create_async_engine(TEST_SETTINGS.postgres_url, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            outer = await conn.begin()

            session = AsyncSession(bind=conn, join_transaction_mode="create_savepoint", expire_on_commit=False)

            try:
                yield session
            finally:
                await session.close()
                await outer.rollback()
    finally:
        await engine.dispose()

@pytest_asyncio.fixture
async def incident(db_session):
    inc = Incident(detection_mode=DetectionMode.FULL)

    db_session.add(inc)
    await db_session.flush()
    return inc

"""
Shared fakes for the unit tests.

If shared/tests/unit/conftest.py already exists, merge this content into it.
Fixtures here: fake_nats, logger, agent_settings, eventually.
"""


class RecordingLogger:
    """Minimal structlog stand-in. Records (level, event, kwargs); bind() shares the record."""

    def __init__(self, events=None, bound=None):
        self.events = events if events is not None else []
        self.bound = bound or {}

    def bind(self, **kwargs):
        return RecordingLogger(self.events, {**self.bound, **kwargs})

    def _record(self, level, event, **kwargs):
        self.events.append((level, event, kwargs))

    def info(self, event, **kwargs):
        self._record("info", event, **kwargs)

    def warning(self, event, **kwargs):
        self._record("warning", event, **kwargs)

    def error(self, event, **kwargs):
        self._record("error", event, **kwargs)

    def exception(self, event, **kwargs):
        self._record("error", event, **kwargs)

    def has(self, event):
        return any(e[1] == event for e in self.events)

    def level_of(self, event):
        return next((e[0] for e in self.events if e[1] == event), None)


class FakeNatsClient:
    """
    Stands in for NatsClient. Records what BaseAgent asked it to do.

    calls         ordered list of lifecycle calls ("connect", "subscribe:<subject>", ...)
    subscriptions subject -> (durable_name, handler)
    published     list of (subject, AgentMessage) that were accepted
    kv            (bucket, key) -> bytes
    raise_on      {"connect" | "subscribe:<subject>" | "publish" | "kv_put" |
                   "kv_delete" | "close": Exception} makes that call raise
    """

    def __init__(self):
        self.calls: list[str] = []
        self.subscriptions: dict[str, tuple] = {}
        self.published: list[tuple] = []
        self.kv: dict[tuple, bytes] = {}
        self.raise_on: dict[str, Exception] = {}
        self.connection_lost_cb = None
        self.closed = False
        self.publish_count = 0
        self.kv_put_count = 0

    def _maybe_raise(self, name):
        exc = self.raise_on.get(name)
        if exc is not None:
            raise exc

    def set_connection_lost_callback(self, cb):
        self.calls.append("set_connection_lost_callback")
        self.connection_lost_cb = cb

    async def connect(self):
        self.calls.append("connect")
        self._maybe_raise("connect")

    async def subscribe(self, subject, handler, *, durable_name=None, **kwargs):
        self.calls.append(f"subscribe:{subject}")
        self._maybe_raise(f"subscribe:{subject}")
        self.subscriptions[subject] = (durable_name, handler)

    async def publish(self, subject, message):
        self.publish_count += 1
        self._maybe_raise("publish")
        self.published.append((subject, message))

    async def kv_put(self, bucket, key, value):
        self.kv_put_count += 1
        self._maybe_raise("kv_put")
        self.kv[(bucket, key)] = value

    async def kv_delete(self, bucket, key):
        self.calls.append("kv_delete")
        self._maybe_raise("kv_delete")
        self.kv.pop((bucket, key), None)

    async def close(self):
        self.calls.append("close")
        self.closed = True
        self._maybe_raise("close")

    def simulate_connection_lost(self):
        if self.connection_lost_cb is not None:
            self.connection_lost_cb()


@pytest.fixture
def fake_nats():
    return FakeNatsClient()


@pytest.fixture
def logger():
    return RecordingLogger()


@pytest.fixture
def agent_settings():
    """Settings values BaseAgent and the runner read. Short heartbeat for fast tests."""
    return SimpleNamespace(
        nats_url="nats://test:4222",
        nats_drain_timeout_seconds=0.1,
        agent_shutdown_margin_seconds=0.1,
        agent_heartbeat_interval_seconds=0.02,
    )