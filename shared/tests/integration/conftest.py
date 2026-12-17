import asyncio
import os
import json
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

from sre_shared.db.models import Incident, RateLimitRecord, TimelineEvent, DetectionMode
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
