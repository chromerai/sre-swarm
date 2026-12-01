import asyncio
import os
import subprocess
import sys
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from sre_shared.db.models import Incident, RateLimitRecord, TimelineEvent, DetectionMode
from sre_shared.config.settings import Settings

TEST_DB_NAME = "sre_agent_test"
SHARED_DIR = Path(__file__).resolve().parents[2]
TEST_SETTINGS = Settings(postgres_db=TEST_DB_NAME)

assert TEST_DB_NAME.endswith("_test"), "test DB name must edn with '_test'"
assert TEST_DB_NAME != Settings().postgres_db, "test DB must differe from the configured DB"

TEST_ENV = {
    k.upper(): str(v)
    for k, v in TEST_SETTINGS.model_dump(exclude={"postgres_url"}).items()
    if k.startswith("postgres_") and v is not None
}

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
                text(f"CREATE DATABASE '{TEST_DB_NAME}';")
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
