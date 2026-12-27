"""
Async SQLAlchemy engine and session factory.

Usage::

    from sre_shared.db.session import get_session

    async with get_session() as session:
        result = await session.execute(select(Incident))
        incidents = result.scalars().all()

Design notes
------------
- get_session()      -> auto-commits on clean exit, rolls back on exception.
                         Use this for normal write-path agent code.
- get_db_dependency()-> does NOT auto-commit. Intended for FastAPI route
                         handlers (dashboard/api) that want explicit control
                         over transaction boundaries within a single request.

"""


from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from sqlalchemy.ext.asyncio import ( 
    AsyncSession, 
    AsyncEngine, 
    async_sessionmaker, 
    create_async_engine, 
)

from sre_shared.config.settings import settings

SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

_engine: AsyncEngine | None = None

_session_factory: async_sessionmaker[AsyncSession] | None = None 

def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            settings.postgres_url,
            echo=settings.environment == "development",  # TODO: Set to False in production to disable SQL Logging
            future=True,
            pool_size=settings.postgres_pool_size,
            max_overflow=settings.postgres_max_overflow,
            pool_pre_ping=True,
        )
    return _engine

def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind= get_engine(),
            autoflush=False,
            class_=AsyncSession,
            autocommit=False,
            expire_on_commit=False,
        )
    return _session_factory

@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """
    Async context manager that yields a database session.

    Automatically commits on clean exit and rolls back on exception.

    Example::

        async with get_session() as session:
            session.add(incident)
            # commit happens automatically on exit
    """

    _session_factory = get_session_factory()
    async with _session_factory() as session:
        try:
            yield session
            await session.commit()
        except BaseException:
            await session.rollback()
            raise
        finally:
            await session.close()

async def get_db_dependency() -> AsyncGenerator[AsyncSession, None]:
    _session_factory = get_session_factory()

    async with _session_factory() as session:
        try:
            yield session
        finally:
            await session.close()

async def dispose_engine() -> None:
    """
    Dispose of the engine connection pool.

    Call during application shutdown to cleanly close all DB connections.
    """

    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None