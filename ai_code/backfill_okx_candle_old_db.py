"""Отдельный async engine для backfill — без SQL echo (память + I/O)."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from settings import (
    settings,
)

_backfill_engine = create_async_engine(
    'postgresql+asyncpg'
    '://'
    f'{settings.POSTGRES_DB_USER_NAME}'
    ':'
    f'{settings.POSTGRES_DB_PASSWORD.get_secret_value()}'
    '@'
    f'{settings.POSTGRES_DB_HOST_NAME}'
    ':'
    f'{settings.POSTGRES_DB_PORT}'
    '/'
    f'{settings.POSTGRES_DB_NAME}',
    echo=False,
)

backfill_session_maker = async_sessionmaker(
    _backfill_engine,
    expire_on_commit=False,
)


def get_backfill_session_maker() -> async_sessionmaker[AsyncSession]:
    return backfill_session_maker


async def dispose_backfill_engine() -> None:
    await _backfill_engine.dispose()