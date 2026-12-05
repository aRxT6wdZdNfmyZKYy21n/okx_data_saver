"""Async engine для ds5 (без SQL echo)."""

from __future__ import annotations

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from settings import (
    settings,
)

_ds5_engine = create_async_engine(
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

ds5_session_maker = async_sessionmaker(
    _ds5_engine,
    expire_on_commit=False,
)


def get_ds5_session_maker() -> async_sessionmaker[AsyncSession]:
    return ds5_session_maker


async def dispose_ds5_engine() -> None:
    await _ds5_engine.dispose()