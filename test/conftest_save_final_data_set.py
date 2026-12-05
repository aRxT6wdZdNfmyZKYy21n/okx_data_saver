from dataclasses import (
    dataclass,
)
from decimal import (
    Decimal,
)

import pytest
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import (
    NullPool,
)

from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.schemas import (
    Base as Base4,
)
from main.save_final_data_set_5.schemas import (
    Base as Base5,
)
from settings import (
    settings,
)


@dataclass
class SimpleTrade:
    trade_id: int
    timestamp_ms: int
    price: Decimal
    quantity: Decimal
    is_buy: bool


@dataclass
class SimpleCandleRow:
    ts_ms: int
    buy_quantity: Decimal
    buy_trades_count: int
    buy_volume: Decimal
    sell_quantity: Decimal
    sell_trades_count: int
    sell_volume: Decimal
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    start_trade_id: int
    end_trade_id: int


def make_candle_row(
        ts_ms: int,
        *,
        open_price: Decimal,
        close_price: Decimal,
        trade_id: int,
        is_buy: bool = True,
        quantity: Decimal = Decimal('1'),
) -> SimpleCandleRow:
    volume = open_price * quantity
    if is_buy:
        return SimpleCandleRow(
            ts_ms=ts_ms,
            buy_quantity=quantity,
            buy_trades_count=1,
            buy_volume=volume,
            sell_quantity=Decimal(0),
            sell_trades_count=0,
            sell_volume=Decimal(0),
            open_price=open_price,
            high_price=open_price,
            low_price=open_price,
            close_price=close_price,
            start_trade_id=trade_id,
            end_trade_id=trade_id,
        )
    return SimpleCandleRow(
        ts_ms=ts_ms,
        buy_quantity=Decimal(0),
        buy_trades_count=0,
        buy_volume=Decimal(0),
        sell_quantity=quantity,
        sell_trades_count=1,
        sell_volume=volume,
        open_price=open_price,
        high_price=open_price,
        low_price=open_price,
        close_price=close_price,
        start_trade_id=trade_id,
        end_trade_id=trade_id,
    )


INTEGRATION_TS_BASE_MS = 1_704_067_200_000
INTEGRATION_SYMBOL = SymbolId.BTC_USDT

_tables_created = False


def _postgres_uri() -> str:
    return (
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
        f'{settings.POSTGRES_DB_NAME}'
    )


@pytest.fixture
async def integration_db(
) -> async_sessionmaker[AsyncSession]:
    global _tables_created

    engine = create_async_engine(
        _postgres_uri(),
        echo=False,
        poolclass=NullPool,
    )

    session_maker = async_sessionmaker(
        engine,
        expire_on_commit=False,
    )

    if not _tables_created:
        async with engine.begin() as connection:
            await connection.run_sync(
                Base4.metadata.create_all,
            )
            await connection.run_sync(
                Base5.metadata.create_all,
            )
        _tables_created = True

    yield session_maker

    await engine.dispose()


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        'markers',
        'integration_db: tests that require PostgreSQL from .env',
    )