from decimal import (
    Decimal,
)

import pytest
from sqlalchemy import (
    delete,
    func,
    select,
)
from sqlalchemy.ext.asyncio import (
    async_sessionmaker,
    AsyncSession,
)

from main.save_final_data_set_4.aggregation import (
    merge_trade,
)
from main.save_final_data_set_4.persist import (
    upsert_candle_rows,
)
from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
)
from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)
from main.save_final_data_set_5.aggregation import (
    merge_candle_row,
)
from main.save_final_data_set_5.calendar import (
    utc_day_start_ms,
)
from main.save_final_data_set_5.pipeline import (
    aggregate_source_candles_into_flushed,
)
from main.save_final_data_set_5.schemas import (
    OKXCandle10ms,
    OKXCandle1d,
)
from main.save_trades.schemas import (
    OKXTradeData2,
)
from test.conftest_save_final_data_set import (
    INTEGRATION_SYMBOL,
    INTEGRATION_TS_BASE_MS,
    SimpleTrade,
    make_candle_row,
)


@pytest.fixture
async def integration_trade_ids(
        integration_db: async_sessionmaker[AsyncSession],
) -> int:
    async with integration_db() as session:
        async with session.begin():
            max_id_result = await session.execute(
                select(
                    func.max(OKXTradeData2.trade_id),
                ).where(
                    OKXTradeData2.symbol_id == INTEGRATION_SYMBOL,
                ),
            )
            max_trade_id = max_id_result.scalar_one_or_none()
            if max_trade_id is None:
                trade_id_base = 1
            else:
                trade_id_base = int(max_trade_id) + 1

    yield trade_id_base

    async with integration_db() as session:
        async with session.begin():
            await session.execute(
                delete(OKXTradeData2).where(
                    OKXTradeData2.trade_id >= trade_id_base,
                    OKXTradeData2.trade_id <= trade_id_base + 3,
                    OKXTradeData2.symbol_id == INTEGRATION_SYMBOL,
                ),
            )
            await session.execute(
                delete(OKXCandle1ms).where(
                    OKXCandle1ms.ts_ms >= INTEGRATION_TS_BASE_MS,
                    OKXCandle1ms.ts_ms <= INTEGRATION_TS_BASE_MS + 10,
                    OKXCandle1ms.symbol_id == INTEGRATION_SYMBOL,
                ),
            )
            await session.execute(
                delete(OKXCandle10ms).where(
                    OKXCandle10ms.ts_ms >= INTEGRATION_TS_BASE_MS,
                    OKXCandle10ms.ts_ms <= INTEGRATION_TS_BASE_MS + 10,
                    OKXCandle10ms.symbol_id == INTEGRATION_SYMBOL,
                ),
            )
            await session.execute(
                delete(OKXCandle1d).where(
                    OKXCandle1d.ts_ms == INTEGRATION_TS_BASE_MS,
                    OKXCandle1d.symbol_id == INTEGRATION_SYMBOL,
                ),
            )
        await session.commit()


def _integration_trades(trade_id_base: int) -> list[SimpleTrade]:
    return [
        SimpleTrade(trade_id_base, INTEGRATION_TS_BASE_MS, Decimal('100'), Decimal('1'), True),
        SimpleTrade(trade_id_base + 1, INTEGRATION_TS_BASE_MS, Decimal('105'), Decimal('2'), False),
        SimpleTrade(trade_id_base + 2, INTEGRATION_TS_BASE_MS + 1, Decimal('110'), Decimal('1'), True),
        SimpleTrade(trade_id_base + 3, INTEGRATION_TS_BASE_MS + 10, Decimal('120'), Decimal('1'), False),
    ]


@pytest.mark.integration_db
@pytest.mark.asyncio
async def test_persist_1ms_candles_from_pipeline(
        integration_db: async_sessionmaker[AsyncSession],
        integration_trade_ids: int,
) -> None:
    trade_id_base = integration_trade_ids
    flushed = aggregate_trades_into_flushed_candles(
        _integration_trades(trade_id_base),
    )
    assert len(flushed) == 2

    async with integration_db() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                INTEGRATION_SYMBOL,
                flushed,
                None,
            )
        await session_write.commit()

    async with integration_db() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    OKXCandle1ms,
                ).where(
                    OKXCandle1ms.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle1ms.ts_ms == INTEGRATION_TS_BASE_MS,
                ),
            )
            candle = result.scalar_one_or_none()

    assert candle is not None
    assert candle.buy_trades_count == 1
    assert candle.sell_trades_count == 1
    assert candle.open_price == Decimal('100')
    assert candle.close_price == Decimal('105')
    assert candle.start_trade_id == trade_id_base


@pytest.mark.integration_db
@pytest.mark.asyncio
async def test_persist_overlap_batch_rewrites_existing_ms(
        integration_db: async_sessionmaker[AsyncSession],
        integration_trade_ids: int,
) -> None:
    """Второй overlap-батч должен UPDATE той же ts_ms, а не оставлять частичный INSERT."""
    trade_id_base = integration_trade_ids
    ts = INTEGRATION_TS_BASE_MS + 200

    partial_trades = [
        SimpleTrade(
            trade_id_base,
            ts,
            Decimal('100'),
            Decimal('1'),
            True,
        ),
    ]
    flushed_partial = aggregate_trades_into_flushed_candles(
        partial_trades,
        finalize_open_tail=True,
    )
    assert len(flushed_partial) == 1
    assert flushed_partial[0].buy_trades_count == 1

    full_trades = [
        SimpleTrade(
            trade_id_base,
            ts,
            Decimal('100'),
            Decimal('1'),
            True,
        ),
        SimpleTrade(
            trade_id_base + 1,
            ts,
            Decimal('101'),
            Decimal('1'),
            False,
        ),
        SimpleTrade(
            trade_id_base + 2,
            ts + 1,
            Decimal('102'),
            Decimal('1'),
            True,
        ),
    ]
    flushed_full = aggregate_trades_into_flushed_candles(full_trades)
    assert flushed_full[0].buy_trades_count == 1
    assert flushed_full[0].sell_trades_count == 1

    async with integration_db() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                INTEGRATION_SYMBOL,
                flushed_partial,
                None,
            )
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                INTEGRATION_SYMBOL,
                flushed_full,
                int(flushed_partial[0].ts_ms),
            )
        await session_write.commit()

    async with integration_db() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    OKXCandle1ms,
                ).where(
                    OKXCandle1ms.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle1ms.ts_ms == ts,
                ),
            )
            candle = result.scalar_one_or_none()

    assert candle is not None
    assert candle.buy_trades_count == 1
    assert candle.sell_trades_count == 1
    assert candle.start_trade_id == trade_id_base
    assert candle.end_trade_id == trade_id_base + 1

    async with integration_db() as session:
        async with session.begin():
            await session.execute(
                delete(OKXCandle1ms).where(
                    OKXCandle1ms.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle1ms.ts_ms >= ts,
                    OKXCandle1ms.ts_ms <= ts + 1,
                ),
            )
        await session.commit()


@pytest.mark.integration_db
@pytest.mark.asyncio
async def test_persist_10ms_cascade_from_1ms_rows(
        integration_db: async_sessionmaker[AsyncSession],
        integration_trade_ids: int,
) -> None:
    trade_id_base = integration_trade_ids
    trades = _integration_trades(trade_id_base)
    flushed_1ms = aggregate_trades_into_flushed_candles(
        trades,
    )
    last_trade = trades[-1]
    open_bucket = merge_trade(
        None,
        last_trade,
        last_trade.timestamp_ms,
    )
    all_1ms = flushed_1ms + [open_bucket]

    async with integration_db() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                INTEGRATION_SYMBOL,
                all_1ms,
                None,
            )
        await session_write.commit()

    async with integration_db() as session_read:
        async with session_read.begin():
            result = await session_read.execute(
                select(
                    OKXCandle1ms,
                ).where(
                    OKXCandle1ms.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle1ms.ts_ms >= INTEGRATION_TS_BASE_MS,
                    OKXCandle1ms.ts_ms <= INTEGRATION_TS_BASE_MS + 10,
                ).order_by(
                    OKXCandle1ms.ts_ms.asc(),
                ),
            )
            rows_1ms = result.scalars().all()

    flushed_10ms, _pending = aggregate_source_candles_into_flushed(
        rows_1ms,
        10,
        utc_calendar_day=False,
        finalize_pending=True,
    )

    async with integration_db() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle10ms,
                INTEGRATION_SYMBOL,
                flushed_10ms,
                None,
            )
        await session_write.commit()

    async with integration_db() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    OKXCandle10ms,
                ).where(
                    OKXCandle10ms.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle10ms.ts_ms == INTEGRATION_TS_BASE_MS,
                ),
            )
            candle = result.scalar_one_or_none()

    assert candle is not None
    assert candle.buy_trades_count == 2
    assert candle.sell_trades_count == 1


@pytest.mark.integration_db
@pytest.mark.asyncio
async def test_persist_1d_with_calendar_fields(
        integration_db: async_sessionmaker[AsyncSession],
        integration_trade_ids: int,
) -> None:
    trade_id_base = integration_trade_ids

    merged = merge_candle_row(
        None,
        make_candle_row(
            INTEGRATION_TS_BASE_MS,
            open_price=Decimal('100'),
            close_price=Decimal('110'),
            trade_id=trade_id_base,
        ),
        utc_day_start_ms(INTEGRATION_TS_BASE_MS),
    )
    merged = merge_candle_row(
        merged,
        make_candle_row(
            INTEGRATION_TS_BASE_MS + 10,
            open_price=Decimal('120'),
            close_price=Decimal('120'),
            trade_id=trade_id_base + 3,
            is_buy=False,
        ),
        utc_day_start_ms(INTEGRATION_TS_BASE_MS),
    )

    async with integration_db() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1d,
                INTEGRATION_SYMBOL,
                [merged],
                None,
            )
        await session_write.commit()

    async with integration_db() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    OKXCandle1d,
                ).where(
                    OKXCandle1d.symbol_id == INTEGRATION_SYMBOL,
                    OKXCandle1d.ts_ms == INTEGRATION_TS_BASE_MS,
                ),
            )
            candle = result.scalar_one_or_none()

    assert candle is not None
    assert candle.weekday == 0
    assert candle.day_of_month == 0
    assert candle.month == 0
    assert candle.year == 2024