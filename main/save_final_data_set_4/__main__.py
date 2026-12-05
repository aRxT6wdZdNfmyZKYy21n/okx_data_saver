import asyncio
import logging
import traceback
import typing

from sqlalchemy import (
    and_,
    select,
)

try:
    import uvloop
except ImportError:
    uvloop = asyncio

import main.save_trades.schemas
from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.globals import (
    g_globals,
)
from main.save_final_data_set_4.persist import (
    upsert_candle_rows,
)
from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
    merge_trades_into_pending,
    process_old_era_trade_batch,
)
from main.save_final_data_set_4.progress import (
    clear_old_era_aggregation_state,
    ensure_old_era_max_trade_id_cached,
    last_candle_for_era,
    max_old_trade_id,
    max_trade_id_map_for_pending,
    old_era_has_pending_trades,
    old_era_batch_reached_eof,
    old_era_pending_buckets,
    should_finalize_open_tail_old_era,
)
from main.save_final_data_set_4.schemas import (
    Base,
    OKXCandle1ms,
)

logger = logging.getLogger(
    __name__,
)

_SYMBOL_IDS = [
    SymbolId.BTC_USDT,
    SymbolId.ETH_USDT,
]

_FETCH_TRADES_LIMIT = 100_000


async def init_db_models() -> None:
    postgres_db_engine = g_globals.get_postgres_db_engine()
    async with postgres_db_engine.begin() as connection:
        await connection.run_sync(
            Base.metadata.create_all,
        )


async def save_candles_1ms_from_trades(
        symbol_id: SymbolId,
        source_schema: typing.Type[main.save_trades.schemas.OKXTradeDataOld]
        | typing.Type[main.save_trades.schemas.OKXTradeData2],
        old_max_trade_id: int,
        *,
        old_era: bool,
) -> None:
    era_label = 'old' if old_era else '_2'
    logger.info(
        f'Saving 1 ms candles for symbol {symbol_id.name}'
        f' from {source_schema.__tablename__} ({era_label} era)',
    )

    postgres_db_session_maker = g_globals.get_postgres_db_session_maker()

    async with (
        postgres_db_session_maker() as session_read,
        postgres_db_session_maker() as session_write,
    ):
        async with session_read.begin():
            last_candle = await last_candle_for_era(
                session_read,
                symbol_id,
                old_max_trade_id,
                old_era=old_era,
            )

        last_saved_ts_ms: int | None
        trade_id_from: int | None
        if last_candle is not None:
            last_saved_ts_ms = last_candle.ts_ms
            trade_id_from = last_candle.start_trade_id
        else:
            last_saved_ts_ms = None
            trade_id_from = None

        async with session_read.begin():
            where_parts = [
                source_schema.symbol_id == symbol_id,
            ]
            if trade_id_from is not None:
                where_parts.append(
                    source_schema.trade_id >= trade_id_from,
                )
            if old_era:
                where_parts.append(
                    source_schema.trade_id <= old_max_trade_id,
                )

            result_trades = await session_read.execute(
                select(
                    source_schema,
                ).where(
                    and_(
                        *where_parts,
                    ),
                ).order_by(
                    source_schema.symbol_id.asc(),
                    source_schema.trade_id.asc(),
                ).limit(
                    _FETCH_TRADES_LIMIT,
                ),
            )
            trades = result_trades.scalars().all()

        trades_count = len(trades)
        logger.info(f'Fetched {trades_count} trades')
        if not trades_count:
            return

        for trade_idx, trade in enumerate(trades):
            if trade_idx % 10_000 == 0:
                logger.info(f'Processed {trade_idx} trades')

        if old_era:
            pending_ms_buckets = old_era_pending_buckets(symbol_id)
            eof = old_era_batch_reached_eof(
                trades,
                old_max_trade_id,
                _FETCH_TRADES_LIMIT,
            )
            finalize_all = (
                should_finalize_open_tail_old_era(
                    trades,
                    old_max_trade_id,
                )
                or eof
            )
            touched_ts = merge_trades_into_pending(
                trades,
                pending_ms_buckets,
            )
            async with session_read.begin():
                await ensure_old_era_max_trade_id_cached(
                    session_read,
                    symbol_id,
                    touched_ts,
                    trade_id_cap=old_max_trade_id,
                )
            max_trade_id_for_ts = max_trade_id_map_for_pending(
                symbol_id,
                set(pending_ms_buckets),
            )
            flushed = process_old_era_trade_batch(
                [],
                pending_ms_buckets,
                max_trade_id_for_ts,
                finalize_all=finalize_all,
            )
            if finalize_all and not pending_ms_buckets:
                clear_old_era_aggregation_state(symbol_id)
        else:
            flushed = aggregate_trades_into_flushed_candles(
                trades,
                finalize_open_tail=True,
            )

        if not flushed:
            return

        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                symbol_id,
                flushed,
                last_saved_ts_ms,
            )
        await session_write.commit()

    logger.info('1 ms candles saved')


async def start_save_loop() -> None:
    postgres_db_session_maker = g_globals.get_postgres_db_session_maker()

    while True:
        for symbol_id in _SYMBOL_IDS:
            async with postgres_db_session_maker() as session_read:
                async with session_read.begin():
                    old_max = await max_old_trade_id(
                        session_read,
                        symbol_id,
                    )

            if old_max is None:
                logger.warning(
                    f'{symbol_id.name}: no okx_trade_data_old rows, using _2 only',
                )
                try:
                    await save_candles_1ms_from_trades(
                        symbol_id,
                        main.save_trades.schemas.OKXTradeData2,
                        old_max_trade_id=0,
                        old_era=False,
                    )
                except Exception as exception:
                    logger.error(
                        'Handled exception saving 1 ms candles (_2)'
                        f' for {symbol_id.name}'
                        f': {"".join(traceback.format_exception(exception))}',
                    )
                await asyncio.sleep(1.0)
                continue

            async with postgres_db_session_maker() as session_read:
                async with session_read.begin():
                    old_pending = await old_era_has_pending_trades(
                        session_read,
                        symbol_id,
                        old_max,
                    )

            if old_pending:
                try:
                    await save_candles_1ms_from_trades(
                        symbol_id,
                        main.save_trades.schemas.OKXTradeDataOld,
                        old_max_trade_id=old_max,
                        old_era=True,
                    )
                except Exception as exception:
                    logger.error(
                        'Handled exception saving 1 ms candles (old)'
                        f' for {symbol_id.name}'
                        f': {"".join(traceback.format_exception(exception))}',
                    )
            else:
                try:
                    await save_candles_1ms_from_trades(
                        symbol_id,
                        main.save_trades.schemas.OKXTradeData2,
                        old_max_trade_id=old_max,
                        old_era=False,
                    )
                except Exception as exception:
                    logger.error(
                        'Handled exception saving 1 ms candles (_2)'
                        f' for {symbol_id.name}'
                        f': {"".join(traceback.format_exception(exception))}',
                    )

            await asyncio.sleep(1.0)


async def main_() -> None:
    logging.basicConfig(
        encoding='utf-8',
        format='[%(levelname)s][%(asctime)s][%(name)s]: %(message)s',
        level=logging.DEBUG,
    )
    await init_db_models()
    await start_save_loop()


if __name__ == '__main__':
    uvloop.run(
        main_(),
    )