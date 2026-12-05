#!/usr/bin/env python3
"""
Пересобирает okx_candle_1ms для old-эпохи по окну trade_id (без полного truncate).

Удаляет свечи, чей ts_ms попадает в [min_ts, max_ts] сделок окна, затем заново
агрегирует все old-сделки с timestamp_ms в этом интервале (полные ms-bucket’ы).

Запуск (окно из verify/drill, BTC ~929 missing):
  python3 -m ai_code.repair_okx_candle_old_trade_range BTC_USDT \\
    --from-trade-id 358484775 --to-trade-id 358984774 --yes
  python3 -m ai_code.drill_okx_old_gap_trade_range BTC_USDT \\
    --from-trade-id 358484775 --to-trade-id 358984774
"""

import argparse
import asyncio
import logging
import sys
import traceback

from sqlalchemy import (
    and_,
    delete,
    func,
    select,
)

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
    merge_trades_into_pending,
    process_old_era_trade_batch,
)
from main.save_final_data_set_4.progress import (
    ensure_old_era_max_trade_id_cached,
    max_old_trade_id,
    max_trade_id_map_for_pending,
    old_era_batch_reached_eof,
    resume_trade_id_after_batch,
    should_finalize_open_tail_old_era,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)
from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)
from main.save_trades.schemas import (
    OKXTradeDataOld,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

_FETCH_TRADES_LIMIT = 100_000


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Rebuild okx_candle_1ms for old era in a trade_id window',
    )
    parser.add_argument('symbol_id', type=str)
    parser.add_argument('--from-trade-id', type=int, required=True)
    parser.add_argument('--to-trade-id', type=int, required=True)
    parser.add_argument(
        '--yes',
        action='store_true',
        help='Perform DELETE and upsert (otherwise dry-run stats only)',
    )
    return parser.parse_args()


async def _ts_bounds_for_trade_window(
        session,
        symbol_id: SymbolId,
        lo: int,
        hi: int,
) -> tuple[int, int, int]:
    result = await session.execute(
        select(
            func.count(),
            func.min(OKXTradeDataOld.timestamp_ms),
            func.max(OKXTradeDataOld.timestamp_ms),
        ).where(
            and_(
                OKXTradeDataOld.symbol_id == symbol_id,
                OKXTradeDataOld.trade_id >= lo,
                OKXTradeDataOld.trade_id <= hi,
            ),
        ),
    )
    row = result.one()
    trade_n = int(row[0])
    if trade_n == 0:
        raise RuntimeError(
            f'No trades in okx_trade_data_old for {symbol_id.name}'
            f' trade_id {lo}..{hi}',
        )
    min_ts = int(row[1])
    max_ts = int(row[2])
    return trade_n, min_ts, max_ts


async def _delete_candles_in_ts_window(
        session,
        symbol_id: SymbolId,
        old_max: int,
        min_ts: int,
        max_ts: int,
) -> int:
    result = await session.execute(
        delete(
            OKXCandle1ms,
        ).where(
            and_(
                OKXCandle1ms.symbol_id == symbol_id,
                OKXCandle1ms.ts_ms >= min_ts,
                OKXCandle1ms.ts_ms <= max_ts,
                OKXCandle1ms.end_trade_id <= old_max,
            ),
        ),
    )
    return int(result.rowcount)


async def _reaggregate_ts_window(
        symbol_id: SymbolId,
        old_max: int,
        min_ts: int,
        max_ts: int,
) -> int:
    postgres_db_session_maker = g_globals.get_postgres_db_session_maker()
    batches = 0
    resume_trade_id: int | None = None
    last_ts_ms: int | None = None
    previous_batch_signature: tuple[int | None, int, int] | None = None
    pending_ms_buckets: dict[int, CandleAccumulator] = {}

    async with postgres_db_session_maker() as session_read:
        async with session_read.begin():
            bounds = await session_read.execute(
                select(
                    func.min(OKXTradeDataOld.trade_id),
                ).where(
                    and_(
                        OKXTradeDataOld.symbol_id == symbol_id,
                        OKXTradeDataOld.trade_id <= old_max,
                        OKXTradeDataOld.timestamp_ms >= min_ts,
                        OKXTradeDataOld.timestamp_ms <= max_ts,
                    ),
                ),
            )
            first_trade_id = bounds.scalar_one()
            if first_trade_id is not None:
                resume_trade_id = int(first_trade_id)

    while True:
        async with postgres_db_session_maker() as session_read:
            async with session_read.begin():
                where_expression = and_(
                    OKXTradeDataOld.symbol_id == symbol_id,
                    OKXTradeDataOld.trade_id <= old_max,
                    OKXTradeDataOld.timestamp_ms >= min_ts,
                    OKXTradeDataOld.timestamp_ms <= max_ts,
                )
                if resume_trade_id is not None:
                    where_expression = and_(
                        where_expression,
                        OKXTradeDataOld.trade_id >= resume_trade_id,
                    )

                result_trades = await session_read.execute(
                    select(
                        OKXTradeDataOld,
                    ).where(
                        where_expression,
                    ).order_by(
                        OKXTradeDataOld.trade_id.asc(),
                    ).limit(
                        _FETCH_TRADES_LIMIT,
                    ),
                )
                trades = result_trades.scalars().all()

        if not trades:
            break

        batch_signature = (
            resume_trade_id,
            int(trades[0].trade_id),
            int(trades[-1].trade_id),
        )
        if batch_signature == previous_batch_signature:
            raise RuntimeError(
                f'{symbol_id.name}: repair stuck at'
                f' trade_id {trades[0].trade_id}..{trades[-1].trade_id}',
            )
        previous_batch_signature = batch_signature
        batches += 1

        eof = old_era_batch_reached_eof(
            trades,
            old_max,
            _FETCH_TRADES_LIMIT,
        )
        finalize_all = (
            should_finalize_open_tail_old_era(
                trades,
                old_max,
            )
            or eof
        )

        touched_ts = merge_trades_into_pending(trades, pending_ms_buckets)
        async with postgres_db_session_maker() as session_read:
            async with session_read.begin():
                await ensure_old_era_max_trade_id_cached(
                    session_read,
                    symbol_id,
                    touched_ts,
                    trade_id_cap=old_max,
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
        if not flushed and not pending_ms_buckets and not finalize_all:
            raise RuntimeError(
                f'{symbol_id.name}: no pending ms after batch'
                f' trade_id {trades[0].trade_id}..{trades[-1].trade_id}',
            )
        if not flushed and finalize_all and pending_ms_buckets:
            raise RuntimeError(
                f'{symbol_id.name}: pending ms buckets after finalize'
                f' at {trades[0].trade_id}..{trades[-1].trade_id}',
            )
        if not flushed:
            logger.info(
                f'{symbol_id.name}: repair batch {batches}'
                f', trades {trades[0].trade_id}..{trades[-1].trade_id}'
                f', no flush yet (pending_ms={len(pending_ms_buckets)})'
                f', eof={eof}',
            )
            resume_trade_id = resume_trade_id_after_batch(
                trades,
                flushed,
                pending_ms_buckets=pending_ms_buckets,
            )
            if eof:
                break
            if resume_trade_id > old_max:
                break
            continue

        logger.info(
            f'{symbol_id.name}: repair batch {batches}'
            f', trades {trades[0].trade_id}..{trades[-1].trade_id}'
            f', flush rows {len(flushed)}'
            f', eof={eof}',
        )

        async with postgres_db_session_maker() as session_write:
            async with session_write.begin():
                await upsert_candle_rows(
                    session_write,
                    OKXCandle1ms,
                    symbol_id,
                    flushed,
                    last_ts_ms,
                )
            await session_write.commit()

        last_ts_ms = int(flushed[-1].ts_ms)
        resume_trade_id = resume_trade_id_after_batch(
            trades,
            flushed,
            pending_ms_buckets=pending_ms_buckets,
        )

        if eof:
            break
        if resume_trade_id > old_max:
            break

    return batches


async def _async_main(args: argparse.Namespace) -> None:
    try:
        symbol_id = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        sys.exit(1)

    lo = args.from_trade_id
    hi = args.to_trade_id
    if lo > hi:
        logger.error(f'from-trade-id {lo} > to-trade-id {hi}')
        sys.exit(1)

    postgres_db_session_maker = g_globals.get_postgres_db_session_maker()
    async with postgres_db_session_maker() as session:
        async with session.begin():
            old_max = await max_old_trade_id(session, symbol_id)
            if old_max is None:
                raise RuntimeError(
                    f'No rows in okx_trade_data_old for {symbol_id.name}',
                )
            trade_n, min_ts, max_ts = await _ts_bounds_for_trade_window(
                session,
                symbol_id,
                lo,
                hi,
            )

    logger.info(
        f'{symbol_id.name}: trade_id window {lo:,}..{hi:,}'
        f' ({trade_n:,} trades)'
        f', ts_ms {min_ts}..{max_ts}',
    )

    if not args.yes:
        logger.info('Dry-run only (pass --yes to DELETE and re-aggregate)')
        return

    async with postgres_db_session_maker() as session:
        async with session.begin():
            deleted = await _delete_candles_in_ts_window(
                session,
                symbol_id,
                old_max,
                min_ts,
                max_ts,
            )
        await session.commit()
    logger.info(f'{symbol_id.name}: deleted {deleted} candle rows in ts window')

    batches = await _reaggregate_ts_window(
        symbol_id,
        old_max,
        min_ts,
        max_ts,
    )
    logger.info(f'{symbol_id.name}: repair done ({batches} batches)')


def main() -> None:
    args = _parse_args()
    asyncio.run(_async_main(args))
    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)