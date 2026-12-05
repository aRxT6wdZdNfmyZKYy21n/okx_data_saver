#!/usr/bin/env python3
"""
Пересборка okx_candle_1ms для old-эпохи по точному ts_ms (все сделки в ms-bucket).

Для interleaved ts_ms нельзя repair по trade_id min..max — охватывает сотни M строк.

Запуск:
  python3 -m ai_code.repair_okx_candle_old_ts_ms ETH_USDT --ts-ms 1692308708701 --yes
  python3 -m ai_code.repair_okx_candle_old_ts_ms ETH_USDT \\
    --ts-ms 1692308708701 --ts-ms 1692308594770 --yes
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import traceback

from sqlalchemy import (
    and_,
    delete,
    select,
)

from ai_code.backfill_okx_candle_old_db import (
    dispose_backfill_engine,
    get_backfill_session_maker,
)
from enumerations import (
    SymbolId,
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


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--ts-ms',
        type=int,
        action='append',
        required=True,
        help='Можно указать несколько раз',
    )
    parser.add_argument('--yes', action='store_true')
    return parser.parse_args()


async def _trade_count_at_ts(
        session,
        symbol_id: SymbolId,
        ts_ms: int,
        old_max: int,
) -> int:
    result = await session.execute(
        select(
            OKXTradeDataOld,
        ).where(
            and_(
                OKXTradeDataOld.symbol_id == symbol_id,
                OKXTradeDataOld.timestamp_ms == ts_ms,
                OKXTradeDataOld.trade_id <= old_max,
            ),
        ).order_by(
            OKXTradeDataOld.trade_id.asc(),
        ),
    )
    return result.scalars().all()


async def _repair_one_ts_ms(
        symbol_id: SymbolId,
        ts_ms: int,
        old_max: int,
) -> None:
    session_maker = get_backfill_session_maker()
    async with session_maker() as session_read:
        async with session_read.begin():
            trades = await _trade_count_at_ts(
                session_read,
                symbol_id,
                ts_ms,
                old_max,
            )

    if not trades:
        raise RuntimeError(
            f'{symbol_id.name}: no trades at ts_ms={ts_ms}',
        )

    async with session_maker() as session_write:
        async with session_write.begin():
            result = await session_write.execute(
                delete(
                    OKXCandle1ms,
                ).where(
                    and_(
                        OKXCandle1ms.symbol_id == symbol_id,
                        OKXCandle1ms.ts_ms == ts_ms,
                        OKXCandle1ms.end_trade_id <= old_max,
                    ),
                ),
            )
            deleted = int(result.rowcount)
        await session_write.commit()

    pending: dict[int, CandleAccumulator] = {}
    touched_ts = merge_trades_into_pending(trades, pending)
    async with session_maker() as session_read:
        async with session_read.begin():
            await ensure_old_era_max_trade_id_cached(
                session_read,
                symbol_id,
                touched_ts,
                trade_id_cap=old_max,
            )
    max_for_ts = max_trade_id_map_for_pending(
        symbol_id,
        set(pending),
    )
    flushed = process_old_era_trade_batch(
        [],
        pending,
        max_for_ts,
        finalize_all=True,
    )
    if not flushed:
        raise RuntimeError(
            f'{symbol_id.name}: no flush at ts_ms={ts_ms}'
            f' ({len(trades)} trades)',
        )

    async with session_maker() as session_write:
        async with session_write.begin():
            await upsert_candle_rows(
                session_write,
                OKXCandle1ms,
                symbol_id,
                flushed,
                None,
            )
        await session_write.commit()

    acc = flushed[-1]
    trade_n = len(trades)
    count_n = acc.buy_trades_count + acc.sell_trades_count
    logger.info(
        f'{symbol_id.name}: ts_ms={ts_ms} deleted={deleted}'
        f', trades={trade_n}'
        f', candle counts={count_n}'
        f', trade_id {acc.start_trade_id}..{acc.end_trade_id}',
    )
    if count_n != trade_n:
        logger.warning(
            f'{symbol_id.name}: count mismatch after repair'
            f' ts_ms={ts_ms} trades={trade_n} counts={count_n}',
        )


async def _async_main(args: argparse.Namespace) -> None:
    try:
        symbol_id = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        sys.exit(1)

    session_maker = get_backfill_session_maker()
    async with session_maker() as session:
        async with session.begin():
            old_max = await max_old_trade_id(session, symbol_id)
    if old_max is None:
        raise RuntimeError(f'No old trades for {symbol_id.name}')
    old_max = int(old_max)

    if not args.yes:
        for ts_ms in args.ts_ms:
            async with session_maker() as session:
                async with session.begin():
                    trades = await _trade_count_at_ts(
                        session,
                        symbol_id,
                        ts_ms,
                        old_max,
                    )
            logger.info(
                f'dry-run ts_ms={ts_ms}: {len(trades)} trades',
            )
        return

    try:
        for ts_ms in args.ts_ms:
            await _repair_one_ts_ms(symbol_id, ts_ms, old_max)
    finally:
        await dispose_backfill_engine()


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