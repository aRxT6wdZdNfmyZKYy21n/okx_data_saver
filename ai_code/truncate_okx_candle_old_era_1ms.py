#!/usr/bin/env python3
"""
Удаляет old-эпоху из okx_candle_1ms (end_trade_id <= MAX(okx_trade_data_old.trade_id)).

Эпоха _2 в 1ms не трогается.

Запуск:
  python3 -m ai_code.truncate_okx_candle_old_era_1ms --yes
  python3 -m ai_code.truncate_okx_candle_old_era_1ms BTC_USDT --yes
"""

import argparse
import asyncio
import logging
import sys
import traceback

from sqlalchemy import (
    func,
    select,
    text,
)

from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.globals import (
    g_globals,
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

_DEFAULT_SYMBOLS = [
    SymbolId.BTC_USDT,
    SymbolId.ETH_USDT,
]


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='DELETE old-era rows from okx_candle_1ms',
    )
    parser.add_argument(
        'symbol_id',
        nargs='?',
        default=None,
        help='BTC_USDT / ETH_USDT; default: both',
    )
    parser.add_argument(
        '--yes',
        action='store_true',
        help='Confirm DELETE',
    )
    return parser.parse_args()


async def _delete_old_era_1ms(symbol_id: SymbolId) -> int:
    postgres_db_session_maker = g_globals.get_postgres_db_session_maker()
    async with postgres_db_session_maker() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    func.max(OKXTradeDataOld.trade_id),
                ).where(
                    OKXTradeDataOld.symbol_id == symbol_id,
                ),
            )
            old_max = result.scalar_one()
            if old_max is None:
                logger.warning(f'{symbol_id.name}: no old trades, skip')
                return 0
            old_max = int(old_max)

            delete_result = await session.execute(
                text(
                    'DELETE FROM okx_candle_1ms'
                    ' WHERE symbol_id = :symbol_id'
                    ' AND end_trade_id <= :old_max',
                ),
                {
                    'symbol_id': symbol_id.name,
                    'old_max': old_max,
                },
            )
            deleted = int(delete_result.rowcount)
            logger.info(
                f'{symbol_id.name}: deleted {deleted} rows'
                f' (end_trade_id <= {old_max})',
            )
            return deleted


async def _async_main(symbols: list[SymbolId], confirmed: bool) -> None:
    if not confirmed:
        logger.error('Pass --yes to DELETE old-era 1ms candles')
        sys.exit(1)
    for symbol_id in symbols:
        await _delete_old_era_1ms(symbol_id)


def main() -> None:
    args = _parse_args()
    if args.symbol_id is None:
        symbols = _DEFAULT_SYMBOLS
    else:
        try:
            symbols = [SymbolId[args.symbol_id]]
        except KeyError:
            valid = [s.name for s in SymbolId]
            logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
            sys.exit(1)

    asyncio.run(_async_main(symbols, args.yes))
    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)