#!/usr/bin/env python3
"""
Индексы для ускорения backfill old → okx_candle_1ms.

Запуск (можно при работающем ds4; CONCURRENTLY не блокирует письмо):
  python3 -m ai_code.migrate_okx_candle_backfill_indexes
"""

import asyncio
import logging
import sys
import traceback

from sqlalchemy import (
    text,
)
from sqlalchemy.ext.asyncio import (
    create_async_engine,
)

from ai_code.okx_candle_tables import (
    postgres_database_uri,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

# Верхняя граница old-эпохи (выше MAX okx_trade_data_old по BTC/ETH на 2025).
_OLD_ERA_END_TRADE_ID_UPPER = 570_000_000

_INDEX_STATEMENTS = [
    (
        'okx_candle_1ms_symbol_end_trade_id_idx',
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS'
        ' okx_candle_1ms_symbol_end_trade_id_idx'
        ' ON okx_candle_1ms (symbol_id, end_trade_id DESC)',
    ),
    (
        'okx_candle_1ms_old_era_end_trade_id_idx',
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS'
        ' okx_candle_1ms_old_era_end_trade_id_idx'
        ' ON okx_candle_1ms (symbol_id, end_trade_id DESC)'
        f' WHERE end_trade_id <= {_OLD_ERA_END_TRADE_ID_UPPER}',
    ),
    (
        'timestamp_ms_idx',
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS timestamp_ms_idx'
        ' ON okx_trade_data_old (symbol_id, timestamp_ms)',
    ),
    (
        'okx_trade_data_old_symbol_ts_trade_id_idx',
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS'
        ' okx_trade_data_old_symbol_ts_trade_id_idx'
        ' ON okx_trade_data_old (symbol_id, timestamp_ms, trade_id DESC)',
    ),
    (
        'timestamp_ms_idx_2',
        'CREATE INDEX CONCURRENTLY IF NOT EXISTS timestamp_ms_idx_2'
        ' ON okx_trade_data_2 (symbol_id, timestamp_ms)',
    ),
]


async def _async_main() -> None:
    uri = postgres_database_uri().replace(
        'postgresql://',
        'postgresql+asyncpg://',
    )
    engine = create_async_engine(uri)
    try:
        for name, ddl in _INDEX_STATEMENTS:
            logger.info(f'Creating index {name}...')
            async with engine.connect() as connection:
                await connection.execution_options(
                    isolation_level='AUTOCOMMIT',
                )
                await connection.execute(text(ddl))
            logger.info(f'Done: {name}')
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(_async_main())
    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)