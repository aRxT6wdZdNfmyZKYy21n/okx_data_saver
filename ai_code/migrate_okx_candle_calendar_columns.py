#!/usr/bin/env python3
"""
Добавляет календарные колонки во все okx_candle_* и заполняет их из ts_ms (UTC).

Перед запуском остановите save_final_data_set_4 и save_final_data_set_5.

Запуск:
  python3 -m ai_code.migrate_okx_candle_calendar_columns --ddl
  python3 -m ai_code.migrate_okx_candle_calendar_columns --backfill
  python3 -m ai_code.migrate_okx_candle_calendar_columns --ddl --backfill

Опции:
  --symbol BTC_USDT   — backfill только для символа
  --table okx_candle_1ms — только одна таблица (повторяемо)
"""

import argparse
import asyncio
import logging
import sys
import time
import traceback

from sqlalchemy import (
    text,
)
from sqlalchemy.ext.asyncio import (
    create_async_engine,
)

from ai_code.okx_candle_tables import (
    CANDLE_TABLE_SPECS,
)
from settings import (
    settings,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

_CALENDAR_COLUMNS = (
    'weekday',
    'day_of_month',
    'month',
    'year',
)

_BACKFILL_SET_SQL = """
UPDATE {tablename}
SET
    weekday = (
        EXTRACT(
            ISODOW
            FROM to_timestamp(ts_ms / 1000.0) AT TIME ZONE 'UTC'
        )::integer - 1
    ),
    day_of_month = (
        EXTRACT(
            DAY
            FROM to_timestamp(ts_ms / 1000.0) AT TIME ZONE 'UTC'
        )::integer - 1
    ),
    month = (
        EXTRACT(
            MONTH
            FROM to_timestamp(ts_ms / 1000.0) AT TIME ZONE 'UTC'
        )::integer - 1
    ),
    year = EXTRACT(
        YEAR
        FROM to_timestamp(ts_ms / 1000.0) AT TIME ZONE 'UTC'
    )::integer
{where_clause}
"""


def _postgres_async_uri() -> str:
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


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Add and backfill calendar columns on okx_candle_* tables.',
    )
    parser.add_argument(
        '--ddl',
        action='store_true',
        help='ALTER TABLE ADD COLUMN IF NOT EXISTS',
    )
    parser.add_argument(
        '--backfill',
        action='store_true',
        help='UPDATE rows from ts_ms (UTC)',
    )
    parser.add_argument(
        '--symbol',
        type=str,
        default=None,
        help='Backfill only this symbol_id, e.g. BTC_USDT',
    )
    parser.add_argument(
        '--table',
        action='append',
        dest='tables',
        metavar='TABLE',
        help='Only this table name (okx_candle_1ms). Repeatable.',
    )
    return parser.parse_args()


def _resolve_tables(
        table_filter: list[str] | None,
) -> list[str]:
    all_tables = [
        model.__tablename__
        for _tf, model in CANDLE_TABLE_SPECS
    ]
    if table_filter is None:
        return all_tables
    unknown = set(table_filter) - set(all_tables)
    if unknown:
        logger.error(f'Unknown tables: {sorted(unknown)}')
        sys.exit(1)
    return table_filter


async def _run_ddl(engine, tablename: str) -> None:
    async with engine.begin() as connection:
        for column in _CALENDAR_COLUMNS:
            await connection.execute(
                text(
                    f'ALTER TABLE {tablename}'
                    f' ADD COLUMN IF NOT EXISTS {column} INTEGER'
                    ';',
                ),
            )
    logger.info(f'DDL OK: {tablename}')


async def _run_backfill(
        engine,
        tablename: str,
        symbol: str | None,
) -> None:
    if symbol is None:
        where_clause = ''
    else:
        where_clause = (
            f" WHERE symbol_id = '{symbol}'"
        )
    sql = _BACKFILL_SET_SQL.format(
        tablename=tablename,
        where_clause=where_clause,
    )
    started = time.monotonic()
    async with engine.begin() as connection:
        result = await connection.execute(
            text(sql),
        )
        rowcount = result.rowcount
    elapsed = time.monotonic() - started
    logger.info(
        f'Backfill OK: {tablename}'
        f', rowcount={rowcount}'
        f', elapsed={elapsed:.1f}s',
    )


async def _async_main(
        args: argparse.Namespace,
        tables: list[str],
) -> None:
    engine = create_async_engine(
        _postgres_async_uri(),
    )
    try:
        for tablename in tables:
            if args.ddl:
                await _run_ddl(engine, tablename)
            if args.backfill:
                await _run_backfill(
                    engine,
                    tablename,
                    args.symbol,
                )
    finally:
        await engine.dispose()


def main() -> None:
    args = _parse_args()
    if not args.ddl and not args.backfill:
        logger.error('Specify --ddl and/or --backfill')
        sys.exit(1)

    tables = _resolve_tables(args.tables)
    asyncio.run(
        _async_main(args, tables),
    )
    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)