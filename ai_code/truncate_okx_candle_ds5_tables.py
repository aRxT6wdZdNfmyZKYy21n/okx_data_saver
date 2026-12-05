#!/usr/bin/env python3
"""
Очищает таблицы ds5 (10ms … 1d), не трогает okx_candle_1ms.

После backfill old в 1ms — TRUNCATE старших TF и снова `python3 -m main.save_final_data_set_5`.

Запуск:
  python3 -m ai_code.truncate_okx_candle_ds5_tables --yes
"""

import argparse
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
    CANDLE_TABLE_SPECS,
    postgres_database_uri,
)
from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='TRUNCATE okx_candle_* ds5 tables (not 1ms).',
    )
    parser.add_argument(
        '--yes',
        action='store_true',
        help='Confirm truncate',
    )
    return parser.parse_args()


async def _async_main(confirmed: bool) -> None:
    if not confirmed:
        logger.error('Pass --yes to truncate ds5 candle tables')
        sys.exit(1)

    ds5_tables = [
        model.__tablename__
        for tf, model in CANDLE_TABLE_SPECS
        if model is not OKXCandle1ms
    ]
    engine = create_async_engine(
        postgres_database_uri().replace(
            'postgresql://',
            'postgresql+asyncpg://',
        ),
    )
    try:
        async with engine.begin() as connection:
            for tablename in ds5_tables:
                logger.info(f'TRUNCATE {tablename}')
                await connection.execute(
                    text(f'TRUNCATE TABLE {tablename}'),
                )
    finally:
        await engine.dispose()


def main() -> None:
    args = _parse_args()
    asyncio.run(_async_main(args.yes))
    logger.info(
        'Done. Fast rebuild: python3 -m ai_code.backfill_okx_candle_ds5'
        ' (or daemon: python3 -m main.save_final_data_set_5)',
    )


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)