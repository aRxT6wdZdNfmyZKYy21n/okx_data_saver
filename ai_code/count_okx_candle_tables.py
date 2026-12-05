#!/usr/bin/env python3
"""
Число строк в таблицах okx_candle_* (ds4 + ds5) или okx_trade_data_* (save_trades).

Для каждой таблицы:
  SELECT COUNT(*) AS row_count FROM <table> [WHERE symbol_id = ...];

Запуск:
  python3 -m ai_code.count_okx_candle_tables
  python3 -m ai_code.count_okx_candle_tables BTC_USDT
  python3 -m ai_code.count_okx_candle_tables --trades
  python3 -m ai_code.count_okx_candle_tables --trades BTC_USDT
"""

import argparse
import logging
import sys
import traceback
import typing

import polars

from enumerations import (
    SymbolId,
)
from ai_code.okx_candle_tables import (
    CANDLE_TABLE_SPECS,
    TRADE_TABLE_SPECS,
    postgres_database_uri,
    query_df,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Row counts for okx_candle_* or okx_trade_data_* tables.',
    )
    parser.add_argument(
        '--trades',
        action='store_true',
        help='Count save_trades tables (okx_trade_data_old, okx_trade_data_2)',
    )
    parser.add_argument(
        'symbol_id',
        type=str,
        nargs='?',
        default=None,
        help='Optional symbol filter, e.g. BTC_USDT',
    )
    return parser.parse_args()


def _build_count_query(
        tablename: str,
        symbol_id: SymbolId | None,
) -> str:
    if symbol_id is None:
        return (
            'SELECT'
            f' COUNT(*) AS row_count'
            f' FROM {tablename}'
            ';'
        )
    return (
        'SELECT'
        f' COUNT(*) AS row_count'
        f' FROM {tablename}'
        ' WHERE'
        f' symbol_id = {symbol_id.name!r}'
        ';'
    )


def _print_row_counts(
        specs: list[tuple[str, typing.Type]],
        label_column: str,
        symbol_id: SymbolId | None,
        uri: str,
) -> None:
    filter_label = symbol_id.name if symbol_id is not None else 'ALL'

    print(f'symbol_id filter: {filter_label}')
    print(f'{label_column:<8} {"table":<22} {"row_count":>14}')
    print('-' * 48)

    for spec_label, model in specs:
        tablename = model.__tablename__
        query = _build_count_query(
            tablename,
            symbol_id,
        )
        df = query_df(uri, query)
        row_count = int(df['row_count'][0])
        print(f'{spec_label:<8} {tablename:<22} {row_count:>14}')


def main() -> None:
    args = _parse_args()
    symbol_id: SymbolId | None
    if args.symbol_id is None:
        symbol_id = None
    else:
        try:
            symbol_id = SymbolId[args.symbol_id]
        except KeyError:
            valid = [s.name for s in SymbolId]
            logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
            sys.exit(1)

    uri = postgres_database_uri()

    if args.trades:
        _print_row_counts(
            TRADE_TABLE_SPECS,
            'dataset',
            symbol_id,
            uri,
        )
    else:
        _print_row_counts(
            CANDLE_TABLE_SPECS,
            'timeframe',
            symbol_id,
            uri,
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