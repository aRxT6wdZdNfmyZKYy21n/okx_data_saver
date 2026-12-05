#!/usr/bin/env python3
"""
Сверка okx_trade_data_old vs okx_candle_1ms на префиксе по trade_id.

Префикс = первые N trade_id по ASC (границы через LIMIT 1 OFFSET, дальше диапазон по PK).

Запуск:
  python3 -m ai_code.diagnose_okx_candle_old_era_first_trades BTC_USDT
  python3 -m ai_code.diagnose_okx_candle_old_era_first_trades BTC_USDT --limit 1000000
  python3 -m ai_code.diagnose_okx_candle_old_era_first_trades BTC_USDT --full-anti-join
"""

from __future__ import annotations

import argparse
import logging
import sys
import traceback

import polars

from ai_code.okx_candle_tables import (
    postgres_database_uri,
    query_df,
)
from enumerations import (
    SymbolId,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

_DEFAULT_LIMIT = 1_000_000


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--limit',
        type=int,
        default=_DEFAULT_LIMIT,
        metavar='N',
    )
    parser.add_argument(
        '--list',
        type=int,
        default=20,
        metavar='N',
    )
    parser.add_argument(
        '--full-anti-join',
        action='store_true',
        help='Полный anti-join по каждой сделке (долго)',
    )
    return parser.parse_args()


def _window_bounds(uri: str, sym: str, limit: int) -> tuple[int, int]:
    min_q = (
        'SELECT trade_id::bigint AS id'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        ' ORDER BY trade_id ASC'
        ' LIMIT 1'
    )
    min_id = int(query_df(uri, min_q).row(0, named=True)['id'])
    if limit <= 1:
        return min_id, min_id

    max_q = (
        'SELECT trade_id::bigint AS id'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        ' ORDER BY trade_id ASC'
        f' LIMIT 1 OFFSET {limit - 1}'
    )
    max_id = int(query_df(uri, max_q).row(0, named=True)['id'])
    return min_id, max_id


def main() -> None:
    args = _parse_args()
    try:
        symbol = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        sys.exit(1)

    uri = postgres_database_uri()
    sym = symbol.name
    limit = args.limit

    print(f'=== {sym} first {limit:,} trades (by trade_id ASC) ===\n')
    logger.info('Resolving trade_id window...')
    min_tid, max_tid = _window_bounds(uri, sym, limit)
    logger.info(f'Window trade_id {min_tid} .. {max_tid}')

    span_q = (
        'SELECT'
        ' COUNT(*)::bigint AS trade_rows'
        ', COUNT(DISTINCT trade_id)::bigint AS distinct_ids'
        ', MIN(timestamp_ms)::bigint AS min_ts_ms'
        ', MAX(timestamp_ms)::bigint AS max_ts_ms'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {min_tid}'
        f' AND trade_id <= {max_tid}'
    )
    span = query_df(uri, span_q).row(0, named=True)
    trade_rows = int(span['trade_rows'])
    distinct_ids = int(span['distinct_ids'])

    print('--- Окно сделок ---')
    print(f'  trade_id:  {min_tid} .. {max_tid}')
    print(f'  COUNT(*)  = {trade_rows:,}')
    print(f'  DISTINCT  = {distinct_ids:,}')
    print(f'  dup rows  = {trade_rows - distinct_ids:,}')
    print(
        f'  ts_ms:     {span["min_ts_ms"]} .. {span["max_ts_ms"]}',
    )
    print()

    logger.info('Comparing per ts_ms...')
    ms_cmp_q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms'
        ', COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {min_tid}'
        f' AND trade_id <= {max_tid}'
        ' GROUP BY timestamp_ms'
        ' )'
        ' SELECT'
        ' COALESCE(SUM(t.trade_n), 0)::bigint AS sum_trade_n'
        ', COALESCE(SUM('
        ' COALESCE(c.buy_trades_count + c.sell_trades_count, 0)'
        '), 0)::bigint AS sum_candle_n'
        ' FROM trades_by_ms t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.ts_ms'
    )
    ms_tot = query_df(uri, ms_cmp_q).row(0, named=True)
    sum_trade_n = int(ms_tot['sum_trade_n'])
    sum_candle_n = int(ms_tot['sum_candle_n'])
    delta = sum_trade_n - sum_candle_n

    print('--- По ts_ms (префикс) ---')
    print(f'  SUM(trades в окне)     = {sum_trade_n:,}')
    print(f'  SUM(candle counts)     = {sum_candle_n:,}')
    print(f'  delta (trades-candles) = {delta:,}')
    print()

    top_ms_q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms'
        ', COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {min_tid}'
        f' AND trade_id <= {max_tid}'
        ' GROUP BY timestamp_ms'
        ' )'
        ' SELECT'
        ' t.ts_ms'
        ', t.trade_n'
        ', COALESCE(c.buy_trades_count + c.sell_trades_count, 0)::bigint AS candle_n'
        ', c.start_trade_id'
        ', c.end_trade_id'
        ', t.trade_n - COALESCE(c.buy_trades_count + c.sell_trades_count, 0) AS delta'
        ' FROM trades_by_ms t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.ts_ms'
        ' WHERE t.trade_n <> COALESCE(c.buy_trades_count + c.sell_trades_count, 0)'
        ' ORDER BY ABS(t.trade_n - COALESCE(c.buy_trades_count + c.sell_trades_count, 0)) DESC'
        f' LIMIT {args.list}'
    )
    top_df = query_df(uri, top_ms_q)
    if top_df.height == 0:
        print(f'  На всех ts_ms префикса counts совпали (топ {args.list}).')
    else:
        print(f'  Топ ts_ms с delta (до {args.list}):')
        for row in top_df.iter_rows(named=True):
            sid = row['start_trade_id']
            eid = row['end_trade_id']
            rng = 'NULL' if sid is None else f'{sid}..{eid}'
            print(
                f"    ts_ms={row['ts_ms']}"
                f" trades={row['trade_n']} candle={row['candle_n']}"
                f" delta={row['delta']} range={rng}",
            )
    print()

    if args.full_anti_join:
        logger.info('Full anti-join (slow)...')
        miss_q = (
            'SELECT COUNT(*)::bigint AS missing'
            ' FROM okx_trade_data_old t'
            f" WHERE t.symbol_id = '{sym}'"
            f' AND t.trade_id >= {min_tid}'
            f' AND t.trade_id <= {max_tid}'
            ' AND NOT EXISTS ('
            ' SELECT 1 FROM okx_candle_1ms c'
            f" WHERE c.symbol_id = '{sym}'"
            ' AND c.ts_ms = t.timestamp_ms'
            ' AND t.trade_id >= c.start_trade_id'
            ' AND t.trade_id <= c.end_trade_id'
            ' )'
        )
        missing_total = int(query_df(uri, miss_q).row(0, named=True)['missing'])
        print(f'--- Anti-join ---')
        print(f'  сделок без покрывающей свечи: {missing_total:,}')
        print()

    if delta == 0 and trade_rows == distinct_ids:
        logger.info('PASSED for this prefix (counts match, no dup ids).')
    elif delta == 0:
        logger.info('Counts match; есть дубли trade_id в префиксе.')
    else:
        logger.error(f'FAILED for prefix: delta={delta:,}')
        sys.exit(1)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)