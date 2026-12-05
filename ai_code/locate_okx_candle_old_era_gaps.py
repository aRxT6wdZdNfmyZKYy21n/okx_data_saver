#!/usr/bin/env python3
"""
Быстро находит участки old-эпохи, где trades не покрыты 1ms (один проход + drill-down).

1) width_bucket по trade_id: COUNT vs covered (JOIN по ts_ms + trade_id в [start,end])
2) для корзин с gap>0 — точный delta по ts_ms (как first_trades) на поддиапазоне

Запуск:
  python3 -m ai_code.locate_okx_candle_old_era_gaps BTC_USDT
  python3 -m ai_code.locate_okx_candle_old_era_gaps BTC_USDT --buckets 96
  python3 -m ai_code.locate_okx_candle_old_era_gaps BTC_USDT --drill --list 15
"""

from __future__ import annotations

import argparse
import logging
import sys
import traceback

import polars as pl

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

_DEFAULT_BUCKETS = 64


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--buckets',
        type=int,
        default=_DEFAULT_BUCKETS,
        metavar='N',
    )
    parser.add_argument(
        '--drill',
        action='store_true',
        help='Уточнить top корзины с gap (per ts_ms)',
    )
    parser.add_argument(
        '--drill-top',
        type=int,
        default=5,
        metavar='N',
    )
    parser.add_argument(
        '--list',
        type=int,
        default=15,
        metavar='N',
        help='Топ ts_ms при drill',
    )
    return parser.parse_args()




def _trade_bounds(uri: str, sym: str) -> tuple[int, int]:
    q = (
        'SELECT MIN(trade_id)::bigint AS lo, MAX(trade_id)::bigint AS hi'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
    )
    row = query_df(uri, q).row(0, named=True)
    return int(row['lo']), int(row['hi'])


def _bucket_scan(
        uri: str,
        sym: str,
        lo: int,
        hi: int,
        buckets: int,
) -> pl.DataFrame:
    # width_bucket: (0, buckets] — hi включительно в old
    hi_inc = hi + 1
    q = (
        'SELECT'
        f" width_bucket(t.trade_id::numeric, {lo}::numeric, {hi_inc}::numeric, {buckets})"
        ' AS bucket'
        ', COUNT(*)::bigint AS trade_n'
        ', SUM('
        ' CASE'
        ' WHEN c.ts_ms IS NOT NULL'
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' THEN 1 ELSE 0 END'
        ')::bigint AS covered_n'
        ' FROM okx_trade_data_old t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.timestamp_ms'
        f" WHERE t.symbol_id = '{sym}'"
        ' GROUP BY bucket'
        ' ORDER BY bucket'
    )
    return query_df(uri, q)


def _bucket_trade_id_bounds(
        lo: int,
        hi: int,
        buckets: int,
        bucket: int,
) -> tuple[int, int]:
    if bucket < 1 or bucket > buckets:
        raise ValueError(bucket)
    width = (hi + 1 - lo) / buckets
    b_lo = int(lo + (bucket - 1) * width)
    b_hi = int(lo + bucket * width) - 1
    if bucket == buckets:
        b_hi = hi
    return b_lo, b_hi


def _range_ms_delta(
        uri: str,
        sym: str,
        min_tid: int,
        max_tid: int,
) -> int:
    q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms, COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {min_tid}'
        f' AND trade_id <= {max_tid}'
        ' GROUP BY timestamp_ms'
        ' )'
        ' SELECT'
        ' COALESCE(SUM(t.trade_n), 0)::bigint'
        ' - COALESCE(SUM(COALESCE(c.buy_trades_count + c.sell_trades_count, 0)), 0)::bigint'
        ' AS delta'
        ' FROM trades_by_ms t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}' AND c.ts_ms = t.ts_ms"
    )
    return int(query_df(uri, q).row(0, named=True)['delta'])


def _range_top_ms(
        uri: str,
        sym: str,
        min_tid: int,
        max_tid: int,
        list_n: int,
) -> pl.DataFrame:
    q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms, COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {min_tid}'
        f' AND trade_id <= {max_tid}'
        ' GROUP BY timestamp_ms'
        ' )'
        ' SELECT'
        ' t.ts_ms, t.trade_n'
        ', COALESCE(c.buy_trades_count + c.sell_trades_count, 0)::bigint AS candle_n'
        ', t.trade_n - COALESCE(c.buy_trades_count + c.sell_trades_count, 0) AS delta'
        ', c.start_trade_id, c.end_trade_id'
        ' FROM trades_by_ms t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}' AND c.ts_ms = t.ts_ms"
        ' WHERE t.trade_n <> COALESCE(c.buy_trades_count + c.sell_trades_count, 0)'
        ' ORDER BY ABS(t.trade_n - COALESCE(c.buy_trades_count + c.sell_trades_count, 0)) DESC'
        f' LIMIT {list_n}'
    )
    return query_df(uri, q)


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
    buckets = args.buckets

    lo, hi = _trade_bounds(uri, sym)
    print(f'=== {sym} gap locate ({buckets} buckets, trade_id {lo}..{hi}) ===\n')
    logger.info('Bucket scan (one pass over trades + join 1ms)...')

    df = _bucket_scan(uri, sym, lo, hi, buckets)
    df = df.with_columns(
        (pl.col('trade_n') - pl.col('covered_n')).alias('gap'),
    )
    total_gap = int(df['gap'].sum())
    bad = df.filter(pl.col('gap') != 0).sort('gap', descending=True)

    print('--- Bucket scan (missing = trade_n - covered_n) ---')
    print(f'  SUM(gap) all buckets = {total_gap:,}')
    print(f'  buckets with gap≠0:  {bad.height} / {buckets}')
    if bad.height == 0:
        print('  (все корзины covered; глобальный delta может быть артефактом COUNT/SUM)')
    else:
        print('  Top buckets by gap:')
        for row in bad.head(15).iter_rows(named=True):
            b = int(row['bucket'])
            b_lo, b_hi = _bucket_trade_id_bounds(lo, hi, buckets, b)
            print(
                f"    bucket {b:3d}: gap={int(row['gap']):,}"
                f" trades={int(row['trade_n']):,}"
                f" covered={int(row['covered_n']):,}"
                f' trade_id ~ {b_lo}..{b_hi}',
            )
    print()

    if not args.drill or bad.height == 0:
        logger.info('Done.')
        return

    print(f'--- Drill-down (top {args.drill_top} buckets, per ts_ms) ---')
    for row in bad.head(args.drill_top).iter_rows(named=True):
        b = int(row['bucket'])
        b_lo, b_hi = _bucket_trade_id_bounds(lo, hi, buckets, b)
        ms_delta = _range_ms_delta(uri, sym, b_lo, b_hi)
        print(
            f'\n  bucket {b}: trade_id {b_lo}..{b_hi}'
            f' join_gap={int(row["gap"]):,} ms_delta={ms_delta:,}',
        )
        top = _range_top_ms(uri, sym, b_lo, b_hi, args.list)
        if top.height == 0:
            print('    (per ts_ms совпало — join gap из-за границ ms?)')
        else:
            for ms_row in top.iter_rows(named=True):
                print(
                    f"    ts_ms={ms_row['ts_ms']}"
                    f" trades={ms_row['trade_n']} candle={ms_row['candle_n']}"
                    f" delta={ms_row['delta']}",
                )
    print()
    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)