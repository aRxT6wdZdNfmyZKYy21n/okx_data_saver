#!/usr/bin/env python3
"""
Проверка гипотезы: на границах батчей (~100k trade_id) теряется по 1 сделке.

Один проход: virtual batch_idx = (trade_id - min) // 100_000,
missing = trade не покрыт свечой (ts_ms + trade_id в [start,end]).

Запуск:
  python3 -m ai_code.verify_okx_old_batch_boundary_loss BTC_USDT
  python3 -m ai_code.verify_okx_old_batch_boundary_loss BTC_USDT --batch-size 100000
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

_DEFAULT_BATCH = 100_000


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--batch-size',
        type=int,
        default=_DEFAULT_BATCH,
    )
    parser.add_argument(
        '--sample-batches',
        type=int,
        default=20,
        help='Примеров batch_idx с gap=1 для проверки last ts_ms',
    )
    return parser.parse_args()




def _bounds(uri: str, sym: str) -> tuple[int, int]:
    q = (
        'SELECT MIN(trade_id)::bigint AS lo, MAX(trade_id)::bigint AS hi'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
    )
    row = query_df(uri, q).row(0, named=True)
    return int(row['lo']), int(row['hi'])


def _per_batch_gap(
        uri: str,
        sym: str,
        min_tid: int,
        batch_size: int,
) -> pl.DataFrame:
    q = (
        'SELECT'
        f' ((t.trade_id - {min_tid}) / {batch_size})::bigint AS batch_idx'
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
        ' GROUP BY batch_idx'
        ' ORDER BY batch_idx'
    )
    df = query_df(uri, q)
    return df.with_columns(
        (pl.col('trade_n') - pl.col('covered_n')).alias('gap'),
    )


def _last_ts_check(
        uri: str,
        sym: str,
        min_tid: int,
        batch_size: int,
        batch_idx: int,
) -> dict:
    lo = min_tid + batch_idx * batch_size
    hi = lo + batch_size - 1
    q = (
        'WITH batch_trades AS ('
        ' SELECT trade_id, timestamp_ms'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {lo}'
        f' AND trade_id <= {hi}'
        ' ),'
        ' missing AS ('
        ' SELECT b.trade_id, b.timestamp_ms'
        ' FROM batch_trades b'
        ' WHERE NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}'"
        ' AND c.ts_ms = b.timestamp_ms'
        ' AND b.trade_id >= c.start_trade_id'
        ' AND b.trade_id <= c.end_trade_id'
        ' )'
        ' ),'
        ' batch_stats AS ('
        ' SELECT MAX(timestamp_ms)::bigint AS max_ts_ms FROM batch_trades'
        ' )'
        ' SELECT'
        ' (SELECT COUNT(*)::bigint FROM missing) AS missing_n'
        ', (SELECT MAX(timestamp_ms)::bigint FROM missing) AS missing_max_ts'
        ', (SELECT MIN(timestamp_ms)::bigint FROM missing) AS missing_min_ts'
        ', (SELECT max_ts_ms FROM batch_stats) AS batch_max_ts'
    )
    return query_df(uri, q).row(0, named=True)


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
    bs = args.batch_size
    min_tid, max_tid = _bounds(uri, sym)
    n_batches = (max_tid - min_tid + bs) // bs

    print(
        f'=== {sym} virtual batches (size={bs:,},'
        f' ~{n_batches} batches, trade_id {min_tid}..{max_tid}) ===\n',
    )
    logger.info('One pass: per-batch covered vs trade_n...')

    df = _per_batch_gap(uri, sym, min_tid, bs)
    total_gap = int(df['gap'].sum())
    gap1 = df.filter(pl.col('gap') == 1)
    gap_other = df.filter((pl.col('gap') > 0) & (pl.col('gap') != 1))
    no_gap = df.filter(pl.col('gap') == 0)

    print('--- Сводка ---')
    print(f'  SUM(gap)                 = {total_gap:,}')
    print(f'  batches with gap=0:      {no_gap.height:,}')
    print(f'  batches with gap=1:      {gap1.height:,}')
    print(f'  batches with gap>1:      {gap_other.height:,}')
    if gap_other.height > 0:
        print(f'  max gap in one batch:    {int(gap_other["gap"].max()):,}')
        print('  Батчи с gap>1:')
        for row in gap_other.sort('gap', descending=True).iter_rows(named=True):
            b = int(row['batch_idx'])
            print(
                f"    batch {b}: gap={int(row['gap']):,}"
                f", trade_id"
                f' {min_tid + b * bs}..{min(min_tid + (b + 1) * bs - 1, max_tid)}',
            )
    print()

    hyp_ok = (
        total_gap == gap1.height
        and gap_other.height == 0
        and total_gap > 0
    )
    if hyp_ok:
        print(
            '  Гипотеза «ровно 1 сделка на батч»:'
            f' СОГЛАСУЕТСЯ (SUM(gap) == число батчей с gap=1 == {total_gap}).',
        )
    else:
        print(
            '  Гипотеза «ровно 1 сделка на батч»:'
            ' НЕ совпадает (см. распределение gap).',
        )
    print()

    if gap1.height > 0:
        print('  Примеры batch_idx с gap=1 (первые 15):')
        for row in gap1.head(15).iter_rows(named=True):
            b = int(row['batch_idx'])
            print(
                f"    batch {b}: trade_id"
                f' {min_tid + b * bs}..{min(min_tid + (b + 1) * bs - 1, max_tid)}',
            )
        print()

    if gap1.height > 0 and args.sample_batches > 0:
        logger.info('Checking last ts_ms for sample gap=1 batches...')
        print(f'--- last timestamp_ms в batch (sample {args.sample_batches}) ---')
        n_ok = 0
        n_bad = 0
        for row in gap1.head(args.sample_batches).iter_rows(named=True):
            b = int(row['batch_idx'])
            stats = _last_ts_check(uri, sym, min_tid, bs, b)
            missing_n = int(stats['missing_n'])
            batch_max_ts = stats['batch_max_ts']
            missing_max_ts = stats['missing_max_ts']
            if missing_n == 0:
                continue
            if (
                batch_max_ts is not None
                and missing_max_ts is not None
                and int(missing_max_ts) == int(batch_max_ts)
                and missing_n == 1
            ):
                n_ok += 1
                tag = 'last_ts'
            else:
                n_bad += 1
                tag = 'other'
            print(
                f"    batch {b}: missing_n={missing_n}"
                f' batch_max_ts={batch_max_ts}'
                f' missing_ts range'
                f' {stats["missing_min_ts"]}..{missing_max_ts} [{tag}]',
            )
        print(
            f'  sample: {n_ok} батчей — единственная missing на max(ts);'
            f' {n_bad} — иначе',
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