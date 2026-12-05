#!/usr/bin/env python3
"""
Выгружает сделки okx_trade_data_old без покрытия в okx_candle_1ms (anti-join)
и печатает сводку для ручного разбора.

Запуск:
  python3 -m ai_code.export_okx_old_uncovered_trades BTC_USDT
  python3 -m ai_code.export_okx_old_uncovered_trades BTC_USDT \\
    --from-trade-id 358484775 --to-trade-id 358984774 \\
    --output logs/btc_uncovered_gap.parquet
"""

from __future__ import annotations

import argparse
import logging
import sys
import traceback
from pathlib import Path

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
    parser.add_argument('--from-trade-id', type=int, default=None)
    parser.add_argument('--to-trade-id', type=int, default=None)
    parser.add_argument(
        '--batch-size',
        type=int,
        default=_DEFAULT_BATCH,
        help='Размер virtual batch для колонки vbatch_idx',
    )
    parser.add_argument(
        '--output',
        type=Path,
        default=None,
        help='Parquet или CSV (.parquet / .csv)',
    )
    parser.add_argument(
        '--no-analyze',
        action='store_true',
        help='Только выгрузка, без сводки',
    )
    return parser.parse_args()


def _old_min_trade_id(uri: str, sym: str) -> int:
    q = (
        'SELECT MIN(trade_id)::bigint AS m'
        f" FROM okx_trade_data_old WHERE symbol_id = '{sym}'"
    )
    m = query_df(uri, q).row(0, named=True)['m']
    if m is None:
        raise RuntimeError('No old trades')
    return int(m)


def _export_query(
    sym: str,
    old_max: int,
    trade_min: int,
    lo: int | None,
    hi: int | None,
    batch_size: int,
) -> str:
    if lo is not None and hi is not None:
        bounds = (
            f' AND t.trade_id >= {lo}'
            f' AND t.trade_id <= {hi}'
        )
    else:
        bounds = f' AND t.trade_id <= {old_max}'

    return (
        'WITH missing AS ('
        ' SELECT'
        ' t.trade_id'
        ', t.timestamp_ms'
        ', t.price'
        ', t.quantity'
        ', t.is_buy'
        ' FROM okx_trade_data_old t'
        f" WHERE t.symbol_id = '{sym}'"
        f'{bounds}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c2'
        f" WHERE c2.symbol_id = '{sym}'"
        ' AND c2.ts_ms = t.timestamp_ms'
        ' AND t.trade_id >= c2.start_trade_id'
        ' AND t.trade_id <= c2.end_trade_id'
        ' )'
        ' )'
        ' SELECT'
        ' m.trade_id'
        ', m.timestamp_ms'
        ', m.price'
        ', m.quantity'
        ', m.is_buy'
        f', ((m.trade_id - {trade_min}) / {batch_size})::bigint AS vbatch_idx'
        f', ((m.trade_id - {trade_min}) % {batch_size})::bigint AS pos_in_vbatch'
        ', c.start_trade_id AS candle_start'
        ', c.end_trade_id AS candle_end'
        ', c.buy_trades_count'
        ', c.sell_trades_count'
        ', CASE'
        " WHEN c.ts_ms IS NULL THEN 'no_candle_row'"
        " WHEN m.trade_id < c.start_trade_id THEN 'below_candle_start'"
        " WHEN m.trade_id > c.end_trade_id THEN 'above_candle_end'"
        " ELSE 'unexpected'"
        ' END AS miss_reason'
        ' FROM missing m'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}' AND c.ts_ms = m.timestamp_ms"
        ' ORDER BY m.trade_id'
    )


def _analyze(df: pl.DataFrame, batch_size: int) -> None:
    n = df.height
    print(f'--- Exported rows: {n:,} ---\n')

    if n == 0:
        return

    by_reason = (
        df.group_by('miss_reason')
        .len()
        .sort('len', descending=True)
    )
    print('По miss_reason:')
    for row in by_reason.iter_rows(named=True):
        print(f"  {row['miss_reason']}: {row['len']:,}")
    print()

    buy_n = int(df.filter(pl.col('is_buy')).height)
    print(f'is_buy: true={buy_n:,} false={n - buy_n:,}')
    print(
        f'trade_id: min={df["trade_id"].min():,}'
        f' max={df["trade_id"].max():,}',
    )
    print(
        f'unique ts_ms: {df["timestamp_ms"].n_unique():,}'
        f'  unique vbatch_idx: {df["vbatch_idx"].n_unique():,}',
    )
    print()

    ts_top = (
        df.group_by('timestamp_ms')
        .agg(
            pl.len().alias('n'),
            pl.col('miss_reason').first().alias('reason'),
            pl.col('candle_start').first(),
            pl.col('candle_end').first(),
        )
        .sort('n', descending=True)
        .head(20)
    )
    print('Топ ts_ms по числу missing:')
    for row in ts_top.iter_rows(named=True):
        cs = row['candle_start']
        ce = row['candle_end']
        rng = 'no candle' if cs is None else f'{cs}..{ce}'
        print(
            f"  ts_ms={row['timestamp_ms']} n={row['n']}"
            f" reason={row['reason']} candle={rng}",
        )
    print()

    pos_top = (
        df.group_by('pos_in_vbatch')
        .len()
        .sort('len', descending=True)
        .head(15)
    )
    print(f'Топ pos_in_vbatch (mod {batch_size:,}):')
    for row in pos_top.iter_rows(named=True):
        print(f"  pos={int(row['pos_in_vbatch']):,}: {row['len']:,}")
    print()

    runs: list[tuple[int, int, int]] = []
    ids = df.sort('trade_id')['trade_id'].to_list()
    run_start = ids[0]
    prev = ids[0]
    run_len = 1
    for tid in ids[1:]:
        if tid == prev + 1:
            run_len += 1
        else:
            runs.append((run_start, prev, run_len))
            run_start = tid
            run_len = 1
        prev = tid
    runs.append((run_start, prev, run_len))
    runs.sort(key=lambda x: x[2], reverse=True)
    print('Самые длинные непрерывные run trade_id:')
    for lo, hi, ln in runs[:15]:
        print(f'  {lo:,}..{hi:,} (len={ln})')
    print()

    below = df.filter(pl.col('miss_reason') == 'below_candle_start')
    if below.height > 0 and below['candle_start'].null_count() < below.height:
        gap = (
            below.with_columns(
                (pl.col('candle_start') - pl.col('trade_id')).alias('gap_to_start'),
            )
            .group_by('gap_to_start')
            .len()
            .sort('len', descending=True)
            .head(10)
        )
        print('below_candle_start: gap (candle_start - trade_id):')
        for row in gap.iter_rows(named=True):
            print(f"  gap={row['gap_to_start']}: {row['len']:,} trades")
        print()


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

    old_max_df = query_df(
        uri,
        f"SELECT MAX(trade_id)::bigint AS m"
        f" FROM okx_trade_data_old WHERE symbol_id = '{sym}'",
    )
    old_max = old_max_df.row(0, named=True)['m']
    if old_max is None:
        logger.error('No old trades')
        sys.exit(1)
    old_max = int(old_max)

    trade_min = _old_min_trade_id(uri, sym)

    lo, hi = args.from_trade_id, args.to_trade_id
    if (lo is None) != (hi is None):
        logger.error('Both --from-trade-id and --to-trade-id required together')
        sys.exit(1)

    scope = (
        f'trade_id {lo:,}..{hi:,}'
        if lo is not None
        else f'all trades <= old_max={old_max:,}'
    )
    print(f'=== {sym} export uncovered trades ({scope}) ===\n')

    logger.info('Anti-join query (may take several minutes on full old table)...')
    q = _export_query(sym, old_max, trade_min, lo, hi, args.batch_size)
    df = query_df(uri, q)

    out = args.output
    if out is None:
        suffix = f'_{lo}_{hi}' if lo is not None else '_all'
        out = Path('logs') / f'{sym.lower()}_uncovered{suffix}.parquet'

    out.parent.mkdir(parents=True, exist_ok=True)
    if out.suffix.lower() == '.csv':
        df.write_csv(out)
    else:
        df.write_parquet(out)
    logger.info('Wrote %s (%s rows)', out, f'{df.height:,}')
    print(f'  file: {out.resolve()}\n')

    if not args.no_analyze:
        _analyze(df, args.batch_size)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)