#!/usr/bin/env python3
"""
Список ts_ms, где COUNT(trades) != buy+sell в okx_candle_1ms (old-эпоха).

Для repair: trade_id min..max по trades в этих ms (или --export-trade-ranges).

Запуск:
  python3 -m ai_code.list_okx_candle_old_era_ms_mismatches ETH_USDT
  python3 -m ai_code.list_okx_candle_old_era_ms_mismatches ETH_USDT --list 50
  python3 -m ai_code.list_okx_candle_old_era_ms_mismatches ETH_USDT --over-only
  python3 -m ai_code.list_okx_candle_old_era_ms_mismatches ETH_USDT \\
    --export logs/eth_ms_mismatch.parquet
"""

from __future__ import annotations

import argparse
import logging
import sys
import traceback
from pathlib import (
    Path,
)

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


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--list',
        type=int,
        default=30,
        metavar='N',
        help='Сколько худших ts_ms показать в stdout',
    )
    parser.add_argument(
        '--over-only',
        action='store_true',
        help='Только candle_n > trade_n (пересчёт / -delta)',
    )
    parser.add_argument(
        '--under-only',
        action='store_true',
        help='Только trade_n > candle_n',
    )
    parser.add_argument(
        '--export',
        type=Path,
        default=None,
        help='Записать все несовпадения в parquet/csv',
    )
    parser.add_argument(
        '--export-trade-ranges',
        type=Path,
        default=None,
        help='min/max trade_id по trades в каждом bad ts_ms (для repair)',
    )
    return parser.parse_args()


def _mismatch_query(
        sym: str,
        old_max: int,
        *,
        over_only: bool,
        under_only: bool,
) -> str:
    filter_clause = ''
    if over_only:
        filter_clause = (
            ' AND COALESCE(c.candle_n, 0) > COALESCE(t.trade_n, 0)'
        )
    elif under_only:
        filter_clause = (
            ' AND COALESCE(t.trade_n, 0) > COALESCE(c.candle_n, 0)'
        )
    else:
        filter_clause = (
            ' AND COALESCE(t.trade_n, 0) <> COALESCE(c.candle_n, 0)'
        )

    return (
        'WITH trades_by_ms AS ('
        ' SELECT'
        ' timestamp_ms AS ts_ms'
        ', COUNT(*)::bigint AS trade_n'
        ', MIN(trade_id)::bigint AS min_trade_id'
        ', MAX(trade_id)::bigint AS max_trade_id'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id <= {old_max}'
        ' GROUP BY timestamp_ms'
        '),'
        ' candles AS ('
        ' SELECT'
        ' ts_ms'
        ', buy_trades_count + sell_trades_count AS candle_n'
        ', start_trade_id'
        ', end_trade_id'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}'"
        f' AND end_trade_id <= {old_max}'
        ' )'
        ' SELECT'
        ' COALESCE(t.ts_ms, c.ts_ms) AS ts_ms'
        ', COALESCE(t.trade_n, 0)::bigint AS trade_n'
        ', COALESCE(c.candle_n, 0)::bigint AS candle_n'
        ', (COALESCE(t.trade_n, 0) - COALESCE(c.candle_n, 0))::bigint AS delta'
        ', c.start_trade_id'
        ', c.end_trade_id'
        ', t.min_trade_id'
        ', t.max_trade_id'
        ' FROM trades_by_ms t'
        ' FULL OUTER JOIN candles c ON c.ts_ms = t.ts_ms'
        f' WHERE TRUE{filter_clause}'
        ' ORDER BY ABS(COALESCE(t.trade_n, 0) - COALESCE(c.candle_n, 0)) DESC'
    )


def _summary(df: pl.DataFrame) -> None:
    if df.height == 0:
        print('  Несовпадений по ts_ms не найдено.')
        return
    sum_delta = int(df['delta'].sum())
    over = df.filter(pl.col('delta') < 0)
    under = df.filter(pl.col('delta') > 0)
    only_candle = df.filter(
        (pl.col('trade_n') == 0) & (pl.col('candle_n') > 0),
    )
    only_trades = df.filter(
        (pl.col('candle_n') == 0) & (pl.col('trade_n') > 0),
    )
    print(f'  mismatched ts_ms rows:     {df.height:,}')
    print(f'  SUM(delta) trades-candles: {sum_delta:,}')
    print(f'    over-count (delta<0):    {over.height:,}  sum={int(over["delta"].sum()):,}')
    print(f'    under-count (delta>0):   {under.height:,}  sum={int(under["delta"].sum()):,}')
    print(f'    candle без trades:       {only_candle.height:,}')
    print(f'    trades без candle row:   {only_trades.height:,}')


def main() -> None:
    args = _parse_args()
    if args.over_only and args.under_only:
        logger.error('Use at most one of --over-only / --under-only')
        sys.exit(1)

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

    print(f'=== {sym} ts_ms mismatches (old_max={old_max:,}) ===\n')
    logger.info('GROUP BY trades + FULL JOIN candles (может занять несколько минут)...')

    q = _mismatch_query(
        sym,
        old_max,
        over_only=args.over_only,
        under_only=args.under_only,
    )
    df = query_df(uri, q)

    print('--- Сводка ---')
    _summary(df)
    print()

    if df.height > 0 and args.list > 0:
        print(f'--- Топ {min(args.list, df.height)} по |delta| ---')
        for row in df.head(args.list).iter_rows(named=True):
            print(
                f"  ts_ms={row['ts_ms']}"
                f" trade_n={row['trade_n']}"
                f" candle_n={row['candle_n']}"
                f" delta={row['delta']}"
                f" candle_ids {row['start_trade_id']}..{row['end_trade_id']}"
                f" trades {row['min_trade_id']}..{row['max_trade_id']}",
            )
        print()

    if args.export is not None:
        args.export.parent.mkdir(parents=True, exist_ok=True)
        if args.export.suffix.lower() == '.csv':
            df.write_csv(args.export)
        else:
            df.write_parquet(args.export)
        logger.info('Wrote %s (%s rows)', args.export, f'{df.height:,}')

    if args.export_trade_ranges is not None and df.height > 0:
        ranges = df.filter(pl.col('min_trade_id').is_not_null()).select(
            'ts_ms',
            'min_trade_id',
            'max_trade_id',
            'delta',
        )
        args.export_trade_ranges.parent.mkdir(parents=True, exist_ok=True)
        if args.export_trade_ranges.suffix.lower() == '.csv':
            ranges.write_csv(args.export_trade_ranges)
        else:
            ranges.write_parquet(args.export_trade_ranges)
        lo = int(ranges['min_trade_id'].min())
        hi = int(ranges['max_trade_id'].max())
        print(
            f'  repair window union (all bad ts):'
            f' trade_id {lo:,}..{hi:,} ({ranges.height:,} ms buckets)',
        )
        logger.info('Wrote %s', args.export_trade_ranges)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)