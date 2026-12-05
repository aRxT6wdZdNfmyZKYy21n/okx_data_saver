#!/usr/bin/env python3
"""
Детальный разбор пропусков old vs 1ms в диапазоне trade_id.

Запуск (окно из verify batch 1261–1265):
  python3 -m ai_code.drill_okx_old_gap_trade_range BTC_USDT \\
    --from-trade-id 358484775 --to-trade-id 358984774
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
from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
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
    parser.add_argument('--from-trade-id', type=int, required=True)
    parser.add_argument('--to-trade-id', type=int, required=True)
    parser.add_argument(
        '--list-ms',
        type=int,
        default=25,
        metavar='N',
    )
    parser.add_argument(
        '--list-missing',
        type=int,
        default=50,
        metavar='N',
    )
    parser.add_argument(
        '--batch-size',
        type=int,
        default=100_000,
    )
    parser.add_argument(
        '--recompute-sample',
        type=int,
        default=0,
        metavar='N',
        help='Сверить N худших ts_ms: trades из БД vs aggregate (медленно)',
    )
    return parser.parse_args()


def _missing_count(uri: str, sym: str, lo: int, hi: int) -> int:
    q = (
        'SELECT COUNT(*)::bigint AS n'
        ' FROM okx_trade_data_old t'
        f" WHERE t.symbol_id = '{sym}'"
        f' AND t.trade_id >= {lo}'
        f' AND t.trade_id <= {hi}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.timestamp_ms'
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' )'
    )
    return int(query_df(uri, q).row(0, named=True)['n'])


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
    lo = args.from_trade_id
    hi = args.to_trade_id
    bs = args.batch_size

    print(f'=== {sym} drill trade_id {lo:,}..{hi:,} ===\n')

    span_q = (
        'SELECT COUNT(*)::bigint AS n'
        ', MIN(timestamp_ms)::bigint AS min_ts'
        ', MAX(timestamp_ms)::bigint AS max_ts'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {lo}'
        f' AND trade_id <= {hi}'
    )
    span = query_df(uri, span_q).row(0, named=True)
    trade_n = int(span['n'])
    print(f'  trades in range: {trade_n:,}')
    print(f'  ts_ms: {span["min_ts"]} .. {span["max_ts"]}\n')

    logger.info('Counting uncovered trades in range...')
    missing_n = _missing_count(uri, sym, lo, hi)
    print(f'  uncovered (anti-join): {missing_n:,}')

    class_q = (
        'WITH missing AS ('
        ' SELECT t.trade_id, t.timestamp_ms'
        ' FROM okx_trade_data_old t'
        f" WHERE t.symbol_id = '{sym}'"
        f' AND t.trade_id >= {lo} AND t.trade_id <= {hi}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}' AND c.ts_ms = t.timestamp_ms"
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' )'
        ' )'
        ' SELECT'
        ' COUNT(*)::bigint AS missing_n'
        ', COUNT(*) FILTER (WHERE c.ts_ms IS NULL)::bigint AS no_candle_row'
        ', COUNT(*) FILTER (WHERE c.ts_ms IS NOT NULL)::bigint'
        ' AS trade_outside_start_end'
        ' FROM missing m'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}' AND c.ts_ms = m.timestamp_ms"
    )
    cls = query_df(uri, class_q).row(0, named=True)
    print(
        '  из них:'
        f" нет строки свечи: {int(cls['no_candle_row']):,};"
        f" trade_id вне [start,end] при существующей свече:"
        f" {int(cls['trade_outside_start_end']):,}",
    )
    print()

    ms_q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms, COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {lo}'
        f' AND trade_id <= {hi}'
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
        f' LIMIT {args.list_ms}'
    )
    ms_df = query_df(uri, ms_q)
    total_delta_q = (
        'WITH trades_by_ms AS ('
        ' SELECT timestamp_ms AS ts_ms, COUNT(*)::bigint AS trade_n'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}'"
        f' AND trade_id >= {lo} AND trade_id <= {hi}'
        ' GROUP BY timestamp_ms'
        ' )'
        ' SELECT COALESCE(SUM('
        ' t.trade_n - COALESCE(c.buy_trades_count + c.sell_trades_count, 0)'
        '), 0)::bigint AS delta'
        ' FROM trades_by_ms t'
        ' LEFT JOIN okx_candle_1ms c ON'
        f" c.symbol_id = '{sym}' AND c.ts_ms = t.ts_ms"
    )
    total_delta = int(
        query_df(uri, total_delta_q).row(0, named=True)['delta'],
    )
    print(
        f'--- Top ts_ms with count mismatch'
        f' (total delta in range = {total_delta:,}) ---',
    )
    if ms_df.height == 0:
        print('  (none — расхождение не в undercount по ms?)')
    else:
        for row in ms_df.iter_rows(named=True):
            sid = row['start_trade_id']
            eid = row['end_trade_id']
            rng = 'no candle' if sid is None else f'{sid}..{eid}'
            print(
                f"  ts_ms={row['ts_ms']}"
                f" trades={row['trade_n']} candle={row['candle_n']}"
                f" delta={row['delta']} range={rng}",
            )
    print()

    pos_q = (
        'WITH missing AS ('
        ' SELECT t.trade_id'
        ' FROM okx_trade_data_old t'
        f" WHERE t.symbol_id = '{sym}'"
        f' AND t.trade_id >= {lo}'
        f' AND t.trade_id <= {hi}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.timestamp_ms'
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' )'
        ' )'
        f' SELECT ((trade_id - {lo}) % {bs})::bigint AS pos_in_vbatch'
        ', COUNT(*)::bigint AS n'
        ' FROM missing'
        ' GROUP BY pos_in_vbatch'
        ' ORDER BY n DESC'
        ' LIMIT 15'
    )
    pos_df = query_df(uri, pos_q)
    print('--- Позиция missing внутри virtual 100k (trade_id - range_start) % 100k ---')
    if pos_df.height == 0:
        print('  (нет missing)')
    else:
        for row in pos_df.iter_rows(named=True):
            print(f"  pos={int(row['pos_in_vbatch']):,}: {int(row['n']):,} missing")
    print()

    miss_list_q = (
        'SELECT t.trade_id, t.timestamp_ms'
        ' FROM okx_trade_data_old t'
        f" WHERE t.symbol_id = '{sym}'"
        f' AND t.trade_id >= {lo}'
        f' AND t.trade_id <= {hi}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}'"
        ' AND c.ts_ms = t.timestamp_ms'
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' )'
        ' ORDER BY t.trade_id'
        f' LIMIT {args.list_missing}'
    )
    print(f'--- Первые {args.list_missing} uncovered trade_id ---')
    for row in query_df(uri, miss_list_q).iter_rows(named=True):
        print(f"  trade_id={row['trade_id']} ts_ms={row['timestamp_ms']}")
    print()

    no_candle_q = (
        'WITH t AS ('
        ' SELECT DISTINCT timestamp_ms AS ts_ms'
        ' FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}' AND trade_id >= {lo} AND trade_id <= {hi}"
        ' )'
        ' SELECT COUNT(*)::bigint AS n'
        ' FROM t'
        ' WHERE NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        f" WHERE c.symbol_id = '{sym}' AND c.ts_ms = t.ts_ms"
        ' )'
    )
    nc = int(query_df(uri, no_candle_q).row(0, named=True)['n'])
    print(f'  ms buckets in range без строки свечи: {nc}\n')

    if args.recompute_sample > 0 and ms_df.height > 0:
        from decimal import Decimal

        class _T:
            pass

        print(f'--- Recompute sample ({args.recompute_sample} ts_ms) ---')
        for row in ms_df.head(args.recompute_sample).iter_rows(named=True):
            ts_ms = int(row['ts_ms'])
            tr_q = (
                'SELECT trade_id, timestamp_ms, price, quantity, is_buy'
                ' FROM okx_trade_data_old'
                f" WHERE symbol_id = '{sym}'"
                f' AND timestamp_ms = {ts_ms}'
                f' AND trade_id >= {lo}'
                f' AND trade_id <= {hi}'
                ' ORDER BY trade_id'
            )
            tr_df = query_df(uri, tr_q)
            trades = []
            for tr in tr_df.iter_rows(named=True):
                t = _T()
                t.trade_id = int(tr['trade_id'])
                t.timestamp_ms = int(tr['timestamp_ms'])
                t.price = Decimal(str(tr['price']))
                t.quantity = Decimal(str(tr['quantity']))
                t.is_buy = bool(tr['is_buy'])
                trades.append(t)
            flushed = aggregate_trades_into_flushed_candles(
                trades,
                finalize_open_tail=True,
            )
            exp = 0
            if flushed:
                acc = flushed[0]
                exp = acc.buy_trades_count + acc.sell_trades_count
            print(
                f"  ts_ms={ts_ms}: trades={len(trades)}"
                f' recomputed_count={exp} candle={row["candle_n"]}'
                f' delta_trades_vs_candle={len(trades) - int(row["candle_n"])}',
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