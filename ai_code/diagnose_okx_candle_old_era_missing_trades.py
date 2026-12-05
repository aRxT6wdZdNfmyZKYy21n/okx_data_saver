#!/usr/bin/env python3
"""
Ищет, где old-сделки не попали в 1ms (delta trades COUNT vs SUM candle counts).

Без полного скана 300M trades:
  1) внутри свечи: (end-start+1) vs buy+sell count
  2) между свечами: дыры start_trade_id по ORDER BY start_trade_id
  3) опционально --sample-anti-join: NOT EXISTS в диапазонах (медленно)

Запуск:
  python3 -m ai_code.diagnose_okx_candle_old_era_missing_trades BTC_USDT
  python3 -m ai_code.diagnose_okx_candle_old_era_missing_trades BTC_USDT --list 20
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


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--list',
        type=int,
        default=15,
        metavar='N',
        help='Показать топ-N худших свечей / дыр',
    )
    parser.add_argument(
        '--sample-anti-join',
        type=int,
        default=0,
        metavar='N',
        help='Найти до N trade_id без покрывающей свечи (полный скан trades)',
    )
    parser.add_argument(
        '--candles-only',
        action='store_true',
        help='Без COUNT(*) по okx_trade_data_old (только анализ свечей old-эпохи)',
    )
    parser.add_argument(
        '--expected-delta',
        type=int,
        default=None,
        metavar='N',
        help='Для сверки с декомпозицией (напр. 929), без COUNT trades',
    )
    return parser.parse_args()


def _global_delta(uri: str, sym: str, old_max: int) -> tuple[int, int, int]:
    q = (
        'SELECT'
        ' (SELECT COUNT(*)::bigint FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}') AS trade_rows"
        ', (SELECT COALESCE(SUM(buy_trades_count + sell_trades_count), 0)::bigint'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}) AS candle_rows"
    )
    row = query_df(uri, q).row(0, named=True)
    trade_rows = int(row['trade_rows'])
    candle_rows = int(row['candle_rows'])
    return trade_rows, candle_rows, trade_rows - candle_rows


def _internal_deficit(uri: str, sym: str, old_max: int, list_n: int) -> int:
    q = (
        'SELECT'
        ' start_trade_id'
        ', end_trade_id'
        ', ts_ms'
        ', buy_trades_count + sell_trades_count AS trade_count'
        ', end_trade_id - start_trade_id + 1 AS id_span'
        ', (end_trade_id - start_trade_id + 1)'
        ' - (buy_trades_count + sell_trades_count) AS internal_miss'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        ' AND (end_trade_id - start_trade_id + 1)'
        ' > (buy_trades_count + sell_trades_count)'
        ' ORDER BY internal_miss DESC'
        f' LIMIT {list_n}'
    )
    df = query_df(uri, q)
    if df.height == 0:
        print('  (нет свечей с internal_miss > 0)')
        return 0

    print(f'  Топ свечей с недосчётом внутри bucket (показ до {list_n}):')
    total_miss = 0
    sum_q = (
        'SELECT COALESCE(SUM'
        '((end_trade_id - start_trade_id + 1)'
        ' - (buy_trades_count + sell_trades_count)), 0)::bigint AS s'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        ' AND (end_trade_id - start_trade_id + 1)'
        ' > (buy_trades_count + sell_trades_count)'
    )
    total_miss = int(query_df(uri, sum_q).row(0, named=True)['s'])
    for row in df.iter_rows(named=True):
        print(
            f"    ts_ms={row['ts_ms']}"
            f" trade_id {row['start_trade_id']}..{row['end_trade_id']}"
            f" count={row['trade_count']} span={row['id_span']}"
            f" miss={row['internal_miss']}",
        )
    print(f'  SUM(internal_miss) = {total_miss:,}')
    return total_miss


def _boundary_gaps(uri: str, sym: str, old_max: int, list_n: int) -> int:
    q = (
        'WITH ordered AS ('
        ' SELECT'
        ' start_trade_id'
        ', end_trade_id'
        ', ts_ms'
        ', buy_trades_count + sell_trades_count AS trade_count'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        '), gaps AS ('
        ' SELECT'
        ' end_trade_id AS prev_end'
        ', start_trade_id AS prev_start'
        ', ts_ms AS prev_ts'
        ', trade_count AS prev_count'
        ', LEAD(start_trade_id) OVER (ORDER BY start_trade_id) AS next_start'
        ' FROM ordered'
        ')'
        ' SELECT'
        ' prev_end'
        ', prev_start'
        ', prev_ts'
        ', next_start'
        ', next_start - prev_end - 1 AS boundary_gap'
        ' FROM gaps'
        ' WHERE next_start IS NOT NULL'
        ' AND next_start > prev_end + 1'
        ' ORDER BY boundary_gap DESC'
        f' LIMIT {list_n}'
    )
    df = query_df(uri, q)
    sum_q = (
        'WITH ordered AS ('
        ' SELECT start_trade_id, end_trade_id'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        '), gaps AS ('
        ' SELECT'
        ' end_trade_id'
        ', LEAD(start_trade_id) OVER (ORDER BY start_trade_id) AS next_start'
        ' FROM ordered'
        ')'
        ' SELECT COALESCE(SUM(next_start - end_trade_id - 1), 0)::bigint AS s'
        ' FROM gaps'
        ' WHERE next_start IS NOT NULL AND next_start > end_trade_id + 1'
    )
    total_gap = int(query_df(uri, sum_q).row(0, named=True)['s'])

    if df.height == 0:
        print('  (нет дыр между свечами по start_trade_id)')
    else:
        print(f'  Топ дыр между consecutive start_trade_id (до {list_n}):')
        for row in df.iter_rows(named=True):
            lo = int(row['prev_end']) + 1
            hi = int(row['next_start']) - 1
            print(
                f"    gap {row['boundary_gap']}:"
                f' trade_id {lo}..{hi}'
                f" after ts_ms={row['prev_ts']}"
                f" (prev {row['prev_start']}..{row['prev_end']})",
            )
    print(f'  SUM(boundary_gap) = {total_gap:,}')
    return total_gap


def _span_vs_count(uri: str, sym: str, old_max: int) -> None:
    q = (
        'SELECT'
        ' COALESCE(SUM(end_trade_id - start_trade_id + 1), 0)::bigint AS id_span_sum'
        ', COALESCE(SUM(buy_trades_count + sell_trades_count), 0)::bigint AS trade_count_sum'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
    )
    row = query_df(uri, q).row(0, named=True)
    span = int(row['id_span_sum'])
    cnt = int(row['trade_count_sum'])
    print('  Сверка только по свечам old-эпохи:')
    print(f'    SUM(end-start+1) по свечам = {span:,}')
    print(f'    SUM(buy+sell counts)       = {cnt:,}')
    print(f'    (holes inside spans)       = {span - cnt:,}')


def _has_duplicate_trade_ids(uri: str, sym: str) -> bool | None:
    q = (
        'SELECT 1 AS x'
        f" FROM okx_trade_data_old WHERE symbol_id = '{sym}'"
        ' GROUP BY trade_id'
        ' HAVING COUNT(*) > 1'
        ' LIMIT 1'
    )
    df = query_df(uri, q)
    if df.height == 0:
        return False
    return True


def _duplicate_trade_ids(uri: str, sym: str) -> None:
    q = (
        'SELECT COUNT(*)::bigint AS total'
        ', COUNT(DISTINCT trade_id)::bigint AS distinct_ids'
        f" FROM okx_trade_data_old WHERE symbol_id = '{sym}'"
    )
    row = query_df(uri, q).row(0, named=True)
    total = int(row['total'])
    distinct = int(row['distinct_ids'])
    print('  Дубликаты trade_id в okx_trade_data_old:')
    print(f'    COUNT(*) = {total:,}, COUNT(DISTINCT trade_id) = {distinct:,}')
    print(f'    duplicate rows = {total - distinct:,}')


def _sample_anti_join(uri: str, sym: str, old_max: int, limit: int) -> None:
    logger.info(
        'Anti-join scan (can take many minutes on large old table)...',
    )
    q = (
        'SELECT t.trade_id, t.timestamp_ms'
        ' FROM okx_trade_data_old t'
        ' WHERE'
        f" t.symbol_id = '{sym}'"
        f' AND t.trade_id <= {old_max}'
        ' AND NOT EXISTS ('
        ' SELECT 1 FROM okx_candle_1ms c'
        ' WHERE c.symbol_id = t.symbol_id'
        ' AND c.ts_ms = t.timestamp_ms'
        ' AND t.trade_id >= c.start_trade_id'
        ' AND t.trade_id <= c.end_trade_id'
        ' )'
        ' ORDER BY t.trade_id'
        f' LIMIT {limit}'
    )
    df = query_df(uri, q)
    if df.height == 0:
        print('  Anti-join: примеров без свечи не найдено (в пределах LIMIT).')
        return
    print(f'  Примеры trade_id без покрывающей свечи (до {limit}):')
    for row in df.iter_rows(named=True):
        print(f"    trade_id={row['trade_id']} ts_ms={row['timestamp_ms']}")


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
        f"SELECT MAX(trade_id) AS m FROM okx_trade_data_old"
        f" WHERE symbol_id = '{sym}'",
    )
    old_max = old_max_df.row(0, named=True)['m']
    if old_max is None:
        logger.error('No old trades')
        sys.exit(1)
    old_max = int(old_max)

    print(f'=== {sym} diagnose missing trades (old_max={old_max}) ===\n')

    if args.candles_only:
        candle_sum_q = (
            'SELECT COALESCE(SUM(buy_trades_count + sell_trades_count), 0)::bigint'
            ' AS candle_rows FROM okx_candle_1ms'
            f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        )
        candle_rows = int(
            query_df(uri, candle_sum_q).row(0, named=True)['candle_rows'],
        )
        print(f'  SUM candle trade counts (old era) = {candle_rows:,}')
        if args.expected_delta is not None:
            print(f'  (ожидаемый delta из валидатора = {args.expected_delta:,})')
        print()

        print('  Быстрая проверка дубликатов trade_id (LIMIT 1)...')
        dup = _has_duplicate_trade_ids(uri, sym)
        if dup is None:
            print('    (нет ответа)')
        elif dup:
            print('    WARN: есть дубликаты trade_id — запустите без --candles-only')
            print('    для COUNT vs COUNT(DISTINCT)')
        else:
            print('    дубликатов по trade_id (sample) не найдено')
        print()
    else:
        trade_rows, candle_rows, delta = _global_delta(uri, sym, old_max)
        print(f'Global delta (trades - candle counts) = {delta:,}\n')
        _duplicate_trade_ids(uri, sym)
        print()

    _span_vs_count(uri, sym, old_max)
    print()

    internal = _internal_deficit(uri, sym, old_max, args.list)
    print()

    boundary = _boundary_gaps(uri, sym, old_max, args.list)
    print()

    explained = internal + boundary
    print('--- Итог декомпозиции (по свечам, без полного скана trades) ---')
    print(f'  internal_miss + boundary_gap = {internal:,} + {boundary:,} = {explained:,}')
    delta = args.expected_delta if args.candles_only else delta
    if delta is None and args.candles_only:
        print('  (передайте --expected-delta 929 для сравнения с валидатором)')
        delta = -1
    if explained != delta and delta >= 0:
        print(
            f'  WARN: не сходится с delta={delta:,}'
            ' — возможны дубли trade_id, свечи без trades,'
            ' или overlap trade_id между свечами (проверьте --sample-anti-join)',
        )
    elif delta != 0:
        print(
            '  Весь дефицит объясняется свечами'
            ' (внутри bucket и/или дыры между start_trade_id).',
        )

    if args.sample_anti_join > 0:
        print()
        _sample_anti_join(uri, sym, old_max, args.sample_anti_join)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)