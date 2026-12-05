#!/usr/bin/env python3
"""
Сверка trades (old / _2) и свечей okx_candle_*: диапазоны, границы, «эпохи».

Помогает увидеть зазор между old и _2, отставание ds4 по trade_id и
насколько 1d покрывает календарь.

Запуск:
  python3 -m ai_code.validate_okx_candle_coverage BTC_USDT
  python3 -m ai_code.validate_okx_candle_coverage BTC_USDT --quick
  python3 -m ai_code.validate_okx_candle_coverage ETH_USDT

--quick: без COUNT(*) по 1ms / trades (только MIN/MAX).
"""

from __future__ import annotations

import argparse
import logging
import sys
import traceback
from dataclasses import (
    dataclass,
)
from datetime import (
    UTC,
    datetime,
)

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

_MS_PER_DAY = 86_400_000


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Validate candle coverage vs okx_trade_data_old / _2.',
    )
    parser.add_argument(
        'symbol_id',
        type=str,
        help='e.g. BTC_USDT',
    )
    parser.add_argument(
        '--quick',
        action='store_true',
        help='Skip heavy COUNT(*) on large tables',
    )
    return parser.parse_args()


def _ts_ms_to_utc_str(ts_ms: int | None) -> str:
    if ts_ms is None:
        return 'NULL'
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=UTC)
    return dt.strftime('%Y-%m-%d %H:%M:%S UTC')


def _calendar_days_span(min_ts_ms: int, max_ts_ms: int) -> int:
    min_day = min_ts_ms // _MS_PER_DAY
    max_day = max_ts_ms // _MS_PER_DAY
    return max_day - min_day + 1


@dataclass
class TradeSpan:
    dataset: str
    tablename: str
    row_count: int | None
    min_trade_id: int | None
    max_trade_id: int | None
    min_ts_ms: int | None
    max_ts_ms: int | None


def _load_trade_span(
        uri: str,
        dataset: str,
        tablename: str,
        symbol: SymbolId,
        *,
        with_count: bool,
) -> TradeSpan:
    sym = symbol.name
    count_sql = 'COUNT(*)' if with_count else 'NULL::bigint'
    query = (
        'SELECT'
        f' {count_sql} AS row_count'
        ', MIN(trade_id) AS min_trade_id'
        ', MAX(trade_id) AS max_trade_id'
        ', MIN(timestamp_ms) AS min_ts_ms'
        ', MAX(timestamp_ms) AS max_ts_ms'
        f' FROM {tablename}'
        ' WHERE'
        f' symbol_id = {sym!r}'
        ';'
    )
    df = query_df(uri, query)
    row = df.row(0, named=True)
    row_count = row['row_count']
    if row_count is not None:
        row_count = int(row_count)
    return TradeSpan(
        dataset=dataset,
        tablename=tablename,
        row_count=row_count,
        min_trade_id=_int_or_none(row['min_trade_id']),
        max_trade_id=_int_or_none(row['max_trade_id']),
        min_ts_ms=_int_or_none(row['min_ts_ms']),
        max_ts_ms=_int_or_none(row['max_ts_ms']),
    )


def _int_or_none(value) -> int | None:
    if value is None:
        return None
    return int(value)


def _print_trade_span(span: TradeSpan) -> None:
    print(f'  [{span.dataset}] {span.tablename}')
    if span.row_count is not None:
        print(f'    rows:          {span.row_count}')
    print(f'    trade_id:      {span.min_trade_id} .. {span.max_trade_id}')
    print(
        '    timestamp_ms:  '
        f'{span.min_ts_ms} .. {span.max_ts_ms}',
    )
    print(
        '    UTC:           '
        f'{_ts_ms_to_utc_str(span.min_ts_ms)}  →  '
        f'{_ts_ms_to_utc_str(span.max_ts_ms)}',
    )
    if span.min_ts_ms is not None and span.max_ts_ms is not None:
        days = _calendar_days_span(span.min_ts_ms, span.max_ts_ms)
        print(f'    calendar span: ~{days} UTC days (min..max)')


def _load_candle_span(
        uri: str,
        tf: str,
        tablename: str,
        symbol: SymbolId,
        *,
        with_count: bool,
) -> TradeSpan:
    sym = symbol.name
    count_sql = 'COUNT(*)' if with_count else 'NULL::bigint'
    query = (
        'SELECT'
        f' {count_sql} AS row_count'
        ', MIN(start_trade_id) AS min_trade_id'
        ', MAX(end_trade_id) AS max_trade_id'
        ', MIN(ts_ms) AS min_ts_ms'
        ', MAX(ts_ms) AS max_ts_ms'
        f' FROM {tablename}'
        ' WHERE'
        f' symbol_id = {sym!r}'
        ';'
    )
    df = query_df(uri, query)
    row = df.row(0, named=True)
    row_count = row['row_count']
    if row_count is not None:
        row_count = int(row_count)
    return TradeSpan(
        dataset=tf,
        tablename=tablename,
        row_count=row_count,
        min_trade_id=_int_or_none(row['min_trade_id']),
        max_trade_id=_int_or_none(row['max_trade_id']),
        min_ts_ms=_int_or_none(row['min_ts_ms']),
        max_ts_ms=_int_or_none(row['max_ts_ms']),
    )


def _print_candle_span(span: TradeSpan) -> None:
    print(f'  [TF {span.dataset}] {span.tablename}')
    if span.row_count is not None:
        print(f'    rows:          {span.row_count}')
    print(f'    trade_id:      {span.min_trade_id} .. {span.max_trade_id} (start..end in candle)')
    print(f'    ts_ms:         {span.min_ts_ms} .. {span.max_ts_ms}')
    print(
        '    UTC:           '
        f'{_ts_ms_to_utc_str(span.min_ts_ms)}  →  '
        f'{_ts_ms_to_utc_str(span.max_ts_ms)}',
    )


def _era_split_1ms(
        uri: str,
        symbol: SymbolId,
        old_max_trade_id: int,
) -> None:
    sym = symbol.name
    query = (
        'SELECT'
        ' CASE'
        ' WHEN end_trade_id <= '
        f'{old_max_trade_id}'
        " THEN 'old_era'"
        " ELSE '2_era'"
        ' END AS era'
        ', COUNT(*) AS row_count'
        ', MIN(ts_ms) AS min_ts_ms'
        ', MAX(ts_ms) AS max_ts_ms'
        ', MAX(end_trade_id) AS max_end_trade_id'
        ' FROM okx_candle_1ms'
        ' WHERE'
        f' symbol_id = {sym!r}'
        ' GROUP BY'
        ' era'
        ' ORDER BY'
        ' era'
        ';'
    )
    df = query_df(uri, query)
    print('  Эвристика old vs _2 в 1ms (end_trade_id <= MAX(old.trade_id)):')
    if df.height == 0:
        print('    (нет строк)')
        return
    for row in df.iter_rows(named=True):
        print(
            f"    {row['era']}:"
            f" rows={row['row_count']}"
            f", ts_ms {row['min_ts_ms']}..{row['max_ts_ms']}"
            f", max_end_trade_id={row['max_end_trade_id']}"
        )
        print(
            f"        UTC {_ts_ms_to_utc_str(int(row['min_ts_ms']))}"
            f" → {_ts_ms_to_utc_str(int(row['max_ts_ms']))}",
        )


def _trade_id_gap(uri: str, symbol: SymbolId) -> None:
    sym = symbol.name
    query = (
        'SELECT'
        ' o.max_old_id'
        ', t.min_2_id'
        ', t.min_2_ts'
        ', o.max_old_ts'
        ', (t.min_2_id - o.max_old_id) AS trade_id_delta'
        ', (t.min_2_ts - o.max_old_ts) AS ts_gap_ms'
        ' FROM'
        ' ('
        f" SELECT MAX(trade_id) AS max_old_id, MAX(timestamp_ms) AS max_old_ts"
        f' FROM okx_trade_data_old WHERE symbol_id = {sym!r}'
        ' ) o'
        ' CROSS JOIN'
        ' ('
        f" SELECT MIN(trade_id) AS min_2_id, MIN(timestamp_ms) AS min_2_ts"
        f' FROM okx_trade_data_2 WHERE symbol_id = {sym!r}'
        ' ) t'
        ';'
    )
    df = query_df(uri, query)
    row = df.row(0, named=True)
    print('  Зазор trades old → _2:')
    print(f"    MAX(old.trade_id) = {row['max_old_id']}")
    print(f"    MIN(_2.trade_id)  = {row['min_2_id']}")
    print(f"    trade_id delta    = {row['trade_id_delta']}")
    print(
        '    UTC max(old.ts)   = '
        f"{_ts_ms_to_utc_str(_int_or_none(row['max_old_ts']))}",
    )
    print(
        '    UTC min(_2.ts)    = '
        f"{_ts_ms_to_utc_str(_int_or_none(row['min_2_ts']))}",
    )
    ts_gap = _int_or_none(row['ts_gap_ms'])
    if ts_gap is not None:
        print(
            f'    ts gap            = {ts_gap} ms (~{ts_gap / _MS_PER_DAY:.2f} days)',
        )


def _ds4_lag_vs_trades(
        uri: str,
        symbol: SymbolId,
        old_max: int | None,
        max_2_id: int | None,
        candle_max_end: int | None,
) -> None:
    print('  Отставание 1ms (end_trade_id) от сделок:')
    if max_2_id is None or candle_max_end is None:
        print('    (нет данных)')
        return
    lag_2 = max_2_id - candle_max_end
    print(f'    MAX(_2.trade_id)           = {max_2_id}')
    print(f'    MAX(1ms.end_trade_id)      = {candle_max_end}')
    print(f'    lag vs _2                  = {lag_2}')
    if old_max is not None and candle_max_end < old_max:
        print(
            '    WARN: candles ниже MAX(old.trade_id)'
            f' ({candle_max_end} < {old_max})',
        )


def _1d_per_year(uri: str, symbol: SymbolId) -> None:
    sym = symbol.name
    query = (
        'SELECT'
        ' year'
        ', COUNT(*) AS days'
        ', MIN(day_of_month) AS min_dom'
        ', MAX(day_of_month) AS max_dom'
        ', MIN(ts_ms) AS min_ts_ms'
        ', MAX(ts_ms) AS max_ts_ms'
        ' FROM okx_candle_1d'
        ' WHERE'
        f' symbol_id = {sym!r}'
        ' GROUP BY'
        ' year'
        ' ORDER BY'
        ' year'
        ';'
    )
    df = query_df(uri, query)
    print('  1d bars per year (rows ≈ календарных дней с торговлей):')
    total = 0
    for row in df.iter_rows(named=True):
        days = int(row['days'])
        total += days
        print(
            f"    {int(row['year'])}: {days} days"
            f", ts {_ts_ms_to_utc_str(int(row['min_ts_ms']))[:10]}"
            f" … {_ts_ms_to_utc_str(int(row['max_ts_ms']))[:10]}",
        )
    print(f'    total 1d rows: {total}')


def _1d_vs_trade_years(
        uri: str,
        symbol: SymbolId,
        trade_old: TradeSpan,
        trade_2: TradeSpan,
) -> None:
    print('  Ожидание по trades (UTC span):')
    spans: list[tuple[str, int | None, int | None]] = [
        ('old', trade_old.min_ts_ms, trade_old.max_ts_ms),
        ('_2', trade_2.min_ts_ms, trade_2.max_ts_ms),
    ]
    union_min: int | None = None
    union_max: int | None = None
    for _label, tmin, tmax in spans:
        if tmin is None or tmax is None:
            continue
        days = _calendar_days_span(tmin, tmax)
        print(f'    { _label}: ~{days} calendar days between min and max ts')
        union_min = tmin if union_min is None else min(union_min, tmin)
        union_max = tmax if union_max is None else max(union_max, tmax)
    if union_min is not None and union_max is not None:
        union_days = _calendar_days_span(union_min, union_max)
        print(
            f'    union old+_2: ~{union_days} days (upper bound; 1d ≤ days with volume)',
        )


def main() -> None:
    args = _parse_args()
    try:
        symbol = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        sys.exit(1)

    uri = postgres_database_uri()
    with_count = not args.quick

    print(f'=== {symbol.name} coverage (with_count={with_count}) ===\n')

    print('--- Trades ---')
    spans_trade: list[TradeSpan] = []
    for label, model in TRADE_TABLE_SPECS:
        span = _load_trade_span(
            uri,
            label,
            model.__tablename__,
            symbol,
            with_count=with_count,
        )
        spans_trade.append(span)
        _print_trade_span(span)
    print()

    old_span = spans_trade[0]
    trade_2_span = spans_trade[1]

    print('--- Trade boundary ---')
    _trade_id_gap(uri, symbol)
    print()

    if old_span.max_trade_id is not None:
        print('--- 1ms era split ---')
        if args.quick:
            print('    (пропуск в --quick: полный GROUP BY по 1ms долгий)')
        else:
            _era_split_1ms(uri, symbol, old_span.max_trade_id)
        print()

    print('--- Candles (key TF) ---')
    key_tfs = ('1ms', '1s', '1d')
    candle_1ms_max_end: int | None = None
    for tf, model in CANDLE_TABLE_SPECS:
        if tf not in key_tfs:
            continue
        span = _load_candle_span(
            uri,
            tf,
            model.__tablename__,
            symbol,
            with_count=with_count,
        )
        _print_candle_span(span)
        if tf == '1ms':
            candle_1ms_max_end = span.max_trade_id
        if tf == '1d' and span.row_count is not None:
            if span.min_ts_ms is not None and span.max_ts_ms is not None:
                cal_days = _calendar_days_span(span.min_ts_ms, span.max_ts_ms)
                print(f'    1d span vs rows: ~{cal_days} day range, {span.row_count} rows')
    print()

    _ds4_lag_vs_trades(
        uri,
        symbol,
        old_span.max_trade_id,
        trade_2_span.max_trade_id,
        candle_1ms_max_end,
    )
    print()

    print('--- 1d calendar ---')
    _1d_per_year(uri, symbol)
    print()
    _1d_vs_trade_years(uri, symbol, old_span, trade_2_span)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)