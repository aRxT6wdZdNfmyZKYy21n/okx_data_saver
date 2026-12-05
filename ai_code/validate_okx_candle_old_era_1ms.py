#!/usr/bin/env python3
"""
Быстрая проверка old-эпохи в okx_candle_1ms vs okx_trade_data_old.

Не пересчитывает 280M сделок целиком:
  1) SUM(buy_trades_count + sell_trades_count) по old-эпохе vs COUNT(*) trades
  2) MAX(end_trade_id) old-эпохи vs MAX(old.trade_id)
  3) опционально --sample: сверка случайных ts_ms с агрегатом по trades

Запуск:
  python3 -m ai_code.validate_okx_candle_old_era_1ms BTC_USDT
  python3 -m ai_code.validate_okx_candle_old_era_1ms BTC_USDT --sample 30
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
import traceback
from decimal import (
    Decimal,
)

import polars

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
    parser = argparse.ArgumentParser(
        description='Validate old-era 1ms candles vs okx_trade_data_old.',
    )
    parser.add_argument(
        'symbol_id',
        type=str,
    )
    parser.add_argument(
        '--sample',
        type=int,
        default=0,
        metavar='N',
        help='Compare N random old-era ts_ms rows to trades (0 = skip)',
    )
    parser.add_argument(
        '--seed',
        type=int,
        default=42,
    )
    return parser.parse_args()


def _global_check(uri: str, sym: str, old_max: int) -> bool:
    query = (
        'SELECT'
        ' (SELECT COUNT(*)::bigint FROM okx_trade_data_old'
        f" WHERE symbol_id = '{sym}') AS trade_rows"
        ', (SELECT COALESCE(SUM(buy_trades_count + sell_trades_count), 0)::bigint'
        ' FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}) AS candle_trade_rows"
        ', (SELECT MAX(end_trade_id)::bigint FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}) AS candle_max_end"
        f', {old_max}::bigint AS old_max_trade_id'
        ';'
    )
    df = query_df(uri, query)
    row = df.row(0, named=True)
    trade_rows = int(row['trade_rows'])
    candle_trade_rows = int(row['candle_trade_rows'])
    candle_max_end = row['candle_max_end']
    candle_max_end = int(candle_max_end) if candle_max_end is not None else None

    print('=== Global old-era check ===')
    print(f'  trades COUNT(*)              = {trade_rows:,}')
    print(f'  candles SUM(trade counts)    = {candle_trade_rows:,}')
    diff = trade_rows - candle_trade_rows
    print(f'  delta (trades - candles)     = {diff:,}')
    print(f'  MAX(candle.end_trade_id)     = {candle_max_end}')
    print(f'  MAX(old.trade_id)            = {old_max}')

    ok = True
    if candle_max_end is None or candle_max_end < old_max:
        print('  FAIL: 1ms old-эпоха не догнана по end_trade_id')
        ok = False
    if diff != 0:
        print(
            '  FAIL: число сделок в свечах != числу строк в trades'
            ' (типичный признак батч-бага или незавершённого backfill)',
        )
        ok = False
    else:
        print('  OK: суммарное число сделок в old-свечах совпадает')

    return ok


def _load_candle(uri: str, sym: str, ts_ms: int) -> dict | None:
    query = (
        'SELECT'
        ' buy_quantity, buy_trades_count, buy_volume'
        ', sell_quantity, sell_trades_count, sell_volume'
        ', open_price, high_price, low_price, close_price'
        ', start_trade_id, end_trade_id'
        ' FROM okx_candle_1ms'
        ' WHERE'
        f" symbol_id = '{sym}'"
        f' AND ts_ms = {ts_ms}'
        ' LIMIT 1'
        ';'
    )
    df = query_df(uri, query)
    if df.height == 0:
        return None
    return df.row(0, named=True)


def _load_trades_for_ts(uri: str, sym: str, ts_ms: int, old_max: int) -> list:
    query = (
        'SELECT trade_id, timestamp_ms, price, quantity, is_buy'
        ' FROM okx_trade_data_old'
        ' WHERE'
        f" symbol_id = '{sym}'"
        f' AND timestamp_ms = {ts_ms}'
        f' AND trade_id <= {old_max}'
        ' ORDER BY trade_id ASC'
        ';'
    )
    df = query_df(uri, query)
    rows = []
    for row in df.iter_rows(named=True):
        rows.append(row)
    return rows


def _trade_rows_to_flushed(trade_rows: list) -> list:
    class _T:
        pass

    trades = []
    for row in trade_rows:
        t = _T()
        t.trade_id = int(row['trade_id'])
        t.timestamp_ms = int(row['timestamp_ms'])
        t.price = Decimal(str(row['price']))
        t.quantity = Decimal(str(row['quantity']))
        t.is_buy = bool(row['is_buy'])
        trades.append(t)
    return aggregate_trades_into_flushed_candles(trades)


def _sample_check(uri: str, sym: str, old_max: int, n: int, seed: int) -> bool:
    query = (
        'SELECT ts_ms FROM okx_candle_1ms'
        f" WHERE symbol_id = '{sym}' AND end_trade_id <= {old_max}"
        ' ORDER BY random()'
        f' LIMIT {n * 3}'
        ';'
    )
    df = query_df(uri, query)
    if df.height == 0:
        print('  (нет old-свечей для sample)')
        return False

    rng = random.Random(seed)
    ts_list = [int(x) for x in df['ts_ms'].to_list()]
    rng.shuffle(ts_list)
    ts_list = ts_list[:n]

    print(f'=== Sample check ({len(ts_list)} ts_ms) ===')
    mismatches = 0
    for ts_ms in ts_list:
        candle = _load_candle(uri, sym, ts_ms)
        trades = _load_trades_for_ts(uri, sym, ts_ms, old_max)
        if candle is None:
            print(f'  FAIL ts_ms={ts_ms}: нет свечи')
            mismatches += 1
            continue
        if not trades:
            print(f'  FAIL ts_ms={ts_ms}: нет trades')
            mismatches += 1
            continue

        flushed = _trade_rows_to_flushed(trades)
        if len(flushed) != 1:
            print(
                f'  WARN ts_ms={ts_ms}: trades дали {len(flushed)} flush'
                ' (ожидали 1 ms bucket)',
            )
            mismatches += 1
            continue
        acc = flushed[0]
        if (
            acc.buy_trades_count != int(candle['buy_trades_count'])
            or acc.sell_trades_count != int(candle['sell_trades_count'])
            or acc.start_trade_id != int(candle['start_trade_id'])
            or acc.end_trade_id != int(candle['end_trade_id'])
        ):
            print(
                f'  FAIL ts_ms={ts_ms}:'
                f' candle counts'
                f' {candle["buy_trades_count"]}+{candle["sell_trades_count"]}'
                f' trade_ids {candle["start_trade_id"]}..{candle["end_trade_id"]}'
                f' vs recomputed'
                f' {acc.buy_trades_count}+{acc.sell_trades_count}'
                f' {acc.start_trade_id}..{acc.end_trade_id}',
            )
            mismatches += 1
        else:
            logger.debug(f'OK ts_ms={ts_ms}')

    if mismatches == 0:
        print(f'  OK: все {len(ts_list)} sample совпали')
        return True
    print(f'  FAIL: {mismatches} / {len(ts_list)} расхождений')
    return False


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
        f" WHERE symbol_id = '{sym}';",
    )
    old_max = old_max_df.row(0, named=True)['m']
    if old_max is None:
        logger.error('No old trades')
        sys.exit(1)
    old_max = int(old_max)

    print(f'--- {sym} old_max_trade_id={old_max} ---\n')

    global_ok = _global_check(uri, sym, old_max)
    sample_ok = True
    if args.sample > 0:
        print()
        sample_ok = _sample_check(uri, sym, old_max, args.sample, args.seed)

    print()
    if global_ok and sample_ok:
        logger.info('Validation PASSED (within checks performed).')
        sys.exit(0)
    logger.error('Validation FAILED — см. вывод выше.')
    sys.exit(1)


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)