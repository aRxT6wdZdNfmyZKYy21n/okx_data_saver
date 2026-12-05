#!/usr/bin/env python3
"""
Repair всех ts_ms, где COUNT(trades) > buy+sell в old-эпохе.

Для каждой строки: repair_okx_candle_old_trade_range(min_trade_id..max_trade_id).

Запуск:
  python3 -m ai_code.repair_okx_candle_old_era_ms_mismatches ETH_USDT
  python3 -m ai_code.repair_okx_candle_old_era_ms_mismatches ETH_USDT --under-only
  python3 -m ai_code.repair_okx_candle_old_era_ms_mismatches ETH_USDT --from-parquet logs/eth_under_ms_mismatch.parquet
"""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
import traceback
from pathlib import (
    Path,
)

import polars as pl

from ai_code.list_okx_candle_old_era_ms_mismatches import (
    _mismatch_query,
)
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
        '--from-parquet',
        type=Path,
        default=None,
        help='Пропустить SQL, взять строки из parquet list_okx_candle...',
    )
    parser.add_argument(
        '--over-only',
        action='store_true',
        help='Только candle_n > trade_n (иначе under-only)',
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
    )
    return parser.parse_args()


def _load_df(
        sym: SymbolId,
        args: argparse.Namespace,
        old_max: int,
        uri: str,
) -> pl.DataFrame:
    if args.from_parquet is not None:
        return pl.read_parquet(args.from_parquet)
    over_only = args.over_only
    under_only = not over_only
    logger.info('Mismatch query (may take several minutes)...')
    q = _mismatch_query(
        sym.name,
        old_max,
        over_only=over_only,
        under_only=under_only,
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
    old_max = int(
        query_df(
            uri,
            f"SELECT MAX(trade_id)::bigint AS m"
            f" FROM okx_trade_data_old WHERE symbol_id = '{symbol.name}'",
        ).row(0, named=True)['m'],
    )
    df = _load_df(symbol, args, old_max, uri)
    if df.height == 0:
        logger.info('No mismatched ts_ms — nothing to repair.')
        return

    logger.info(
        f'{symbol.name}: {df.height} ms buckets to repair'
        f', SUM(delta)={int(df["delta"].sum()):,}',
    )

    repaired = 0
    for row in df.iter_rows(named=True):
        if args.dry_run:
            logger.info(
                'dry-run: ts_ms=%s delta=%s',
                row['ts_ms'],
                row['delta'],
            )
            continue
        ts_ms = int(row['ts_ms'])
        logger.info(
            'Repair ts_ms=%s delta=%s',
            ts_ms,
            row['delta'],
        )
        result = subprocess.run(
            [
                sys.executable,
                '-m',
                'ai_code.repair_okx_candle_old_ts_ms',
                symbol.name,
                '--ts-ms',
                str(ts_ms),
                '--yes',
            ],
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f'repair failed for ts_ms={row["ts_ms"]} '
                f'exit={result.returncode}',
            )
        repaired += 1

    logger.info(f'Done. repairs={repaired}')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)