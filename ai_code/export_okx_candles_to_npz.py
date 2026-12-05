#!/usr/bin/env python3
"""
Экспорт свечей okx_candle_* (ds4 + ds5) в NPZ.

Для каждого таймфрейма — отдельный файл в output/:
  {symbol_prefix}_candle_{tf}_{start_m}M_to_{end_m}M.npz

Запуск:
  python3 -m ai_code.export_okx_candles_to_npz BTC_USDT 0 1000000
  python3 -m ai_code.export_okx_candles_to_npz BTC_USDT 0 1000000 --timeframe 1ms --timeframe 1d
"""

import argparse
import logging
import os
import sys
import traceback

import numpy as np
import polars

from enumerations import (
    SymbolId,
)
from ai_code.okx_candle_tables import (
    CANDLE_TABLE_SPECS,
    postgres_database_uri,
    query_df,
    resolve_timeframe_label,
)
from main.offline_inference.atomic_io import (
    atomic_write_npz,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

_DEFAULT_OUTPUT_DIR = 'output'


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            'Export okx_candle_* tables to compressed NPZ '
            '(one file per timeframe).'
        ),
    )
    parser.add_argument(
        'symbol_id',
        type=str,
        help='Symbol id, e.g. BTC_USDT',
    )
    parser.add_argument(
        'offset',
        type=int,
        help='SQL OFFSET (rows to skip)',
    )
    parser.add_argument(
        'limit',
        type=int,
        help='SQL LIMIT (max rows per table)',
    )
    parser.add_argument(
        '--output-dir',
        type=str,
        default=_DEFAULT_OUTPUT_DIR,
        help=f'Directory for .npz files (default: {_DEFAULT_OUTPUT_DIR})',
    )
    parser.add_argument(
        '--timeframe',
        action='append',
        dest='timeframes',
        metavar='TF',
        help='Export only this TF (1ms, 10ms, …, 1d). Repeatable.',
    )
    return parser.parse_args()


def _symbol_prefix(symbol_id: SymbolId) -> str:
    return symbol_id.name.split('_')[0].lower()


def _output_path(
        output_dir: str,
        symbol_id: SymbolId,
        tf_label: str,
        offset: int,
        limit: int,
) -> str:
    prefix = _symbol_prefix(symbol_id)
    start_m = offset // 1_000_000
    end_m = (offset + limit) // 1_000_000
    name = f'{prefix}_candle_{tf_label}_{start_m}M_to_{end_m}M.npz'
    return os.path.join(output_dir, name)


def _build_export_query(
        tablename: str,
        symbol_id: SymbolId,
        offset: int,
        limit: int,
) -> str:
    return (
        'SELECT *'
        f' FROM {tablename}'
        ' WHERE'
        f' symbol_id = {symbol_id.name!r}'
        ' ORDER BY'
        ' symbol_id ASC'
        ', ts_ms ASC'
        f' OFFSET {offset}'
        f' LIMIT {limit}'
        ';'
    )


def _polars_to_npz_arrays(df: polars.DataFrame) -> dict[str, np.ndarray]:
    arrays: dict[str, np.ndarray] = {}
    for name in df.columns:
        series = df[name]
        dtype = series.dtype
        if dtype in (polars.Utf8, polars.String):
            arrays[name] = np.asarray(series.to_list(), dtype=object)
        elif isinstance(dtype, polars.datatypes.Decimal):
            arrays[name] = series.cast(polars.Float64).to_numpy()
        else:
            arrays[name] = series.to_numpy()
    return arrays


def _export_one_timeframe(
        symbol_id: SymbolId,
        tf_label: str,
        model: type,
        offset: int,
        limit: int,
        output_dir: str,
        uri: str,
) -> None:
    tablename = model.__tablename__
    query = _build_export_query(
        tablename,
        symbol_id,
        offset,
        limit,
    )
    logger.info(f'Fetching {tablename}...')
    df = query_df(uri, query)
    out_path = _output_path(
        output_dir,
        symbol_id,
        tf_label,
        offset,
        limit,
    )
    arrays = _polars_to_npz_arrays(df)
    arrays['row_count'] = np.asarray([df.height], dtype=np.int64)
    logger.info(f'Writing {df.height} rows to {out_path}')
    atomic_write_npz(out_path, **arrays)


def main() -> None:
    args = _parse_args()
    try:
        symbol_id = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        sys.exit(1)
    if args.offset < 0:
        logger.error('offset must be >= 0')
        sys.exit(1)
    if args.limit <= 0:
        logger.error('limit must be > 0')
        sys.exit(1)

    if args.timeframes:
        specs: list[tuple[str, type]] = []
        for tf in args.timeframes:
            model = resolve_timeframe_label(tf)
            specs.append((tf, model))
    else:
        specs = list(CANDLE_TABLE_SPECS)

    uri = postgres_database_uri()
    os.makedirs(args.output_dir, exist_ok=True)

    for tf_label, model in specs:
        _export_one_timeframe(
            symbol_id,
            tf_label,
            model,
            args.offset,
            args.limit,
            args.output_dir,
            uri,
        )

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)