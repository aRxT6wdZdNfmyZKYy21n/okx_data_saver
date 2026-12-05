#!/usr/bin/env python3
"""
Worker: ровно один trade-батч backfill (fetch → aggregate → flush → exit).

Запускается родителем `backfill_okx_candle_1ms_from_old`, не вручную.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import traceback

from ai_code.backfill_okx_candle_old_db import (
    dispose_backfill_engine,
)
from ai_code.backfill_okx_candle_old_1ms_lib import (
    BackfillBatchOutcome,
    load_or_init_symbol_state,
    run_one_old_era_trade_batch,
)
from ai_code.polars_subprocess import (
    EXIT_SUBPROCESS_PAUSED,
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

_DEFAULT_WRITE_BUFFER_ROWS = 25_000


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument('symbol_id', type=str)
    parser.add_argument(
        '--write-buffer-rows',
        type=int,
        default=_DEFAULT_WRITE_BUFFER_ROWS,
    )
    parser.add_argument('--insert-only', action='store_true')
    parser.add_argument('--upsert', action='store_true')
    return parser.parse_args()


async def _async_main(args: argparse.Namespace) -> int:
    try:
        symbol_id = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        return 1

    insert_only = args.insert_only
    try:
        state = await load_or_init_symbol_state(symbol_id)
        outcome, _ = await run_one_old_era_trade_batch(
            symbol_id,
            state,
            insert_only=insert_only,
            write_buffer_rows=args.write_buffer_rows,
        )
        if outcome == BackfillBatchOutcome.COMPLETE:
            return 0
        return EXIT_SUBPROCESS_PAUSED
    finally:
        await dispose_backfill_engine()


def main() -> None:
    args = _parse_args()
    if args.insert_only and args.upsert:
        logger.error('Use either --insert-only or --upsert, not both')
        sys.exit(1)
    exit_code = asyncio.run(_async_main(args))
    sys.exit(exit_code)


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)