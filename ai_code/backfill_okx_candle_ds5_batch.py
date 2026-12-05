#!/usr/bin/env python3
"""Worker: один source-батч одного каскад-шага ds5."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import traceback

from ai_code.polars_subprocess import (
    EXIT_SUBPROCESS_PAUSED,
)
from enumerations import (
    SymbolId,
)
from main.save_final_data_set_5.cascade_batch import (
    CascadeBatchOutcome,
    cascade_step_by_index,
    load_or_init_cascade_state,
    run_one_cascade_batch,
)
from main.save_final_data_set_5.ds5_db import (
    dispose_ds5_engine,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument('symbol_id', type=str)
    parser.add_argument('step_index', type=int)
    parser.add_argument('--upsert', action='store_true')
    return parser.parse_args()


async def _async_main(args: argparse.Namespace) -> int:
    try:
        symbol_id = SymbolId[args.symbol_id]
    except KeyError:
        valid = [s.name for s in SymbolId]
        logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
        return 1

    step = cascade_step_by_index(args.step_index)
    _, target_schema, _, _ = step
    try:
        ctx = await load_or_init_cascade_state(symbol_id, target_schema)
        outcome, _ = await run_one_cascade_batch(
            symbol_id,
            step,
            ctx,
            prefer_plain_insert=not args.upsert,
            force_upsert=args.upsert,
        )
        if outcome == CascadeBatchOutcome.STEP_COMPLETE:
            return 0
        return EXIT_SUBPROCESS_PAUSED
    finally:
        await dispose_ds5_engine()


def main() -> None:
    args = _parse_args()
    sys.exit(asyncio.run(_async_main(args)))


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)