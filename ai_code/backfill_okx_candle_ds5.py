#!/usr/bin/env python3
"""
Полный прогон каскада ds5 (10ms…1d) после truncate или отставания.

По умолчанию один source-батч (100k) = один subprocess.

Запуск:
  python3 -m ai_code.truncate_okx_candle_ds5_tables --yes
  python3 -m ai_code.backfill_okx_candle_ds5
  python3 -m ai_code.backfill_okx_candle_ds5 ETH_USDT
  python3 -m ai_code.backfill_okx_candle_ds5 ETH_USDT --in-process
  python3 -m ai_code.backfill_okx_candle_ds5 ETH_USDT --from-step 3
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import subprocess
import sys
import traceback

from ai_code.ds5_cascade_state import (
    discard_all_ds5_cascade_state,
)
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
from main.save_final_data_set_5.cascade_steps import (
    CASCADE_STEPS,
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

_WORKER_MODULE = 'ai_code.backfill_okx_candle_ds5_batch'
_WORKER_CHILD_ENV = 'OKX_DS5_BATCH_WORKER'

_DEFAULT_SYMBOLS = [
    SymbolId.BTC_USDT,
    SymbolId.ETH_USDT,
]


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        'symbol_id',
        nargs='?',
        default=None,
    )
    parser.add_argument(
        '--from-step',
        type=int,
        default=0,
        metavar='N',
        help='Индекс каскада 0=1ms→10ms … 9=12h→1d',
    )
    parser.add_argument(
        '--to-step',
        type=int,
        default=None,
        metavar='N',
        help='Включительно; default: последний',
    )
    parser.add_argument(
        '--in-process',
        action='store_true',
        help='Без subprocess (быстрее, растёт RSS)',
    )
    parser.add_argument(
        '--fresh',
        action='store_true',
        help='Сбросить pickle ds5 перед стартом символа',
    )
    parser.add_argument(
        '--upsert',
        action='store_true',
        help='ON CONFLICT UPDATE (медленно; после truncate не нужен)',
    )
    return parser.parse_args()


def _run_step_via_subprocess(
        symbol_id: SymbolId,
        step_index: int,
        *,
        force_upsert: bool,
) -> None:
    argv = [
        sys.executable,
        '-m',
        _WORKER_MODULE,
        symbol_id.name,
        str(step_index),
    ]
    if force_upsert:
        argv.append('--upsert')
    env = {**os.environ, _WORKER_CHILD_ENV: '1'}
    pass_n = 0
    while True:
        pass_n += 1
        logger.info(
            f'{symbol_id.name} step {step_index}: worker pass {pass_n}',
        )
        result = subprocess.run(argv, env=env, check=False)
        if result.returncode == 0:
            return
        if result.returncode == EXIT_SUBPROCESS_PAUSED:
            continue
        raise RuntimeError(
            f'ds5 worker failed step={step_index} code={result.returncode}',
        )


async def _run_step_in_process(
        symbol_id: SymbolId,
        step_index: int,
        *,
        prefer_plain_insert: bool,
        force_upsert: bool,
) -> None:
    step = cascade_step_by_index(step_index)
    _, target_schema, _, _ = step
    ctx = await load_or_init_cascade_state(symbol_id, target_schema)
    batches = 0
    while True:
        outcome, ctx = await run_one_cascade_batch(
            symbol_id,
            step,
            ctx,
            prefer_plain_insert=prefer_plain_insert,
            force_upsert=force_upsert,
        )
        batches += 1
        if outcome == CascadeBatchOutcome.STEP_COMPLETE:
            logger.info(
                f'{symbol_id.name} step {step_index}:'
                f' {target_schema.__tablename__} done'
                f' ({batches} batches)',
            )
            return


async def _backfill_symbol(
        symbol_id: SymbolId,
        *,
        from_step: int,
        to_step: int,
        in_process: bool,
        prefer_plain_insert: bool,
        force_upsert: bool,
) -> None:
    try:
        for step_index in range(from_step, to_step + 1):
            if in_process:
                await _run_step_in_process(
                    symbol_id,
                    step_index,
                    prefer_plain_insert=prefer_plain_insert,
                    force_upsert=force_upsert,
                )
            else:
                _run_step_via_subprocess(
                    symbol_id,
                    step_index,
                    force_upsert=force_upsert,
                )
    finally:
        await dispose_ds5_engine()


def main() -> None:
    args = _parse_args()
    if args.symbol_id is None:
        symbols = _DEFAULT_SYMBOLS
    else:
        try:
            symbols = [SymbolId[args.symbol_id]]
        except KeyError:
            valid = [s.name for s in SymbolId]
            logger.error(f'Invalid symbol_id {args.symbol_id!r}. Valid: {valid}')
            sys.exit(1)

    from_step = args.from_step
    to_step = args.to_step
    if to_step is None:
        to_step = len(CASCADE_STEPS) - 1
    if from_step < 0 or to_step >= len(CASCADE_STEPS) or from_step > to_step:
        logger.error(
            f'step range {from_step}..{to_step} invalid (0..{len(CASCADE_STEPS) - 1})',
        )
        sys.exit(1)

    mode = 'in-process' if args.in_process else 'subprocess'
    logger.info(
        f'ds5 backfill mode={mode}, steps {from_step}..{to_step}',
    )

    for symbol_id in symbols:
        if args.fresh:
            discard_all_ds5_cascade_state(symbol_id)
        asyncio.run(
            _backfill_symbol(
                symbol_id,
                from_step=from_step,
                to_step=to_step,
                in_process=args.in_process,
                prefer_plain_insert=not args.upsert,
                force_upsert=args.upsert,
            ),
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