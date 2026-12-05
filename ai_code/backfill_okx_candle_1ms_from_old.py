#!/usr/bin/env python3
"""
Дозаполняет okx_candle_1ms из okx_trade_data_old (эпоха 2021–2024).

По умолчанию каждый trade-батч — отдельный OS-процесс (fetch + aggregate + flush),
состояние pending — pickle в logs/backfill_subprocess_state/.

Запуск:
  python3 -m ai_code.migrate_okx_candle_backfill_indexes   # один раз
  python3 -m ai_code.truncate_okx_candle_old_era_1ms --yes   # при пересборке old
  python3 -m ai_code.backfill_okx_candle_1ms_from_old
  python3 -m ai_code.backfill_okx_candle_1ms_from_old BTC_USDT
  python3 -m ai_code.backfill_okx_candle_1ms_from_old ETH_USDT --insert-only
  python3 -m ai_code.backfill_okx_candle_1ms_from_old ETH_USDT --upsert
  python3 -m ai_code.backfill_okx_candle_1ms_from_old ETH_USDT --in-process

Точечный repair после бага upsert (частичные ms):
  python3 -m ai_code.repair_okx_candle_old_trade_range BTC_USDT \\
    --from-trade-id 358484775 --to-trade-id 358984774 --yes
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import subprocess
import sys
import traceback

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

_BATCH_WORKER_MODULE = 'ai_code.backfill_okx_candle_1ms_from_old_batch'
_WORKER_CHILD_ENV = 'OKX_BACKFILL_BATCH_WORKER'

_DEFAULT_WRITE_BUFFER_ROWS = 25_000

_DEFAULT_SYMBOLS = [
    SymbolId.BTC_USDT,
    SymbolId.ETH_USDT,
]


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description='Backfill okx_candle_1ms from okx_trade_data_old only.',
    )
    parser.add_argument(
        'symbol_id',
        nargs='?',
        default=None,
        help='Single symbol, e.g. BTC_USDT; default: BTC and ETH',
    )
    parser.add_argument(
        '--write-buffer-rows',
        type=int,
        default=_DEFAULT_WRITE_BUFFER_ROWS,
        metavar='N',
        help='Сколько свечей накапливать в RAM перед bulk flush (внутри одного батча)',
    )
    parser.add_argument(
        '--insert-only',
        action='store_true',
        help='Bulk INSERT без UPDATE (после truncate old-эпохи)',
    )
    parser.add_argument(
        '--upsert',
        action='store_true',
        help='Bulk INSERT ON CONFLICT UPDATE (resume поверх существующих ms)',
    )
    parser.add_argument(
        '--in-process',
        action='store_true',
        help='Все батчи в одном процессе (отладка; линейный рост RSS)',
    )
    return parser.parse_args()


def _worker_argv(
        symbol_id: SymbolId,
        args: argparse.Namespace,
) -> list[str]:
    argv = [
        symbol_id.name,
        '--write-buffer-rows',
        str(args.write_buffer_rows),
    ]
    if args.insert_only:
        argv.append('--insert-only')
    elif args.upsert:
        argv.append('--upsert')
    return argv


def _run_symbol_via_subprocess_workers(
        symbol_id: SymbolId,
        args: argparse.Namespace,
) -> None:
    worker_argv = [
        sys.executable,
        '-m',
        _BATCH_WORKER_MODULE,
        *_worker_argv(symbol_id, args),
    ]
    env = {**os.environ, _WORKER_CHILD_ENV: '1'}
    pass_num = 0
    while True:
        pass_num += 1
        logger.info(
            f'{symbol_id.name}: spawn batch worker pass {pass_num}',
        )
        result = subprocess.run(
            worker_argv,
            env=env,
            check=False,
        )
        if result.returncode == 0:
            logger.info(f'{symbol_id.name}: backfill complete')
            return
        if result.returncode == EXIT_SUBPROCESS_PAUSED:
            continue
        raise RuntimeError(
            f'{symbol_id.name}: batch worker failed with exit code {result.returncode}',
        )


async def _run_symbol_in_process(
        symbol_id: SymbolId,
        *,
        insert_only: bool,
        write_buffer_rows: int,
) -> None:
    state = await load_or_init_symbol_state(symbol_id)
    while True:
        outcome, state = await run_one_old_era_trade_batch(
            symbol_id,
            state,
            insert_only=insert_only,
            write_buffer_rows=write_buffer_rows,
        )
        if outcome == BackfillBatchOutcome.COMPLETE:
            logger.info(
                f'{symbol_id.name}: total batches {state.batches_done}',
            )
            return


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

    if args.insert_only and args.upsert:
        logger.error('Use either --insert-only or --upsert, not both')
        sys.exit(1)
    insert_only = args.insert_only
    if not insert_only and not args.upsert:
        logger.info(
            'Default: bulk upsert (ON CONFLICT UPDATE).'
            ' После truncate old используйте --insert-only.',
        )

    for symbol_id in symbols:
        if args.in_process:
            asyncio.run(
                _run_symbol_in_process(
                    symbol_id,
                    insert_only=insert_only,
                    write_buffer_rows=args.write_buffer_rows,
                ),
            )
        else:
            _run_symbol_via_subprocess_workers(symbol_id, args)

    logger.info('Done.')


if __name__ == '__main__':
    try:
        main()
    except Exception as exception:
        logger.error(
            f'Handled exception: {"".join(traceback.format_exception(exception))}'
        )
        sys.exit(1)