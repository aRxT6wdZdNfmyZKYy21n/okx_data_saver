"""
Загрузка DataFrame из Postgres через connectorx в дочернем процессе.

Обход известной утечки/роста RSS polars при повторных read_database_uri в одном
процессе (долгие backfill-диагностики, anti-join, export).
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import tempfile
from pathlib import (
    Path,
)

import polars

logger = logging.getLogger(__name__)

_ENV_IN_PROCESS = 'OKX_POLARS_IN_PROCESS'

EXIT_SUBPROCESS_PAUSED = 10
_CHILD_ENV = 'OKX_BACKFILL_CHILD'

DEFAULT_SUBPROCESS_EVERY_BATCHES = 50


def polars_queries_in_process() -> bool:
    return os.environ.get(_ENV_IN_PROCESS, '').strip() in (
        '1',
        'true',
        'yes',
    )


def query_database_uri_isolated(
        uri: str,
        query: str,
        *,
        timeout_s: float | None = None,
) -> polars.DataFrame:
    if polars_queries_in_process():
        return polars.read_database_uri(
            engine='connectorx',
            query=query,
            uri=uri,
        )

    fd, out_path = tempfile.mkstemp(suffix='.parquet', prefix='okx_polars_')
    os.close(fd)
    path = Path(out_path)
    try:
        payload = json.dumps(
            {
                'uri': uri,
                'query': query,
                'output_path': out_path,
            },
        )
        result = subprocess.run(
            [
                sys.executable,
                '-m',
                'ai_code.polars_subprocess_worker',
            ],
            input=payload.encode('utf-8'),
            capture_output=True,
            timeout=timeout_s,
            check=False,
        )
        if result.returncode != 0:
            stderr = result.stderr.decode('utf-8', errors='replace')
            raise RuntimeError(
                f'polars_subprocess_worker failed (code {result.returncode}): {stderr}',
            )
        return polars.read_parquet(out_path)
    finally:
        path.unlink(missing_ok=True)


def run_module_batches_in_subprocess(
        module: str,
        argv_tail: list[str],
        *,
        batch_limit: int,
        log_complete_marker: str,
        paused_exit_code: int = EXIT_SUBPROCESS_PAUSED,
) -> None:
    """
    Рестартует `python -m <module> ... --max-batches N` пока модуль не завершит символ.

    Дочерний процесс должен выйти с paused_exit_code, если осталась работа.
    """
    if batch_limit <= 0:
        raise ValueError('batch_limit must be > 0 when using subprocess isolation')

    child_argv_base = [
        sys.executable,
        '-m',
        module,
        *argv_tail,
        '--max-batches',
        str(batch_limit),
    ]
    pass_num = 0
    while True:
        pass_num += 1
        env = {**os.environ, _CHILD_ENV: '1'}
        logger.info(
            f'Subprocess pass {pass_num} ({batch_limit} batches max):'
            f' {" ".join(child_argv_base)}',
        )
        result = subprocess.run(
            child_argv_base,
            env=env,
            check=False,
        )
        if result.returncode == 0:
            logger.info('Subprocess isolation: %s', log_complete_marker)
            return
        if result.returncode == paused_exit_code:
            continue
        raise RuntimeError(
            f'{module} subprocess failed with exit code {result.returncode}',
        )


def should_run_as_backfill_child() -> bool:
    return os.environ.get(_CHILD_ENV) == '1'


def delegate_long_module_to_subprocess_loops(
        *,
        module: str,
        argv_tail: list[str],
        subprocess_every_batches: int,
        complete_message: str,
) -> bool:
    """
    True — родитель завершил цикл fork+wait, caller должен выйти.
    False — продолжать in-process (уже child или isolation выключена).
    """
    if subprocess_every_batches <= 0:
        return False
    if should_run_as_backfill_child():
        return False
    run_module_batches_in_subprocess(
        module,
        argv_tail,
        batch_limit=subprocess_every_batches,
        log_complete_marker=complete_message,
    )
    return True