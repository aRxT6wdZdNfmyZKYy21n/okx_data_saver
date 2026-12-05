#!/usr/bin/env python3
"""
Воркер: connectorx + polars.read_database_uri в отдельном процессе.

Читает JSON со stdin: {"uri": "...", "query": "...", "output_path": "..."}
Пишет результат в parquet по output_path, exit 0.
"""

from __future__ import annotations

import json
import sys
import traceback

import polars


def _main() -> None:
    raw = sys.stdin.read()
    payload = json.loads(raw)
    uri = payload['uri']
    query = payload['query']
    output_path = payload['output_path']

    df = polars.read_database_uri(
        engine='connectorx',
        query=query,
        uri=uri,
    )
    df.write_parquet(output_path)


if __name__ == '__main__':
    try:
        _main()
    except Exception as exception:
        sys.stderr.write(''.join(traceback.format_exception(exception)))
        sys.exit(1)