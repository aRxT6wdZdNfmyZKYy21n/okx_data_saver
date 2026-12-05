import typing

from main.save_final_data_set_4.aggregation import (
    accumulator_has_trades,
    merge_trade,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)


def merge_trades_into_pending(
        trades: typing.Sequence[typing.Any],
        pending: dict[int, CandleAccumulator],
) -> set[int]:
    touched_ts: set[int] = set()
    for trade in trades:
        bucket_ts_ms = int(trade.timestamp_ms)
        touched_ts.add(bucket_ts_ms)
        pending[bucket_ts_ms] = merge_trade(
            pending.get(bucket_ts_ms),
            trade,
            bucket_ts_ms,
        )
    return touched_ts


def flush_complete_pending_buckets(
        pending: dict[int, CandleAccumulator],
        max_trade_id_for_ts: dict[int, int],
) -> list[CandleAccumulator]:
    flushed: list[CandleAccumulator] = []
    completed_ts: list[int] = []
    for ts_ms, accumulator in pending.items():
        max_trade_id = max_trade_id_for_ts[ts_ms]
        if accumulator.end_trade_id == max_trade_id:
            flushed.append(accumulator)
            completed_ts.append(ts_ms)
    for ts_ms in completed_ts:
        del pending[ts_ms]
    flushed.sort(key=lambda row: row.ts_ms)
    return flushed


def flush_all_pending(
        pending: dict[int, CandleAccumulator],
) -> list[CandleAccumulator]:
    flushed = sorted(
        pending.values(),
        key=lambda row: row.ts_ms,
    )
    pending.clear()
    return flushed


def aggregate_trades_into_flushed_candles(
        trades: typing.Sequence[typing.Any],
        *,
        finalize_open_tail: bool = False,
) -> list[CandleAccumulator]:
    """
    Один проход по trades в памяти (без SQL).

    Сделки с одним timestamp_ms могут идти не подряд по trade_id — держим
    открытые bucket'ы в словаре, а не сбрасываем свечу при смене ts.
    """
    pending: dict[int, CandleAccumulator] = {}
    merge_trades_into_pending(trades, pending)
    if not trades:
        return []

    if finalize_open_tail:
        return flush_all_pending(pending)

    last_bucket_ts_ms = int(trades[-1].timestamp_ms)
    flushed: list[CandleAccumulator] = []
    for ts_ms in sorted(pending):
        if ts_ms != last_bucket_ts_ms:
            flushed.append(pending[ts_ms])
    return flushed


def process_old_era_trade_batch(
        trades: typing.Sequence[typing.Any],
        pending: dict[int, CandleAccumulator],
        max_trade_id_for_ts: dict[int, int],
        *,
        finalize_all: bool,
) -> list[CandleAccumulator]:
    if trades:
        merge_trades_into_pending(trades, pending)

    if finalize_all:
        return flush_all_pending(pending)

    if not max_trade_id_for_ts:
        return []

    subset = {
        ts_ms: max_trade_id_for_ts[ts_ms]
        for ts_ms in max_trade_id_for_ts
        if ts_ms in pending
    }
    return flush_complete_pending_buckets(pending, subset)