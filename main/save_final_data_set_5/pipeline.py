import typing

from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
    merge_candle_row,
    window_ts_ms,
)


def aggregate_source_candles_into_flushed(
        source_rows: typing.Sequence[typing.Any],
        window_ms: int,
        *,
        utc_calendar_day: bool,
        pending_in: CandleAccumulator | None = None,
        finalize_pending: bool = False,
) -> tuple[list[CandleAccumulator], CandleAccumulator | None]:
    flushed: list[CandleAccumulator] = []
    accumulator = pending_in
    current_window_ts: int | None = None
    if accumulator is not None:
        current_window_ts = accumulator.ts_ms

    for row in source_rows:
        bucket_ts = window_ts_ms(
            row.ts_ms,
            window_ms,
            utc_calendar_day=utc_calendar_day,
        )

        if current_window_ts is None:
            current_window_ts = bucket_ts
            accumulator = merge_candle_row(
                None,
                row,
                bucket_ts,
            )
        elif bucket_ts > current_window_ts:
            assert accumulator is not None
            flushed.append(accumulator)
            current_window_ts = bucket_ts
            accumulator = merge_candle_row(
                None,
                row,
                bucket_ts,
            )
        elif bucket_ts == current_window_ts:
            accumulator = merge_candle_row(
                accumulator,
                row,
                bucket_ts,
            )

    pending_out = accumulator
    if finalize_pending and accumulator is not None:
        flushed.append(accumulator)
        pending_out = None
    return flushed, pending_out