import typing

from sqlalchemy.dialects.postgresql import (
    insert as pg_insert,
)
from sqlalchemy.ext.asyncio import (
    AsyncSession,
)

from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
    accumulator_to_row_kwargs,
)

# asyncpg: не более ~32767 bind-параметров; 18 колонок на свечу → ~1800 строк.
_BULK_CHUNK_ROWS = 1_800

_UPDATE_ON_CONFLICT_COLUMNS = (
    'buy_quantity',
    'buy_trades_count',
    'buy_volume',
    'sell_quantity',
    'sell_trades_count',
    'sell_volume',
    'open_price',
    'high_price',
    'low_price',
    'close_price',
    'start_trade_id',
    'end_trade_id',
    'weekday',
    'day_of_month',
    'month',
    'year',
)


def _row_dicts(
        symbol_id: typing.Any,
        rows: typing.Sequence[CandleAccumulator],
) -> list[dict[str, typing.Any]]:
    return [
        accumulator_to_row_kwargs(
            symbol_id,
            accumulator,
        )
        for accumulator in rows
    ]


async def write_candle_rows(
        session_write: AsyncSession,
        target_schema: typing.Type,
        symbol_id: typing.Any,
        rows: typing.Sequence[CandleAccumulator],
        *,
        insert_only: bool = False,
        plain_insert: bool = False,
    ) -> None:
    if not rows:
        return

    row_dicts = _row_dicts(symbol_id, rows)
    for chunk_start in range(
        0,
        len(row_dicts),
        _BULK_CHUNK_ROWS,
    ):
        chunk = row_dicts[chunk_start: chunk_start + _BULK_CHUNK_ROWS]
        stmt = pg_insert(target_schema).values(chunk)
        if plain_insert:
            pass
        elif insert_only:
            stmt = stmt.on_conflict_do_nothing(
                index_elements=[
                    'symbol_id',
                    'ts_ms',
                ],
            )
        else:
            excluded = stmt.excluded
            stmt = stmt.on_conflict_do_update(
                index_elements=[
                    'symbol_id',
                    'ts_ms',
                ],
                set_={
                    column: getattr(excluded, column)
                    for column in _UPDATE_ON_CONFLICT_COLUMNS
                },
            )
        await session_write.execute(stmt)


async def upsert_candle_rows(
        session_write: AsyncSession,
        target_schema: typing.Type,
        symbol_id: typing.Any,
        rows: list[CandleAccumulator],
        last_saved_ts_ms: int | None,
        *,
        insert_only: bool = False,
) -> None:
    _ = last_saved_ts_ms
    await write_candle_rows(
        session_write,
        target_schema,
        symbol_id,
        rows,
        insert_only=insert_only,
    )


class CandleWriteBuffer:
    def __init__(
            self,
            flush_after_rows: int,
    ) -> None:
        self._flush_after_rows = flush_after_rows
        self._rows: list[CandleAccumulator] = []

    def extend(
            self,
            rows: typing.Sequence[CandleAccumulator],
    ) -> None:
        if rows:
            self._rows.extend(rows)

    def should_flush(
            self,
            *,
            force: bool = False,
    ) -> bool:
        if force:
            return bool(self._rows)
        return len(self._rows) >= self._flush_after_rows

    def drain(self) -> list[CandleAccumulator]:
        drained = self._rows
        self._rows = []
        return drained