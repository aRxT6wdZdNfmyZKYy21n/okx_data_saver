import typing

from sqlalchemy import (
    and_,
    func,
    select,
    text,
)
from sqlalchemy.ext.asyncio import (
    AsyncSession,
)

from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)
from main.save_trades.schemas import (
    OKXTradeDataOld,
)

_old_era_pending_ms_buckets: dict[SymbolId, dict[int, CandleAccumulator]] = {}

_old_era_max_trade_id_cache: dict[SymbolId, dict[int, int]] = {}

_MAX_TRADE_ID_PER_TS_MS_CHUNK = 4_096


def old_era_pending_buckets(
        symbol_id: SymbolId,
) -> dict[int, CandleAccumulator]:
    if symbol_id not in _old_era_pending_ms_buckets:
        _old_era_pending_ms_buckets[symbol_id] = {}
    return _old_era_pending_ms_buckets[symbol_id]


def clear_old_era_pending_buckets(
        symbol_id: SymbolId,
) -> None:
    _old_era_pending_ms_buckets.pop(symbol_id, None)


def old_era_max_trade_id_cache(
        symbol_id: SymbolId,
) -> dict[int, int]:
    if symbol_id not in _old_era_max_trade_id_cache:
        _old_era_max_trade_id_cache[symbol_id] = {}
    return _old_era_max_trade_id_cache[symbol_id]


def clear_old_era_max_trade_id_cache(
        symbol_id: SymbolId,
) -> None:
    _old_era_max_trade_id_cache.pop(symbol_id, None)


def clear_old_era_aggregation_state(
        symbol_id: SymbolId,
) -> None:
    clear_old_era_pending_buckets(symbol_id)
    clear_old_era_max_trade_id_cache(symbol_id)

EraLastCandle = typing.NamedTuple(
    'EraLastCandle',
    [
        ('ts_ms', int),
        ('start_trade_id', int),
        ('end_trade_id', int),
    ],
)


async def max_old_trade_id(
        session: AsyncSession,
        symbol_id: SymbolId,
) -> int | None:
    result = await session.execute(
        select(
            func.max(OKXTradeDataOld.trade_id),
        ).where(
            OKXTradeDataOld.symbol_id == symbol_id,
        ),
    )
    value = result.scalar_one()
    if value is None:
        return None
    return int(value)


async def last_candle_for_era(
        session: AsyncSession,
        symbol_id: SymbolId,
        old_max_trade_id: int,
        *,
        old_era: bool,
) -> EraLastCandle | None:
    if old_era:
        bound = OKXCandle1ms.end_trade_id <= old_max_trade_id
    else:
        bound = OKXCandle1ms.end_trade_id > old_max_trade_id

    result = await session.execute(
        select(
            OKXCandle1ms.ts_ms,
            OKXCandle1ms.start_trade_id,
            OKXCandle1ms.end_trade_id,
        ).where(
            and_(
                OKXCandle1ms.symbol_id == symbol_id,
                bound,
            ),
        ).order_by(
            OKXCandle1ms.end_trade_id.desc(),
        ).limit(
            1,
        ),
    )
    row = result.one_or_none()
    if row is None:
        return None
    return EraLastCandle(
        int(row[0]),
        int(row[1]),
        int(row[2]),
    )


async def old_era_has_pending_trades(
        session: AsyncSession,
        symbol_id: SymbolId,
        old_max_trade_id: int,
) -> bool:
    last_candle = await last_candle_for_era(
        session,
        symbol_id,
        old_max_trade_id,
        old_era=True,
    )
    if last_candle is None:
        max_end = None
    else:
        max_end = last_candle.end_trade_id
    if max_end is None:
        where_expression = OKXTradeDataOld.symbol_id == symbol_id
    else:
        where_expression = and_(
            OKXTradeDataOld.symbol_id == symbol_id,
            OKXTradeDataOld.trade_id > max_end,
            OKXTradeDataOld.trade_id <= old_max_trade_id,
        )

    result = await session.execute(
        select(
            OKXTradeDataOld.trade_id,
        ).where(
            where_expression,
        ).limit(
            1,
        ),
    )
    return result.scalar_one_or_none() is not None


async def max_trade_id_per_timestamp_ms(
        session: AsyncSession,
        symbol_id: SymbolId,
        timestamp_ms_values: typing.AbstractSet[int],
        *,
        trade_id_cap: int | None = None,
) -> dict[int, int]:
    if not timestamp_ms_values:
        return {}
    # DISTINCT ON: оптимально с (symbol_id, timestamp_ms, trade_id DESC)
    timestamp_list = list(timestamp_ms_values)
    max_by_ts: dict[int, int] = {}
    trade_cap_sql = (
        ''
        if trade_id_cap is None
        else ' AND trade_id <= :trade_id_cap'
    )
    query = text(
        'SELECT DISTINCT ON (timestamp_ms)'
        ' timestamp_ms, trade_id AS max_trade_id'
        ' FROM okx_trade_data_old'
        ' WHERE symbol_id = :symbol_id'
        f' AND timestamp_ms = ANY(CAST(:ts_chunk AS bigint[])){trade_cap_sql}'
        ' ORDER BY timestamp_ms, trade_id DESC',
    )
    for chunk_start in range(
        0,
        len(timestamp_list),
        _MAX_TRADE_ID_PER_TS_MS_CHUNK,
    ):
        chunk = timestamp_list[
            chunk_start:chunk_start + _MAX_TRADE_ID_PER_TS_MS_CHUNK
        ]
        params: dict[str, typing.Any] = {
            'symbol_id': symbol_id.name,
            'ts_chunk': chunk,
        }
        if trade_id_cap is not None:
            params['trade_id_cap'] = trade_id_cap
        result = await session.execute(
            query,
            params,
        )
        for row in result.all():
            max_by_ts[int(row[0])] = int(row[1])
    return max_by_ts


async def ensure_old_era_max_trade_id_cached(
        session: AsyncSession,
        symbol_id: SymbolId,
        timestamp_ms_values: typing.AbstractSet[int],
        *,
        trade_id_cap: int | None = None,
) -> None:
    cache = old_era_max_trade_id_cache(symbol_id)
    need = set(timestamp_ms_values) - set(cache)
    if not need:
        return
    fetched = await max_trade_id_per_timestamp_ms(
        session,
        symbol_id,
        need,
        trade_id_cap=trade_id_cap,
    )
    cache.update(fetched)


def max_trade_id_map_for_pending(
        symbol_id: SymbolId,
        pending_ms_buckets: typing.AbstractSet[int],
) -> dict[int, int]:
    cache = old_era_max_trade_id_cache(symbol_id)
    return {
        ts_ms: cache[ts_ms]
        for ts_ms in pending_ms_buckets
        if ts_ms in cache
    }


def old_era_batch_reached_eof(
        trades: typing.Sequence[typing.Any],
        old_max_trade_id: int,
        fetch_trades_limit: int,
) -> bool:
    """Конец потока old (для выхода из цикла backfill / короткий fetch)."""
    if not trades:
        return True
    last_trade_id = int(trades[-1].trade_id)
    if last_trade_id >= old_max_trade_id:
        return True
    if len(trades) < fetch_trades_limit:
        return True
    return False


def should_finalize_open_tail_old_era(
        trades: typing.Sequence[typing.Any],
        old_max_trade_id: int,
) -> bool:
    """
    Сбрасывать незакрытый ms-хвост в БД только на последней old-сделке.

    Не использовать len(trades) < limit — иначе преждевременно «замораживаем»
    ms посреди backfill.
    """
    if not trades:
        return False
    return int(trades[-1].trade_id) >= old_max_trade_id


def resume_trade_id_after_batch(
        trades: typing.Sequence[typing.Any],
        flushed: typing.Sequence[typing.Any],
        *,
        pending_ms_buckets: dict[int, CandleAccumulator] | None = None,
) -> int:
    """
    Следующий fetch trade_id после батча.

    С незакрытыми ms-bucket'ами в pending — линейно за последней сделкой батча.
    Иначе overlap с последней сброшенной свечой (legacy linear flush).
    """
    if pending_ms_buckets:
        return int(trades[-1].trade_id) + 1
    if not flushed:
        return int(trades[-1].trade_id) + 1
    last_flushed = flushed[-1]
    boundary_end = last_flushed.end_trade_id
    for trade in trades:
        if trade.trade_id > boundary_end:
            return int(last_flushed.start_trade_id)
    return int(trades[-1].trade_id) + 1