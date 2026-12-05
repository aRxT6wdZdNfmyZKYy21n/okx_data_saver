"""
Один trade-батч old → okx_candle_1ms (fetch, aggregate, flush).

Вызывается из worker-процесса; состояние между батчами — pickle в backfill_process_state.
"""

from __future__ import annotations

import enum
import logging
from dataclasses import (
    dataclass,
)

from sqlalchemy import (
    and_,
    select,
)

from ai_code.backfill_okx_candle_old_db import (
    get_backfill_session_maker,
)
from ai_code.backfill_process_state import (
    discard_aggregation_state,
    load_aggregation_state,
    save_aggregation_state,
)
from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.persist import (
    CandleWriteBuffer,
    write_candle_rows,
)
from main.save_final_data_set_4.pipeline import (
    merge_trades_into_pending,
    process_old_era_trade_batch,
)
from main.save_final_data_set_4.progress import (
    clear_old_era_aggregation_state,
    ensure_old_era_max_trade_id_cached,
    last_candle_for_era,
    max_old_trade_id,
    max_trade_id_map_for_pending,
    old_era_batch_reached_eof,
    resume_trade_id_after_batch,
    should_finalize_open_tail_old_era,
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

logger = logging.getLogger(__name__)

FETCH_TRADES_LIMIT = 100_000


class BackfillBatchOutcome(enum.Enum):
    MORE_BATCHES = 'more_batches'
    COMPLETE = 'complete'


@dataclass
class BackfillSymbolState:
    resume_trade_id: int | None
    pending_ms_buckets: dict[int, CandleAccumulator]
    previous_batch_signature: tuple[int | None, int, int] | None
    batches_done: int
    old_max: int


async def _resolve_initial_resume(
        symbol_id: SymbolId,
        old_max: int,
) -> int | None:
    session_maker = get_backfill_session_maker()
    async with session_maker() as session_read:
        async with session_read.begin():
            last_candle = await last_candle_for_era(
                session_read,
                symbol_id,
                old_max,
                old_era=True,
            )
    if last_candle is None:
        return None
    return last_candle.start_trade_id


async def load_or_init_symbol_state(
        symbol_id: SymbolId,
) -> BackfillSymbolState:
    restored = load_aggregation_state(symbol_id)
    session_maker = get_backfill_session_maker()
    async with session_maker() as session_read:
        async with session_read.begin():
            old_max = await max_old_trade_id(session_read, symbol_id)
    if old_max is None:
        raise RuntimeError(
            f'No rows in okx_trade_data_old for {symbol_id.name}',
        )

    if restored is not None:
        logger.info(
            f'{symbol_id.name}: restored state'
            f' (pending_ms={len(restored.pending_ms_buckets)},'
            f' resume={restored.resume_trade_id},'
            f' batches_done={restored.batches_done})',
        )
        return BackfillSymbolState(
            resume_trade_id=restored.resume_trade_id,
            pending_ms_buckets=restored.pending_ms_buckets,
            previous_batch_signature=restored.previous_batch_signature,
            batches_done=restored.batches_done,
            old_max=old_max,
        )

    resume = await _resolve_initial_resume(symbol_id, old_max)
    return BackfillSymbolState(
        resume_trade_id=resume,
        pending_ms_buckets={},
        previous_batch_signature=None,
        batches_done=0,
        old_max=old_max,
    )


async def run_one_old_era_trade_batch(
        symbol_id: SymbolId,
        state: BackfillSymbolState,
        *,
        insert_only: bool,
        write_buffer_rows: int,
) -> tuple[BackfillBatchOutcome, BackfillSymbolState]:
    session_maker = get_backfill_session_maker()
    write_buffer = CandleWriteBuffer(write_buffer_rows)
    old_max = state.old_max
    resume_trade_id = state.resume_trade_id
    pending_ms_buckets = state.pending_ms_buckets
    previous_batch_signature = state.previous_batch_signature

    async def _flush_candles(
            *,
            force: bool = False,
    ) -> None:
        if not write_buffer.should_flush(force=force):
            return
        drained = write_buffer.drain()
        async with session_maker() as session_write:
            async with session_write.begin():
                await write_candle_rows(
                    session_write,
                    OKXCandle1ms,
                    symbol_id,
                    drained,
                    insert_only=insert_only,
                )
            await session_write.commit()
        logger.info(
            f'{symbol_id.name}: bulk wrote {len(drained):,} candles'
            f' (insert_only={insert_only})',
        )

    async with session_maker() as session_read:
        async with session_read.begin():
            where_expression = and_(
                OKXTradeDataOld.symbol_id == symbol_id,
                OKXTradeDataOld.trade_id <= old_max,
            )
            if resume_trade_id is not None:
                where_expression = and_(
                    where_expression,
                    OKXTradeDataOld.trade_id >= resume_trade_id,
                )

            result_trades = await session_read.execute(
                select(
                    OKXTradeDataOld,
                ).where(
                    where_expression,
                ).order_by(
                    OKXTradeDataOld.trade_id.asc(),
                ).limit(
                    FETCH_TRADES_LIMIT,
                ),
            )
            trades = result_trades.scalars().all()

    if not trades:
        await _flush_candles(force=True)
        discard_aggregation_state(symbol_id)
        clear_old_era_aggregation_state(symbol_id)
        logger.info(
            f'{symbol_id.name}: old backfill complete'
            f' ({state.batches_done} batches)',
        )
        return BackfillBatchOutcome.COMPLETE, state

    batch_signature = (
        resume_trade_id,
        int(trades[0].trade_id),
        int(trades[-1].trade_id),
    )
    if batch_signature == previous_batch_signature:
        raise RuntimeError(
            f'{symbol_id.name}: backfill stuck at'
            f' trade_id {trades[0].trade_id}..{trades[-1].trade_id}'
            f', resume_from={resume_trade_id}',
        )
    previous_batch_signature = batch_signature
    batches_done = state.batches_done + 1

    eof = old_era_batch_reached_eof(
        trades,
        old_max,
        FETCH_TRADES_LIMIT,
    )
    logger.info(
        f'{symbol_id.name}: batch {batches_done}'
        f', fetched {len(trades)} trades'
        f', trade_id {trades[0].trade_id}..{trades[-1].trade_id}'
        f', resume_from={resume_trade_id}'
        f', eof={eof}',
    )

    finalize_all = should_finalize_open_tail_old_era(
        trades,
        old_max,
    ) or eof

    touched_ts = merge_trades_into_pending(trades, pending_ms_buckets)
    async with session_maker() as session_read:
        async with session_read.begin():
            await ensure_old_era_max_trade_id_cached(
                session_read,
                symbol_id,
                touched_ts,
                trade_id_cap=old_max,
            )
    max_trade_id_for_ts = max_trade_id_map_for_pending(
        symbol_id,
        set(pending_ms_buckets),
    )

    flushed = process_old_era_trade_batch(
        [],
        pending_ms_buckets,
        max_trade_id_for_ts,
        finalize_all=finalize_all,
    )

    outcome = BackfillBatchOutcome.MORE_BATCHES

    if not flushed:
        if not pending_ms_buckets and not finalize_all:
            raise RuntimeError(
                f'{symbol_id.name}: no pending ms after batch'
                f' trade_id {trades[0].trade_id}..{trades[-1].trade_id}',
            )
        resume_trade_id = resume_trade_id_after_batch(
            trades,
            flushed,
            pending_ms_buckets=pending_ms_buckets,
        )
        if eof or resume_trade_id > old_max:
            await _flush_candles(force=True)
            discard_aggregation_state(symbol_id)
            clear_old_era_aggregation_state(symbol_id)
            outcome = BackfillBatchOutcome.COMPLETE
    else:
        write_buffer.extend(flushed)
        await _flush_candles()
        resume_trade_id = resume_trade_id_after_batch(
            trades,
            flushed,
            pending_ms_buckets=pending_ms_buckets,
        )

        if eof and flushed[-1].end_trade_id >= old_max:
            await _flush_candles(force=True)
            discard_aggregation_state(symbol_id)
            clear_old_era_aggregation_state(symbol_id)
            logger.info(
                f'{symbol_id.name}: old backfill complete'
                f' ({batches_done} batches, EOF,'
                f' end_trade_id={flushed[-1].end_trade_id})',
            )
            outcome = BackfillBatchOutcome.COMPLETE
        elif resume_trade_id > old_max:
            await _flush_candles(force=True)
            discard_aggregation_state(symbol_id)
            clear_old_era_aggregation_state(symbol_id)
            logger.info(
                f'{symbol_id.name}: old backfill complete ({batches_done} batches)',
            )
            outcome = BackfillBatchOutcome.COMPLETE

    new_state = BackfillSymbolState(
        resume_trade_id=resume_trade_id,
        pending_ms_buckets=pending_ms_buckets,
        previous_batch_signature=previous_batch_signature,
        batches_done=batches_done,
        old_max=old_max,
    )

    if outcome == BackfillBatchOutcome.COMPLETE:
        return outcome, new_state

    await _flush_candles(force=True)
    save_aggregation_state(
        symbol_id,
        pending_ms_buckets=pending_ms_buckets,
        resume_trade_id=resume_trade_id,
        previous_batch_signature=previous_batch_signature,
        batches_done=batches_done,
    )
    return BackfillBatchOutcome.MORE_BATCHES, new_state