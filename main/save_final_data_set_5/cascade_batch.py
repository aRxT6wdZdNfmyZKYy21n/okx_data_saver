"""
Один батч каскада ds5: fetch source → aggregate → bulk upsert.
"""

from __future__ import annotations

import enum
import logging
import time
from dataclasses import (
    dataclass,
)

from sqlalchemy import (
    and_,
    select,
    text,
)

from ai_code.ds5_cascade_state import (
    Ds5CascadeBatchState,
    discard_ds5_cascade_state,
    load_ds5_cascade_state,
    save_ds5_cascade_state,
)
from enumerations import (
    SymbolId,
)
from main.save_final_data_set_4.persist import (
    write_candle_rows,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)
from main.save_final_data_set_5.cascade_steps import (
    CASCADE_STEPS,
    FETCH_SOURCE_LIMIT,
    CascadeStep,
)
from main.save_final_data_set_5.ds5_db import (
    get_ds5_session_maker,
)
from main.save_final_data_set_5.pipeline import (
    aggregate_source_candles_into_flushed,
)

logger = logging.getLogger(__name__)


class CascadeBatchOutcome(enum.Enum):
    MORE_BATCHES = 'more_batches'
    STEP_COMPLETE = 'step_complete'


@dataclass
class CascadeRunContext:
    batch_state: Ds5CascadeBatchState
    last_target_ts_ms: int | None


async def _last_target_ts_ms(
        symbol_id: SymbolId,
        target_schema: type,
) -> int | None:
    session_maker = get_ds5_session_maker()
    async with session_maker() as session:
        async with session.begin():
            result = await session.execute(
                select(
                    target_schema,
                ).where(
                    target_schema.symbol_id == symbol_id,
                ).order_by(
                    target_schema.ts_ms.desc(),
                ).limit(
                    1,
                ),
            )
            last_target = result.scalar_one_or_none()
    if last_target is None:
        return None
    return int(last_target.ts_ms)


def _flushed_is_append_only(
        flushed: list[CandleAccumulator],
        last_target_ts_ms: int | None,
) -> bool:
    if not flushed:
        return True
    if last_target_ts_ms is None:
        return True
    min_ts = int(flushed[0].ts_ms)
    for row in flushed[1:]:
        ts = int(row.ts_ms)
        if ts < min_ts:
            min_ts = ts
    return min_ts > last_target_ts_ms


async def _write_flushed_rows(
        session_maker,
        target_schema: type,
        symbol_id: SymbolId,
        flushed: list[CandleAccumulator],
        last_target_ts_ms: int | None,
        *,
        prefer_plain_insert: bool,
        force_upsert: bool,
) -> float:
    target_max = last_target_ts_ms
    if target_max is None:
        target_max = await _last_target_ts_ms(symbol_id, target_schema)
    append_only = _flushed_is_append_only(flushed, target_max)
    use_plain = prefer_plain_insert and append_only and not force_upsert
    use_upsert = force_upsert or not append_only

    t_wr0 = time.perf_counter()
    async with session_maker() as session_write:
        async with session_write.begin():
            await session_write.execute(
                text('SET LOCAL synchronous_commit TO off'),
            )
            await write_candle_rows(
                session_write,
                target_schema,
                symbol_id,
                flushed,
                plain_insert=use_plain,
                insert_only=not use_upsert and not use_plain,
            )
        await session_write.commit()
    return time.perf_counter() - t_wr0


async def load_or_init_cascade_state(
        symbol_id: SymbolId,
        target_schema: type,
) -> CascadeRunContext:
    restored = load_ds5_cascade_state(symbol_id, target_schema.__tablename__)
    last_ts = await _last_target_ts_ms(symbol_id, target_schema)
    if restored is not None:
        logger.info(
            f'{symbol_id.name} {target_schema.__tablename__}: restored ds5 state'
            f' resume_after={restored.resume_after_source_ts_ms}'
            f' pending={restored.pending_bucket is not None}',
        )
        return CascadeRunContext(
            batch_state=restored,
            last_target_ts_ms=last_ts,
        )
    return CascadeRunContext(
        batch_state=Ds5CascadeBatchState(
            resume_after_source_ts_ms=None,
            pending_bucket=None,
            batches_done=0,
        ),
        last_target_ts_ms=last_ts,
    )


async def run_one_cascade_batch(
        symbol_id: SymbolId,
        step: CascadeStep,
        ctx: CascadeRunContext,
        *,
        prefer_plain_insert: bool = True,
        force_upsert: bool = False,
) -> tuple[CascadeBatchOutcome, CascadeRunContext]:
    source_schema, target_schema, window_ms, utc_calendar_day = step
    session_maker = get_ds5_session_maker()
    state = ctx.batch_state
    resume_after = state.resume_after_source_ts_ms

    t0 = time.perf_counter()
    async with session_maker() as session_read:
        async with session_read.begin():
            if resume_after is not None:
                where_expression = and_(
                    source_schema.symbol_id == symbol_id,
                    source_schema.ts_ms > resume_after,
                )
            elif ctx.last_target_ts_ms is not None:
                where_expression = and_(
                    source_schema.symbol_id == symbol_id,
                    source_schema.ts_ms >= ctx.last_target_ts_ms,
                )
            else:
                where_expression = source_schema.symbol_id == symbol_id

            result_source = await session_read.execute(
                select(
                    source_schema,
                ).where(
                    where_expression,
                ).order_by(
                    source_schema.ts_ms.asc(),
                ).limit(
                    FETCH_SOURCE_LIMIT,
                ),
            )
            source_rows = result_source.scalars().all()
    t_fetch_s = time.perf_counter() - t0

    source_count = len(source_rows)
    if source_count == 0:
        if state.pending_bucket is not None:
            flushed_tail = [state.pending_bucket]
            state = Ds5CascadeBatchState(
                resume_after_source_ts_ms=resume_after,
                pending_bucket=None,
                batches_done=state.batches_done,
            )
            await _write_flushed_rows(
                session_maker,
                target_schema,
                symbol_id,
                flushed_tail,
                ctx.last_target_ts_ms,
                prefer_plain_insert=prefer_plain_insert,
                force_upsert=force_upsert,
            )
        discard_ds5_cascade_state(symbol_id, target_schema.__tablename__)
        return CascadeBatchOutcome.STEP_COMPLETE, CascadeRunContext(
            batch_state=state,
            last_target_ts_ms=ctx.last_target_ts_ms,
        )

    eof = source_count < FETCH_SOURCE_LIMIT
    t_agg0 = time.perf_counter()
    flushed, pending_out = aggregate_source_candles_into_flushed(
        source_rows,
        window_ms,
        utc_calendar_day=utc_calendar_day,
        pending_in=state.pending_bucket,
        finalize_pending=eof,
    )
    t_agg_s = time.perf_counter() - t_agg0

    batches_done = state.batches_done + 1
    resume_after_source_ts_ms = int(source_rows[-1].ts_ms)

    logger.info(
        f'{symbol_id.name}: {source_schema.__tablename__}'
        f' -> {target_schema.__tablename__}'
        f' batch {batches_done}'
        f', source rows {source_count}'
        f', ts_ms {source_rows[0].ts_ms}..{source_rows[-1].ts_ms}'
        f', flush {len(flushed)}'
        f', pending={pending_out is not None}'
        f', eof={eof}'
        f', fetch={t_fetch_s:.1f}s agg={t_agg_s:.1f}s',
    )

    if flushed:
        t_write_s = await _write_flushed_rows(
            session_maker,
            target_schema,
            symbol_id,
            flushed,
            ctx.last_target_ts_ms,
            prefer_plain_insert=prefer_plain_insert,
            force_upsert=force_upsert,
        )
        logger.info(
            f'{symbol_id.name}: wrote {len(flushed):,}'
            f' -> {target_schema.__tablename__}'
            f' in {t_write_s:.1f}s',
        )

    new_state = Ds5CascadeBatchState(
        resume_after_source_ts_ms=resume_after_source_ts_ms,
        pending_bucket=pending_out,
        batches_done=batches_done,
    )
    new_ctx = CascadeRunContext(
        batch_state=new_state,
        last_target_ts_ms=ctx.last_target_ts_ms,
    )

    if eof:
        discard_ds5_cascade_state(symbol_id, target_schema.__tablename__)
        return CascadeBatchOutcome.STEP_COMPLETE, new_ctx

    save_ds5_cascade_state(
        symbol_id,
        target_schema.__tablename__,
        new_state,
    )
    return CascadeBatchOutcome.MORE_BATCHES, new_ctx


def cascade_step_by_index(step_index: int) -> CascadeStep:
    if step_index < 0 or step_index >= len(CASCADE_STEPS):
        raise IndexError(step_index)
    return CASCADE_STEPS[step_index]