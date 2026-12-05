import asyncio
import logging
import traceback

try:
    import uvloop
except ImportError:
    uvloop = asyncio

from enumerations import (
    SymbolId,
)
from main.save_final_data_set_5.cascade_batch import (
    CascadeBatchOutcome,
    load_or_init_cascade_state,
    run_one_cascade_batch,
)
from main.save_final_data_set_5.cascade_steps import (
    CASCADE_STEPS,
)
from main.save_final_data_set_5.ds5_db import (
    dispose_ds5_engine,
)
from main.save_final_data_set_5.globals import (
    g_globals,
)
from main.save_final_data_set_5.schemas import (
    Base as Base5,
)
from main.save_final_data_set_4.schemas import (
    Base as Base4,
)

logger = logging.getLogger(
    __name__,
)

_SYMBOL_IDS = [
    SymbolId.BTC_USDT,
    SymbolId.ETH_USDT,
]

_DAEMON_BATCHES_PER_WAKE = 50


async def init_db_models() -> None:
    postgres_db_engine = g_globals.get_postgres_db_engine()
    async with postgres_db_engine.begin() as connection:
        await connection.run_sync(
            Base4.metadata.create_all,
        )
        await connection.run_sync(
            Base5.metadata.create_all,
        )


async def save_cascade_step(
        symbol_id: SymbolId,
        step_index: int,
        *,
        max_batches: int | None = None,
) -> None:
    step = CASCADE_STEPS[step_index]
    _, target_schema, _, _ = step
    logger.info(
        f'Cascade step {step_index}'
        f' {step[0].__tablename__} -> {target_schema.__tablename__}'
        f' for {symbol_id.name}',
    )

    ctx = await load_or_init_cascade_state(symbol_id, target_schema)
    batches = 0

    while True:
        outcome, ctx = await run_one_cascade_batch(
            symbol_id,
            step,
            ctx,
            prefer_plain_insert=True,
        )
        batches += 1
        if outcome == CascadeBatchOutcome.STEP_COMPLETE:
            logger.info(
                f'{symbol_id.name}: step {target_schema.__tablename__}'
                f' complete ({batches} batches)',
            )
            return
        if max_batches is not None and batches >= max_batches:
            logger.info(
                f'{symbol_id.name}: pause step {target_schema.__tablename__}'
                f' after {batches} batches',
            )
            return


async def save_all_cascades_for_symbol(
        symbol_id: SymbolId,
) -> None:
    for step_index in range(len(CASCADE_STEPS)):
        await save_cascade_step(
            symbol_id,
            step_index,
            max_batches=_DAEMON_BATCHES_PER_WAKE,
        )


async def start_save_loop() -> None:
    while True:
        for symbol_id in _SYMBOL_IDS:
            try:
                await save_all_cascades_for_symbol(symbol_id)
            except Exception as exception:
                logger.error(
                    'Handled exception saving candle cascades'
                    f' for {symbol_id.name}'
                    f': {"".join(traceback.format_exception(exception))}',
                )

            await asyncio.sleep(1.0)


async def main_() -> None:
    logging.basicConfig(
        encoding='utf-8',
        format='[%(levelname)s][%(asctime)s][%(name)s]: %(message)s',
        level=logging.INFO,
    )
    await init_db_models()
    try:
        await start_save_loop()
    finally:
        await dispose_ds5_engine()


if __name__ == '__main__':
    uvloop.run(
        main_(),
    )