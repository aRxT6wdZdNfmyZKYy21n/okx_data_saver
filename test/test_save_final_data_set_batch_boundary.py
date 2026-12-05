from decimal import (
    Decimal,
)

from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
)
from main.save_final_data_set_4.progress import (
    resume_trade_id_after_batch,
)
from test.conftest_save_final_data_set import (
    INTEGRATION_TS_BASE_MS,
    SimpleTrade,
)


def _trade(trade_id: int, ts_ms: int, *, is_buy: bool = True) -> SimpleTrade:
    return SimpleTrade(
        trade_id,
        ts_ms,
        Decimal('100'),
        Decimal('1'),
        is_buy,
    )


def test_open_tail_resume_replays_last_flushed_bucket() -> None:
    ts = INTEGRATION_TS_BASE_MS
    batch_1 = [
        _trade(1, ts),
        _trade(2, ts),
        _trade(3, ts + 1),
    ]
    flushed_1 = aggregate_trades_into_flushed_candles(batch_1)
    assert len(flushed_1) == 1
    assert flushed_1[0].end_trade_id == 2
    assert flushed_1[0].start_trade_id == 1

    resume = resume_trade_id_after_batch(batch_1, flushed_1)
    assert resume == 1

    batch_2 = [
        _trade(1, ts),
        _trade(2, ts),
        _trade(3, ts + 1),
        _trade(4, ts + 1),
        _trade(5, ts + 2),
    ]
    flushed_2 = aggregate_trades_into_flushed_candles(batch_2)
    assert len(flushed_2) == 2
    assert flushed_2[0].end_trade_id == 2
    assert flushed_2[1].end_trade_id == 4


def test_open_tail_after_last_flushed_uses_start_trade_id() -> None:
    ts = INTEGRATION_TS_BASE_MS
    batch = [
        _trade(10, ts),
        _trade(11, ts + 1),
    ]
    flushed = aggregate_trades_into_flushed_candles(batch)
    assert flushed[0].end_trade_id == 10
    assert resume_trade_id_after_batch(batch, flushed) == 10


def test_no_open_tail_advances_past_last_trade() -> None:
    """Все сделки батча уже внутри последнего flush (нет id > end_trade_id)."""
    ts = INTEGRATION_TS_BASE_MS
    batch = [
        _trade(10, ts),
        _trade(11, ts),
    ]
    flushed = aggregate_trades_into_flushed_candles(
        [
            _trade(10, ts),
            _trade(11, ts),
            _trade(12, ts + 1),
        ],
    )
    assert flushed[0].end_trade_id == 11
    assert resume_trade_id_after_batch(batch, flushed) == 12