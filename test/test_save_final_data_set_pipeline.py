from decimal import (
    Decimal,
)

from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
)
from main.save_final_data_set_4.progress import (
    old_era_batch_reached_eof,
    should_finalize_open_tail_old_era,
)
from test.conftest_save_final_data_set import (
    INTEGRATION_TS_BASE_MS,
    SimpleTrade,
)


def _trade(trade_id: int, ts_ms: int) -> SimpleTrade:
    return SimpleTrade(
        trade_id,
        ts_ms,
        Decimal('1'),
        Decimal('1'),
        True,
    )


def test_finalize_open_tail_writes_last_ms() -> None:
    ts = INTEGRATION_TS_BASE_MS
    trades = [
        _trade(1, ts),
        _trade(2, ts),
    ]
    without = aggregate_trades_into_flushed_candles(trades)
    assert without == []
    with_finalize = aggregate_trades_into_flushed_candles(
        trades,
        finalize_open_tail=True,
    )
    assert len(with_finalize) == 1
    assert with_finalize[0].end_trade_id == 2


def test_old_era_batch_reached_eof_at_old_max() -> None:
    old_max = 100
    trades = [_trade(99, 1), _trade(100, 1)]
    assert old_era_batch_reached_eof(trades, old_max, 100_000) is True


def test_finalize_open_tail_only_when_reached_old_max() -> None:
    old_max = 1_000_000
    short_batch = [_trade(50_000 + i, 1) for i in range(50)]
    assert old_era_batch_reached_eof(short_batch, old_max, 100_000) is True
    assert should_finalize_open_tail_old_era(short_batch, old_max) is False
    at_max = [_trade(old_max - 1, 1), _trade(old_max, 1)]
    assert should_finalize_open_tail_old_era(at_max, old_max) is True