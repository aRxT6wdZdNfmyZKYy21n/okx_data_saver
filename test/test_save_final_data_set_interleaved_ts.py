from decimal import (
    Decimal,
)

from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
    merge_trades_into_pending,
    process_old_era_trade_batch,
)
from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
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


def test_same_timestamp_ms_not_contiguous_in_trade_id_order() -> None:
    """Как в prod: один ms возвращается после сделок с другим timestamp_ms."""
    ts = INTEGRATION_TS_BASE_MS
    other = ts + 1
    trades = [
        _trade(100, ts),
        _trade(101, ts),
        _trade(102, other),
        _trade(103, ts),
        _trade(104, ts),
    ]
    in_memory = aggregate_trades_into_flushed_candles(
        trades,
        finalize_open_tail=True,
    )
    assert len(in_memory) == 2
    by_ts_mem = {row.ts_ms: row for row in in_memory}
    assert by_ts_mem[ts].buy_trades_count == 4
    assert by_ts_mem[ts].end_trade_id == 104

    pending: dict[int, CandleAccumulator] = {}
    merge_trades_into_pending(trades, pending)
    max_for_ts = {ts: 104, other: 102}
    fixed = process_old_era_trade_batch(
        [],
        pending,
        max_for_ts,
        finalize_all=True,
    )
    assert len(fixed) == 2
    by_ts = {row.ts_ms: row for row in fixed}
    assert by_ts[ts].buy_trades_count == 4
    assert by_ts[ts].end_trade_id == 104
    assert by_ts[other].buy_trades_count == 1