from decimal import (
    Decimal,
)

from main.save_final_data_set_4.progress import (
    resume_trade_id_after_batch,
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


class _FakeFlushed:
    def __init__(
            self,
            end_trade_id: int,
            ts_ms: int = 0,
            start_trade_id: int = 0,
    ) -> None:
        self.end_trade_id = end_trade_id
        self.ts_ms = ts_ms
        self.start_trade_id = start_trade_id


def test_resume_trade_id_open_tail() -> None:
    trades = [
        _trade(100, INTEGRATION_TS_BASE_MS),
        _trade(101, INTEGRATION_TS_BASE_MS),
        _trade(102, INTEGRATION_TS_BASE_MS + 1),
    ]
    flushed = [
        _FakeFlushed(
            end_trade_id=101,
            ts_ms=INTEGRATION_TS_BASE_MS,
            start_trade_id=100,
        ),
    ]
    assert resume_trade_id_after_batch(trades, flushed) == 100


def test_resume_trade_id_after_full_batch() -> None:
    trades = [
        _trade(10, INTEGRATION_TS_BASE_MS),
        _trade(11, INTEGRATION_TS_BASE_MS),
    ]
    flushed = [_FakeFlushed(end_trade_id=11, start_trade_id=10)]
    assert resume_trade_id_after_batch(trades, flushed) == 12