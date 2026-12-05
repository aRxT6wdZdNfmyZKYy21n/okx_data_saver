from decimal import (
    Decimal,
)

from enumerations import (
    SymbolId,
)

from main.save_final_data_set_4.aggregation import (
    merge_trade,
)
from main.save_final_data_set_4.pipeline import (
    aggregate_trades_into_flushed_candles,
)
from main.save_final_data_set_5.aggregation import (
    accumulator_to_row_kwargs,
    merge_candle_row,
    window_ts_ms,
)
from main.save_final_data_set_5.pipeline import (
    aggregate_source_candles_into_flushed,
)
from test.conftest_save_final_data_set import (
    SimpleTrade,
    make_candle_row,
)


def test_merge_trade_same_ms_bucket() -> None:
    trades = [
        SimpleTrade(1, 1000, Decimal('100'), Decimal('1'), True),
        SimpleTrade(2, 1000, Decimal('110'), Decimal('2'), False),
    ]
    acc = None
    for trade in trades:
        acc = merge_trade(acc, trade, 1000)
    assert acc is not None
    assert acc.buy_trades_count == 1
    assert acc.sell_trades_count == 1
    assert acc.open_price == Decimal('100')
    assert acc.close_price == Decimal('110')
    assert acc.high_price == Decimal('110')
    assert acc.low_price == Decimal('100')
    assert acc.buy_volume == Decimal('100')
    assert acc.sell_volume == Decimal('220')


def test_aggregate_trades_flushes_completed_ms_only() -> None:
    trades = [
        SimpleTrade(1, 1000, Decimal('10'), Decimal('1'), True),
        SimpleTrade(2, 1000, Decimal('11'), Decimal('1'), True),
        SimpleTrade(3, 1001, Decimal('12'), Decimal('1'), False),
        SimpleTrade(4, 1002, Decimal('13'), Decimal('1'), True),
        SimpleTrade(5, 1002, Decimal('14'), Decimal('1'), False),
    ]
    flushed = aggregate_trades_into_flushed_candles(trades)
    assert len(flushed) == 2
    assert flushed[0].ts_ms == 1000
    assert flushed[0].buy_trades_count == 2
    assert flushed[1].ts_ms == 1001
    assert flushed[1].sell_trades_count == 1


def test_window_ts_ms_10ms_alignment() -> None:
    assert window_ts_ms(1005, 10, utc_calendar_day=False) == 1000
    assert window_ts_ms(1009, 10, utc_calendar_day=False) == 1000
    assert window_ts_ms(1010, 10, utc_calendar_day=False) == 1010


def test_merge_candle_row_10ms_window() -> None:
    row_a = make_candle_row(
        1001,
        open_price=Decimal('1'),
        close_price=Decimal('2'),
        trade_id=1,
    )
    row_b = make_candle_row(
        1008,
        open_price=Decimal('3'),
        close_price=Decimal('4'),
        trade_id=2,
    )
    acc = merge_candle_row(None, row_a, 1000)
    acc = merge_candle_row(acc, row_b, 1000)
    assert acc.open_price == Decimal('1')
    assert acc.close_price == Decimal('4')
    assert acc.buy_trades_count == 2


def test_aggregate_source_candles_two_windows() -> None:
    rows = [
        make_candle_row(1000, open_price=Decimal('1'), close_price=Decimal('1'), trade_id=1),
        make_candle_row(1005, open_price=Decimal('2'), close_price=Decimal('2'), trade_id=2),
        make_candle_row(1010, open_price=Decimal('3'), close_price=Decimal('3'), trade_id=3),
    ]
    flushed, pending = aggregate_source_candles_into_flushed(
        rows,
        10,
        utc_calendar_day=False,
        finalize_pending=False,
    )
    assert len(flushed) == 1
    assert flushed[0].ts_ms == 1000
    assert flushed[0].open_price == Decimal('1')
    assert flushed[0].close_price == Decimal('2')
    assert pending is not None
    assert pending.ts_ms == 1010


def test_accumulator_to_row_kwargs_calendar_on_1d() -> None:
    acc = merge_candle_row(
        None,
        make_candle_row(
            1_704_067_200_000,
            open_price=Decimal('1'),
            close_price=Decimal('1'),
            trade_id=1,
        ),
        1_704_067_200_000,
    )
    kwargs = accumulator_to_row_kwargs(
        SymbolId.BTC_USDT,
        acc,
    )
    assert kwargs['weekday'] == 0
    assert kwargs['day_of_month'] == 0
    assert kwargs['month'] == 0
    assert kwargs['year'] == 2024