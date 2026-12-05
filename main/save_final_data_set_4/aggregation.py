from dataclasses import (
    dataclass,
)
from decimal import (
    Decimal,
)
import typing

from main.save_final_data_set_5.aggregation import (
    CandleAccumulator,
)


def merge_trade(
        accumulator: CandleAccumulator | None,
        trade: typing.Any,
        bucket_ts_ms: int,
) -> CandleAccumulator:
    trade_price = trade.price
    trade_quantity = trade.quantity
    trade_volume = trade_price * trade_quantity
    trade_id = trade.trade_id

    if accumulator is None:
        buy_quantity = Decimal(0)
        buy_trades_count = 0
        buy_volume = Decimal(0)
        sell_quantity = Decimal(0)
        sell_trades_count = 0
        sell_volume = Decimal(0)
        if trade.is_buy:
            buy_quantity = trade_quantity
            buy_trades_count = 1
            buy_volume = trade_volume
        else:
            sell_quantity = trade_quantity
            sell_trades_count = 1
            sell_volume = trade_volume

        return CandleAccumulator(
            ts_ms=bucket_ts_ms,
            buy_quantity=buy_quantity,
            buy_trades_count=buy_trades_count,
            buy_volume=buy_volume,
            sell_quantity=sell_quantity,
            sell_trades_count=sell_trades_count,
            sell_volume=sell_volume,
            open_price=trade_price,
            high_price=trade_price,
            low_price=trade_price,
            close_price=trade_price,
            start_trade_id=trade_id,
            end_trade_id=trade_id,
        )

    high_price = accumulator.high_price
    if trade_price > high_price:
        high_price = trade_price

    low_price = accumulator.low_price
    if trade_price < low_price:
        low_price = trade_price

    buy_quantity = accumulator.buy_quantity
    buy_trades_count = accumulator.buy_trades_count
    buy_volume = accumulator.buy_volume
    sell_quantity = accumulator.sell_quantity
    sell_trades_count = accumulator.sell_trades_count
    sell_volume = accumulator.sell_volume

    if trade.is_buy:
        buy_quantity += trade_quantity
        buy_trades_count += 1
        buy_volume += trade_volume
    else:
        sell_quantity += trade_quantity
        sell_trades_count += 1
        sell_volume += trade_volume

    return CandleAccumulator(
        ts_ms=bucket_ts_ms,
        buy_quantity=buy_quantity,
        buy_trades_count=buy_trades_count,
        buy_volume=buy_volume,
        sell_quantity=sell_quantity,
        sell_trades_count=sell_trades_count,
        sell_volume=sell_volume,
        open_price=accumulator.open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=trade_price,
        start_trade_id=accumulator.start_trade_id,
        end_trade_id=trade_id,
    )


def accumulator_has_trades(
        accumulator: CandleAccumulator | None,
) -> bool:
    if accumulator is None:
        return False
    return (
        accumulator.buy_trades_count + accumulator.sell_trades_count
    ) > 0