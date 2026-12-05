from dataclasses import (
    dataclass,
)
from decimal import (
    Decimal,
)
import typing

from main.save_final_data_set_5.calendar import (
    utc_calendar_fields_from_ts_ms,
    utc_day_start_ms,
)


@dataclass
class CandleAccumulator:
    ts_ms: int
    buy_quantity: Decimal
    buy_trades_count: int
    buy_volume: Decimal
    sell_quantity: Decimal
    sell_trades_count: int
    sell_volume: Decimal
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    start_trade_id: int
    end_trade_id: int


def empty_accumulator(
        ts_ms: int,
) -> CandleAccumulator:
    return CandleAccumulator(
        ts_ms=ts_ms,
        buy_quantity=Decimal(0),
        buy_trades_count=0,
        buy_volume=Decimal(0),
        sell_quantity=Decimal(0),
        sell_trades_count=0,
        sell_volume=Decimal(0),
        open_price=Decimal(0),
        high_price=Decimal(0),
        low_price=Decimal(0),
        close_price=Decimal(0),
        start_trade_id=0,
        end_trade_id=0,
    )


def window_ts_ms(
        ts_ms: int,
        window_ms: int,
        *,
        utc_calendar_day: bool,
) -> int:
    if utc_calendar_day:
        return utc_day_start_ms(ts_ms)
    return (ts_ms // window_ms) * window_ms


def merge_candle_row(
        accumulator: CandleAccumulator | None,
        row: typing.Any,
        window_ts: int,
) -> CandleAccumulator:
    if accumulator is None:
        return CandleAccumulator(
            ts_ms=window_ts,
            buy_quantity=row.buy_quantity,
            buy_trades_count=row.buy_trades_count,
            buy_volume=row.buy_volume,
            sell_quantity=row.sell_quantity,
            sell_trades_count=row.sell_trades_count,
            sell_volume=row.sell_volume,
            open_price=row.open_price,
            high_price=row.high_price,
            low_price=row.low_price,
            close_price=row.close_price,
            start_trade_id=row.start_trade_id,
            end_trade_id=row.end_trade_id,
        )

    high_price = accumulator.high_price
    if row.high_price > high_price:
        high_price = row.high_price

    low_price = accumulator.low_price
    if row.low_price < low_price:
        low_price = row.low_price

    start_trade_id = accumulator.start_trade_id
    if row.start_trade_id < start_trade_id:
        start_trade_id = row.start_trade_id

    end_trade_id = accumulator.end_trade_id
    if row.end_trade_id > end_trade_id:
        end_trade_id = row.end_trade_id

    return CandleAccumulator(
        ts_ms=window_ts,
        buy_quantity=accumulator.buy_quantity + row.buy_quantity,
        buy_trades_count=accumulator.buy_trades_count + row.buy_trades_count,
        buy_volume=accumulator.buy_volume + row.buy_volume,
        sell_quantity=accumulator.sell_quantity + row.sell_quantity,
        sell_trades_count=accumulator.sell_trades_count + row.sell_trades_count,
        sell_volume=accumulator.sell_volume + row.sell_volume,
        open_price=accumulator.open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=row.close_price,
        start_trade_id=start_trade_id,
        end_trade_id=end_trade_id,
    )


def accumulator_to_row_kwargs(
        symbol_id: typing.Any,
        accumulator: CandleAccumulator,
) -> dict[str, typing.Any]:
    kwargs: dict[str, typing.Any] = {
        'symbol_id': symbol_id,
        'ts_ms': accumulator.ts_ms,
        'buy_quantity': accumulator.buy_quantity,
        'buy_trades_count': accumulator.buy_trades_count,
        'buy_volume': accumulator.buy_volume,
        'sell_quantity': accumulator.sell_quantity,
        'sell_trades_count': accumulator.sell_trades_count,
        'sell_volume': accumulator.sell_volume,
        'open_price': accumulator.open_price,
        'high_price': accumulator.high_price,
        'low_price': accumulator.low_price,
        'close_price': accumulator.close_price,
        'start_trade_id': accumulator.start_trade_id,
        'end_trade_id': accumulator.end_trade_id,
    }
    weekday, day_of_month, month, year = utc_calendar_fields_from_ts_ms(
        accumulator.ts_ms,
    )
    kwargs['weekday'] = weekday
    kwargs['day_of_month'] = day_of_month
    kwargs['month'] = month
    kwargs['year'] = year
    return kwargs