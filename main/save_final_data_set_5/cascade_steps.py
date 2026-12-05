import typing

from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)
from main.save_final_data_set_5.schemas import (
    OKXCandle100ms,
    OKXCandle10ms,
    OKXCandle12h,
    OKXCandle1d,
    OKXCandle1h,
    OKXCandle1m,
    OKXCandle1s,
    OKXCandle30m,
    OKXCandle30s,
    OKXCandle6h,
)

_MS_10 = 10
_MS_100 = 100
_MS_1S = 1_000
_MS_30S = 30_000
_MS_1M = 60_000
_MS_30M = 30 * 60_000
_MS_1H = 60 * 60_000
_MS_6H = 6 * 60 * 60_000
_MS_12H = 12 * 60 * 60_000

CascadeStep = tuple[
    typing.Type,
    typing.Type,
    int,
    bool,
]

CASCADE_STEPS: list[CascadeStep] = [
    (OKXCandle1ms, OKXCandle10ms, _MS_10, False),
    (OKXCandle10ms, OKXCandle100ms, _MS_100, False),
    (OKXCandle100ms, OKXCandle1s, _MS_1S, False),
    (OKXCandle1s, OKXCandle30s, _MS_30S, False),
    (OKXCandle30s, OKXCandle1m, _MS_1M, False),
    (OKXCandle1m, OKXCandle30m, _MS_30M, False),
    (OKXCandle30m, OKXCandle1h, _MS_1H, False),
    (OKXCandle1h, OKXCandle6h, _MS_6H, False),
    (OKXCandle6h, OKXCandle12h, _MS_12H, False),
    (OKXCandle12h, OKXCandle1d, 0, True),
]

FETCH_SOURCE_LIMIT = 100_000