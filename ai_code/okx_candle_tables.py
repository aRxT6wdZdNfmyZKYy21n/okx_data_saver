import typing

import polars

from ai_code.polars_subprocess import (
    query_database_uri_isolated,
)
from main.save_final_data_set_4.schemas import (
    OKXCandle1ms,
)
from main.save_trades.schemas import (
    OKXTradeData2,
    OKXTradeDataOld,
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
from settings import (
    settings,
)

CandleTableSpec = tuple[
    str,
    typing.Type,
]

TRADE_TABLE_SPECS: list[CandleTableSpec] = [
    ('old', OKXTradeDataOld),
    ('2', OKXTradeData2),
]

CANDLE_TABLE_SPECS: list[CandleTableSpec] = [
    ('1ms', OKXCandle1ms),
    ('10ms', OKXCandle10ms),
    ('100ms', OKXCandle100ms),
    ('1s', OKXCandle1s),
    ('30s', OKXCandle30s),
    ('1m', OKXCandle1m),
    ('30m', OKXCandle30m),
    ('1h', OKXCandle1h),
    ('6h', OKXCandle6h),
    ('12h', OKXCandle12h),
    ('1d', OKXCandle1d),
]

_TF_BY_LABEL: dict[str, typing.Type] = {
    label: model
    for label, model in CANDLE_TABLE_SPECS
}


def postgres_database_uri() -> str:
    return (
        'postgresql'
        '://'
        f'{settings.POSTGRES_DB_USER_NAME}'
        ':'
        f'{settings.POSTGRES_DB_PASSWORD.get_secret_value()}'
        '@'
        f'{settings.POSTGRES_DB_HOST_NAME}'
        ':'
        f'{settings.POSTGRES_DB_PORT}'
        '/'
        f'{settings.POSTGRES_DB_NAME}'
    )


def resolve_timeframe_label(label: str) -> typing.Type:
    if label not in _TF_BY_LABEL:
        valid = ', '.join(sorted(_TF_BY_LABEL))
        raise ValueError(f'Unknown timeframe {label!r}. Valid: {valid}')
    return _TF_BY_LABEL[label]


def query_df(uri: str, query: str) -> polars.DataFrame:
    """Postgres → polars через connectorx в дочернем процессе (см. polars_subprocess)."""
    return query_database_uri_isolated(uri, query)