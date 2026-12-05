from datetime import (
    UTC,
    datetime,
)


def utc_day_start_ms(
        ts_ms: int,
) -> int:
    dt = datetime.fromtimestamp(
        ts_ms / 1000,
        tz=UTC,
    )
    day_start = datetime(
        dt.year,
        dt.month,
        dt.day,
        tzinfo=UTC,
    )
    return int(
        day_start.timestamp() * 1000,
    )


def utc_calendar_fields_from_ts_ms(
        ts_ms: int,
) -> tuple[int, int, int, int]:
    """weekday (пн=0), day_of_month (0-based), month (0–11), year."""
    dt = datetime.fromtimestamp(
        ts_ms / 1000,
        tz=UTC,
    )
    return (
        dt.weekday(),
        dt.day - 1,
        dt.month - 1,
        dt.year,
    )