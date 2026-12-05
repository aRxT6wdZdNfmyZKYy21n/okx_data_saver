from main.save_final_data_set_5.calendar import (
    utc_calendar_fields_from_ts_ms,
    utc_day_start_ms,
)


def test_utc_day_start_ms_midnight() -> None:
    ts_ms = 1_704_067_200_123
    assert utc_day_start_ms(ts_ms) == 1_704_067_200_000


def test_utc_calendar_fields_2024_01_01_is_monday() -> None:
    weekday, day_of_month, month, year = utc_calendar_fields_from_ts_ms(
        1_704_067_200_000,
    )
    assert weekday == 0
    assert day_of_month == 0
    assert month == 0
    assert year == 2024