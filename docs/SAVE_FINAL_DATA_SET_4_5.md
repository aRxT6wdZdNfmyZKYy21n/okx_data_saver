# Final data set 4 и 5

Спецификация реализована в:

- `python3 -m main.save_final_data_set_4` — агрегация сделок → `okx_candle_1ms`
- `python3 -m main.save_final_data_set_5` — каскад TF → `okx_candle_10ms` … `okx_candle_1d`

## Таблицы

| Таблица | Модуль |
|---------|--------|
| `okx_candle_1ms` | ds4 |
| `okx_candle_10ms` … `okx_candle_12h` | ds5 |
| `okx_candle_1d` | ds5 |

Календарные поля (`weekday`, `day_of_month`, `month`, `year`, UTC от `ts_ms`) — **на всех** TF.

Миграция старых строк: [OKX_CANDLE_MIGRATION_CALENDAR.md](OKX_CANDLE_MIGRATION_CALENDAR.md).

## Поля свечи

`buy_*`, `sell_*`, OHLC, `ts_ms` (начало окна), `start_trade_id`, `end_trade_id`.

## Вход ds4

Одна таблица `okx_candle_1ms`, две эпохи по `trade_id`:

1. Пока в old есть сделки «позади» свечей (`trade_id > max(end_trade_id)` в old-эпохе до `max(okx_trade_data_old.trade_id)`), ds4 пишет **только** из `OKXTradeDataOld`.
2. Когда old для символа догнан — ds4 пишет **только** из `OKXTradeData2` (курсор по свечам с `end_trade_id > old_max`).

Курсор свечей: `ORDER BY end_trade_id DESC` в пределах эпохи (не `ts_ms DESC` по всей 1ms). Логика в `main/save_final_data_set_4/progress.py`.

После `TRUNCATE okx_candle_1ms` достаточно запустить ds4; отдельный backfill old — опциональное ускорение (`ai_code/backfill_okx_candle_1ms_from_old`).

### Пересборка old-эпохи

| Шаг | Команда |
|-----|---------|
| Индексы (один раз) | `python3 -m ai_code.migrate_okx_candle_backfill_indexes` |
| Полный сброс old в 1ms | `python3 -m ai_code.truncate_okx_candle_old_era_1ms --yes` |
| Быстрый backfill | `python3 -m ai_code.backfill_okx_candle_1ms_from_old` |
| Точечный repair по `trade_id` | `python3 -m ai_code.repair_okx_candle_old_trade_range … --yes` |
| Проверка | `python3 -m ai_code.validate_okx_candle_old_era_1ms` |

`persist.py`: bulk `INSERT … ON CONFLICT` (чанки до 10k строк); backfill буферизует свечи (`--write-buffer-rows`, по умолчанию 25k). После `truncate` old: `--insert-only`; догон с resume: `--upsert`. Хвост ms — `should_finalize_open_tail_old_era`.

### Память (polars / долгий backfill)

- Скрипты `ai_code/*` с connectorx: `query_df()` — каждый SQL в дочернем процессе (`ai_code.polars_subprocess`). Отладка: `OKX_POLARS_IN_PROCESS=1`.
- Backfill по умолчанию: **один trade-батч = один процесс** (`backfill_okx_candle_1ms_from_old_batch`); pending + cache — `logs/backfill_subprocess_state/`. Отладка в одном процессе: `--in-process`. Engine backfill без SQL echo (`backfill_okx_candle_old_db.py`).

## Каскад ds5

1 ms → 10 ms → 100 ms → 1 s → 30 s → 1 m → 30 m → 1 h → 6 h → 12 h → 1 d (UTC).

Финализация окон и UPDATE последнего bucket — как в ds2.

После `truncate_okx_candle_ds5_tables --yes` для полной пересборки:

```bash
python3 -m ai_code.backfill_okx_candle_ds5          # subprocess, 100k/batch
python3 -m ai_code.backfill_okx_candle_ds5 ETH_USDT --in-process
```

Демон `python3 -m main.save_final_data_set_5` теперь крутит до **50 батчей за проход** на каждый TF (tight loop внутри шага), bulk `write_candle_rows`, pending bucket между батчами (`logs/ds5_subprocess_state/`).

## Тесты

```bash
source .venv/bin/activate
set -a && source .env && set +a
pip install pytest pytest-asyncio
python3 -m pytest test/test_save_final_data_set_*.py -v
```

- Юнит-тесты: календарь, агрегация, pipeline.
- `integration_db`: persist в PostgreSQL (фикстура `integration_db` с `NullPool`).