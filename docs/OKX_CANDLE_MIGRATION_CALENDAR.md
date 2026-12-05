# Календарные поля на всех okx_candle_*

## Схема

На каждом TF — **одна** таблица. `OKXTradeDataOld` и `OKXTradeData2` пишутся в одну `okx_candle_1ms`; в свече **нет** метки old/_2.

Разделение эпох при экспорте (идея): граница по `trade_id`, например  
`SELECT MAX(trade_id) FROM okx_trade_data_old WHERE symbol_id = 'BTC_USDT'`  
и фильтр свечей/сделок по `end_trade_id` / `start_trade_id` относительно этой границы (с учётом зазора 1–3 месяца между хвостом old и головой _2).

Поля (UTC, от `ts_ms` начала окна):

- `weekday` — 0–6, пн=0
- `day_of_month` — 0-based
- `month` — 0–11
- `year`

## Миграция существующих строк

1. Остановить `save_final_data_set_4` и `save_final_data_set_5`.
2. Активировать venv и `.env`.
3. Используется `asyncpg` (как в остальном проекте).

```bash
set -a && source .env && set +a
python3 -m ai_code.migrate_okx_candle_calendar_columns --ddl --backfill
```

По частям:

```bash
python3 -m ai_code.migrate_okx_candle_calendar_columns --ddl
python3 -m ai_code.migrate_okx_candle_calendar_columns --backfill --symbol BTC_USDT
python3 -m ai_code.migrate_okx_candle_calendar_columns --backfill --table okx_candle_1ms
```

На больших таблицах backfill идёт одним `UPDATE` на таблицу — может занять минуты и держать lock.

4. Запустить ds4/ds5 снова — новые строки пишут календарь автоматически.

## Проверка покрытия (old / _2 / 1d)

```bash
python3 -m ai_code.validate_okx_candle_coverage BTC_USDT --quick
python3 -m ai_code.validate_okx_candle_coverage BTC_USDT   # + разбивка 1ms по old/_2 (долго)

# old-эпоха: COUNT trades vs SUM по свечам + опционально sample ms
python3 -m ai_code.validate_okx_candle_old_era_1ms BTC_USDT
python3 -m ai_code.validate_okx_candle_old_era_1ms BTC_USDT --sample 50

# где сидят недостающие сделки: bucket-scan + drill
python3 -m ai_code.locate_okx_candle_old_era_gaps BTC_USDT --buckets 96 --drill
python3 -m ai_code.diagnose_okx_candle_old_era_first_trades BTC_USDT --limit 1000000
```

Смотрите: зазор `MAX(old.ts)` → `MIN(_2.ts)`, `lag` 1ms `end_trade_id` vs `MAX(_2.trade_id)`,
число строк `1d` по годам. 1614 в backfill по **всей** таблице 1d — это оба символа и реальные дни с объёмом, не «800×2 календарных».

## Пересборка old-эпохи в 1ms

```bash
cd /home/debian-12-server/Repositories/okx_data_saver
set -a && source .env && set +a
source .venv/bin/activate

# _2 в 1ms не трогается
python3 -m ai_code.truncate_okx_candle_old_era_1ms --yes
# или только BTC: ... truncate_okx_candle_old_era_1ms BTC_USDT --yes

python3 -m ai_code.migrate_okx_candle_backfill_indexes
# partial index по old-эпохе — иначе MAX/LIMIT по end_trade_id сканирует хвост _2

screen -S backfill_1ms_old
python3 -m ai_code.backfill_okx_candle_1ms_from_old 2>&1 | tee -a logs/backfill_1ms_old.log
```

После backfill:
`python3 -m ai_code.validate_okx_candle_old_era_1ms BTC_USDT --sample 50`

Курсор backfill — `ORDER BY end_trade_id DESC` в old-эпохе (не `ts_ms DESC` по всей 1ms,
иначе Postgres сканирует хвост _2 ~30+ мин на батч).

После `TRUNCATE okx_candle_1ms` можно поднять только `python3 -m main.save_final_data_set_4`:
он сам догоняет old, затем переходит на _2 (`progress.py`). Backfill — быстрее, но не обязателен.

Только BTC: `... backfill_okx_candle_1ms_from_old BTC_USDT`

### После old-эпохи — пересборка ds5

Старшие TF (ds5) читают источник с `ts_ms >= last(целевая таблица)`. После вставки
1ms за 2021–2024 **существующие** строки 10ms…1d за 2024–2026 **не обновятся** сами.

1. Дождаться окончания backfill 1ms.
2. Очистить только ds5 (1ms не трогаем):

```bash
python3 -m ai_code.truncate_okx_candle_ds5_tables --yes
```

3. В screen гнать ds5, пока не упрётся в лаг (много батчей по 100k на каждый TF):

```bash
screen -S ds5_rebuild
python3 -m main.save_final_data_set_5 2>&1 | tee -a logs/ds5_rebuild.log
```

Итого: **truncate ds5 + полный прогон ds5**, не «дозаполнить хвост».