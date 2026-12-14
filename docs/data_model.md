# Модель данных

База `telecom` в PostgreSQL 16. Структура создаётся только миграциями из `migrations/`, которые применяет `up.sh`; DAG-и таблиц не создают. Как добавлять миграции — в [development.md](development.md#5-миграции).

```mermaid
erDiagram
    RAW_LOADS ||--o{ RAW_TABLES : "load_id"
    RAW_LOADS ||--o{ REJECTED_ROWS : "raw_load_id"
    RAW_TABLES ||--o| CLEANED_TABLES : "raw_load_id, raw_row_num"
    CLEANED_INFRASTRUCTURE ||--o{ CLEANED_KPI : "cell_id"
    CLEANED_INFRASTRUCTURE ||--o{ CLEANED_EVENTS : "cell_id"
```

Каждая строка cleaned и quarantine хранит ссылку на исходную запись в raw (`raw_load_id`, `raw_row_num`), поэтому любую запись можно проследить до файла и строки, из которой она пришла.

## ops — служебное

| Таблица | Ключ | Назначение |
|---|---|---|
| `ops.schema_migrations` | `filename` | Применённые миграции и SHA-256 файла; создаётся мигратором `infra/migrate.sh` |
| `ops.raw_loads` | `load_id` | Журнал загрузок в raw: источник, файл, SHA-256 содержимого, с какой записи начат батч, сколько записей, какой запуск DAG-а загрузил. Уникальность (`source_name`, `file_sha256`, `row_from`) не даёт загрузить один и тот же батч дважды |

## raw — данные как пришли

`raw.network_infrastructure`, `raw.network_kpi`, `raw.network_events` устроены одинаково:

| Поле | Описание |
|---|---|
| `load_id` | Ссылка на `ops.raw_loads` |
| `row_num` | Номер записи в исходном файле, с 1 |
| `raw_data` | Запись целиком, `jsonb`, без изменений |
| `loaded_at` | Время загрузки |

Ключ — (`load_id`, `row_num`). Типизации и проверок на этом слое нет: даже битая строка сохраняется, чтобы её можно было разобрать позже.

## quarantine — отбракованные записи

`quarantine.rejected_rows`, ключ (`source_name`, `raw_load_id`, `raw_row_num`).

| Поле | Описание |
|---|---|
| `source_name` | Источник |
| `raw_load_id`, `raw_row_num` | Ссылка на исходную запись |
| `raw_data` | Запись как пришла |
| `quality_errors` | Массив ошибок: `[{"error_code": "DQ06", "error_reason": "packet_loss outside 0-100"}, ...]` |

Одна запись может нарушать несколько правил — все они попадают в массив.

## cleaned — очищенные данные

| Таблица | Ключ | Внешние ключи | Ограничения в БД |
|---|---|---|---|
| `cleaned.network_infrastructure` | `cell_id` | → raw | `technology` только `4G`/`5G` |
| `cleaned.network_kpi` | (`cell_id`, `measured_at`) | `cell_id` → справочник; → raw | трафик, скорость ≥ 0; потери и загрузка 0–100 %; при ненулевом трафике `latency_ms` и `packet_loss_pct` заполнены |
| `cleaned.network_events` | `event_id` | `cell_id` → справочник; → raw | `received_at >= event_at` |

Поля KPI в cleaned переименованы с единицами измерения: `traffic_volume_gb`, `throughput_mbps`, `latency_ms`, `packet_loss_pct`, `prb_utilization_pct`. Время — `timestamptz` в UTC.

Ограничения в БД дублируют проверки качества: если правило в Python пропустит некорректную запись, вставка упадёт, а не испортит слой.

## marts — витрины

Описание и примеры запросов — в [marts.md](marts.md).

| Таблица | Ключ |
|---|---|
| `marts.cell_kpi` | (`cell_id`, `hour`) |
| `marts.region_kpi` | (`region`, `technology`, `hour`) |
| `marts.region_events` | (`region`, `technology`, `hour`, `event_type`, `severity`, `resolution_status`) |

## Миграции

| Файл | Что делает |
|---|---|
| `001_layers.sql` | Схемы `raw`, `cleaned`, `marts`, `quarantine` |
| `002_raw_ingest.sql` | `ops.raw_loads` и таблицы raw |
| `003_raw_insert_fix.sql` | Пересоздаёт `raw.network_infrastructure` с исправленным именем |
| `004_cleaned_ingest.sql` | Таблицы cleaned и `quarantine.rejected_rows` |
| `005_marts.sql` | Таблицы витрин |
