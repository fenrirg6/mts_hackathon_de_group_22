# Pipeline

Каждый слой загружается отдельным DAG-ом, общий код лежит в `dags/common/`.

| DAG | Что делает | Режим |
|---|---|---|
| `raw_load_network_infrastructure` | `network_infrastructure.csv` → `raw.network_infrastructure` | полный снимок файла |
| `raw_load_network_kpi` | `network_kpi.csv` → `raw.network_kpi` | полная загрузка файла |
| `raw_load_network_events` | `network_events.json` → `raw.network_events` | инкремент: за запуск следующие `batch_size` событий (по умолчанию 300, `0` — все оставшиеся) |
| `cleaned_load_network` | raw → проверки качества → `cleaned` и `quarantine` | полная пересборка |
| `marts_load_network` | запускает `cleaned_load_network`, ждёт успеха, пересобирает три витрины | полная пересборка |
| `infra_smoke` | проверяет, что стенд поднят и все схемы есть | служебный |

```mermaid
flowchart LR
    A[raw_load_network_infrastructure] --> D
    B[raw_load_network_kpi] --> D
    C["raw_load_network_events<br/>× N батчей"] --> D
    subgraph marts_load_network
        D[cleaned_load_network] --> E[load_marts]
    end
```

## Запуск

После `bash up.sh` откройте Airflow UI (http://localhost:8080).

1. Включите переключателем все DAG-и, которые будете запускать. Выключенный DAG ставит запуск в очередь и не выполняет его; это касается и `cleaned_load_network`, который запускается из `marts_load_network`.
2. Запустите (Trigger DAG) три загрузки в raw: `raw_load_network_infrastructure`, `raw_load_network_kpi` и `raw_load_network_events`. Для событий есть два варианта:
   - Trigger DAG w/ config и `batch_size = 0` — все события за один запуск;
   - обычный запуск несколько раз подряд — каждый раз загружается следующие 300 событий. Так видно, как работает инкрементальная загрузка.
3. Запустите `marts_load_network`. Он сам пересоберёт cleaned и quarantine, а затем витрины.

То же из командной строки:

```bash
dc="docker compose exec airflow-scheduler airflow"
for d in raw_load_network_infrastructure raw_load_network_kpi raw_load_network_events cleaned_load_network marts_load_network; do
  $dc dags unpause $d
done
$dc dags trigger raw_load_network_infrastructure
$dc dags trigger raw_load_network_kpi
$dc dags trigger raw_load_network_events -c '{"batch_size": 0}'
# дождаться завершения трёх загрузок, затем:
$dc dags trigger marts_load_network
```

## Проверка результата

```bash
docker compose exec postgres psql -U telecom -d telecom
```

```sql
SELECT 'raw kpi', count(*) FROM raw.network_kpi
UNION ALL SELECT 'cleaned kpi', count(*) FROM cleaned.network_kpi
UNION ALL SELECT 'quarantine', count(*) FROM quarantine.rejected_rows
UNION ALL SELECT 'marts.cell_kpi', count(*) FROM marts.cell_kpi;
```

Ожидаемо: 43 204 записи KPI в raw, 43 185 в cleaned, 25 записей в карантине (19 KPI и 6 событий), 43 185 строк в `marts.cell_kpi`. Разбивка карантина по правилам и примеры запросов к витринам — в [data_quality.md](data_quality.md) и [marts.md](marts.md).

## Повторный запуск без дублей

- **raw.** Перед загрузкой считается SHA-256 файла. Батч регистрируется в `ops.raw_loads` вместе с записями в одной транзакции; уникальность (`source_name`, `file_sha256`, `row_from`) не даст вставить тот же батч второй раз. Повторный запуск с тем же файлом завершается статусом *skipped*. Новая версия файла — новый хеш, и она загружается как новый снимок.
- **События.** Смещение для следующего батча берётся из журнала: сколько записей файла с этим хешем уже загружено. Два одновременных запуска запрещены (`max_active_runs=1`).
- **cleaned и quarantine** пересобираются целиком из последней загруженной версии каждого файла в одной транзакции под advisory-lock. Читатели до коммита видят предыдущую версию, после — новую; частично собранного слоя не бывает. Перед записью сверяется баланс: для каждого источника `raw = cleaned + quarantine`, иначе запуск падает.
- **marts** пересобираются одной транзакцией (`DELETE` + `INSERT`).

Поэтому любой DAG можно перезапускать сколько угодно раз: данные не задвоятся.

## Логирование и ошибки

- Каждый DAG пишет в лог Airflow, что сделал: сколько записей прочитано, какой `load_id` получен, сводку `raw / cleaned / quarantine` по источникам.
- `ops.raw_loads` — постоянный журнал всех загрузок: что, когда и каким запуском загружено.
- `cleaned_load_network` при сбое повторяется один раз через минуту. Если во входных данных нет обязательной колонки, DAG падает с понятным сообщением, а не пропускает данные.
