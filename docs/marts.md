# Витрины

Витрины собираются DAG-ом `marts_load_network` из слоя cleaned (SQL — `sql/marts/`). Регион и технология всегда берутся из справочника ячеек, а не из записей KPI. Все три витрины пересобираются одной транзакцией.

| Витрина | Гранулярность | Строк | Для чего |
|---|---|---:|---|
| `marts.cell_kpi` | ячейка × час | 43 185 | мониторинг отдельных ячеек, признаки для ML-моделей |
| `marts.region_kpi` | регион × технология × час | 865 | сравнение регионов и 4G с 5G, динамика по часам |
| `marts.region_events` | регион × технология × час × тип, критичность и статус события | 1 068 | анализ инцидентов по регионам |

## marts.cell_kpi

| Поле | Описание |
|---|---|
| `cell_id`, `region`, `technology` | Ячейка и её атрибуты из справочника |
| `hour` | Час, UTC |
| `total_traffic_volume_gb` | Объём трафика за час |
| `avg_throughput_mbps`, `avg_latency_ms`, `avg_packet_loss_pct`, `avg_prb_utilization_pct` | Средние KPI за час |
| `measurements_count` | Сколько замеров вошло |

## marts.region_kpi

Те же показатели, агрегированные по региону и технологии, плюс `cells_count` — сколько ячеек дали замеры в этот час.

## marts.region_events

| Поле | Описание |
|---|---|
| `region`, `technology`, `hour` | Регион, технология, час события (UTC) |
| `event_type`, `severity`, `resolution_status` | Тип, критичность, статус |
| `events_count` | Сколько событий |
| `affected_cells_count` | Сколько разных ячеек затронуто |

## Примеры аналитических запросов

### Регионы и технологии: качество сети и серьёзные инциденты

```sql
WITH kpi AS (
    SELECT region, technology,
           round(avg(avg_latency_ms), 1)          AS avg_latency_ms,
           round(avg(avg_prb_utilization_pct), 1) AS avg_prb_pct,
           round(sum(total_traffic_volume_gb))    AS traffic_gb
    FROM marts.region_kpi
    GROUP BY region, technology
), ev AS (
    SELECT region, technology,
           sum(events_count) FILTER (WHERE severity IN ('major', 'critical')) AS major_critical_events
    FROM marts.region_events
    GROUP BY region, technology
)
SELECT k.*, coalesce(e.major_critical_events, 0) AS major_critical_events
FROM kpi k LEFT JOIN ev e USING (region, technology)
ORDER BY avg_latency_ms DESC;
```

| region | technology | avg_latency_ms | avg_prb_pct | traffic_gb | major_critical_events |
|---|---|---:|---:|---:|---:|
| Ленинградская область | 4G | 32,9 | 44,3 | 111 069 | 17 |
| Свердловская область | 4G | 32,0 | 42,8 | 108 226 | 20 |
| Республика Татарстан | 4G | 32,0 | 42,3 | 108 226 | 17 |
| Новосибирская область | 4G | 31,9 | 42,4 | 100 132 | 18 |
| Московская область | 4G | 31,6 | 41,6 | 101 579 | 12 |
| Краснодарский край | 4G | 30,4 | 39,4 | 87 389 | 12 |
| Свердловская область | 5G | 24,2 | 47,7 | 144 165 | 6 |
| Московская область | 5G | 23,8 | 47,4 | 140 436 | 10 |
| Краснодарский край | 5G | 23,2 | 46,5 | 161 727 | 10 |
| Новосибирская область | 5G | 22,7 | 45,7 | 148 842 | 7 |
| Ленинградская область | 5G | 22,6 | 45,2 | 127 250 | 8 |
| Республика Татарстан | 5G | 22,2 | 45,2 | 125 490 | 8 |

Вывод: ячеек 5G меньше (239 против 361), но в каждом регионе они дают больше трафика, чем 4G, при задержке на 7–10 мс ниже. Серьёзных инцидентов на 4G примерно вдвое больше: 96 против 49.

### Топ-10 самых загруженных ячеек

```sql
SELECT cell_id, region, technology,
       round(avg(avg_prb_utilization_pct), 1) AS avg_prb_pct,
       round(avg(avg_latency_ms), 1)          AS avg_latency_ms,
       sum(measurements_count)                AS hours
FROM marts.cell_kpi
GROUP BY cell_id, region, technology
ORDER BY avg_prb_pct DESC
LIMIT 10;
```

| cell_id | region | technology | avg_prb_pct | avg_latency_ms | hours |
|---|---|---|---:|---:|---:|
| CELL_00191 | Ленинградская область | 4G | 76,3 | 57,1 | 72 |
| CELL_00566 | Краснодарский край | 5G | 73,4 | 43,4 | 72 |
| CELL_00338 | Свердловская область | 5G | 71,7 | 41,3 | 72 |
| CELL_00559 | Краснодарский край | 5G | 71,3 | 44,6 | 72 |
| CELL_00154 | Ленинградская область | 5G | 70,1 | 40,9 | 72 |
| CELL_00131 | Ленинградская область | 4G | 69,7 | 50,7 | 71 |
| CELL_00408 | Новосибирская область | 5G | 69,4 | 40,4 | 72 |
| CELL_00262 | Республика Татарстан | 4G | 68,1 | 49,2 | 72 |
| CELL_00550 | Краснодарский край | 4G | 68,0 | 49,5 | 72 |
| CELL_00174 | Ленинградская область | 4G | 67,1 | 53,1 | 72 |

Такие ячейки — кандидаты на расширение ёмкости. 7 из 10 находятся в Ленинградской области и Краснодарском крае. У `CELL_00131` 71 час вместо 72: одного замера нет в исходном файле.
