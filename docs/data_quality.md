# Качество данных и карантин

Проверки выполняются в DAG-е `cleaned_load_network` (код — `dags/common/cleaned_quality.py`) над всеми записями последней версии каждого файла в raw. Запись, нарушившая хотя бы одно правило, целиком уходит в `quarantine.rejected_rows` со списком всех нарушений; остальные записи типизируются и пишутся в cleaned.

Порядок проверок важен: сначала проверяется справочник, и KPI и события, которые ссылаются на отбракованную ячейку, тоже уходят в карантин.

## Правила

### Покрытие требований задания

| Требование | Правила |
|---|---|
| Контроль схемы | обязательные колонки (иначе DAG падает); RAW01; DQ11, DQ13–DQ16; INF07, DQ08, EVT06, EVT08 |
| Полнота | INF01, INF03, INF05, INF06; DQ01–DQ04, DQ12, DQ18–DQ20; EVT01, EVT03, EVT05, EVT07, EVT09–EVT11 |
| Уникальность | INF02, DQ10, EVT02 |
| Допустимые диапазоны | DQ05–DQ07, DQ21–DQ23; INF04 |
| Ссылочная целостность | DQ09, DQ24–DQ27; EVT04, EVT13, EVT15 |
| Свежесть | INF08, EVT14; DQ17, EVT12 (по параметру, по умолчанию выключены) |

### Все записи

| Код | Правило |
|---|---|
| RAW01 | Запись в raw не является JSON-объектом или не разобралась при загрузке |
| — | Во входных данных нет обязательной колонки → DAG падает целиком |

### Справочник ячеек

| Код | Правило |
|---|---|
| INF01 | Пустой `cell_id` |
| INF02 | `cell_id` повторяется |
| INF03 | Пустая `technology` |
| INF04 | `technology` не `4G` и не `5G` |
| INF05 | Пустой `region` |
| INF06 | Пустой `city` |
| INF07 | `installation_date` не распознаётся как дата |
| INF08 | `installation_date` в будущем |

### Сетевые KPI

| Код | Правило |
|---|---|
| DQ01 | Пустой `cell_id` |
| DQ02 | Пустой `throughput` |
| DQ03 | Пустая `latency` при ненулевом трафике |
| DQ04 | Пустой `packet_loss` при ненулевом трафике |
| DQ05 | Отрицательный `traffic_volume` |
| DQ06 | `packet_loss` вне 0–100 |
| DQ07 | `prb_utilization` вне 0–100 |
| DQ08 | Пустое или нераспознаваемое время |
| DQ09 | `cell_id` нет в справочнике |
| DQ10 | Повтор по (`cell_id`, время) |
| DQ11, DQ13–DQ16 | Нечисловое значение в `throughput`, `traffic_volume`, `latency`, `packet_loss`, `prb_utilization` |
| DQ12 | Пустой `traffic_volume` |
| DQ17 | Замер старше порога свежести `max_kpi_age_hours` (если задан) |
| DQ18 | Пустой `prb_utilization` |
| DQ19 | Пустой `region` |
| DQ20 | Пустая `technology` |
| DQ21 | Отрицательный `throughput` |
| DQ22 | Отрицательная `latency` |
| DQ23 | `technology` не `4G` и не `5G` |
| DQ24 | `cell_id` неоднозначен: повторяется в справочнике |
| DQ25 | `region` не совпадает со справочником |
| DQ26 | `technology` не совпадает со справочником |
| DQ27 | Ячейка отбракована в справочнике |

### События сети

| Код | Правило |
|---|---|
| EVT01 | Пустой `event_id` |
| EVT02 | `event_id` повторяется |
| EVT03 | Пустой `cell_id` |
| EVT04 | `cell_id` нет в справочнике |
| EVT05 | Пустой `event_timestamp` |
| EVT06 | `event_timestamp` не распознаётся |
| EVT07 | Пустой `received_at` |
| EVT08 | `received_at` не распознаётся |
| EVT09 | Пустой `event_type` |
| EVT10 | Пустой `severity` |
| EVT11 | Пустой `resolution_status` |
| EVT12 | Событие старше порога свежести `max_event_age_hours` (если задан) |
| EVT13 | `cell_id` неоднозначен: повторяется в справочнике |
| EVT14 | Событие поступило раньше, чем произошло |
| EVT15 | Ячейка отбракована в справочнике |

Пороги свежести задаются при запуске `cleaned_load_network` (Trigger DAG w/ config). По умолчанию выключены — почему, см. [decisions.md](decisions.md).

## Результат на наших данных

Справочник — без ошибок. KPI — 19 записей в карантине из 43 204 (0,04 %), события — 6 из 1 208 (0,5 %).

| Источник | Код | Нарушение | Записей |
|---|---|---|---:|
| KPI | DQ10 | Повтор замера (4 пары дублей) | 8 |
| KPI | DQ01 | Пустой `cell_id` | 1 |
| KPI | DQ02 | Пустой `throughput` | 1 |
| KPI | DQ03 | Пустая `latency` при ненулевом трафике | 1 |
| KPI | DQ05 | Отрицательный `traffic_volume` | 1 |
| KPI | DQ06 | `packet_loss` = 123,4 % | 1 |
| KPI | DQ07 | Отрицательный `prb_utilization` | 1 |
| KPI | DQ08 | Нераспознаваемое время | 1 |
| KPI | DQ09 | Ячейка `CELL_99999` нет в справочнике | 1 |
| KPI | DQ11 | `throughput = "sensor_error"` | 1 |
| KPI | DQ23, DQ26 | `technology = 3G` | 1 |
| KPI | DQ25 | Регион не совпадает со справочником | 1 |
| События | EVT02 | Повтор `event_id` (1 пара) | 2 |
| События | EVT04 | Ячейка `CELL_99999` нет в справочнике | 1 |
| События | EVT06 | `event_timestamp = "invalid-timestamp"` | 1 |
| События | EVT10 | Пустой `severity` | 1 |
| События | EVT14 | Поступило раньше, чем произошло | 1 |

## Отчёт о качестве

Сколько записей отбраковано каждым правилом:

```sql
SELECT q.source_name,
       e ->> 'error_code'   AS error_code,
       e ->> 'error_reason' AS error_reason,
       count(*)             AS rows
FROM quarantine.rejected_rows q
CROSS JOIN LATERAL jsonb_array_elements(q.quality_errors) AS e
GROUP BY 1, 2, 3
ORDER BY 1, 2;
```

Посмотреть конкретную ошибочную запись и что с ней не так:

```sql
SELECT source_name, raw_load_id, raw_row_num, raw_data, quality_errors
FROM quarantine.rejected_rows
WHERE quality_errors @> '[{"error_code": "DQ06"}]';
```

Баланс по источникам (`raw = cleaned + quarantine`) сверяется в каждом запуске и выводится в лог `cleaned_load_network`.
