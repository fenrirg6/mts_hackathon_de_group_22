# Telecom Data Pipeline — группа 22

Воспроизводимый ELT-pipeline для синтетических телеком-данных: загрузка трёх источников разных форматов, автоматические проверки качества с карантином ошибочных записей, очистка и аналитические витрины в PostgreSQL. Оркестрация — Apache Airflow, весь стенд поднимается одной командой в Docker Compose.

**Команда:** Кирилл (инфраструктура, загрузка в raw), Нарек (данные, слой cleaned), Алина (правила качества данных), Миша (витрины), Рустем (документация).

## Задача

Телеком-оператор получает сетевые KPI, события оборудования и справочник базовых станций в разных форматах, с разной периодичностью и качеством. Нужно превратить их в согласованные данные для аналитических и ML-команд: загрузить, проверить, очистить и собрать витрины.

## Результат на наших данных

| Источник | Формат, режим | Пришло (raw) | Прошло (cleaned) | Карантин |
|---|---|---:|---:|---:|
| Справочник ячеек | CSV, полный снимок | 600 | 600 | 0 |
| Сетевые KPI | CSV, полная загрузка | 43 204 | 43 185 | 19 |
| События сети | JSON, инкрементально батчами | 1 208 | 1 202 | 6 |

Витрины после загрузки: `marts.cell_kpi` — 43 185 строк, `marts.region_kpi` — 865, `marts.region_events` — 1 068.

## Архитектура

```mermaid
flowchart LR
    subgraph SRC["data/incoming"]
        INF["network_infrastructure.csv"]
        KPI["network_kpi.csv"]
        EVT["network_events.json"]
    end
    subgraph PG["PostgreSQL: база telecom"]
        RAW[("raw<br/>как пришло, jsonb")]
        OPS[("ops<br/>журнал загрузок")]
        Q[("quarantine<br/>отбраковка + причины")]
        CL[("cleaned<br/>типы, ключи, UTC")]
        M[("marts<br/>витрины")]
    end
    INF -->|raw_load_network_infrastructure| RAW
    KPI -->|raw_load_network_kpi| RAW
    EVT -->|"raw_load_network_events<br/>(батчами)"| RAW
    RAW -.-> OPS
    RAW -->|"cleaned_load_network<br/>проверки качества"| CL
    RAW -->|не прошло проверки| Q
    CL -->|marts_load_network| M
```

| Слой | Что хранит |
|---|---|
| `raw` | Каждая запись источника целиком, без изменений, в колонке `jsonb` |
| `ops` | Журнал загрузок `ops.raw_loads` и журнал миграций |
| `quarantine` | Записи, не прошедшие проверки, со списком ошибок |
| `cleaned` | Типизированные данные с первичными и внешними ключами, время в UTC |
| `marts` | Агрегированные витрины для аналитики |

## Быстрый старт

Нужны Git, Docker Engine с Compose v2 (≥ 2.20), Bash (на Windows — WSL2) и от 4 ГБ памяти для Docker.

```bash
git clone https://github.com/fenrirg6/mts_hackathon_de_group_22.git
cd mts_hackathon_de_group_22
bash up.sh
```

Первый запуск занимает несколько минут: скачиваются образы. Входные данные уже лежат в `data/incoming/`.

| Что | Где |
|---|---|
| Airflow UI | http://localhost:8080, логин `admin`, пароль `admin_local` |
| PostgreSQL | `localhost:55432`, база `telecom`, логин `telecom`, пароль `telecom_local` |

Запуск пайплайна и проверка результата: [docs/pipeline.md](docs/pipeline.md#запуск).

## Документация

| Документ | Содержание |
|---|---|
| [docs/data_sources.md](docs/data_sources.md) | Источники: поля, форматы, режимы поступления |
| [docs/data_model.md](docs/data_model.md) | Слои и таблицы базы |
| [docs/pipeline.md](docs/pipeline.md) | DAG-и, порядок запуска, повторный запуск без дублей |
| [docs/data_quality.md](docs/data_quality.md) | Правила качества, карантин, отчёт о качестве |
| [docs/marts.md](docs/marts.md) | Витрины и примеры аналитических запросов |
| [docs/decisions.md](docs/decisions.md) | Решения команды и известные ограничения |
| [docs/development.md](docs/development.md) | Для разработчиков: стенд, миграции, Git, типовые проблемы |

## Структура репозитория

```
compose.yaml, up.sh   стенд: PostgreSQL 16 + Airflow 2.11
infra/                инициализация БД и Airflow, мигратор
migrations/           DDL: схемы и таблицы (NNN_name.sql)
dags/                 DAG-и Airflow
dags/common/          общий код: загрузка в raw, проверки качества, сборка cleaned
sql/marts/            SQL сборки витрин
data/incoming/        входные файлы
docs/                 документация и презентация
```

## Материалы для сдачи

- [x] Код решения
- [x] README с описанием подхода
- [x] Инструкция по воспроизведению
- [ ] Презентация: `docs/presentation.pdf`
- [ ] Видео 5–7 минут: ссылка
