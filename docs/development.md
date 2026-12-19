# Разработка: работа со стендом

Инструкция для участников команды. Общее описание проекта — в [README](../README.md).

## 1. Что нужно установить

- Git
- Docker Engine и плагин Compose v2 (версия 2.20 или новее)
- Bash. На Винде - только WSL2
- Минимум 4 гб RAM для Докера

Проверка:

```bash
docker compose version # должно показать v2.x
docker ps # должно показать таблицу без ошибок
```

Установка на UNIX-машину:

```bash
sudo apt update
sudo apt install docker.io docker-compose-v2
sudo usermod -aG docker $USER # затем выйти из системы и войти снова, новый терминал не поможет
```

Нужен именно пакет `docker-compose-v2`. Старый `docker-compose` не подходит (проверено и сжег достаточное количество нервных клеток на этом)

## 2. Первый запуск

```bash
git clone https://github.com/fenrirg6/mts_hackathon_de_group_22.git
cd mts_hackathon_de_group_22
bash up.sh
```

Первый запуск занимает несколько минут (или много - лучше использовать трехбуквенный сервис) - скачиваются образы

| Что | Как подключиться |
|---|---|
| Airflow UI | http://localhost:8080, логин `admin`, пароль `admin_local` |
| PostgreSQL из DBeaver | хост `localhost`, порт `55432`, база `telecom`, логин `telecom`, пароль `telecom_local` |
| PostgreSQL из DAG-а | `postgres_conn_id="telecom_dwh"` (хост `postgres`, порт `5432`) |

Проверка стенда: в Airflow включите DAG `infra_smoke`, нажмите Trigger DAG и дождитесь зеленого статуса

## 3. Регулярная работа

Получить изменения коллег:

```bash
git pull
bash up.sh
```

`bash up.sh` можно запускать сколько угодно раз: он применяет только новые миграции и ничего не удаляет. Новые DAG-и Airflow подхватывает сам в течение пары минут

Отправить свои изменения:

```bash
git switch -c feature/краткое-название
git add <файлы>
git commit -m "Что сделано"
git push -u origin feature/краткое-название
```

Затем откройте PR в `main` на GitHub

Остановить стенд (данные сохранятся):

```bash
docker compose down
```

## 4. Куда что класть

| Папка | Что лежит | Примечание |
|---|---|---|
| `dags/` | Python-файлы DAG-ов | Только синтаксис Airflow 2.11, без `airflow.sdk` |
| `sql/` | SQL-запросы, которые выполняют задачи DAG-ов | В контейнере: `/opt/airflow/sql` |
| `migrations/` | DDL: создание схем и таблиц | Правила в разделе 5 |
| `data/incoming/` | Входные файлы (CSV, JSON) | Хранятся в Git. В контейнере: `/opt/airflow/data/incoming`, только чтение |
| `docs/` | Документация и презентация | |
| `infra/`, `compose.yaml`, `up.sh` | Инфраструктура стенда | Пишите, если нужно что-то прикрутить или исправить |

Схемы в базе `telecom`:

| Схема | Назначение |
|---|---|
| `raw` | Данные как пришли из файлов |
| `cleaned` | Очищенные и типизированные данные |
| `marts` | Витрины для аналитики |
| `quarantine` | Отбракованные записи и причины |
| `ops` | Служебные таблицы (журнал миграций) |

Главное правило: **структура таблиц создается в `migrations/`, а данные загружаются и преобразуются в `dags/` и `sql/`**. DAG не должен делать `CREATE TABLE`

## 5. Миграции

Чтобы добавить таблицу, создайте файл `migrations/NNN_название.sql`:

- `NNN` - следующий свободный номер из трех цифр. Напишите номер в чат, чтобы двое не заняли один и тот же (или просто перед созданием ветки проверьте ветки коллег)
- Название: строчная латиница, цифры и `_`. Пример: `002_raw_network_kpi.sql`
- Внутри только SQL, без `BEGIN` и `COMMIT`
- **Уже закоммиченную миграцию не редактировать.** Нужна правка - добавьте новый файл с `ALTER TABLE`. Иначе у коллег `bash up.sh` остановится с ошибкой `Applied migration changed`.

Применить: `bash up.sh`

## 6. Входные данные

Входные файлы лежат в репозитории в `data/incoming/`: `network_infrastructure.csv`, `network_kpi.csv`, `network_events.json`. В контейнере Airflow папка доступна только на чтение по пути `/opt/airflow/data/incoming`. Описание файлов — в [data_sources.md](data_sources.md)

## 7. Python-библиотеки

Выполнять питоновский код локально для DAG-ов не нужно: код выполняется внутри контейнера Airflow

Проверить, есть ли библиотека в образе:

```bash
docker compose exec airflow-scheduler pip show <пакет>
```

Если ее нет, напишите Кириллу. Не делайте `pip install` внутри контейнера: при пересоздании контейнера пакет пропадет, а у коллег его не будет вовсе

## 8. Полезные команды

```bash
docker compose ps # состояние сервисов
docker compose logs --tail=80 airflow-scheduler # логи планировщика
docker compose exec airflow-scheduler airflow dags list-import-errors # ошибки в DAG-ах
docker compose exec postgres psql -U telecom -d telecom # консоль базы
```

## 9. Возможные проблемы

| Сообщение | Что делать |
|---|---|
| `unknown shorthand flag: 'd'` или `unknown command: docker compose` | Не установлен Compose v2: `sudo apt install docker-compose-v2` |
| `permission denied ... docker.sock` | `sudo usermod -aG docker $USER`, затем перелогиниться. Не запускать через `sudo` |
| `port is already allocated` | Создать файл `.env` со строкой `AIRFLOW_HOST_PORT=8081` или `PG_HOST_PORT=55433` |
| `Applied migration changed` | Кто-то изменил примененную миграцию. Вернуть файл к прежнему виду |
| DAG не появился в UI | Подождать 1–2 минуты, затем проверить `list-import-errors` (или посмотреть красную плашку в UI) |
| DAG запущен, но висит в очереди | Включить его переключателем слева в списке DAG-ов |

Полный сброс стенда. **Удаляет базу и логи**, после него нужно заново загрузить данные:

```bash
docker compose down -v
bash up.sh
```
