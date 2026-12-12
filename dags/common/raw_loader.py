"""Общий код загрузки файлов в raw. Используется тремя DAG`ами raw_load_*.

Принципы raw-слоя:
	1) запись сохраняется как есть, целиком в колонке raw_data (jsonb), без типизации, чистки и пр.,
 	2) каждый батч получает load_id в журнале ops.raw_loads,
	3) повторный запуск с тем же файлом ничего не добавляет (проверка по SHA-256 содержим. файла),
  	4) журнал и данные пишутся в одной транзакции
"""
from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
from pathlib import Path

from psycopg2 import sql
from psycopg2.extras import Json, execute_values

# папка data/incoming репо, примонтированная в контейнер только на чтение
INCOMING_DIR = Path("/opt/airflow/data/incoming")
# подключение к БД telecom, задано переменной AIRFLOW_CONN_TELECOM_DWH в compose.yaml
CONN_ID = "telecom_dwh"

log = logging.getLogger(__name__)


def read_source_file(file_name: str) -> tuple[bytes, str]:
    """Читает файл целиком и возвращает (байты, SHA-256)

    Хеш считается по тем же байтам, которые потом разбираются,
    поэтому файл не может измениться между проверкой и загрузкой
    """
    path = INCOMING_DIR / file_name
    if not path.is_file():
        raise FileNotFoundError(
            f"Нет файла {path}. Положите {file_name} в data/incoming/ в корне репозитория"
        )
    data = path.read_bytes()
    return data, hashlib.sha256(data).hexdigest()


def parse_csv(data: bytes) -> list[dict]:
    """CSV -> список словарей {колонка: значение-строка}

    Имена колонок берутся из заголовка файла, а не зашиты в код:
    если генератор добавит колонку, она просто появится в raw_data
    """
    text = data.decode("utf-8-sig") # utf-8-sig убирает BOM, если файл .xlsx/xls
    header = text.split("\n", 1)[0]
    # разделитель определяем по заголовку: берем тот, что встречается чаще
    delimiter = max(",;\t|", key=header.count)
    reader = csv.DictReader(
        io.StringIO(text, newline=""),
        delimiter=delimiter,
        restkey="_extra_columns", # лишние значения в строке не теряются, а кладутся сюда (мало ли))
        restval=None, # недостающие значения станут нуллами
    )
    if not reader.fieldnames:
        raise ValueError("CSV файл пуст: нет строки заголовка")
    return [dict(row) for row in reader]


def parse_json(data: bytes) -> list:
    """JSON -> список записей. Понимает три варианта файла:

    1. массив: [ {...}, {...} ]
    2. объект с массивом: { "events": [ {...}, {...} ] }
    3. NDJSON: по одному объекту на строку
    """
    text = data.decode("utf-8-sig")
    try:
        document = json.loads(text)
    except json.JSONDecodeError:
        # целиком не разобрался -> считаем, что это NDJSON
        records, bad = [], 0
        for line in text.splitlines():
            if not line.strip():
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                # битую строку не выбрасываем: raw хранит все, что пришло
                # слой качества данных млжет найти ее по ключу _parse_error
                records.append({"_raw_line": line, "_parse_error": str(exc)})
                bad += 1
        if bad == len(records):
            raise ValueError("Файл не является ни JSON, ни NDJSON")
        if bad:
            log.warning("Строк NDJSON с ошибкой разбора: %s", bad)
        return records

    if isinstance(document, list):
        return document
    if isinstance(document, dict):
        lists = [value for value in document.values() if isinstance(value, list)]
        if len(lists) == 1:
            return lists[0]
    raise ValueError("Не найден массив записей в JSON-файле")


def count_loaded(source_name: str, file_sha256: str) -> int:
    """Сколько записей этого файла уже лежит в raw (0, если файл ещё не загружали)"""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    row = PostgresHook(postgres_conn_id=CONN_ID).get_first(
        "SELECT COALESCE(MAX(row_from + row_count - 1), 0) FROM ops.raw_loads "
        "WHERE source_name = %s AND file_sha256 = %s",
        parameters=(source_name, file_sha256),
    )
    return int(row[0])


def load_records(
    *,
    source_name: str,
    table: str,
    file_name: str,
    file_sha256: str,
    records: list,
    row_from: int,
    dag_run_id: str,
) -> int | None:
    """Записывает батч в raw.<table>. Возвращает load_id или None, если батч уже загружен"""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    if not records:
        raise ValueError(f"{file_name}: в батче нет ни одной записи")

    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    try:
        # "with conn" = одна транзакция: COMMIT при успехе, ROLLBACK при любой ошибке
        with conn, conn.cursor() as cur:
            # 1. регаем батч в журнале
            # ON CONFLICT DO NOTHING: если такой батч уже есть, строка не вставится
            # и RETURNING ничего не вернет -> это сигнал что "уже загружено"
            cur.execute(
                """
                INSERT INTO ops.raw_loads
                    (source_name, file_name, file_sha256, row_from, row_count, dag_run_id)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_name, file_sha256, row_from) DO NOTHING
                RETURNING load_id
                """,
                (source_name, file_name, file_sha256, row_from, len(records), dag_run_id),
            )
            registered = cur.fetchone()
            if registered is None:
                log.info("%s: батч с записи %s уже загружен, пропуск", file_name, row_from)
                return None
            load_id = registered[0]

            # 2. пишем сами записи пачками по 5000 строк
            # ммя таблицы подставляется через sql.Identifier (безопасно экранирует),
            # значения -- через параметры, Json() превращает dict в jsonb
            insert = sql.SQL("INSERT INTO raw.{} (load_id, row_num, raw_data) VALUES %s").format(
                sql.Identifier(table)
            )
            execute_values(
                cur,
                insert.as_string(conn),
                [(load_id, row_from + i, Json(record)) for i, record in enumerate(records)],
                page_size=5000,
            )
        log.info(
            "%s -> raw.%s: load_id=%s, записи %s..%s",
            file_name, table, load_id, row_from, row_from + len(records) - 1,
        )
        return load_id
    finally:
        conn.close()


def load_whole_file(*, source_name: str, table: str, file_name: str, parser, dag_run_id: str) -> None:
    """Полная (batch) загрузка: файл целиком за один запуск"""
    from airflow.exceptions import AirflowSkipException

    data, file_sha256 = read_source_file(file_name)
    records = parser(data)
    log.info("%s: прочитано записей: %s, sha256=%s", file_name, len(records), file_sha256)
    load_id = load_records(
        source_name=source_name,
        table=table,
        file_name=file_name,
        file_sha256=file_sha256,
        records=records,
        row_from=1,
        dag_run_id=dag_run_id,
    )
    if load_id is None:
        # задача получит статус skipped (розовый) чтобы было видно, что запуск ничего не сделал
        raise AirflowSkipException(f"{file_name} с таким содержимым уже загружен")
