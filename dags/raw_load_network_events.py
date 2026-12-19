"""Инкрементальная загрузка событий сети в raw

Откуда: data/incoming/network_events.json
Куда: raw.network_events (+ строки в журнале ops.raw_loads)
Режим: батчами. Файл отсортирован по времени поступления (received_at), поэтому
	порядок записей в файле == порядок их прихода. Каждый запуск забирает
        следующие batch_size записей после уже загруженных -- как чтение по offset
        из очереди. Запоздавшие события не теряются: позиция считается по порядку
        поступления, а не по времени самого события
Когда новых записей нет, задача получает статус skipped
"""
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param

SOURCE_NAME = "network_events"
FILE_NAME = "network_events.json"


@dag(
    dag_id="raw_load_network_events",
    schedule=None, # запуск вручную; каждый запуск = следующий батч
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1, # батчи загружаются строго по очереди
    # повтор задачи при временном сбое базы или диска
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        # размер батча можно поменять при запуске (Trigger DAG w/ config).
        "batch_size": Param(
            300, type="integer", minimum=0,
            description="Сколько событий загрузить за запуск. 0 = все оставшиеся",
        ),
    },
    tags=["raw", "incremental"],
)
def raw_load_network_events():
    @task
    def load_next_batch():
        import logging

        from airflow.exceptions import AirflowSkipException
        from airflow.operators.python import get_current_context

        from common.raw_loader import count_loaded, load_records, parse_json, read_source_file

        log = logging.getLogger(__name__)
        context = get_current_context()
        batch_size = int(context["params"]["batch_size"])

        # 1. читаем файл и разбираем все записи
        data, file_sha256 = read_source_file(FILE_NAME)
        records = parse_json(data)

        # 2. смотрим в журнал - сколько записей этого файла уже в raw (так получаем offset)
        already = count_loaded(SOURCE_NAME, file_sha256)
        if already >= len(records):
            raise AirflowSkipException(f"Новых событий нет: загружено {already} из {len(records)}")

        # 3. дергаем следующую порцию
        end = len(records) if batch_size == 0 else min(already + batch_size, len(records))
        batch = records[already:end]
        log.info("Порция: записи %s..%s из %s", already + 1, end, len(records))

        # 4 пишем порцию и строку журнала одной транзакцией
        # если ту же порцию успел записать другой триггер дага, то вернется None
        load_id = load_records(
            source_name=SOURCE_NAME,
            table=SOURCE_NAME,
            file_name=FILE_NAME,
            file_sha256=file_sha256,
            records=batch,
            row_from=already + 1,
            dag_run_id=context["run_id"],
        )
        if load_id is None:
            raise AirflowSkipException("Этот батч уже загружен другим запуском")

    load_next_batch()


raw_load_network_events()
