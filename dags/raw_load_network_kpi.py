"""Батч-загрузка почасовых KPI сети в raw

Откуда: data/incoming/network_kpi.csv
Куда:  raw.network_kpi (+ строка в журнале ops.raw_loads)
Режим: полная загрузка файла
Повторный запуск с тем же файлом ничего не добавляет: задача получает статус skipped
"""
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

SOURCE_NAME = "network_kpi" # имя источника в журнале и имя таблицы в схеме raw
FILE_NAME = "network_kpi.csv"


@dag(
    dag_id="raw_load_network_kpi",
    schedule=None, # запуск вручную (триггер) или из общего DAG-оркестратора (?)
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False, # не создааем запуски за прошлое
    max_active_runs=1, # не более одного запуска одновременно
    # повтор задачи при временном сбое базы или диска
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["raw", "batch"],
)
def raw_load_network_kpi():
    @task
    def load_file():
        # во внутреннем слое импорты проходят проще, так как оркестратор читает файл
        # дага каждые несколько секунд
        from airflow.operators.python import get_current_context

        from common.raw_loader import load_whole_file, parse_csv

        # шаги внутри load_whole_file:
        # 1. прочитать файл и посчитать SHA-256
        # 2. разобрать CSV в список записей (значения остаются строками)
        # 3. в одной транзакции записать строку журнала и все записи в raw
        load_whole_file(
            source_name=SOURCE_NAME,
            table=SOURCE_NAME,
            file_name=FILE_NAME,
            parser=parse_csv,
            dag_run_id=get_current_context()["run_id"],
        )

    load_file()


raw_load_network_kpi()
