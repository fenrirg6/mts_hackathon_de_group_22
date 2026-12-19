"""загрузка аналитических витрин из слоя cleaned в marts"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


SQL_DIR = Path("/opt/airflow/sql/marts")
CONN_ID = "telecom_dwh"


@dag(
    dag_id="marts_load_network",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    # повтор задачи при временном сбое базы
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["marts", "batch"],
)
def marts_load_network():

    # запускаем cleaned и ждем успешного завершения
    # повторы настроены внутри самого cleaned поэтому здесь они выключены
    run_cleaned = TriggerDagRunOperator(
        task_id="run_cleaned_load",
        trigger_dag_id="cleaned_load_network",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
        retries=0,
    )

    @task
    def load_marts():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()

        try:
            with conn:
                with conn.cursor() as cursor:

                    # проверяем наличие данных kpi
                    cursor.execute(
                        "SELECT COUNT(*) FROM cleaned.network_kpi"
                    )
                    kpi_count = cursor.fetchone()[0]

                    cursor.execute(
                        "SELECT COUNT(*) FROM cleaned.network_events"
                    )
                    events_count = cursor.fetchone()[0]

                    if not kpi_count:
                        raise ValueError(
                            "В cleaned.network_kpi нет данных"
                        )

                    # обновляем все три витрины одной транзакцией
                    files = (
                        "cell_kpi.sql",
                        "region_kpi.sql",
                        "region_events.sql",
                    )

                    for file_name in files:
                        sql_path = SQL_DIR / file_name

                        if not sql_path.is_file():
                            raise FileNotFoundError(
                                f"SQL-файл не найден: {sql_path}"
                            )

                        cursor.execute(
                            sql_path.read_text(encoding="utf-8")
                        )

                        print(f"Витрина обновлена: {file_name}")

                    print(
                        f"Обработано KPI: {kpi_count}, "
                        f"событий: {events_count}"
                    )

        finally:
            conn.close()

    @task
    def report_quality():
        # пишем в лог задачи сводку карантина и свежесть источников
        # задача только сообщает и не останавливает пайплайн
        import logging

        from airflow.providers.postgres.hooks.postgres import PostgresHook

        log = logging.getLogger(__name__)
        hook = PostgresHook(postgres_conn_id=CONN_ID)

        summary = hook.get_records(
            "SELECT source_name, error_code, error_reason, rejected_rows "
            "FROM marts.data_quality_summary "
            "ORDER BY rejected_rows DESC, source_name, error_code"
        )
        if not summary:
            log.info("карантин пуст")
        for source_name, error_code, error_reason, rejected_rows in summary:
            log.info("карантин %s %s %s строк %s", source_name, error_code, error_reason, rejected_rows)

        late_events = hook.get_first("SELECT COUNT(*) FROM marts.late_events")[0]
        log.info("запоздавших событий в cleaned %s", late_events)

        stale = []
        freshness = hook.get_records(
            "SELECT source_name, latest_record_at, lag, max_lag, status "
            "FROM marts.data_freshness ORDER BY source_name"
        )
        for source_name, latest_record_at, lag, max_lag, status in freshness:
            log.info(
                "свежесть %s последняя запись %s отставание %s порог %s статус %s",
                source_name, latest_record_at, lag, max_lag, status,
            )
            if status != "fresh":
                stale.append(source_name)
        if stale:
            log.warning("данные устарели или отсутствуют %s", " ".join(stale))

    run_cleaned >> load_marts() >> report_quality()


marts_load_network()
