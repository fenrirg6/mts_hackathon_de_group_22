
"""Загрузка аналитических витрин из слоя cleaned в marts."""

from datetime import datetime, timezone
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
    tags=["marts", "batch"],
)
def marts_load_network():

    # Запускаем Cleaned и ждём успешного завершения.
    run_cleaned = TriggerDagRunOperator(
        task_id="run_cleaned_load",
        trigger_dag_id="cleaned_load_network",
        wait_for_completion=True,
        poke_interval=30,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    @task
    def load_marts():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()

        try:
            with conn:
                with conn.cursor() as cursor:

                    # Проверяем наличие KPI-данных.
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

                    # Обновляем все три витрины одной транзакцией.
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

    run_cleaned >> load_marts()


marts_load_network()
