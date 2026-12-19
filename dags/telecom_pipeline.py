"""сквозной запуск raw затем cleaned затем marts по расписанию или одной командой"""

from datetime import datetime, timezone

from airflow.decorators import dag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


def run_dag(dag_id, conf=None):
    # запускает другой даг и ждет его завершения
    # упавший шаг останавливает всю цепочку
    # повторы настроены внутри дочерних дагов поэтому здесь их нет
    return TriggerDagRunOperator(
        task_id=f"run_{dag_id}",
        trigger_dag_id=dag_id,
        conf=conf or {},
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
    )


@dag(
    dag_id="telecom_pipeline",
    schedule="@hourly",  # kpi почасовые поэтому и запуск раз в час
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,  # не создавать запуски за прошлое
    max_active_runs=1,  # не более одного запуска одновременно
    tags=["pipeline"],
)
def telecom_pipeline():
    # шаги идут по очереди чтобы уложиться в лимит четырех параллельных задач
    infrastructure = run_dag("raw_load_network_infrastructure")
    kpi = run_dag("raw_load_network_kpi")
    # batch_size 0 значит забрать все оставшиеся события
    events = run_dag("raw_load_network_events", {"batch_size": 0})
    # marts_load_network сам запускает cleaned_load_network
    marts = run_dag("marts_load_network")

    infrastructure >> kpi >> events >> marts


telecom_pipeline()
