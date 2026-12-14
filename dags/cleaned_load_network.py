"""Publish the validated raw snapshot into cleaned and quarantine."""

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="cleaned_load_network",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    params={
        "max_kpi_age_hours": Param(None, type=["null", "integer"], minimum=0),
        "max_event_age_hours": Param(None, type=["null", "integer"], minimum=0),
    },
    tags=["cleaned", "data-quality"],
)
def cleaned_load_network():
    @task
    def validate_and_publish():
        from contextlib import closing

        from airflow.operators.python import get_current_context
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        from common.cleaned_loader import rebuild_cleaned
        from common.raw_loader import CONN_ID

        context = get_current_context()
        with closing(PostgresHook(postgres_conn_id=CONN_ID).get_conn()) as conn:
            return rebuild_cleaned(
                conn,
                reference_time=context["logical_date"],
                max_kpi_age_hours=context["params"]["max_kpi_age_hours"],
                max_event_age_hours=context["params"]["max_event_age_hours"],
            )

    validate_and_publish()


cleaned_load_network()
