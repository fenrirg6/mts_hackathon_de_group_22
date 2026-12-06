from datetime import datetime, timezone

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), catchup=False)
def infra_smoke():
    @task
    def verify_warehouse():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="telecom_dwh")
        expected = {"raw", "cleaned", "marts", "quarantine", "ops"}
        actual = {name for (name,) in hook.get_records("SELECT schema_name FROM information_schema.schemata")}
        if expected - actual:
            raise ValueError(f"Missing schemas: {sorted(expected - actual)}")
        print("Warehouse schemas OK:", sorted(expected))

    verify_warehouse()


infra_smoke()
