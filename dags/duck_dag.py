from __future__ import annotations

import pendulum

from airflow.decorators import dag, task
from duckdb_provider.hooks.duckdb_hook import DuckDBHook

@dag(
    start_date=pendulum.datetime(2023, 10, 26, tz="UTC"),
    catchup=False,
    schedule=None,
    tags=["duckdb", "example"],
)
def duck_dag_decorator():
    @task
    def setup_and_insert():
        """Creates a table and inserts data."""
        hook = DuckDBHook(conn_id="duckdb_default")
        sql = """
        CREATE TABLE IF NOT EXISTS my_table (id INT, name VARCHAR);
        INSERT INTO my_table VALUES (1, 'John'), (2, 'Jane');
        """
        hook.run(sql)

    @task
    def query_data():
        """Queries data from the table."""
        hook = DuckDBHook(conn_id="duckdb_default")
        sql = "SELECT * FROM my_table;"
        # The hook's run method can return results, which will be logged.
        records = hook.get_records(sql)
        for record in records:
            print(record)

    setup_and_insert() >> query_data()

duck_dag_decorator()
