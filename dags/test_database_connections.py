
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


SQLSERVER_CONN_ID = "sqlserver_source"
POSTGRES_CONN_ID = "postgres_target"


def test_sqlserver_connection():

    hook = OdbcHook(
    odbc_conn_id=SQLSERVER_CONN_ID,
    driver="ODBC Driver 18 for SQL Server",
)

    query = """
        SELECT
            DB_NAME() AS database_name,
            COUNT(*) AS total_rows
        FROM dbo.ChicagoCrimes;
    """

    result = hook.get_first(query)

    database_name, total_rows = result

    print("SQL Server connection successful!")
    print(f"Database: {database_name}")
    print(f"ChicagoCrimes rows: {total_rows}")


def test_postgres_connection():

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    query = """
        SELECT
            current_database() AS database_name,
            current_schema() AS schema_name,
            version() AS postgres_version;
    """

    result = hook.get_first(query)

    database_name, schema_name, postgres_version = result

    print("PostgreSQL connection successful!")
    print(f"Database: {database_name}")
    print(f"Schema: {schema_name}")
    print(f"Version: {postgres_version}")


with DAG(
    dag_id="test_database_connections",
    description="Test SQL Server and PostgreSQL connections",
    start_date=datetime(2026, 12, 18, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["chicago-crimes", "database", "test"],
) as dag:

    test_sqlserver = PythonOperator(
        task_id="test_sqlserver",
        python_callable=test_sqlserver_connection,
    )

    test_postgres = PythonOperator(
        task_id="test_postgres",
        python_callable=test_postgres_connection,
    )

