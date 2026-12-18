
from datetime import datetime, timezone
import json
import time

import requests

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook



SQLSERVER_CONN_ID = "sqlserver_source"
POSTGRES_CONN_ID = "postgres_target"

SEATUNNEL_API = "http://seatunnel-master:8080"

SOURCE_DATABASE = "ChicagoDB"
TARGET_DATABASE = "chicago_crimes"
TARGET_TABLE = "staging.chicago_crimes_stg"

BATCH_SIZE = 50000
POLL_INTERVAL = 5
JOB_TIMEOUT = 600




def build_source_query(watermark):

    return f"""
    SELECT
        ID AS id,
        CaseNumber AS case_number,
        CrimeDate AS crime_date,
        Block AS block,
        IUCR AS iucr,
        PrimaryType AS primary_type,
        Description AS description,
        LocationDescription AS location_description,
        Arrest AS arrest,
        Domestic AS domestic,
        Beat AS beat,
        District AS district,
        Ward AS ward,
        CommunityArea AS community_area,
        FBICode AS fbi_code,
        XCoordinate AS x_coordinate,
        YCoordinate AS y_coordinate,
        CrimeYear AS crime_year,
        UpdatedOn AS updated_on,
        Latitude AS latitude,
        Longitude AS longitude,
        Location AS location
    FROM dbo.ChicagoCrimes
    WHERE ID > {int(watermark)}
    ORDER BY ID
    """

def build_seatunnel_config(sql_conn, pg_conn, source_query):

    sql_host = sql_conn.host
    sql_port = sql_conn.port or 1433
    sql_database = sql_conn.schema or SOURCE_DATABASE

    pg_host = pg_conn.host
    pg_port = pg_conn.port or 5432
    pg_database = pg_conn.schema or TARGET_DATABASE

    sql_url = (
        f"jdbc:sqlserver://{sql_host}:{sql_port};"
        f"databaseName={sql_database};"
        "encrypt=true;"
        "trustServerCertificate=true"
    )

    pg_url = (
        f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_database}"
    )

    config = f"""
env {{
    job.name = "chicago_crimes"
    job.mode = "BATCH"
    parallelism = 1
}}

source {{
    Jdbc {{
        url = {json.dumps(sql_url)}
        driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        username = {json.dumps(sql_conn.login)}
        password = {json.dumps(sql_conn.password)}
        connection_check_timeout_sec = 30
        query = {json.dumps(source_query)}
    }}
}}

sink {{
    Jdbc {{
        url = {json.dumps(pg_url)}
        driver = "org.postgresql.Driver"
        username = {json.dumps(pg_conn.login)}
        password = {json.dumps(pg_conn.password)}

        database = {json.dumps(pg_database)}
        table = {json.dumps(TARGET_TABLE)}

        generate_sink_sql = true
        primary_keys = ["id"]
        enable_upsert = true
        batch_size = 50000
        max_retries = 3
    }}
}}
"""

    return config




def migrate_chicago_crimes():
    from airflow.providers.odbc.hooks.odbc import OdbcHook

    sql_conn = BaseHook.get_connection(SQLSERVER_CONN_ID)
    pg_conn = BaseHook.get_connection(POSTGRES_CONN_ID)

    print("Database connections retrieved successfully.")
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    sql_hook = OdbcHook(
        odbc_conn_id=SQLSERVER_CONN_ID,
        driver="ODBC Driver 18 for SQL Server",
    )
    watermark = pg_hook.get_first("""
    SELECT last_id
    FROM staging.watermarks
    WHERE pipeline_name = 'chicago_crimes'""")[0]


    expected_count = sql_hook.get_first(
    f"""
    SELECT COUNT(*)
    FROM dbo.ChicagoCrimes
    WHERE ID > {int(watermark)}
    """)[0]

    print(f"Expected source rows: {expected_count}")



    pg_hook.run(f"TRUNCATE TABLE {TARGET_TABLE}")

    remaining_rows = pg_hook.get_first(
    f"SELECT COUNT(*) FROM {TARGET_TABLE}"
)[0]

    print(f"Rows remaining after TRUNCATE: {remaining_rows}")

    if remaining_rows != 0:
        raise RuntimeError(
        f"TRUNCATE failed. {remaining_rows} rows remain in staging.")   
    print("Staging table cleared.")
    source_query = build_source_query(watermark)
    config = build_seatunnel_config(sql_conn, pg_conn,source_query)

    #Submit job through SeaTunnel REST API
    print("Submitting SeaTunnel job...")

    response = requests.post(
        f"{SEATUNNEL_API}/submit-job/upload",
        files={
            "config_file": (
                "chicago_crimes.conf",
                config,
                "text/plain",
            )
        },
        timeout=60,
    )

    response.raise_for_status()

    submission = response.json()
    job_id = submission["jobId"]

    print(f"SeaTunnel job submitted. Job ID: {job_id}")


    start_time = time.monotonic()

    while True:

        if time.monotonic() - start_time > JOB_TIMEOUT:
            raise TimeoutError(
                f"SeaTunnel job {job_id} exceeded "
                f"{JOB_TIMEOUT} seconds. "
                "Inspect the SeaTunnel job before rerunning."
            )

        status_response = requests.get(
            f"{SEATUNNEL_API}/job-info/{job_id}",
            timeout=30,
        )

        status_response.raise_for_status()

        job_info = status_response.json()
        job_status = job_info.get("jobStatus")

        print(f"SeaTunnel job status: {job_status}")

        if job_status == "FINISHED":
            break

        if job_status in ("FAILED", "CANCELED"):
            raise RuntimeError(
                f"SeaTunnel job failed: "
                f"{job_info.get('errorMsg')}"
            )

        time.sleep(POLL_INTERVAL)

    print("SeaTunnel job finished successfully.")


    validation = pg_hook.get_first(
        f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT id) AS unique_ids,
            MIN(id) AS min_id,
            MAX(id) AS max_id
        FROM {TARGET_TABLE}
        """
    )

    total_rows, unique_ids, min_id, max_id = validation

    print(f"Staging rows: {total_rows}")
    print(f"Unique IDs: {unique_ids}")
    print(f"Minimum ID: {min_id}")
    print(f"Maximum ID: {max_id}")

    if total_rows != expected_count:
        raise ValueError(
            f"Row count mismatch. "
            f"Expected {expected_count}, got {total_rows}"
        )

    if unique_ids != expected_count:
        raise ValueError(
            f"Duplicate IDs detected. "
            f"Expected {expected_count} unique IDs, "
            f"got {unique_ids}"
        )

    print(
        "MIGRATION VALIDATION PASSED: "
        f"{total_rows} records successfully migrated."
    )

    if total_rows > 0:
        pg_hook.run(
        "CALL staging.publish_chicago_crimes();"
    )
        print("Records published and watermark updated.")
    else:
        print("No new records. Skipping publish.")


with DAG(
    dag_id="chicago_crimes_migration",
    description="SQL Server to PostgreSQL using SeaTunnel Zeta",
    start_date=datetime(2026, 12, 18, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["chicago-crimes", "seatunnel", "migration"],
) as dag:

    migrate = PythonOperator(
        task_id="migrate_and_validate",
        python_callable=migrate_chicago_crimes,
        retries=0,
        execution_timeout=__import__("datetime").timedelta(
            minutes=15
        ),
    )
