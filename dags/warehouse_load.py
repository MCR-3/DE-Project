"""Warehouse load: build the DuckDB star schema (gold) from the staging.* tables of project-db with dbt.

One task, `dbt_build`, runs `dbt build` (models, snapshot, data tests) in a container of the image built
from docker_scripts/warehouse_dbt, with DockerOperator. dbt attaches project-db read-only and writes
data/warehouse/warehouse.duckdb (see the README section "Data Warehouse and Analytical Queries").

It is not on a clock: it runs when staging_load finishes (every finalize step succeeded), through the
Airflow Asset named in dags/dag_names.py, and can be triggered by hand. The models keep full runs only;
param `include_sample` also keeps sample runs and then writes a separate file, warehouse_test.duckdb,
so test data never reaches the real warehouse. A failed model or data test fails the task (dbt exit code).
The DAG's name lives in dags/dag_names.py.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Asset, Connection, Param
from docker.types import Mount

from dag_names import STAGING_ASSET_NAME, WAREHOUSE_DAG_DISPLAY_NAME, WAREHOUSE_DAG_ID

# The container is started by the host's Docker daemon (through docker.sock), so the bind-mount source
# must be a path on the host, not one inside the Airflow containers. Set it in .env.
host_data_dir = os.environ.get("HOST_DATA_DIR")
if not host_data_dir:
    raise ValueError("HOST_DATA_DIR is not set: put the absolute host path of the data/ folder in .env")

WAREHOUSE_PATH = ("{{ '/data/warehouse/warehouse_test.duckdb' if params.include_sample "
                  "else '/data/warehouse/warehouse.duckdb' }}")
DBT_VARS = "{include_sample: {{ 'true' if params.include_sample else 'false' }}}"

with DAG(
    dag_id=WAREHOUSE_DAG_ID,
    dag_display_name=WAREHOUSE_DAG_DISPLAY_NAME,
    start_date=datetime(2026, 11, 1),
    schedule=[Asset(STAGING_ASSET_NAME)],
    catchup=False,
    max_active_runs=1,  # a DuckDB file has a single writer
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},  # tables are rebuilt, the snapshot is idempotent
    params={
        "include_sample": Param(False, type="boolean", title="Include sample runs",
                                description="Also keep sample runs, in data/warehouse/warehouse_test.duckdb "
                                            "instead of the real warehouse.duckdb."),
    },
    tags=["warehouse"],
):

    db_conn = Connection.get("project-db")  # set up once in Admin -> Connections

    DockerOperator(
        task_id="dbt_build",
        image="warehouse-dbt:latest",  # built from docker_scripts/warehouse_dbt
        docker_url="unix://var/run/docker.sock",
        network_mode=os.environ.get("DOCKER_NETWORK", ""),  # the Compose network, so project-db resolves
        auto_remove="success",
        mount_tmp_dir=False,
        user=os.environ.get("AIRFLOW_UID", "50000"),  # so the DuckDB file matches Airflow's ownership
        mounts=[Mount(source=host_data_dir, target="/data", type="bind")],
        # data/warehouse may not exist yet (DuckDB does not create folders)
        entrypoint=["sh", "-c"],
        command=[f"mkdir -p /data/warehouse && exec dbt build --profiles-dir /app --vars \"{DBT_VARS}\""],
        environment={
            "PGHOST": db_conn.host, "PGPORT": str(db_conn.port), "PGDATABASE": db_conn.schema,
            "PGUSER": db_conn.login, "WAREHOUSE_PATH": WAREHOUSE_PATH,
            # not root: /app is read-only for this user, so dbt writes its files and the DuckDB
            # extensions under /tmp
            "HOME": "/tmp", "DBT_TARGET_PATH": "/tmp/dbt/target", "DBT_LOG_PATH": "/tmp/dbt/logs",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        private_environment={"PGPASSWORD": db_conn.password},
    )
