"""Warehouse load: build the DuckDB warehouse from the staging.* tables of project-db with dbt.

One task per dbt layer, in order, each running `dbt build --select <layer>` (its models and their data
tests) in a container of the image built from docker_scripts/warehouse_dbt, with DockerOperator:

  dbt_intermediate  models/intermediate  int_*: the staging rows of the runs to read
  dbt_snapshot      snapshots/           institution_snapshot: SCD2 history of the institutions
  dbt_gold          models/gold          dim_*, fact_inspection_measure: the star schema
  dbt_marts         models/marts         v_* helper views, mart_q1..mart_q5: the five analytical questions

dbt attaches project-db read-only and writes data/warehouse/warehouse.duckdb; everything is in its `gold`
schema (e.g. gold.mart_q1). A failed model or data test fails its task and stops the later layers.
See docs/warehouse/README.md.

It is not on a clock: it runs when staging_load finishes (every finalize step succeeded), through the
Airflow Asset named in dags/dag_names.py, and can be triggered by hand. The models keep complete full runs
only: dbt_intermediate fails if staging holds partial data (STAGING_SAMPLE_PERCENT below 100). Param
`include_sample` also keeps sample and partial runs and then writes a separate file,
warehouse_test.duckdb, so test data never reaches the real warehouse. The DAG's name lives in dags/dag_names.py.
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

# task id -> dbt selector of the layer, in build order
LAYERS = {
    "dbt_intermediate": "path:models/intermediate",
    "dbt_snapshot": "resource_type:snapshot",
    "dbt_gold": "path:models/gold",
    "dbt_marts": "path:models/marts",
}

with DAG(
    dag_id=WAREHOUSE_DAG_ID,
    dag_display_name=WAREHOUSE_DAG_DISPLAY_NAME,
    start_date=datetime(2026, 11, 1),
    schedule=[Asset(STAGING_ASSET_NAME)],
    catchup=False,
    max_active_runs=1,  # a DuckDB file has a single writer
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},  # tables are rebuilt, the snapshot is idempotent
    params={
        "include_sample": Param(False, type="boolean", title="Include sample and partial runs",
                                description="Also keep sample and partial runs, in data/warehouse/warehouse_test.duckdb "
                                            "instead of the real warehouse.duckdb."),
    },
    tags=["warehouse"],
):

    db_conn = Connection.get("project-db")  # set up once in Admin -> Connections

    def dbt_layer(task_id, selector):
        """A task running `dbt build` on one layer."""
        return DockerOperator(
            task_id=task_id,
            image="warehouse-dbt:latest",  # built from docker_scripts/warehouse_dbt
            docker_url="unix://var/run/docker.sock",
            network_mode=os.environ.get("DOCKER_NETWORK", ""),  # the Compose network, so project-db resolves
            auto_remove="success",
            mount_tmp_dir=False,
            user=os.environ.get("AIRFLOW_UID", "50000"),  # so the DuckDB file matches Airflow's ownership
            mounts=[Mount(source=host_data_dir, target="/data", type="bind")],
            # data/warehouse may not exist yet (DuckDB does not create folders)
            entrypoint=["sh", "-c"],
            command=[f"mkdir -p /data/warehouse && exec dbt build --profiles-dir /app --select {selector} "
                     f"--vars \"{DBT_VARS}\""],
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

    tasks = [dbt_layer(task_id, selector) for task_id, selector in LAYERS.items()]
    for upstream, downstream in zip(tasks, tasks[1:]):
        upstream >> downstream
