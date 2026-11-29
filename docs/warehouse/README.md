# Warehouse

The warehouse turns the `staging.*` tables of `project-db` into a DuckDB star schema and the five analytical
questions of the brief. It is the dbt project `docker_scripts/warehouse_dbt` (image `warehouse-dbt`), run by
the Airflow DAG `warehouse_load`. dbt attaches `project-db` read-only and writes one file,
`data/warehouse/warehouse.duckdb`; every table and view is in its `gold` schema.

Corrections to the report (sections 5 and 7) are listed in
[`docs/staging/data-dictionary-changes.md`](../staging/data-dictionary-changes.md), what the warehouse may
rely on in staging in [`docs/staging/warehouse-contract.md`](../staging/warehouse-contract.md).

## Layers

```
docker_scripts/warehouse_dbt/
  models/intermediate/  int_institution, int_inspection    staging rows of the runs to read (views)
  snapshots/            institution_snapshot               SCD2 history of int_institution (schema snapshots)
  models/gold/          dim_date, dim_geography, dim_institution, dim_level, dim_measure,
                        fact_inspection_measure            the star schema (tables)
  models/marts/         v_school_inspection, v_school_latest, v_venue_latest    helper views
                        mart_q1 .. mart_q5                 the five questions (views; mart_q5 a table)
  models/schema.yml, models/marts/schema.yml               data tests
  tests/                                                   singular tests on the fact table
```

**Runs read.** `int_*` read only runs recorded in `staging.stg_load_log` (fully staged), full runs only unless
the dbt var `include_sample` is true. The current state of each source is its **latest full run** (highest
`run_id`, as in the warehouse contract): an institution last seen in an older run is `Closed` and has no
current row. With `include_sample`, a source that has no full run at all uses the sample run staged last
(`loaded_at`); a sample run never replaces a full one.

## In Airflow: the `warehouse_load` DAG

```
dbt_intermediate ─▶ dbt_snapshot ─▶ dbt_gold ─▶ dbt_marts
```

Each task is a `DockerOperator` running `dbt build --select <layer>` (`path:models/intermediate`,
`resource_type:snapshot`, `path:models/gold`, `path:models/marts`): the layer's models and their data tests.
A failed model or test fails the task and the later layers do not run. Retries: 1 (tables are rebuilt, the
snapshot is idempotent).

- **Schedule**: no clock. It starts when `staging_load` succeeds (its last task updates the Airflow Asset
  `project_staging`, ADR 0006), and can be triggered by hand.
- **Param `include_sample`** (unticked by default): also keep sample runs, and write
  `data/warehouse/warehouse_test.duckdb` instead of `warehouse.duckdb`, so test data never reaches the real
  warehouse.
- Credentials come from the `project-db` connection. Build the `warehouse-dbt` image first
  (`docker compose -f docker-compose.scripts.yaml build warehouse-dbt`), and again after any change under
  `docker_scripts/warehouse_dbt`: the models are copied into the image.

## Marts

The notebook reads these directly. All are rebuilt by every run; ordering inside a view is not guaranteed,
so sort in the notebook.

| Mart | Question | Grain / key | Columns |
| --- | --- | --- | --- |
| `gold.mart_q1` | Top local authorities by combined school + food hygiene score | one row per authority with both scores; `local_authority_code` | `rank`, `local_authority_code`, `local_authority_name`, `school_score`, `hygiene_score` (`rating * 20`), `combined_score`, `hygiene_violation_rate` (% of rated venues scored 0-2). Top 5 = `rank <= 5` |
| `gold.mart_q2` | Educational food deserts | one row per authority with FSA venues, schools scored >= 75 and no venue rated 4-5; `local_authority_code` | `local_authority_code`, `local_authority_name`, `highly_rated_schools` |
| `gold.mart_q3` | % of failing venues in the same postcode as an Inadequate school | one row | `failing_venues` (rating 0-2, full postcode), `failing_venues_with_inadequate_school`, `pct_failing_venues_with_inadequate_school` |
| `gold.mart_q4` | Longest average time since the latest inspection | one row per authority with schools and rated venues; `local_authority_code` | `local_authority_code`, `local_authority_name`, `avg_school_inspection_age_days`, `avg_food_inspection_age_days`, `inspection_gap` (vs the median across authorities) |
| `gold.mart_q5` (table) | Density of awaiting-inspection venues within 1 mile of Requires-improvement schools | one row per region; `region` | `region`, `schools`, `awaiting_venues_nearby`, `awaiting_per_school` |

Definitions shared by the marts:

- **School score**: average `normalised_score` (0-100, higher = better) of the composite measures
  (`in_composite`) of a graded inspection; **band**: worst composite grade, `Inadequate` (4 of 4 or 5 of 5),
  `Requires improvement` (3 of 4 or 4 of 5), otherwise `Good or better`. A school's latest score / band is its
  latest graded inspection (`v_school_latest`).
- **Venue rating**: the FHRS 0-5 rating seen last (`v_venue_latest`); `status` is the level text
  (`'AwaitingInspection'`, `'Exempt'`, `'5'`...).
- Only current institutions count (`is_current`: latest version and still active); closed schools and
  businesses are left out.
- **Q4 reference date**: the latest FSA fetch date in the warehouse (`MAX(last_fetch_date)`). School ages
  use the latest inspection of any type; venues awaiting inspection are left out.
- **Data-gap conditions** (so a lack of data is not read as a result): Q2 keeps only authorities with FSA
  venues; Q3 only failing venues with a full postcode; Q5 only schools with coordinates, a region and an
  authority with FSA venues.

Tests (`models/marts/schema.yml`): the key column of each mart is `not_null` (and `unique` where there is
one row per key), `mart_q4.inspection_gap` takes one of its four values.

**Results need a full FSA run.** With sample data (a few authorities) most authorities have no FSA venue, so
Q1, Q2 and Q4 cover only those authorities and Q5 only their regions.

## Reading the marts from a notebook

DuckDB allows one writer per file, and a process holding the file open blocks `warehouse_load`. Open it
read-only and close it when done:

```python
import duckdb
con = duckdb.connect("data/warehouse/warehouse.duckdb", read_only=True)
top5 = con.sql("SELECT * FROM gold.mart_q1 WHERE rank <= 5 ORDER BY rank").df()
con.close()
```

## Running dbt by hand

```bash
docker compose up -d project-db
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml build warehouse-dbt
# whole project (all layers, real warehouse)
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm warehouse-dbt
# one layer, sample runs included, separate file
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm \
  -e WAREHOUSE_PATH=/data/warehouse/warehouse_test.duckdb warehouse-dbt \
  build --profiles-dir /app --select path:models/marts --vars '{include_sample: true}'
# look at a mart
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm \
  -e WAREHOUSE_PATH=/data/warehouse/warehouse_test.duckdb warehouse-dbt \
  show --profiles-dir /app --limit -1 --inline "select * from gold.mart_q1 order by rank"
```

## Test status (2026-11-30)

`warehouse_load` run with `airflow dags test` and `include_sample` ticked, on the staged test runs
(Ofsted `gy_test`, a full run; FSA `gy_test` and `gy_s1`, sample runs of the same three authorities, so FSA
uses `gy_s1`, staged last): the four tasks succeeded (2 + 1 + 29 + 23 dbt nodes passed). Rows:

| `mart_q1` | `mart_q2` | `mart_q3` | `mart_q4` | `mart_q5` | `v_school_latest` | `v_venue_latest` |
| --- | --- | --- | --- | --- | --- | --- |
| 3 | 0 | 1 | 3 | 2 | 14,766 | 9,682 |

Not tested yet: the DAG started by the `project_staging` Asset inside the full stack, and a full FSA run.
