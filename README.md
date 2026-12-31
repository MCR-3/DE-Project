# DE-Project

Data engineering project running on Apache Airflow 3.3.1 (CeleryExecutor) with Docker Compose.

The two **landing DAGs** (`fsa_landing` and `ofsted_landing`) scrape the UK food hygiene ratings (FSA) and the school inspections (Ofsted), and store them, as received, in MongoDB. See [Landing DAGs](#landing-dags-fsa-and-ofsted-scraping-into-mongodb). **Staging** (MongoDB → typed, checked PostgreSQL tables in `project-db`) is implemented and orchestrated by the `staging_load` DAG, see [Staging](#staging). The DuckDB warehouse is implemented using dbt, including data transformations, data quality tests and five analytical queries.

## Contents

- [Setup](#setup)
  - [Prerequisites](#prerequisites)
  - [1. Configure the `.env` file](#1-configure-the-env-file)
  - [2. Initialize Airflow](#2-initialize-airflow)
  - [3. Start the stack](#3-start-the-stack)
  - [4. Configure the project database connection in the Airflow UI](#4-configure-the-project-database-connection-in-the-airflow-ui)
  - [5. Build the script images](#5-build-the-script-images)
  - [6. Run the pipeline](#6-run-the-pipeline)
  - [Landing DAGs: FSA and Ofsted scraping into MongoDB](#landing-dags-fsa-and-ofsted-scraping-into-mongodb)
- [Adding a script](#adding-a-script)
- [Staging](#staging)
- [Data Warehouse and Analytical Queries](#data-warehouse-and-analytical-queries)
- [Pipeline graphs](#pipeline-graphs)
- [Results](#results)
- [Demo pages](#demo-pages)

## Services

| Service | Purpose | Access |
| --- | --- | --- |
| `airflow-apiserver` | Airflow UI / API | http://localhost:8080 |
| `postgres` | Airflow metadata DB | internal only |
| `redis` | Celery broker | internal only |
| `project-db` | Project data DB (Postgres 18): the `raw` and `staging` schemas of the staging phase | `localhost:5433` from the host, `project-db:5432` from containers |
| `project-mongo` | Project document DB (MongoDB 8): the landing zone of the landing DAGs | `localhost:27018` from the host, `project-mongo:27017` from containers |
| `project-redis` | The Authority queue of the FSA landing runs (Redis 7.2, saved to disk), unrelated to Airflow's `redis` | `localhost:6380` from the host, `project-redis:6379` from containers |

The repository's `data/` folder is mounted at `/opt/airflow/data` in every Airflow container. DAGs use it for the files they produce (its content is git-ignored).

## Setup

### Prerequisites

- Docker Desktop (or Docker Engine + Compose v2), with at least 4 GB of RAM and 2 CPUs available to Docker.
- The Airflow containers mount `/var/run/docker.sock` so that DAGs can launch other containers with `DockerOperator`.

### 1. Configure the `.env` file

Copy `.env.example` to `.env` at the repository root (it is read by every Airflow service, and is git-ignored):

```bash
cp .env.example .env
```

Then fill in the values:

- `AIRFLOW_UID`: on Linux, use your own user id (`id -u`) so files created in `dags/`, `logs/` and `config/` are not owned by root. On Windows/macOS `50000` is fine.
- `FERNET_KEY`: encrypts the connection passwords stored in Airflow. It is required by `docker-compose.yaml`. Generate one with:

  ```bash
  docker run --rm apache/airflow:3.3.1 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
  ```

- `DOCKER_GID`: group id of `/var/run/docker.sock`, added to the Airflow containers so the worker may start `DockerOperator` containers. On Linux (Docker Engine, including WSL without Docker Desktop) use `stat -c %g /var/run/docker.sock`; without it every `DockerOperator` task fails with `PermissionError(13, 'Permission denied')`. On Docker Desktop leave `0`.
- `DOCKER_NETWORK`: network joined by the containers that `DockerOperator` launches. Empty means `de-project_default`; see [step 5](#5-build-the-script-images).

- `HOST_DATA_DIR`: absolute path of this repository's `data/` folder **on the host** (e.g. `C:/Users/me/GitHub/DE-Project/data`). Required by the landing DAGs: containers started through `docker.sock` are created by the host's Docker daemon, so their bind mounts need a host path, not one inside the Airflow containers.

Optional variables: `STAGING_SAMPLE_PERCENT` is the share of the data that staging copies; leave it empty to let staging choose it from the memory of Docker (see [step 6](#6-run-the-pipeline)). `SCRAPER_USER_AGENT` is the User-Agent sent by the FSA and Ofsted scrapers (it is polite to give a contact, e.g. `MyScraper/1.0 (you@example.com)`; by default it points at this repository). `_AIRFLOW_WWW_USER_USERNAME` and `_AIRFLOW_WWW_USER_PASSWORD` change the admin account created at init (both default to `airflow`).

### 2. Initialize Airflow

Run this **once**, the first time (and again after wiping the volumes):

```bash
docker compose up airflow-init
```

This builds the custom Airflow image (see `Dockerfile` / `requirements.txt`), migrates the Airflow metadata database and creates the admin user. Wait until the container exits with code `0` (`airflow-init exited with code 0`).

### 3. Start the stack

```bash
docker compose up -d
```

This starts the API server, scheduler, DAG processor, Celery worker, triggerer, Redis, and both Postgres databases. Add `--build` after changing the `Dockerfile` or `requirements.txt`. Check that everything is healthy with:

```bash
docker compose ps
```

Then open the Airflow UI at http://localhost:8080 and log in with `airflow` / `airflow` (unless you overrode the credentials in `.env`).

The published ports (Airflow, `project-db`, `project-mongo` and `project-redis`) are only reachable from your own machine (`127.0.0.1`): the default passwords are public. Every long-running service restarts on its own with Docker (`restart: always`), unless you stopped it.

To stop the stack: `docker compose down` (add `-v` to also delete the databases' volumes, which requires running step 2 again).

### 4. Configure the project database connection in the Airflow UI

The DAGs read their database credentials from an Airflow connection. There are two databases in the stack, with separate roles:

- `postgres`: Airflow's own **metadata** database. It is internal to Airflow and DAGs must not read or write project data in it, so no connection points to it.
- `project-db`: the database dedicated to this project's data. Every DAG that stores or reads data uses it, through the `project-db` connection.

In the UI go to **Admin → Connections → Add Connection** and create the following.

**`project-db`**: project data DB, used by the `staging_load` and `warehouse_load` DAGs. They do not load in the UI until this connection exists.

| Field | Value |
| --- | --- |
| Connection ID | `project-db` |
| Connection Type | `Postgres` |
| Host | `project-db` |
| Schema (database name) | `project` |
| Login | `project` |
| Password | `devpassword` |
| Port | `5432` |

Notes:

- Use the **container-side** host and port, because Airflow reaches the databases over the Docker network. `project-db` is also published on `localhost:5433` for connecting from your machine (e.g. `psql -h localhost -p 5433 -U project project`); Airflow's metadata `postgres` is not published.
- The credentials above are the development values defined in `docker-compose.yaml` (`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` of `project-db`). Update them here if you change the compose file.
- The connection ID must match exactly what the DAGs reference (`Connection.get("project-db")`).

**`project-mongo`**: project MongoDB, used by the `load_into_mongo` task of both landing DAGs and by `staging_load`. They do not load in the UI until this connection exists.

| Field | Value |
| --- | --- |
| Connection ID | `project-mongo` |
| Connection Type | `Generic` |
| Host | `project-mongo` |
| Schema (database name) | `project` |
| Login | `project` |
| Password | `devpassword` |
| Port | `27017` |

The credentials are the development values of the `project-mongo` service (`MONGO_INITDB_ROOT_USERNAME` / `MONGO_INITDB_ROOT_PASSWORD` in `docker-compose.yaml`). From your machine, connect with `mongosh "mongodb://project:devpassword@localhost:27018/?authSource=admin"`.

**`project-redis`**: the Redis that holds the FSA Authority queue, used by every FSA scraping task of `fsa_landing`. The DAG does not load in the UI until this connection exists.

| Field | Value |
| --- | --- |
| Connection ID | `project-redis` |
| Connection Type | `Generic` |
| Host | `project-redis` |
| Password | `devpassword` |
| Port | `6379` |

The password is the development value of the `project-redis` service (`--requirepass` in `docker-compose.yaml`). From your machine: `docker compose exec project-redis redis-cli -a devpassword`.

### 5. Build the script images

Every scraping, loading, staging and warehouse step runs a script of `docker_scripts/` in its own container, started by `DockerOperator`, so the images must exist locally. Build every image declared in `docker-compose.scripts.yaml`:

```bash
docker compose -f docker-compose.scripts.yaml build
```

The DAGs read the network the launched containers join from the `DOCKER_NETWORK` variable in `.env`; when it is empty, Compose uses `de-project_default`. For `project-db`, `project-mongo` and `project-redis` to resolve from those containers, it must be the Compose network of this project: set it if yours has another name. Find it with `docker network ls` (it is `<folder-name>_default`, e.g. `de-project_default`), then recreate the containers (`docker compose up -d`) so they pick up the change.

### 6. Run the pipeline

DAGs are created paused. In the UI, un-pause the four DAGs: `fsa_landing`, `ofsted_landing`, `staging_load` and `warehouse_load`. The landing DAGs run on their schedule, or trigger them by hand; when a full run is loaded, `staging_load` then `warehouse_load` start on their own. A DAG that is paused at that moment is not started, even after you un-pause it: trigger it by hand.

- **For a test**, trigger `fsa_landing` with `sample` ticked. A sample run does not start the rest of the chain: trigger `staging_load` with its run id in `fsa_run`, then, once that has succeeded, trigger `warehouse_load` with `include_sample` ticked to build the separate `warehouse_test.duckdb`. `warehouse_load` also starts on its own after `staging_load`, but that run leaves the sample out, and fails if staging holds partial data. **Do not stage a sample run in the database used for the real results**: staged after a complete run, it can hide rows from the warehouse, and no check detects it.
- **For real results**, staging must copy 100% of the data. Leave `STAGING_SAMPLE_PERCENT` empty in `.env`: staging uses 100% if Docker has at least 3.5 GiB of memory in total, otherwise 5%. With `STAGING_SAMPLE_PERCENT=100` and less memory, `staging_load` stops at its first task with an error. A run copied at less than 100% is logged as partial, and `warehouse_load` fails instead of building the real warehouse from it. At 100%, `staging_load` with empty params also restages the partial runs loaded in MongoDB. If your runs were loaded before 2026-11-30, [load them again once](docs/staging/README.md#runs-loaded-before-the-markers), or staging ignores them. See [complete and partial runs](docs/staging/README.md#complete-and-partial-runs) and [`docs/staging/memory.md`](docs/staging/memory.md).

### Landing DAGs: FSA and Ofsted scraping into MongoDB

The landing phase fetches the two source datasets and stores them **as received** in MongoDB (nothing is typed, cleaned or filtered; that is the job of the later staging phase). There is one DAG per source, each task in its own container:

| DAG | Schedule | Scraping | Loading |
| --- | --- | --- | --- |
| `fsa_landing` ("FSA landing") | weekly, Mondays at 02:00 UTC (the FSA asks for bulk retrievals between 01:00 and 06:00) | `prepare_fsa`, then `fetch_fsa` × `fetchers`, then `finalize_fsa`: `docker_scripts/fsa_scraper` | `load_into_mongo`: `docker_scripts/mongo_loader` |
| `ofsted_landing` ("Ofsted landing") | monthly, on the 14th at 06:00 UTC (Ofsted publishes around the 10th-13th) | `scrape_ofsted`: `docker_scripts/ofsted_scraper` | `load_into_mongo`: `docker_scripts/mongo_loader` |

Like every DAG they are created paused and have `catchup=False`; the tasks retry twice, 5 minutes apart. When a run is loaded into MongoDB, each DAG updates an Airflow Asset (`project_landing_fsa` from the `fsa_landed` task, skipped for a sample run; `project_landing_ofsted` from `load_into_mongo`), which starts `staging_load`: the whole pipeline is `fsa_landing` / `ofsted_landing` → `staging_load` → `warehouse_load`, see [ADR 0006](docs/adr/0006-dags-chained-by-airflow-assets.md). Un-pause all four DAGs for the chain to run on its own. The DAGs' ids and display names are defined in one file, `dags/dag_names.py`. They do not use `project-db`.

**What the scrapers save.** Each run has its own folder, `data/landing/<source>/<run>/` (`<run>` is the run's logical date, e.g. `20261120T020000`, the same for every task and for retries). The scraper writes `manifest.json` last: a folder without it is an unfinished run, which the loader refuses.

```
data/landing/fsa/20261120T020000/
  authorities.json                       every UK local authority (GET /Authorities)
  business_types.json                    GET /BusinessTypes
  ratings.json                           GET /Ratings: every possible rating (0-5 for FHRS, Pass etc. for FHIS)
  score_descriptors.json                 GET /ScoreDescriptors: the wording of every score value
  plan.json                              the authorities the run has to fetch (written by prepare_fsa)
  establishments/la_326/page_0001.json   one file per API page of 200 establishments, per authority
  establishments/la_326/progress.json    the pages saved so far, while the authority is being fetched
  establishments/la_326/done.json        written after the authority's last page, so a retry skips it
  manifest.json
data/landing/ofsted/20261114T060000/
  schools.csv                            the newest "latest inspections" CSV, byte for byte (~22,000 schools)
  manifest.json
```

- **FSA** (`fsa_scraper`): reads the [FHRS API](https://api.ratings.food.gov.uk/help) (version 2, no key), at most 200 records per page, with retries on 429 and 5xx. Only English authorities are accepted (the project is limited to England). A scheduled run is a **full run**: every English authority, about 500,000 establishments and 2,600 calls. The work is shared through an **Authority queue** in `project-redis` (see [CONTEXT.md](CONTEXT.md) and [ADR 0002](docs/adr/0002-fsa-fetchers-share-a-redis-authority-queue.md)):
  - `prepare_fsa` saves the reference files, writes `plan.json` and fills the queue, largest authority first, leaving out the authorities that already have a `done.json`.
  - `fetch_fsa` runs `fetchers` **Fetchers** in parallel (DAG parameter, 1 to 8, default 4), one container each. Each takes one authority at a time under a 2-minute lease that it keeps renewing, and saves all its pages. A Fetcher that dies loses its lease; another one takes the authority back and resumes after its last saved page (or from page 1 if the authority has published new data in between). An authority that fails three times is set aside without stopping the others; its Fetcher fails, and puts it back in the queue when Airflow retries it.
  - `finalize_fsa` runs even if a Fetcher failed: it checks in the files that every authority has its `done.json`, then writes the manifest; otherwise it fails and lists the missing authorities.
  - The requests to the FSA are capped at `max_rps` per second (DAG parameter, default 4) for all the Fetchers together, and a 429 pauses every Fetcher for its Retry-After. Raising `fetchers` beyond what `max_rps` keeps busy only adds waiting.
  - Clearing a failed run starts again from `prepare_fsa`, which rebuilds the queue from the files: finished authorities are never fetched twice.

  For a test, trigger `fsa_landing` by hand with **`sample`** ticked: only the authorities of the `la_ids` parameter are fetched (comma-separated FSA `LocalAuthorityId` values; default `321,326,397`: Isles of Scilly, about 140 establishments, Bath and North East Somerset, about 1,800, and Leeds, about 7,700). Why every establishment and not only the schools: [ADR 0001](docs/adr/0001-landing-keeps-the-whole-source-scope.md).
- **Ofsted** (`ofsted_scraper`): the gov.uk page has no stable download link, so the scraper reads the publication page and downloads the `latest_inspections` CSV with the newest date in its name. `ofsted_landing` has an optional parameter `url` to land a specific CSV (e.g. an older month) instead. An older month never replaces a newer one in staging: it only adds its missing inspections and schools ([ADR 0005](docs/adr/0005-staging-keeps-history-and-tracks-last-seen.md)). All rows are kept.

**What lands in MongoDB.** `mongo_loader` reads the manifest and inserts one document per record into the `project` database of `project-mongo`:

| Collection | Source | One document per | `source_key` |
| --- | --- | --- | --- |
| `raw_fsa_authorities` | FSA `/Authorities` | local authority | `LocalAuthorityId` |
| `raw_fsa_business_types` | FSA `/BusinessTypes` | business type | `BusinessTypeId` |
| `raw_fsa_ratings` | FSA `/Ratings` | possible rating | `ratingId` |
| `raw_fsa_score_descriptors` | FSA `/ScoreDescriptors` | score value of a category | `Id` |
| `raw_fsa_establishments` | FSA `/Establishments` | establishment, per run | `FHRSID` |
| `raw_ofsted_schools` | Ofsted CSV | school, per run | `URN` |

```json
{
  "source": "fsa", "dataset": "establishments", "run_id": "20261120T020000", "sample": false,
  "ingested_at": "2026-11-20T03:41:07Z", "fetch_date": "2026-11-20T02:03:14Z",
  "published_date": "2026-11-20T00:39:11.3", "source_key": "1733057",
  "payload": {"FHRSID": 1733057, "BusinessName": "...", "RatingValue": "5", "RatingDate": "2026-05-12T00:00:00", "scores": {"Hygiene": 5}, "...": "as received"}
}
```

Every document carries two dates, copied from its file in the manifest (see [CONTEXT.md](CONTEXT.md)):

- `fetch_date`: when the run received the file (UTC).
- `published_date`: the date the source gives to that version of the data, as the source writes it. For FSA establishments, the `LastPublishedDate` of their local authority; for Ofsted, the "as at" date of the release; `null` for the FSA reference datasets (authorities, business types, ratings, score descriptors), which the FSA does not date. The FSA API's `meta.extractDate` is only the time of the request, so it is not used.

`sample` is `true` for the documents of a sample run (a test on a few authorities) and `false` for a full run; Ofsted runs are always full. Sample and full runs share the collections, so anything that reads them as the state of the source must keep only `sample: false`. The manifest must say which it is: the loader refuses a manifest without `sample`.

The loading is **append-only**: every run adds its documents and never changes the earlier ones, which is how the rating history builds up (the FSA API only exposes the latest rating of each business). A unique index on `(run_id, source_key)` makes a retry safe: documents already loaded for that run are skipped, not duplicated. Once a whole run is in, the loader marks it in the `loaded_runs` collection. Staging only reads the runs that have this marker ([ADR 0007](docs/adr/0007-only-runs-marked-as-loaded-are-read.md)).

Known limit of the FSA data: the API does not always keep the same order from one page to the next, so about 50 establishments (0.01%) are missing from each full run (see [the staging documentation](docs/staging/README.md#complete-and-partial-runs)).

Needs `HOST_DATA_DIR` in `.env` (see [step 1](#1-configure-the-env-file)), the `project-mongo` and `project-redis` connections ([step 4](#4-configure-the-project-database-connection-in-the-airflow-ui)), `DOCKER_NETWORK` set to the Compose network so `project-mongo` and `project-redis` resolve, and the `fsa-scraper`, `ofsted-scraper` and `mongo-loader` images built ([step 5](#5-build-the-script-images)).

To run the steps by hand, outside of Airflow:

```bash
# scrape FSA (writes data/landing/fsa/test/): the three steps of the DAG, against project-redis.
# By hand `prepare` makes a sample run by default, add --no-sample for a full run. Start several
# `fetch` at once (in other terminals) to see the Fetchers share the queue.
# (--user: run as the owner of data/, i.e. AIRFLOW_UID, or the scraper cannot write there;
#  --network: the Compose network, so project-redis resolves)
docker compose up -d project-redis
FSA="docker run --rm --user $(id -u) --network de-project_default -v $PWD/data:/data -e REDIS_HOST=project-redis -e REDIS_PASSWORD=devpassword fsa-scraper:latest"
$FSA prepare --run-id test --la-ids 321,326
$FSA fetch --run-id test --fetcher 1
$FSA finalize --run-id test

# scrape Ofsted (writes data/landing/ofsted/test/)
docker run --rm --user "$(id -u)" -v "$PWD/data:/data" ofsted-scraper:latest --run-id test

# load a run into Mongo (starts project-mongo, joins its network through the merged compose files)
docker compose up -d project-mongo
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm --no-deps -v "$PWD/data:/data:ro" -e MONGO_HOST=project-mongo -e MONGO_PORT=27017 -e MONGO_DB=project -e MONGO_USER=project -e MONGO_PASSWORD=devpassword mongo-loader --run-dir /data/landing/fsa/test

# look at the result
docker compose exec project-mongo mongosh -u project -p devpassword --authenticationDatabase admin project --eval "db.raw_fsa_establishments.countDocuments()"
```

A rerun of `prepare` with the same `--run-id` resumes: the authorities already completed in that folder (with the same page size) are not queued again. To watch a run's queue: `docker compose exec project-redis redis-cli -a devpassword lrange fsa:<run>:queue 0 -1` (and `zrange fsa:<run>:leases 0 -1` for the authorities being fetched). Delete the folder (`data/landing/fsa/test/`) for a fresh test.

## Adding a script

The project's scripts run **outside of Airflow's container**, each in its own image. This keeps their dependencies away from Airflow's, and lets Airflow only schedule and monitor them. To add one, follow a small existing script: `docker_scripts/mongo_loader`, and the `load_into_mongo` task that runs it in `dags/ofsted_landing.py`.

1. Create `docker_scripts/<your_script>/` with its `main.py`, its own `requirements.txt` (every package with a fixed version, dependencies included: copy the `pip freeze` of an image that works) and its `Dockerfile` (with `PYTHONUNBUFFERED=1`, so the logs show up in the Airflow task log).
2. Read the arguments from the command line, and the configuration and credentials from environment variables. Never hardcode credentials. Exit with 0 (ok), 1 (failure) or 2 (bad configuration): Airflow fails the task on any code other than 0.
3. Declare it in `docker-compose.scripts.yaml` (with its own `build:` and `image:`), and build it with `docker compose -f docker-compose.scripts.yaml build <service>`. Rebuild it after every change.
4. Run it from a DAG with a `DockerOperator`: the `image`, the arguments in `command`, the configuration in `environment` and the passwords in `private_environment`, both taken from the Airflow connections. Set `network_mode` to `DOCKER_NETWORK` to reach the project's databases ([step 5](#5-build-the-script-images)), and mount `HOST_DATA_DIR` at `/data` if it needs the project's files.

## Staging

Staging reads the landed runs from MongoDB and builds the `staging.stg_*` tables in `project-db`: typed
values, schools matched to FSA authorities through their postcode (postcodes.io), one row per inspection
measure, and data-quality checks whose results and quarantined rows are kept in tables. It runs as two script
images, `staging-loader` (`docker_scripts/staging_loader`, all cleaning in SQL) and `postcode-scraper`
(`docker_scripts/postcode_scraper`, the postcodes.io lookups, landed like any source), orchestrated by the DAG
`staging_load` (started by the Assets of the landing DAGs when a full run is loaded, or by hand; params
`fsa_run` / `ofsted_run` to stage one given run, e.g. a sample run).

Everything about it is in [`docs/staging/`](docs/staging/README.md):

- [how it is built and run](docs/staging/README.md), step by step;
- [what the warehouse can rely on](docs/staging/warehouse-contract.md);
- [corrections to the report's data dictionary](docs/staging/data-dictionary-changes.md) and
  [data-quality results](docs/staging/dq-results.md);
- the decisions: [ADR 0003](docs/adr/0003-schools-matched-to-fsa-districts-by-postcode.md),
  [0004](docs/adr/0004-staging-quarantines-rows-and-fails-whole-runs.md),
  [0005](docs/adr/0005-staging-keeps-history-and-tracks-last-seen.md),
  [0007](docs/adr/0007-only-runs-marked-as-loaded-are-read.md).

Quick start (with `project-db` and `project-mongo` up and a landed run `R`):

```bash
docker compose -f docker-compose.scripts.yaml build staging-loader postcode-scraper
docker run --rm --network de-project_default -e DB_HOST=project-db -e DB_PORT=5432 -e DB_NAME=project \
  -e DB_USER=project -e DB_PASSWORD=devpassword -e MONGO_HOST=project-mongo -e MONGO_PORT=27017 \
  -e MONGO_DB=project -e MONGO_USER=project -e MONGO_PASSWORD=devpassword staging-loader:latest init
# then copy-raw / stage --step ... --run-id R, in the order given in docs/staging/README.md
```

## Data Warehouse and Analytical Queries

The data warehouse is implemented in DuckDB using dbt. It reads the PostgreSQL staging schema and transforms the data into a Gold-layer star schema. **Full description (layers, DAG, marts, reading them from a notebook): [`docs/warehouse/README.md`](docs/warehouse/README.md).**

### Implementation

- Five dimension tables: Date, Geography, Institution, Measure and Level.
- One fact table: Inspection Measure.
- SCD Type 2 institution history using dbt snapshots.
- Normalised inspection scores on a 0–100 scale.
- Three analytical helper views.
- The five business questions as dbt models, `gold.mart_q1` to `gold.mart_q5` (folder `models/marts`).
- Data quality tests on every layer (56 dbt nodes in all, plus a check at the start of each run).

### Running the warehouse

Once the PostgreSQL staging tables have been populated:

```bash
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml build warehouse-dbt

docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm warehouse-dbt
```

The default warehouse database is stored at `data/warehouse/warehouse.duckdb`.

### In Airflow: the `warehouse_load` DAG

`dags/warehouse_load.py` runs one `DockerOperator` task per dbt layer, in order: `dbt_intermediate` →
`dbt_snapshot` → `dbt_gold` → `dbt_marts` (each `dbt build --select <layer>`, with the credentials of the
`project-db` connection). It has no clock: `staging_load` ends with a `staging_done` task that updates the
Airflow Asset `project_staging` when every `finalize_*` step succeeded, and that Asset starts
`warehouse_load` (Assets view in the UI: `staging_load` → `project_staging` → `warehouse_load`). It can also
be triggered by hand. It fails if staging holds partial data (`STAGING_SAMPLE_PERCENT` below 100, see
`docs/warehouse/README.md`). Param `include_sample` (unticked by default) also keeps sample and partial runs and writes
`data/warehouse/warehouse_test.duckdb` instead, so test data never reaches the real warehouse. A failed
model or data test fails its task. Build the `warehouse-dbt` image first.

### Testing with sample data

```bash
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm \
-e WAREHOUSE_PATH=/data/warehouse/warehouse_test.duckdb \
warehouse-dbt build --profiles-dir /app \
--vars '{"include_sample": true}'
```

### Reading the analytical results

The five questions are the marts `gold.mart_q1` .. `gold.mart_q5`, built with the rest. Look at one with:

```bash
docker compose -f docker-compose.yaml -f docker-compose.scripts.yaml run --rm \
-e WAREHOUSE_PATH=/data/warehouse/warehouse_test.duckdb warehouse-dbt \
show --profiles-dir /app --limit -1 --inline "select * from gold.mart_q1 order by rank"
```

From a notebook, open the DuckDB file with `read_only=True` and close it when done (see
[`docs/warehouse/README.md`](docs/warehouse/README.md#reading-the-marts-from-a-notebook)).

### Validation results

The latest test results are in [`docs/warehouse/README.md`](docs/warehouse/README.md#test-status-2026-11-30). They come from a full FSA run and a full Ofsted run.

### Design decisions and limitations

- School composite scores use the core measures defined by the staging contract. Ungraded inspections are excluded from composite scoring.
- School categories are determined by the worst graded measure.
- Current FSA ratings are selected using the latest observed run rather than inspection date alone.
- Local authority names were added to the geography dimension.
- Gold tables are rebuilt from accumulated staging data, while institution history is maintained through incremental dbt snapshots.
- Historical institution attributes before the first snapshot cannot be reconstructed reliably.
- Multi-run SCD Type 2 behaviour has not yet been validated using actual institution changes.
- Public holiday information is not currently populated.
- Sample results are not representative of England as a whole.
- Production execution requires complete staging data (copied at 100%, see [`docs/staging/memory.md`](docs/staging/memory.md)). Sample and production warehouse databases should remain separate.
- Q1-Q5 follow the agreed query definitions (2026-11-30): Q1 scores hygiene as `rating * 20`, adds the Hygiene Violation Rate and keeps every authority with a `rank`; Q4 is the inspection-age question (it replaced the historical-improvement query). The school band is the worst **composite** grade.
- Q4's reference date is the latest FSA fetch date in the warehouse (`MAX(last_fetch_date)`), not a fixed date. Its food inspection age uses only the venues rated 0-5 with a real inspection date.
- Only schools with a graded inspection have a score (14,766 of 21,926 in the October 2026 release). Q1 can rank an authority with very few of them: City of London, first, has one.
- Q2, Q3 and Q5 keep data-gap conditions (authorities with FSA data, venues with a full postcode, schools with coordinates and a region), so a lack of data is not read as a result. They are listed with the other differences from the report in [`docs/staging/data-dictionary-changes.md`](docs/staging/data-dictionary-changes.md).

## Pipeline graphs

The four DAGs run one after the other through Airflow Assets: `fsa_landing` or `ofsted_landing` → `staging_load` → `warehouse_load`. The task graphs come from the Airflow UI, the lineage graph from the dbt docs.

### Airflow DAGs

#### `fsa_landing`

Saves the FSA data with several Fetchers in parallel (`fetch_fsa` is a mapped task), then loads it into MongoDB. `fsa_landed` updates the Asset that starts `staging_load`, except for a sample run.

![Task graph of the fsa_landing DAG](img/fsa_landing-graph.png)

#### `ofsted_landing`

Saves the Ofsted CSV, then loads it into MongoDB. `load_into_mongo` updates the Asset that starts `staging_load`.

![Task graph of the ofsted_landing DAG](img/ofsted_landing-graph.png)

#### `staging_load`

Copies the FSA and Ofsted runs from MongoDB to PostgreSQL and stages them. The postcodes are fetched once `establishments` and `schools` are done. `staging_done` updates the Asset that starts `warehouse_load`, once the three `finalize_*` tasks have succeeded.

![Task graph of the staging_load DAG](img/staging_load-graph.png)

#### `warehouse_load`

Builds and tests the dbt project, one task per layer.

![Task graph of the warehouse_load DAG](img/warehouse_load-graph.png)

### dbt lineage

Lineage of the dbt project `docker_scripts/warehouse_dbt`, from the staging tables (green) to the five marts. The blue nodes are the models, the `institution_snapshot` snapshot and the three singular tests (`only_complete_runs`, `unique_inspection_measure` and `valid_normalised_score`).

![Lineage graph of the dbt project](img/warehouse_dbt-graph.png)

## Results

Results of the five questions, read from `gold.mart_q1` to `gold.mart_q5` on 2026-11-30. The latest complete full runs at that time were FSA `20261130T144223` (505,710 establishments) and Ofsted `20261130T150256` (21,926 schools, release of 2026-10-31). These tables are a snapshot: they are not updated by `warehouse_load`. Some figures in the other documents come from an earlier FSA run and differ slightly.

Definitions and limits are in [Design decisions and limitations](#design-decisions-and-limitations) and [`docs/warehouse/README.md`](docs/warehouse/README.md#marts).

### Q1. Top 5 local authorities by combined school and food hygiene score

| Rank | Local authority | Code | School score | Hygiene score | Combined score | Hygiene violation rate (%) | Scored schools |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | City of London Corporation | 508 | 100.0 | 95.7 | 97.8 | 2.7 | 1 |
| 2 | Three Rivers | 162 | 82.9 | 95.8 | 89.4 | 0.4 | 21 |
| 3 | Kensington and Chelsea | 520 | 79.9 | 96.6 | 88.2 | 0.8 | 28 |
| 4 | Merton | 524 | 80.6 | 94.9 | 87.8 | 1.9 | 34 |
| 4 | Richmond-Upon-Thames | 527 | 82.8 | 92.7 | 87.8 | 2.5 | 38 |

- Scores are out of 100. The combined score is the average of the school and hygiene scores. Ranks use scores rounded to 0.1, so Merton and Richmond-Upon-Thames are tied.
- The hygiene violation rate is the share of rated venues scored 0-2.
- "Scored schools" is not a column of the mart: it is counted from `gold.v_school_latest`. City of London is first with only one scored school.

<details>
<summary>Full Q1 ranking (296 local authorities)</summary>

| Rank | Local authority | Code | School score | Hygiene score | Combined score | Hygiene violation rate (%) | Scored schools |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | City of London Corporation | 508 | 100.0 | 95.7 | 97.8 | 2.7 | 1 |
| 2 | Three Rivers | 162 | 82.9 | 95.8 | 89.4 | 0.4 | 21 |
| 3 | Kensington and Chelsea | 520 | 79.9 | 96.6 | 88.2 | 0.8 | 28 |
| 4 | Merton | 524 | 80.6 | 94.9 | 87.8 | 1.9 | 34 |
| 4 | Richmond-Upon-Thames | 527 | 82.8 | 92.7 | 87.8 | 2.5 | 38 |
| 6 | St Albans City | 160 | 82.1 | 93.3 | 87.7 | 1.7 | 42 |
| 7 | Hammersmith and Fulham | 513 | 82.2 | 92.9 | 87.5 | 2.4 | 36 |
| 8 | Mole Valley | 308 | 77.0 | 97.8 | 87.4 | 1.4 | 19 |
| 9 | Haringey | 514 | 80.6 | 93.2 | 86.9 | 3.2 | 52 |
| 10 | Isles of Scilly | 336 | 75.0 | 98.5 | 86.7 | 0.0 | 1 |
| 11 | Westminster | 533 | 83.4 | 89.4 | 86.4 | 7.0 | 38 |
| 12 | Sutton | 529 | 80.9 | 91.4 | 86.1 | 3.7 | 42 |
| 13 | Greenwich | 511 | 77.3 | 93.5 | 85.4 | 2.8 | 59 |
| 14 | Winchester City | 143 | 73.3 | 97.1 | 85.2 | 0.7 | 32 |
| 15 | Adur | 323 | 73.6 | 96.4 | 85.0 | 2.6 | 9 |
| 16 | Hart | 136 | 74.2 | 95.7 | 84.9 | 1.1 | 20 |
| 17 | Southwark | 528 | 77.8 | 91.7 | 84.8 | 2.4 | 65 |
| 18 | Maidstone | 185 | 74.4 | 95.1 | 84.7 | 1.8 | 43 |
| 18 | Tandridge | 313 | 71.3 | 98.0 | 84.7 | 1.3 | 17 |
| 18 | West Oxfordshire | 272 | 70.8 | 98.6 | 84.7 | 0.3 | 38 |
| 21 | Bromley | 505 | 76.3 | 92.9 | 84.6 | 1.6 | 56 |
| 21 | Gravesham | 184 | 72.3 | 96.9 | 84.6 | 1.0 | 22 |
| 23 | Hackney | 512 | 79.8 | 89.2 | 84.5 | 6.6 | 52 |
| 23 | Kingston-Upon-Thames | 521 | 78.1 | 90.9 | 84.5 | 3.7 | 30 |
| 25 | Wandsworth | 532 | 75.4 | 92.9 | 84.2 | 3.7 | 56 |
| 26 | Cheltenham | 124 | 70.7 | 97.6 | 84.1 | 0.3 | 25 |
| 26 | Tonbridge and Malling | 191 | 74.0 | 94.2 | 84.1 | 1.6 | 43 |
| 28 | Elmbridge | 305 | 76.2 | 91.8 | 84.0 | 4.4 | 21 |
| 29 | Harrow | 515 | 79.7 | 87.9 | 83.8 | 5.6 | 44 |
| 29 | Warwick | 321 | 70.8 | 96.7 | 83.8 | 1.9 | 27 |
| 31 | Milton Keynes | 870 | 73.5 | 93.8 | 83.7 | 1.7 | 65 |
| 31 | Rutland | 879 | 71.3 | 96.2 | 83.7 | 1.4 | 9 |
| 31 | Tower Hamlets | 530 | 77.8 | 89.6 | 83.7 | 6.3 | 61 |
| 34 | Ashford | 179 | 70.2 | 97.0 | 83.6 | 1.2 | 35 |
| 34 | Camden | 506 | 82.4 | 84.8 | 83.6 | 8.2 | 34 |
| 34 | Sevenoaks | 187 | 72.9 | 94.2 | 83.6 | 1.8 | 28 |
| 37 | Brentwood | 111 | 72.3 | 94.8 | 83.5 | 1.0 | 20 |
| 38 | Stockton On Tees | 862 | 67.8 | 98.9 | 83.4 | 0.0 | 53 |
| 38 | Thanet | 190 | 68.0 | 98.9 | 83.4 | 0.5 | 28 |
| 38 | Trafford | 431 | 73.5 | 93.3 | 83.4 | 4.2 | 60 |
| 41 | Hounslow | 518 | 75.0 | 91.6 | 83.3 | 3.1 | 58 |
| 41 | North Kesteven | 222 | 68.3 | 98.3 | 83.3 | 0.3 | 35 |
| 43 | Chelmsford | 113 | 68.7 | 97.7 | 83.2 | 1.0 | 46 |
| 43 | Tunbridge Wells | 192 | 71.3 | 95.2 | 83.2 | 1.3 | 27 |
| 45 | East Hertfordshire | 157 | 70.6 | 95.5 | 83.1 | 1.6 | 49 |
| 46 | Chorley | 197 | 69.8 | 96.2 | 83.0 | 1.4 | 47 |
| 46 | Colchester | 114 | 69.1 | 97.0 | 83.0 | 0.8 | 50 |
| 46 | Epsom and Ewell | 306 | 72.8 | 93.3 | 83.0 | 1.6 | 15 |
| 46 | Surrey Heath | 312 | 72.3 | 93.7 | 83.0 | 1.7 | 20 |
| 46 | Uttlesford | 122 | 68.9 | 97.1 | 83.0 | 1.1 | 28 |
| 51 | Gateshead | 410 | 70.2 | 95.2 | 82.7 | 0.8 | 50 |
| 51 | Mid Suffolk | 300 | 69.6 | 95.9 | 82.7 | 1.4 | 36 |
| 51 | Rushcliffe | 266 | 71.2 | 94.3 | 82.7 | 3.2 | 38 |
| 54 | Middlesbrough | 861 | 70.8 | 94.3 | 82.6 | 3.6 | 40 |
| 55 | Bournemouth, Christchurch and Poole | 872 | 68.2 | 96.7 | 82.5 | 1.0 | 66 |
| 55 | Brent | 504 | 73.9 | 91.1 | 82.5 | 5.0 | 57 |
| 55 | Cotswold | 125 | 66.4 | 98.6 | 82.5 | 0.2 | 41 |
| 55 | Eastleigh | 133 | 70.3 | 94.6 | 82.5 | 3.3 | 24 |
| 55 | Waverley | 314 | 71.4 | 93.6 | 82.5 | 3.0 | 30 |
| 60 | Broadland | 228 | 68.3 | 96.6 | 82.4 | 1.7 | 35 |
| 60 | Buckinghamshire | 021 | 70.1 | 94.7 | 82.4 | 1.8 | 159 |
| 62 | Cheshire East | 703 | 67.9 | 96.7 | 82.3 | 1.1 | 108 |
| 62 | Gedling | 262 | 66.8 | 97.8 | 82.3 | 0.7 | 39 |
| 62 | Hartlepool | 859 | 67.4 | 97.2 | 82.3 | 0.5 | 24 |
| 62 | Nottingham City | 899 | 67.8 | 96.7 | 82.3 | 1.7 | 64 |
| 62 | Worcester City | 151 | 71.2 | 93.4 | 82.3 | 1.6 | 22 |
| 67 | Leeds | 413 | 70.8 | 93.6 | 82.2 | 1.5 | 185 |
| 67 | Peterborough City | 888 | 67.8 | 96.7 | 82.2 | 1.3 | 65 |
| 67 | South Norfolk | 233 | 69.0 | 95.5 | 82.2 | 1.6 | 53 |
| 70 | Islington | 519 | 75.3 | 88.9 | 82.1 | 5.2 | 38 |
| 70 | Redcar and Cleveland | 860 | 65.9 | 98.3 | 82.1 | 0.5 | 40 |
| 72 | Barking and Dagenham | 501 | 79.8 | 84.2 | 82.0 | 8.2 | 31 |
| 72 | Wokingham | 887 | 69.7 | 94.3 | 82.0 | 1.3 | 43 |
| 74 | Canterbury City | 180 | 70.4 | 93.5 | 81.9 | 1.7 | 28 |
| 74 | Castle Point | 112 | 65.8 | 97.9 | 81.9 | 0.8 | 19 |
| 74 | Havering | 516 | 72.5 | 91.2 | 81.9 | 4.2 | 52 |
| 74 | New Forest | 138 | 69.8 | 94.1 | 81.9 | 2.1 | 37 |
| 74 | Oxford City | 269 | 68.3 | 95.6 | 81.9 | 2.2 | 31 |
| 74 | Stevenage | 161 | 67.5 | 96.3 | 81.9 | 1.8 | 25 |
| 74 | Swale | 189 | 68.1 | 95.7 | 81.9 | 1.2 | 43 |
| 74 | Watford | 163 | 68.6 | 95.2 | 81.9 | 0.9 | 28 |
| 82 | Chichester | 325 | 65.5 | 98.1 | 81.8 | 0.8 | 38 |
| 82 | Hinckley and Bosworth | 212 | 67.6 | 95.9 | 81.8 | 0.6 | 30 |
| 82 | South Cambridgeshire | 032 | 67.1 | 96.5 | 81.8 | 1.0 | 53 |
| 85 | Barnet | 502 | 75.5 | 88.0 | 81.7 | 5.8 | 78 |
| 85 | Crawley | 326 | 66.1 | 97.3 | 81.7 | 0.6 | 22 |
| 85 | Rother | 106 | 66.7 | 96.7 | 81.7 | 0.5 | 26 |
| 85 | Staffordshire Moorlands | 293 | 67.5 | 95.9 | 81.7 | 1.1 | 40 |
| 89 | Basildon | 109 | 69.1 | 94.2 | 81.6 | 2.8 | 38 |
| 89 | Brighton and Hove | 875 | 67.9 | 95.4 | 81.6 | 1.4 | 45 |
| 89 | Broxbourne | 155 | 65.2 | 98.0 | 81.6 | 0.6 | 26 |
| 92 | Bedford | 701 | 67.7 | 95.3 | 81.5 | 1.3 | 56 |
| 92 | Horsham | 327 | 65.6 | 97.4 | 81.5 | 0.7 | 34 |
| 92 | Northumberland | 707 | 65.4 | 97.5 | 81.5 | 0.6 | 114 |
| 92 | Warrington | 890 | 71.4 | 91.6 | 81.5 | 3.9 | 62 |
| 96 | Bromsgrove | 145 | 67.9 | 94.9 | 81.4 | 0.3 | 27 |
| 96 | Broxtowe | 261 | 70.6 | 92.3 | 81.4 | 2.7 | 30 |
| 96 | Hull City | 866 | 70.4 | 92.5 | 81.4 | 4.9 | 66 |
| 96 | Newham | 525 | 83.5 | 79.3 | 81.4 | 13.4 | 71 |
| 96 | Sunderland | 429 | 67.9 | 94.8 | 81.4 | 2.1 | 73 |
| 101 | Bassetlaw | 260 | 63.3 | 99.2 | 81.3 | 0.2 | 38 |
| 101 | Fareham | 134 | 66.4 | 96.2 | 81.3 | 1.5 | 27 |
| 103 | Babergh | 297 | 66.0 | 96.3 | 81.2 | 1.2 | 33 |
| 103 | Dartford | 181 | 69.4 | 93.0 | 81.2 | 3.1 | 30 |
| 103 | Folkestone and Hythe | 188 | 67.0 | 95.5 | 81.2 | 0.8 | 28 |
| 103 | Guildford | 307 | 67.9 | 94.5 | 81.2 | 1.1 | 27 |
| 107 | Braintree | 110 | 66.6 | 95.7 | 81.1 | 1.4 | 41 |
| 107 | Cambridge City | 027 | 68.0 | 94.3 | 81.1 | 2.3 | 28 |
| 107 | Lewes | 105 | 66.5 | 95.8 | 81.1 | 1.4 | 21 |
| 107 | Runnymede | 310 | 67.9 | 94.2 | 81.1 | 2.5 | 26 |
| 107 | Welwyn Hatfield | 164 | 67.9 | 94.3 | 81.1 | 1.1 | 27 |
| 112 | Darlington | 874 | 65.1 | 96.8 | 81.0 | 1.4 | 30 |
| 112 | Medway | 896 | 67.5 | 94.5 | 81.0 | 1.4 | 63 |
| 112 | Melton | 214 | 66.9 | 95.2 | 81.0 | 1.9 | 19 |
| 112 | Newcastle-Under-Lyme | 290 | 67.1 | 94.8 | 81.0 | 2.9 | 37 |
| 112 | Stoke-On-Trent | 880 | 68.7 | 93.3 | 81.0 | 2.9 | 62 |
| 117 | Bath and North East Somerset | 857 | 69.9 | 92.0 | 80.9 | 2.1 | 56 |
| 117 | North Tyneside | 417 | 65.8 | 95.9 | 80.9 | 1.8 | 52 |
| 117 | North Yorkshire | 250 | 66.2 | 95.6 | 80.9 | 1.8 | 245 |
| 117 | South Hams | 077 | 64.2 | 97.6 | 80.9 | 0.7 | 31 |
| 117 | South Tyneside | 427 | 69.5 | 92.3 | 80.9 | 3.1 | 42 |
| 117 | West Suffolk | 298 | 65.4 | 96.4 | 80.9 | 2.1 | 54 |
| 117 | Windsor and Maidenhead | 886 | 67.1 | 94.6 | 80.9 | 2.0 | 39 |
| 117 | Wychavon | 152 | 67.3 | 94.6 | 80.9 | 1.8 | 47 |
| 117 | Wyre Forest | 153 | 69.8 | 92.1 | 80.9 | 2.7 | 32 |
| 126 | Bexley | 503 | 70.7 | 90.8 | 80.8 | 3.7 | 52 |
| 126 | Bracknell Forest | 882 | 66.5 | 95.1 | 80.8 | 1.6 | 23 |
| 126 | Hertsmere | 158 | 67.7 | 93.9 | 80.8 | 2.1 | 29 |
| 126 | Telford and Wrekin Council | 900 | 66.6 | 95.1 | 80.8 | 2.9 | 50 |
| 130 | Charnwood | 210 | 67.2 | 94.1 | 80.7 | 2.3 | 44 |
| 130 | Ealing | 509 | 78.6 | 82.7 | 80.7 | 13.5 | 51 |
| 130 | North Hertfordshire | 159 | 67.4 | 94.0 | 80.7 | 2.1 | 50 |
| 130 | Rochford | 118 | 67.7 | 93.8 | 80.7 | 4.2 | 16 |
| 130 | South Holland | 223 | 65.0 | 96.4 | 80.7 | 1.4 | 37 |
| 135 | Croydon | 507 | 72.0 | 89.2 | 80.6 | 5.0 | 78 |
| 135 | Woking | 315 | 71.7 | 89.5 | 80.6 | 4.2 | 23 |
| 137 | Forest of Dean | 126 | 62.8 | 98.2 | 80.5 | 0.6 | 39 |
| 137 | Lewisham | 523 | 72.0 | 89.0 | 80.5 | 3.7 | 55 |
| 137 | Southend-On-Sea | 893 | 69.8 | 91.2 | 80.5 | 3.1 | 38 |
| 140 | Cannock Chase | 287 | 64.8 | 96.1 | 80.4 | 1.2 | 22 |
| 140 | High Peak | 067 | 64.1 | 96.8 | 80.4 | 0.8 | 37 |
| 140 | Stroud | 128 | 66.0 | 94.8 | 80.4 | 1.6 | 51 |
| 143 | Newcastle Upon Tyne | 416 | 69.1 | 91.5 | 80.3 | 4.6 | 65 |
| 143 | South Kesteven | 224 | 65.6 | 95.0 | 80.3 | 1.9 | 47 |
| 143 | Wakefield | 432 | 66.8 | 93.8 | 80.3 | 2.5 | 94 |
| 146 | Calderdale | 406 | 69.2 | 91.2 | 80.2 | 4.5 | 68 |
| 146 | Ipswich | 299 | 62.0 | 98.4 | 80.2 | 0.8 | 36 |
| 146 | Redbridge | 526 | 73.2 | 87.1 | 80.2 | 7.2 | 59 |
| 146 | Shropshire | 708 | 63.9 | 96.4 | 80.2 | 1.2 | 102 |
| 146 | Worthing | 329 | 66.2 | 94.2 | 80.2 | 2.9 | 18 |
| 151 | Barnsley | 401 | 66.9 | 93.4 | 80.1 | 3.6 | 60 |
| 151 | Eastbourne | 102 | 64.4 | 95.8 | 80.1 | 1.7 | 20 |
| 151 | Mid Sussex | 328 | 65.8 | 94.3 | 80.1 | 2.5 | 29 |
| 151 | North West Leicestershire | 215 | 65.7 | 94.5 | 80.1 | 2.5 | 35 |
| 151 | Nuneaton and Bedworth | 318 | 64.8 | 95.4 | 80.1 | 1.8 | 36 |
| 156 | Boston | 219 | 62.7 | 97.2 | 80.0 | 1.7 | 18 |
| 156 | Cherwell | 268 | 65.7 | 94.3 | 80.0 | 1.9 | 34 |
| 156 | East Hampshire | 132 | 64.1 | 95.9 | 80.0 | 1.1 | 37 |
| 156 | Herefordshire | 895 | 66.8 | 93.2 | 80.0 | 2.1 | 60 |
| 156 | Huntingdonshire | 030 | 67.1 | 92.9 | 80.0 | 1.2 | 49 |
| 156 | Solihull | 426 | 67.0 | 93.0 | 80.0 | 3.9 | 63 |
| 156 | Test Valley | 142 | 63.7 | 96.4 | 80.0 | 1.4 | 36 |
| 156 | Thurrock | 894 | 68.0 | 92.1 | 80.0 | 2.4 | 35 |
| 156 | West Berkshire | 883 | 64.2 | 95.7 | 80.0 | 1.3 | 55 |
| 165 | Dorset | 085 | 61.0 | 98.8 | 79.9 | 0.3 | 117 |
| 165 | Gloucester City | 127 | 64.8 | 95.1 | 79.9 | 1.3 | 33 |
| 165 | Havant | 137 | 62.3 | 97.4 | 79.9 | 0.7 | 25 |
| 165 | Leicester City | 878 | 68.4 | 91.4 | 79.9 | 3.7 | 70 |
| 165 | Lichfield | 289 | 67.9 | 92.0 | 79.9 | 2.2 | 35 |
| 165 | Norwich City | 232 | 68.9 | 90.8 | 79.9 | 1.8 | 35 |
| 165 | Wolverhampton | 436 | 68.8 | 90.9 | 79.9 | 5.5 | 71 |
| 172 | Bolsover | 063 | 64.1 | 95.4 | 79.8 | 1.7 | 33 |
| 172 | Hastings | 103 | 63.3 | 96.4 | 79.8 | 2.2 | 16 |
| 172 | King's Lynn and West Norfolk | 230 | 63.1 | 96.5 | 79.8 | 1.6 | 52 |
| 172 | Mansfield | 263 | 63.7 | 95.9 | 79.8 | 2.0 | 28 |
| 172 | Oadby and Wigston | 216 | 65.0 | 94.6 | 79.8 | 1.1 | 18 |
| 172 | Reigate and Banstead | 309 | 69.6 | 89.9 | 79.8 | 5.3 | 28 |
| 172 | South Ribble | 205 | 61.6 | 98.1 | 79.8 | 0.8 | 36 |
| 172 | Stratford-on-Avon | 320 | 63.5 | 96.1 | 79.8 | 1.3 | 50 |
| 172 | Vale of White Horse | 271 | 65.0 | 94.6 | 79.8 | 1.2 | 35 |
| 181 | Cornwall | 705 | 64.0 | 95.4 | 79.7 | 1.4 | 188 |
| 181 | East Staffordshire | 288 | 69.0 | 90.4 | 79.7 | 5.8 | 41 |
| 181 | Newark and Sherwood | 264 | 64.5 | 95.0 | 79.7 | 2.6 | 32 |
| 184 | East Suffolk | 302 | 63.7 | 95.5 | 79.6 | 1.9 | 79 |
| 184 | Teignbridge | 078 | 62.4 | 96.8 | 79.6 | 1.4 | 39 |
| 186 | Coventry | 407 | 65.5 | 93.5 | 79.5 | 2.2 | 74 |
| 186 | Fenland | 029 | 61.4 | 97.6 | 79.5 | 1.0 | 30 |
| 186 | Fylde | 198 | 63.5 | 95.5 | 79.5 | 1.7 | 16 |
| 186 | Lincoln City | 221 | 61.3 | 97.7 | 79.5 | 1.1 | 25 |
| 186 | Ribble Valley | 203 | 62.0 | 97.1 | 79.5 | 0.8 | 26 |
| 186 | Swindon | 881 | 64.0 | 95.1 | 79.5 | 1.7 | 60 |
| 186 | York | 868 | 68.1 | 91.0 | 79.5 | 4.8 | 40 |
| 193 | Lambeth | 522 | 71.9 | 87.0 | 79.4 | 6.7 | 60 |
| 193 | Southampton | 877 | 68.0 | 90.7 | 79.4 | 3.0 | 53 |
| 195 | Breckland | 227 | 62.7 | 96.0 | 79.3 | 1.4 | 50 |
| 195 | Dover | 182 | 64.5 | 94.2 | 79.3 | 2.7 | 32 |
| 195 | Maldon | 117 | 62.1 | 96.5 | 79.3 | 1.2 | 10 |
| 195 | Rotherham | 420 | 62.3 | 96.3 | 79.3 | 1.6 | 97 |
| 195 | Torbay | 892 | 65.5 | 93.1 | 79.3 | 4.0 | 31 |
| 195 | Wealden | 107 | 64.2 | 94.5 | 79.3 | 0.4 | 37 |
| 201 | Central Bedfordshire | 702 | 65.5 | 92.9 | 79.2 | 2.2 | 91 |
| 201 | East Lindsey | 220 | 62.2 | 96.2 | 79.2 | 1.4 | 48 |
| 201 | South Gloucestershire | 856 | 63.7 | 94.8 | 79.2 | 2.4 | 83 |
| 201 | Wiltshire | 709 | 64.0 | 94.4 | 79.2 | 1.9 | 179 |
| 205 | Bradford | 404 | 66.8 | 91.4 | 79.1 | 3.6 | 141 |
| 205 | East Riding of Yorkshire | 863 | 62.8 | 95.4 | 79.1 | 1.2 | 110 |
| 205 | Epping Forest | 115 | 62.8 | 95.3 | 79.1 | 2.1 | 26 |
| 205 | Harborough | 211 | 61.3 | 96.9 | 79.1 | 1.0 | 24 |
| 205 | Malvern Hills | 148 | 64.3 | 93.8 | 79.1 | 2.4 | 32 |
| 205 | North Northamptonshire | 235 | 62.6 | 95.6 | 79.1 | 1.9 | 88 |
| 205 | Rossendale | 204 | 65.2 | 93.0 | 79.1 | 4.6 | 25 |
| 205 | Tewkesbury | 129 | 62.3 | 95.9 | 79.1 | 1.3 | 35 |
| 213 | Doncaster | 408 | 67.4 | 90.7 | 79.0 | 5.0 | 99 |
| 213 | North Devon | 075 | 63.5 | 94.4 | 79.0 | 3.0 | 38 |
| 213 | North Lincolnshire | 864 | 64.8 | 93.2 | 79.0 | 3.7 | 52 |
| 213 | Slough | 885 | 70.7 | 87.3 | 79.0 | 5.1 | 30 |
| 213 | West Northamptonshire | 236 | 65.5 | 92.6 | 79.0 | 2.8 | 141 |
| 213 | Westmorland and Furness | 056 | 61.5 | 96.4 | 79.0 | 1.1 | 100 |
| 219 | Amber Valley | 062 | 63.6 | 94.2 | 78.9 | 1.3 | 51 |
| 219 | Blaby | 209 | 63.0 | 94.7 | 78.9 | 2.0 | 24 |
| 219 | Cumberland | 055 | 62.1 | 95.7 | 78.9 | 1.1 | 115 |
| 219 | North East Derbyshire | 068 | 60.9 | 96.8 | 78.9 | 0.5 | 32 |
| 219 | Sheffield | 425 | 65.5 | 92.3 | 78.9 | 2.6 | 126 |
| 219 | West Lindsey | 225 | 63.6 | 94.2 | 78.9 | 2.9 | 37 |
| 225 | Cheshire West and Chester | 704 | 64.0 | 93.6 | 78.8 | 2.9 | 121 |
| 225 | Durham | 706 | 65.0 | 92.6 | 78.8 | 1.8 | 165 |
| 225 | West Devon | 081 | 61.6 | 95.9 | 78.8 | 1.5 | 23 |
| 228 | Luton | 869 | 69.5 | 87.8 | 78.7 | 5.8 | 42 |
| 228 | Sefton | 424 | 62.1 | 95.3 | 78.7 | 1.5 | 64 |
| 228 | West Lancashire | 206 | 63.5 | 93.9 | 78.7 | 1.1 | 46 |
| 231 | Enfield | 510 | 72.1 | 85.2 | 78.6 | 9.1 | 73 |
| 231 | Stafford | 292 | 63.1 | 94.1 | 78.6 | 1.3 | 37 |
| 231 | Stockport | 428 | 62.8 | 94.4 | 78.6 | 2.1 | 78 |
| 234 | Arun | 324 | 61.9 | 95.2 | 78.5 | 2.0 | 28 |
| 234 | Halton | 889 | 65.8 | 91.3 | 78.5 | 3.9 | 47 |
| 234 | Hillingdon | 517 | 70.4 | 86.5 | 78.5 | 7.3 | 63 |
| 234 | North Warwickshire | 317 | 63.3 | 93.6 | 78.5 | 2.7 | 20 |
| 234 | Plymouth City | 891 | 64.8 | 92.1 | 78.5 | 3.6 | 73 |
| 239 | North Norfolk | 231 | 60.5 | 96.2 | 78.4 | 1.2 | 33 |
| 239 | Redditch | 149 | 64.6 | 92.2 | 78.4 | 1.4 | 26 |
| 239 | Sandwell | 423 | 66.9 | 89.8 | 78.4 | 4.2 | 94 |
| 239 | South Oxfordshire | 270 | 64.7 | 92.1 | 78.4 | 1.7 | 45 |
| 239 | South Staffordshire | 291 | 61.4 | 95.3 | 78.4 | 1.9 | 35 |
| 244 | Chesterfield | 064 | 60.6 | 96.1 | 78.3 | 1.9 | 31 |
| 244 | Isle of Wight | 867 | 65.6 | 91.0 | 78.3 | 2.8 | 32 |
| 246 | Basingstoke and Deane | 131 | 63.8 | 92.7 | 78.2 | 2.2 | 56 |
| 246 | East Cambridgeshire | 028 | 62.2 | 94.2 | 78.2 | 3.0 | 25 |
| 246 | Gosport | 135 | 60.8 | 95.7 | 78.2 | 1.9 | 24 |
| 246 | Reading | 884 | 68.7 | 87.7 | 78.2 | 6.4 | 40 |
| 250 | Exeter City | 073 | 60.1 | 96.2 | 78.1 | 1.4 | 30 |
| 250 | Manchester | 415 | 65.9 | 90.2 | 78.1 | 5.0 | 110 |
| 250 | North Somerset | 858 | 62.9 | 93.3 | 78.1 | 2.1 | 59 |
| 250 | Somerset | 281 | 59.7 | 96.5 | 78.1 | 1.2 | 196 |
| 254 | East Devon | 072 | 61.2 | 94.9 | 78.0 | 2.4 | 48 |
| 254 | Erewash | 066 | 59.3 | 96.6 | 78.0 | 0.9 | 34 |
| 256 | Preston | 202 | 61.8 | 93.9 | 77.9 | 1.7 | 55 |
| 256 | Tamworth | 295 | 59.4 | 96.5 | 77.9 | 0.8 | 23 |
| 258 | Mid Devon | 074 | 60.5 | 95.0 | 77.8 | 2.9 | 31 |
| 258 | South Derbyshire | 069 | 59.8 | 95.7 | 77.8 | 1.7 | 37 |
| 260 | Bristol | 855 | 61.8 | 93.5 | 77.6 | 1.6 | 113 |
| 260 | Great Yarmouth | 229 | 65.4 | 89.7 | 77.6 | 5.7 | 23 |
| 260 | Kirklees | 411 | 63.0 | 92.1 | 77.6 | 3.1 | 124 |
| 260 | Rushmoor | 140 | 63.4 | 91.8 | 77.6 | 4.1 | 31 |
| 264 | Dacorum | 156 | 60.7 | 94.3 | 77.5 | 1.1 | 38 |
| 265 | Harlow | 116 | 59.8 | 95.0 | 77.4 | 1.0 | 23 |
| 265 | Oldham | 418 | 63.4 | 91.3 | 77.4 | 6.1 | 72 |
| 265 | Spelthorne | 311 | 60.9 | 93.9 | 77.4 | 2.7 | 18 |
| 268 | Derbyshire Dales | 070 | 65.7 | 88.9 | 77.3 | 4.2 | 38 |
| 269 | Derby City | 871 | 63.8 | 90.6 | 77.2 | 3.8 | 70 |
| 270 | Wirral | 435 | 62.4 | 91.9 | 77.1 | 2.8 | 96 |
| 271 | North East Lincolnshire | 865 | 59.6 | 94.5 | 77.0 | 3.0 | 35 |
| 271 | Rochdale | 419 | 63.9 | 90.1 | 77.0 | 7.0 | 58 |
| 273 | Bury | 405 | 63.9 | 89.6 | 76.8 | 5.5 | 55 |
| 274 | Lancaster City | 200 | 59.6 | 93.7 | 76.6 | 2.3 | 47 |
| 274 | Waltham Forest | 531 | 73.9 | 79.4 | 76.6 | 12.8 | 41 |
| 276 | Wigan | 434 | 69.0 | 83.9 | 76.5 | 7.9 | 90 |
| 277 | Birmingham | 402 | 66.9 | 85.6 | 76.3 | 10.1 | 287 |
| 277 | St Helens | 421 | 61.8 | 90.7 | 76.3 | 4.4 | 53 |
| 279 | Pendle | 201 | 60.8 | 91.7 | 76.2 | 4.3 | 36 |
| 280 | Burnley | 196 | 60.5 | 91.7 | 76.1 | 2.3 | 32 |
| 281 | Dudley | 409 | 64.1 | 88.0 | 76.0 | 4.3 | 75 |
| 282 | Ashfield | 259 | 59.8 | 92.0 | 75.9 | 5.6 | 33 |
| 283 | Knowsley | 412 | 63.4 | 88.2 | 75.8 | 8.5 | 48 |
| 284 | Bolton | 403 | 67.0 | 84.5 | 75.7 | 8.7 | 90 |
| 285 | Tendring | 120 | 61.8 | 89.3 | 75.6 | 4.0 | 32 |
| 286 | Walsall | 433 | 64.6 | 86.3 | 75.4 | 6.0 | 82 |
| 287 | Rugby | 319 | 61.1 | 89.4 | 75.2 | 7.3 | 38 |
| 288 | Portsmouth | 876 | 63.4 | 86.8 | 75.1 | 8.4 | 45 |
| 289 | Blackburn | 897 | 62.9 | 86.4 | 74.7 | 10.4 | 57 |
| 290 | Tameside | 430 | 58.1 | 91.1 | 74.6 | 3.5 | 63 |
| 291 | Salford | 422 | 60.3 | 88.7 | 74.5 | 5.3 | 71 |
| 291 | Wyre | 207 | 61.1 | 87.8 | 74.5 | 6.1 | 37 |
| 293 | Torridge | 080 | 53.6 | 94.8 | 74.2 | 3.1 | 22 |
| 294 | Liverpool | 414 | 62.0 | 85.7 | 73.9 | 8.9 | 118 |
| 295 | Blackpool | 898 | 50.4 | 93.5 | 72.0 | 1.8 | 21 |
| 296 | Hyndburn | 199 | 53.9 | 88.2 | 71.0 | 3.5 | 34 |

</details>

### Q2. Educational food deserts

Local authorities with highly-rated schools (score of at least 75) and no food venue rated 4 or 5:

| Local authority | Code | Highly-rated schools |
| --- | --- | ---: |
| *None (0 rows)* |  |  |

Each of the 298 local authorities with FSA venues has at least 3 venues rated 4 or 5.

### Q3. Failing food venues in the same postcode as an "Inadequate" school

| Failing venues | In the same postcode as an Inadequate school | Percentage |
| ---: | ---: | ---: |
| 13,445 | 2 | 0.01% |

- Failing means rated 0-2. Of the 13,918 failing venues, 473 are left out because their postcode is missing or incomplete.
- A postcode covers a very small area, and only 269 of the 14,766 scored schools are Inadequate. With two matches, the result neither shows nor rules out a link.

### Q4. Longest average time since the latest inspection

The first 10 local authorities:

| Position | Local authority | Code | Average school inspection age (days) | Average food inspection age (days) | Inspection gap |
| ---: | --- | --- | ---: | ---: | --- |
| 1 | Reigate and Banstead | 309 | 1,105 | 728 | Both above median |
| 2 | North Devon | 075 | 1,089 | 1,346 | Both above median |
| 3 | North Kesteven | 222 | 1,050 | 1,553 | Both above median |
| 4 | Telford and Wrekin Council | 900 | 1,050 | 706 | Both above median |
| 5 | Mansfield | 263 | 1,046 | 722 | Both above median |
| 6 | Braintree | 110 | 1,028 | 686 | Both above median |
| 7 | West Oxfordshire | 272 | 1,022 | 848 | Both above median |
| 8 | North Northamptonshire | 235 | 1,018 | 892 | Both above median |
| 9 | Islington | 519 | 1,013 | 716 | Both above median |
| 10 | Milton Keynes | 870 | 1,009 | 646 | Both above median |

Number of local authorities in each category:

| Inspection gap | Local authorities |
| --- | ---: |
| Both above median | 76 |
| Schools only | 72 |
| Food only | 72 |
| Both at or below median | 76 |

- Ages are counted up to 2026-11-30, the latest FSA fetch date. The inspection gap compares them with the medians across local authorities.
- Each age is divided by its median, and the smaller of the two ratios gives the order, so both ages must be long to be near the top. "Position" is that order, not a column of the mart.

<details>
<summary>Full Q4 ranking (296 local authorities)</summary>

| Position | Local authority | Code | Average school inspection age (days) | Average food inspection age (days) | Inspection gap |
| ---: | --- | --- | ---: | ---: | --- |
| 1 | Reigate and Banstead | 309 | 1,105 | 728 | Both above median |
| 2 | North Devon | 075 | 1,089 | 1,346 | Both above median |
| 3 | North Kesteven | 222 | 1,050 | 1,553 | Both above median |
| 4 | Telford and Wrekin Council | 900 | 1,050 | 706 | Both above median |
| 5 | Mansfield | 263 | 1,046 | 722 | Both above median |
| 6 | Braintree | 110 | 1,028 | 686 | Both above median |
| 7 | West Oxfordshire | 272 | 1,022 | 848 | Both above median |
| 8 | North Northamptonshire | 235 | 1,018 | 892 | Both above median |
| 9 | Islington | 519 | 1,013 | 716 | Both above median |
| 10 | Milton Keynes | 870 | 1,009 | 646 | Both above median |
| 11 | Eastleigh | 133 | 1,008 | 670 | Both above median |
| 12 | Welwyn Hatfield | 164 | 1,006 | 811 | Both above median |
| 13 | Brentwood | 111 | 1,000 | 914 | Both above median |
| 14 | East Cambridgeshire | 028 | 999 | 729 | Both above median |
| 15 | Mid Suffolk | 300 | 999 | 744 | Both above median |
| 16 | Camden | 506 | 995 | 757 | Both above median |
| 17 | Arun | 324 | 994 | 734 | Both above median |
| 18 | Torridge | 080 | 994 | 733 | Both above median |
| 19 | Broxbourne | 155 | 1,003 | 617 | Both above median |
| 20 | East Lindsey | 220 | 989 | 1,023 | Both above median |
| 21 | Adur | 323 | 989 | 662 | Both above median |
| 22 | Ipswich | 299 | 989 | 1,064 | Both above median |
| 23 | Sefton | 424 | 988 | 711 | Both above median |
| 24 | Leeds | 413 | 987 | 1,285 | Both above median |
| 25 | Worthing | 329 | 987 | 668 | Both above median |
| 26 | York | 868 | 987 | 979 | Both above median |
| 27 | Shropshire | 708 | 986 | 671 | Both above median |
| 28 | Stevenage | 161 | 985 | 800 | Both above median |
| 29 | Harlow | 116 | 985 | 1,002 | Both above median |
| 30 | Exeter City | 073 | 981 | 651 | Both above median |
| 31 | West Lindsey | 225 | 980 | 673 | Both above median |
| 32 | Isles of Scilly | 336 | 1,146 | 609 | Both above median |
| 33 | Horsham | 327 | 978 | 878 | Both above median |
| 34 | Hart | 136 | 977 | 646 | Both above median |
| 35 | Rochford | 118 | 976 | 1,011 | Both above median |
| 36 | Somerset | 281 | 974 | 970 | Both above median |
| 37 | Southwark | 528 | 971 | 668 | Both above median |
| 38 | West Suffolk | 298 | 967 | 709 | Both above median |
| 39 | North Yorkshire | 250 | 965 | 636 | Both above median |
| 40 | Brent | 504 | 958 | 635 | Both above median |
| 41 | King's Lynn and West Norfolk | 230 | 957 | 626 | Both above median |
| 42 | Chesterfield | 064 | 956 | 602 | Both above median |
| 43 | Bracknell Forest | 882 | 956 | 953 | Both above median |
| 44 | Herefordshire | 895 | 955 | 1,110 | Both above median |
| 45 | East Devon | 072 | 952 | 601 | Both above median |
| 46 | Cherwell | 268 | 951 | 853 | Both above median |
| 47 | North Lincolnshire | 864 | 973 | 590 | Both above median |
| 48 | Dudley | 409 | 946 | 1,362 | Both above median |
| 49 | Wakefield | 432 | 945 | 878 | Both above median |
| 50 | Tendring | 120 | 1,049 | 587 | Both above median |
| 51 | Derby City | 871 | 944 | 699 | Both above median |
| 52 | High Peak | 067 | 941 | 612 | Both above median |
| 53 | Croydon | 507 | 940 | 697 | Both above median |
| 54 | Dacorum | 156 | 968 | 583 | Both above median |
| 55 | Walsall | 433 | 938 | 747 | Both above median |
| 56 | Isle of Wight | 867 | 985 | 583 | Both above median |
| 57 | Ashford | 179 | 937 | 710 | Both above median |
| 58 | North East Lincolnshire | 865 | 937 | 942 | Both above median |
| 59 | South Tyneside | 427 | 935 | 891 | Both above median |
| 60 | South Oxfordshire | 270 | 935 | 585 | Both above median |
| 61 | South Cambridgeshire | 032 | 935 | 608 | Both above median |
| 62 | West Northamptonshire | 236 | 934 | 1,078 | Both above median |
| 63 | Luton | 869 | 934 | 597 | Both above median |
| 64 | Wiltshire | 709 | 934 | 646 | Both above median |
| 65 | Huntingdonshire | 030 | 934 | 603 | Both above median |
| 66 | Stroud | 128 | 933 | 772 | Both above median |
| 67 | Tunbridge Wells | 192 | 933 | 1,127 | Both above median |
| 68 | Westminster | 533 | 954 | 579 | Both above median |
| 69 | Sheffield | 425 | 931 | 577 | Both above median |
| 70 | Hounslow | 518 | 928 | 820 | Both above median |
| 71 | Oxford City | 269 | 1,008 | 576 | Both above median |
| 72 | Halton | 889 | 926 | 629 | Both above median |
| 73 | Maidstone | 185 | 926 | 1,003 | Both above median |
| 74 | Dorset | 085 | 924 | 794 | Both above median |
| 75 | North East Derbyshire | 068 | 922 | 599 | Both above median |
| 76 | Leicester City | 878 | 921 | 644 | Both above median |
| 77 | Manchester | 415 | 920 | 797 | Food only |
| 78 | Three Rivers | 162 | 919 | 1,024 | Food only |
| 79 | Blaby | 209 | 917 | 688 | Food only |
| 80 | Birmingham | 402 | 917 | 1,456 | Food only |
| 81 | Hackney | 512 | 964 | 570 | Schools only |
| 82 | Winchester City | 143 | 916 | 655 | Food only |
| 83 | East Hertfordshire | 157 | 915 | 1,288 | Food only |
| 84 | Hillingdon | 517 | 913 | 778 | Food only |
| 85 | Northumberland | 707 | 940 | 567 | Schools only |
| 86 | Haringey | 514 | 959 | 567 | Schools only |
| 87 | Broxtowe | 261 | 1,041 | 566 | Schools only |
| 88 | Havant | 137 | 910 | 761 | Food only |
| 89 | Cotswold | 125 | 910 | 689 | Food only |
| 90 | Wirral | 435 | 910 | 665 | Food only |
| 91 | Staffordshire Moorlands | 293 | 910 | 684 | Food only |
| 92 | Trafford | 431 | 909 | 584 | Food only |
| 93 | Hammersmith and Fulham | 513 | 1,022 | 565 | Schools only |
| 94 | Watford | 163 | 909 | 882 | Food only |
| 95 | Bolsover | 063 | 917 | 564 | Both at or below median |
| 96 | Derbyshire Dales | 070 | 1,075 | 564 | Schools only |
| 97 | New Forest | 138 | 907 | 810 | Food only |
| 98 | Durham | 706 | 907 | 622 | Food only |
| 99 | Bradford | 404 | 906 | 884 | Food only |
| 100 | Nottingham City | 899 | 973 | 563 | Schools only |
| 101 | City of London Corporation | 508 | 901 | 735 | Food only |
| 102 | South Ribble | 205 | 900 | 743 | Food only |
| 103 | Dover | 182 | 900 | 615 | Food only |
| 104 | Buckinghamshire | 021 | 898 | 982 | Food only |
| 105 | Bury | 405 | 1,083 | 557 | Schools only |
| 106 | Thanet | 190 | 906 | 557 | Both at or below median |
| 107 | Kirklees | 411 | 895 | 1,016 | Food only |
| 108 | Babergh | 297 | 894 | 796 | Food only |
| 109 | Coventry | 407 | 894 | 772 | Food only |
| 110 | Hinckley and Bosworth | 212 | 894 | 648 | Food only |
| 111 | Chorley | 197 | 892 | 819 | Food only |
| 112 | Cornwall | 705 | 892 | 734 | Food only |
| 113 | Harborough | 211 | 892 | 910 | Food only |
| 114 | East Riding of Yorkshire | 863 | 891 | 678 | Food only |
| 115 | Lambeth | 522 | 891 | 681 | Food only |
| 116 | Central Bedfordshire | 702 | 891 | 552 | Both at or below median |
| 117 | Ashfield | 259 | 887 | 633 | Food only |
| 118 | Folkestone and Hythe | 188 | 887 | 707 | Food only |
| 119 | Charnwood | 210 | 885 | 575 | Food only |
| 120 | Erewash | 066 | 951 | 550 | Schools only |
| 121 | Vale of White Horse | 271 | 883 | 633 | Food only |
| 122 | Torbay | 892 | 906 | 548 | Both at or below median |
| 123 | Epsom and Ewell | 306 | 882 | 678 | Food only |
| 124 | Wealden | 107 | 880 | 550 | Both at or below median |
| 125 | Amber Valley | 062 | 880 | 672 | Food only |
| 126 | Wokingham | 887 | 916 | 546 | Both at or below median |
| 127 | Rother | 106 | 878 | 551 | Both at or below median |
| 128 | Fenland | 029 | 877 | 759 | Food only |
| 129 | East Staffordshire | 288 | 876 | 585 | Food only |
| 130 | Sunderland | 429 | 875 | 874 | Food only |
| 131 | Bolton | 403 | 874 | 582 | Food only |
| 132 | Burnley | 196 | 872 | 997 | Food only |
| 133 | Boston | 219 | 867 | 936 | Food only |
| 134 | Plymouth City | 891 | 866 | 643 | Food only |
| 135 | Windsor and Maidenhead | 886 | 861 | 1,093 | Food only |
| 136 | Forest of Dean | 126 | 859 | 771 | Food only |
| 137 | Mid Devon | 074 | 857 | 665 | Food only |
| 138 | Southend-On-Sea | 893 | 855 | 562 | Both at or below median |
| 139 | Wychavon | 152 | 890 | 531 | Both at or below median |
| 140 | Fareham | 134 | 855 | 529 | Both at or below median |
| 141 | Cumberland | 055 | 852 | 769 | Food only |
| 142 | South Derbyshire | 069 | 918 | 528 | Both at or below median |
| 143 | Newark and Sherwood | 264 | 968 | 526 | Schools only |
| 144 | Oadby and Wigston | 216 | 846 | 902 | Food only |
| 145 | Wolverhampton | 436 | 846 | 765 | Food only |
| 146 | Broadland | 228 | 887 | 525 | Both at or below median |
| 147 | Cambridge City | 027 | 842 | 654 | Food only |
| 148 | Stoke-On-Trent | 880 | 842 | 737 | Food only |
| 149 | Bournemouth, Christchurch and Poole | 872 | 838 | 853 | Food only |
| 150 | Rotherham | 420 | 837 | 748 | Food only |
| 151 | Southampton | 877 | 836 | 687 | Food only |
| 152 | East Suffolk | 302 | 835 | 1,088 | Food only |
| 153 | Salford | 422 | 833 | 836 | Food only |
| 154 | Mid Sussex | 328 | 952 | 517 | Schools only |
| 155 | North Hertfordshire | 159 | 831 | 814 | Food only |
| 156 | Sevenoaks | 187 | 1,059 | 516 | Schools only |
| 157 | Teignbridge | 078 | 1,048 | 516 | Schools only |
| 158 | Barnet | 502 | 959 | 514 | Schools only |
| 159 | Bedford | 701 | 827 | 862 | Food only |
| 160 | Test Valley | 142 | 894 | 514 | Both at or below median |
| 161 | Stockport | 428 | 827 | 679 | Food only |
| 162 | Portsmouth | 876 | 825 | 761 | Food only |
| 163 | Newcastle Upon Tyne | 416 | 895 | 511 | Both at or below median |
| 164 | Redbridge | 526 | 820 | 509 | Both at or below median |
| 165 | Brighton and Hove | 875 | 818 | 746 | Food only |
| 166 | Hull City | 866 | 877 | 508 | Both at or below median |
| 167 | Gosport | 135 | 816 | 675 | Food only |
| 168 | Peterborough City | 888 | 952 | 507 | Schools only |
| 169 | Wyre | 207 | 815 | 609 | Food only |
| 170 | Tamworth | 295 | 813 | 848 | Food only |
| 171 | Ealing | 509 | 1,003 | 505 | Schools only |
| 172 | Liverpool | 414 | 812 | 1,112 | Food only |
| 173 | Swindon | 881 | 996 | 504 | Schools only |
| 174 | Oldham | 418 | 923 | 503 | Schools only |
| 175 | Enfield | 510 | 929 | 501 | Schools only |
| 176 | North Norfolk | 231 | 1,025 | 501 | Schools only |
| 177 | Westmorland and Furness | 056 | 804 | 600 | Food only |
| 178 | West Berkshire | 883 | 804 | 1,162 | Food only |
| 179 | Malvern Hills | 148 | 891 | 500 | Both at or below median |
| 180 | Knowsley | 412 | 801 | 519 | Both at or below median |
| 181 | Blackpool | 898 | 937 | 497 | Schools only |
| 182 | Lewisham | 523 | 940 | 497 | Schools only |
| 183 | Tonbridge and Malling | 191 | 1,001 | 497 | Schools only |
| 184 | Maldon | 117 | 980 | 497 | Schools only |
| 185 | Norwich City | 232 | 795 | 608 | Food only |
| 186 | Barking and Dagenham | 501 | 877 | 494 | Both at or below median |
| 187 | Crawley | 326 | 793 | 601 | Food only |
| 188 | Lincoln City | 221 | 928 | 489 | Schools only |
| 189 | Stratford-on-Avon | 320 | 822 | 488 | Both at or below median |
| 190 | Rutland | 879 | 1,170 | 486 | Schools only |
| 191 | Spelthorne | 311 | 809 | 484 | Both at or below median |
| 192 | Swale | 189 | 779 | 890 | Food only |
| 193 | Hastings | 103 | 813 | 483 | Both at or below median |
| 194 | Canterbury City | 180 | 897 | 479 | Both at or below median |
| 195 | West Devon | 081 | 1,048 | 479 | Schools only |
| 196 | East Hampshire | 132 | 770 | 779 | Food only |
| 197 | Greenwich | 511 | 946 | 478 | Schools only |
| 198 | Cheltenham | 124 | 942 | 478 | Schools only |
| 199 | Blackburn | 897 | 768 | 482 | Both at or below median |
| 200 | Cheshire West and Chester | 704 | 853 | 477 | Both at or below median |
| 201 | Doncaster | 408 | 844 | 476 | Both at or below median |
| 202 | Sandwell | 423 | 766 | 907 | Food only |
| 203 | Bexley | 503 | 842 | 475 | Both at or below median |
| 204 | South Gloucestershire | 856 | 871 | 474 | Both at or below median |
| 205 | Slough | 885 | 761 | 647 | Food only |
| 206 | Dartford | 181 | 803 | 470 | Both at or below median |
| 207 | South Hams | 077 | 906 | 470 | Both at or below median |
| 208 | Darlington | 874 | 905 | 469 | Both at or below median |
| 209 | Preston | 202 | 749 | 539 | Both at or below median |
| 210 | Newham | 525 | 1,000 | 464 | Schools only |
| 211 | Harrow | 515 | 923 | 464 | Schools only |
| 212 | Gateshead | 410 | 974 | 462 | Schools only |
| 213 | North Tyneside | 417 | 807 | 460 | Both at or below median |
| 214 | Richmond-Upon-Thames | 527 | 951 | 459 | Schools only |
| 215 | Bristol | 855 | 902 | 456 | Both at or below median |
| 216 | Wigan | 434 | 886 | 456 | Both at or below median |
| 217 | Tewkesbury | 129 | 947 | 455 | Schools only |
| 218 | Gedling | 262 | 936 | 455 | Schools only |
| 219 | South Staffordshire | 291 | 782 | 454 | Both at or below median |
| 220 | Warwick | 321 | 921 | 454 | Schools only |
| 221 | South Holland | 223 | 821 | 451 | Both at or below median |
| 222 | West Lancashire | 206 | 910 | 451 | Both at or below median |
| 223 | Rushmoor | 140 | 801 | 449 | Both at or below median |
| 224 | Cheshire East | 703 | 912 | 449 | Both at or below median |
| 225 | Great Yarmouth | 229 | 929 | 447 | Schools only |
| 226 | Calderdale | 406 | 1,051 | 447 | Schools only |
| 227 | Rossendale | 204 | 834 | 447 | Both at or below median |
| 228 | Bassetlaw | 260 | 955 | 446 | Schools only |
| 229 | Woking | 315 | 828 | 443 | Both at or below median |
| 230 | Bath and North East Somerset | 857 | 984 | 443 | Schools only |
| 231 | North Warwickshire | 317 | 805 | 443 | Both at or below median |
| 232 | Rochdale | 419 | 934 | 441 | Schools only |
| 233 | Colchester | 114 | 971 | 441 | Schools only |
| 234 | Waverley | 314 | 893 | 440 | Both at or below median |
| 235 | Merton | 524 | 920 | 440 | Both at or below median |
| 236 | North West Leicestershire | 215 | 979 | 440 | Schools only |
| 237 | Basingstoke and Deane | 131 | 876 | 439 | Both at or below median |
| 238 | Breckland | 227 | 871 | 439 | Both at or below median |
| 239 | Fylde | 198 | 1,001 | 439 | Schools only |
| 240 | Bromley | 505 | 959 | 438 | Schools only |
| 241 | Basildon | 109 | 883 | 438 | Both at or below median |
| 242 | Epping Forest | 115 | 1,024 | 437 | Schools only |
| 243 | Uttlesford | 122 | 853 | 437 | Both at or below median |
| 244 | Ribble Valley | 203 | 878 | 436 | Both at or below median |
| 245 | Middlesbrough | 861 | 919 | 434 | Both at or below median |
| 246 | Solihull | 426 | 875 | 434 | Both at or below median |
| 247 | Mole Valley | 308 | 967 | 433 | Schools only |
| 248 | Worcester City | 151 | 927 | 431 | Schools only |
| 249 | Runnymede | 310 | 915 | 431 | Both at or below median |
| 250 | Bromsgrove | 145 | 910 | 430 | Both at or below median |
| 251 | South Norfolk | 233 | 844 | 429 | Both at or below median |
| 252 | Surrey Heath | 312 | 983 | 425 | Schools only |
| 253 | Tandridge | 313 | 1,093 | 424 | Schools only |
| 254 | Gloucester City | 127 | 940 | 423 | Schools only |
| 255 | Barnsley | 401 | 973 | 423 | Schools only |
| 256 | Wyre Forest | 153 | 892 | 423 | Both at or below median |
| 257 | Thurrock | 894 | 948 | 422 | Schools only |
| 258 | Medway | 896 | 1,008 | 420 | Schools only |
| 259 | Warrington | 890 | 1,013 | 420 | Schools only |
| 260 | Castle Point | 112 | 893 | 420 | Both at or below median |
| 261 | Wandsworth | 532 | 940 | 416 | Schools only |
| 262 | Rushcliffe | 266 | 1,033 | 415 | Schools only |
| 263 | Lichfield | 289 | 771 | 413 | Both at or below median |
| 264 | Gravesham | 184 | 1,002 | 413 | Schools only |
| 265 | Redditch | 149 | 794 | 412 | Both at or below median |
| 266 | Stockton On Tees | 862 | 963 | 411 | Schools only |
| 267 | Kensington and Chelsea | 520 | 939 | 411 | Schools only |
| 268 | Sutton | 529 | 1,018 | 410 | Schools only |
| 269 | Chichester | 325 | 978 | 408 | Schools only |
| 270 | Chelmsford | 113 | 939 | 408 | Schools only |
| 271 | Hertsmere | 158 | 985 | 408 | Schools only |
| 272 | Hyndburn | 199 | 713 | 407 | Both at or below median |
| 273 | Tameside | 430 | 964 | 405 | Schools only |
| 274 | Newcastle-Under-Lyme | 290 | 878 | 405 | Both at or below median |
| 275 | North Somerset | 858 | 842 | 404 | Both at or below median |
| 276 | Lewes | 105 | 768 | 402 | Both at or below median |
| 277 | St Albans City | 160 | 913 | 400 | Both at or below median |
| 278 | Hartlepool | 859 | 891 | 399 | Both at or below median |
| 279 | Lancaster City | 200 | 774 | 399 | Both at or below median |
| 280 | South Kesteven | 224 | 905 | 399 | Both at or below median |
| 281 | Pendle | 201 | 748 | 391 | Both at or below median |
| 282 | St Helens | 421 | 810 | 390 | Both at or below median |
| 283 | Elmbridge | 305 | 893 | 387 | Both at or below median |
| 284 | Redcar and Cleveland | 860 | 999 | 387 | Schools only |
| 285 | Guildford | 307 | 985 | 386 | Schools only |
| 286 | Stafford | 292 | 808 | 386 | Both at or below median |
| 287 | Eastbourne | 102 | 925 | 386 | Schools only |
| 288 | Kingston-Upon-Thames | 521 | 969 | 382 | Schools only |
| 289 | Waltham Forest | 531 | 992 | 382 | Schools only |
| 290 | Reading | 884 | 872 | 379 | Both at or below median |
| 291 | Tower Hamlets | 530 | 1,002 | 379 | Schools only |
| 292 | Melton | 214 | 1,038 | 374 | Schools only |
| 293 | Rugby | 319 | 747 | 365 | Both at or below median |
| 294 | Cannock Chase | 287 | 858 | 356 | Both at or below median |
| 295 | Havering | 516 | 850 | 344 | Both at or below median |
| 296 | Nuneaton and Bedworth | 318 | 755 | 332 | Both at or below median |

</details>

### Q5. Food venues awaiting inspection around "Requires improvement" schools

| Region | Requires improvement schools | Venues awaiting inspection within 1 mile | Venues per school |
| --- | ---: | ---: | ---: |
| London | 108 | 2,379 | 22.03 |
| West Midlands | 276 | 2,418 | 8.76 |
| Yorkshire and the Humber | 250 | 1,852 | 7.41 |
| North West | 427 | 3,118 | 7.30 |
| East Midlands | 236 | 990 | 4.19 |
| South East | 282 | 990 | 3.51 |
| East of England | 235 | 813 | 3.46 |
| South West | 325 | 1,045 | 3.22 |
| North East | 108 | 321 | 2.97 |

- A venue near several schools of the same region is counted once.
- The density is not adjusted for the total number of venues in each region.

## Demo pages

`site/` holds two static pages in English, made for a desktop screen. They need no server: open `site/index.html` in a browser.

- `index.html` presents the project: the questions, the sources, the safeguards, the technical choices and the limits.
- `pipeline.html` follows one school through every layer, then replays the five questions step by step (rows read, kept and left out, SQL excerpt, answer).

The pages do not query the database. They read `site/demo-data.js`, written by `site/export_demo.py` from `data/warehouse/warehouse.duckdb` (read-only) and the landed Ofsted file. The script writes nothing if a step has unexplained rows, if an SQL excerpt is no longer in its dbt model, or if a result differs from `gold.mart_q1` to `gold.mart_q5`. To refresh the data after a `warehouse_load`, run it with the `warehouse-dbt` image, which has DuckDB:

```bash
docker run --rm -v "$PWD:/repo" --entrypoint python warehouse-dbt:latest /repo/site/export_demo.py
```

The quality figures of `index.html` (section "What keeps the results trustworthy") and the comments around the answers in `pipeline.js` are written by hand: check them after a refresh. The fonts in `site/fonts/` are under the SIL Open Font License.

### Publishing on GitHub Pages

The workflow `.github/workflows/pages.yml` publishes `site/` (without the export script) at https://mcr-3.github.io/DE-Project/. It runs on every push to `main` that changes `site/`, or by hand (Actions > Publish demo pages > Run workflow).

It needs one setting, made once by a repository admin **before** the first run: Settings > Pages > Build and deployment > Source: **GitHub Actions**. Without it, the workflow fails. The site is public, and `demo-data.js` is published as committed: the workflow cannot refresh it, because the warehouse only exists on the machine that built it.
