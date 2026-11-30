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