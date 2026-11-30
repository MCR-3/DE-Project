# Staging

Staging turns the landed MongoDB documents (see the landing DAGs) into typed, checked PostgreSQL tables in
`project-db`, ready for the warehouse. It is implemented by one script image, `docker_scripts/staging_loader`
(and, for the geocoding, the landing script `docker_scripts/postcode_scraper`), orchestrated by the Airflow DAG
`staging_load` (`dags/staging_load.py`).

| Document | For |
| --- | --- |
| this file | how staging is built and run |
| [`warehouse-contract.md`](warehouse-contract.md) | what the warehouse can rely on when it reads `staging.*` |
| [`data-dictionary-changes.md`](data-dictionary-changes.md) | corrections to section 6 of the Deliverable 1 report |
| [`dq-results.md`](dq-results.md) | data-quality results (report evidence) |
| [`memory.md`](memory.md) | why staging copies 5% of the data by default, and what that means for the results |
| [`../adr/0003`](../adr/0003-schools-matched-to-fsa-districts-by-postcode.md), [`0004`](../adr/0004-staging-quarantines-rows-and-fails-whole-runs.md), [`0005`](../adr/0005-staging-keeps-history-and-tracks-last-seen.md) | the main decisions and why |

## Layout

```
docker_scripts/staging_loader/
├── main.py            init / copy-raw / stage (Python only moves data; all cleaning is SQL)
├── sql/
│   ├── 00_schemas.sql, 01_tables.sql, 02_functions.sql, 03_views.sql   applied by `init`
│   ├── 10_reference.sql        step 1  FSA authorities, business types, ratings, score descriptors
│   ├── 20_schools.sql          step 2  Ofsted schools
│   ├── 30_establishments.sql   step 3  FSA food businesses and their ratings
│   ├── 40_geo.sql              step 4  postcodes.io: school coordinates, district, la_code; missing business coordinates
│   ├── 50_ofsted_inspections.sql, 51_fsa_measures.sql   step 5  inspection events and one row per measure
│   └── 60_finalize_fsa.sql, 61_finalize_ofsted.sql, 62_finalize_postcodes.sql   step 6  reconcile, log, delete raw
└── seeds/             reference data kept in git, reloaded by `init`
    ├── region_map.csv        FSA / postcodes.io / Ofsted region names -> Ofsted name
    ├── district_la_map.csv   ONS (GSS) district code -> FSA la_code (296 rows, with match_method)
    ├── ofsted_level.csv      Ofsted grades and labels -> numeric level (incl. implied grade of ungraded outcomes)
    └── measure.csv           the measures unpivoted into stg_inspection_measure (source of Dim_Measure)
```

PostgreSQL schemas in `project-db`:

- `raw`: one table per MongoDB landing collection (`raw_fsa_establishments` -> `raw.fsa_establishments`), the
  envelope fields plus `payload` as JSONB. A temporary buffer: a run's rows are deleted once the run is
  finalized (MongoDB keeps the landed documents).
- `staging`: the `stg_*` tables, the bookkeeping tables (`stg_dq_result`, `stg_quarantine`, `stg_load_log`) and
  the view `v_dq_report`.

## In Airflow: the `staging_load` DAG

One DAG for the three sources; every task is a `DockerOperator` (images `staging-loader`, `postcode-scraper`,
`mongo-loader`) with the credentials of the Airflow connections `project-db` and `project-mongo`:

```
init ─┬─ copy_raw_fsa ── reference ── establishments ─┬─ fsa_measures ───────┬─ finalize_fsa
      └─ copy_raw_ofsted ── schools ──────────────────┤  ofsted_inspections ─┼─ finalize_ofsted
                                                      └─ scrape_postcodes ── load_postcodes ── copy_raw_postcodes ── geo ─┴─ finalize_postcodes
```

(`finalize_fsa` and `finalize_ofsted` also wait for `geo`.) After the three `finalize_*` tasks, `staging_done`
does nothing but update the Airflow Asset `project_staging` (name in `dags/dag_names.py`) when all three
succeeded; that Asset schedules the `warehouse_load` DAG.

- **Schedule**: no clock. It starts when `fsa_landing` loads a full run into MongoDB (task `fsa_landed`,
  skipped for a sample run) or `ofsted_landing` does (`load_into_mongo`), through the Airflow Assets
  `project_landing_fsa` / `project_landing_ofsted` (ADR 0006), plus manual runs. Either Asset is enough; each
  run stages every full run not finalized yet (at 100 %, also those finalized as partial), and the steps of
  a source with nothing new return at once.
  `max_active_runs=1` (an event arriving during a run starts the next one).
- **Share copied**: `copy-raw` keeps `STAGING_SAMPLE_PERCENT` % of the FSA establishments and Ofsted schools
  (by source key), read from `.env` by the DAG; 5 when unset, because a full FSA run did not fit in smaller
  machines ([`memory.md`](memory.md)). Set 100 in `.env` for real results, then `docker compose up -d`. See
  ["Complete and partial runs"](#complete-and-partial-runs) below.
- **Params** `fsa_run` / `ofsted_run`: stage that run only (a sample run too); empty = every pending full run.
  The postcode run is the DAG run's own id (`YYYYMMDDTHHMMSS`), looked up for the latest runs (or the given
  ones).
- A failed run-level check fails its task; the following tasks of that source do not run, and the run stays
  pending (not in `stg_load_log`) until it is fixed and staged again. Retries: 1 (every step is idempotent).
- Caveat: the Asset is only updated by a successful load, but staging still lists runs from MongoDB, so a run
  whose load failed half-way is staged by the next run started by the other source; see open question 2.

### Test status (2026-11-26)

- **Verified by hand, without Airflow** (the command sequence below, with `project-db`, `project-mongo` and
  `project-redis` only): an FSA sample run (`la_ids` 321, 326, 397) landed and staged end to end with the
  Ofsted full run and a postcode run; every step exit 0, `raw.*` empty afterwards. Staging the same three
  runs a second time left every `raw` / `staging` table count unchanged (only `stg_dq_result` is rewritten
  per step, same count) and made 0 postcodes.io calls. The counts were also unchanged after
  `docker compose down` / `up` (volumes kept).
- **Not verified yet: the `staging_load` DAG inside Airflow.** It parses (DagBag, 0 errors, task order
  checked) but has never been triggered. The full Airflow stack plus `project-db` / `project-mongo` needs
  more than the 4 GB of WSL memory it was developed on; test it on a machine with at least 6 GB for Docker:
  create the three connections, trigger `staging_load` with `fsa_run` = a landed sample run, check that every
  task succeeds and `SELECT * FROM staging.v_dq_report` shows the run, then trigger it again and check the
  counts do not change.
- **Not verified yet: a full FSA run** (about 500 MB of raw JSON in `raw.fsa_establishments`), for the
  same memory reason. Run it on the same machine (trigger `fsa_landing` unticked, then `staging_load` with
  empty params), and afterwards regenerate `dq-results.md`, which still shows test data.

## Running it by hand

Environment (injected from the Airflow connections `project-db` and `project-mongo`): `DB_HOST`, `DB_PORT`,
`DB_NAME`, `DB_USER`, `DB_PASSWORD`, `MONGO_HOST`, `MONGO_PORT`, `MONGO_DB`, `MONGO_USER`, `MONGO_PASSWORD`.
Exit code: 0 ok, 1 failure (including a failed run-level check), 2 bad config.

```bash
docker compose up -d project-db project-mongo
docker compose -f docker-compose.scripts.yaml build staging-loader postcode-scraper
E="--network de-project_default -e DB_HOST=project-db -e DB_PORT=5432 -e DB_NAME=project -e DB_USER=project \
   -e DB_PASSWORD=devpassword -e MONGO_HOST=project-mongo -e MONGO_PORT=27017 -e MONGO_DB=project \
   -e MONGO_USER=project -e MONGO_PASSWORD=devpassword"
L="docker run --rm $E staging-loader:latest"

$L init                                              # schemas, tables, functions, views, seeds (idempotent)

# FSA run R and Ofsted run O (landed in MongoDB by the landing DAGs)
$L copy-raw --source fsa --run-id R
$L copy-raw --source ofsted --run-id O
$L stage --step reference --run-id R                 # step 1
$L stage --step schools --run-id O                   # step 2
$L stage --step establishments --run-id R            # step 3

# postcode run P: postcodes.io lookups for the schools of O and the businesses of R without coordinates
docker run --rm --user "$(id -u)" --network de-project_default -v "$PWD/data:/data" \
  -e MONGO_HOST=project-mongo -e MONGO_PORT=27017 -e MONGO_DB=project -e MONGO_USER=project \
  -e MONGO_PASSWORD=devpassword postcode-scraper:latest --run-id P --fsa-run R --ofsted-run O
# then load data/landing/postcodes/P with mongo_loader, like any landed run
$L copy-raw --source postcodes --run-id P
$L stage --step geo --run-id P                       # step 4

$L stage --step ofsted_inspections --run-id O        # step 5
$L stage --step fsa_measures --run-id R
$L stage --step finalize_fsa --run-id R              # step 6
$L stage --step finalize_ofsted --run-id O
$L stage --step finalize_postcodes --run-id P
```

Without `--run-id`, `copy-raw` and `stage` take every full run (`sample: false`) of the source that is not in
`staging.stg_load_log` yet, plus the partial runs being restaged (see below), oldest first. Sample runs are only staged when named with `--run-id`. Always pass
`--run-id` to the postcode steps: a postcode run whose lookups were all cached has no document and is never
listed as pending.

## Complete and partial runs

`sample` says what was **landed** (a sample run has a few authorities only). `complete` says what staging
**copied**: below `STAGING_SAMPLE_PERCENT=100`, a full run is copied only in part, it is a *partial* run.

- **How it is decided**: each `stage` counts the run's documents in MongoDB (main collection: establishments,
  schools or postcodes). `finalize_*` writes that number (`landed_rows`) and the rows in `raw.*`
  (`copied_rows`) to `staging.stg_load_log`; `complete` is a generated column, true only when they are equal.
  The percentage itself is never used, so changing it between two steps cannot mislabel a run.
- **Restaging at 100 %**: set `STAGING_SAMPLE_PERCENT=100`, run `docker compose up -d` and trigger
  `staging_load` with empty params (by hand: the sequence above with `-e STAGING_SAMPLE_PERCENT=100`, and no
  `--run-id` except for the postcode steps). `copy-raw` takes every incomplete full run still in MongoDB. No
  manual database edit is needed. All of them are in `raw.*` at once: plan disk space and time for it.
- **Percentage changed on the way**: `copy-raw` only adds rows, so a lower percentage keeps what was copied.
  The other steps take a logged run again as long as it has raw rows, whatever the percentage. If rows were
  added after `establishments` / `schools` ran, `finalize_*` fails (`rows_changed`): run the steps again.
  Until `finalize_*` succeeds, the run stays logged as partial.
- **Partial after complete**: once a source has a complete full run, `copy-raw` refuses to leave a full run
  partial (it copies no establishment or school, exit 1). It would take over some rows of the complete run,
  which the warehouse could then not read. To test a partial run, use another database. Sample runs are not
  concerned.
- **90 % check**: only for a complete copy, compared with the latest earlier complete run that passed the step
  (it may still be waiting for `finalize_*`). `info_landed_rows` keeps the number of landed rows of each run.
- **Older run staged again**: on the same day or Ofsted release, and in the reference tables, the values of a
  newer finalized full run are kept.
- **Steps on a finalized FSA / Ofsted run**: with no raw rows left, they do nothing and keep its check results.
- **Runs logged before these columns**: `init` adds up the outcomes in `row_counts` (the rows copied for the
  last finalize) and counts the run in MongoDB. A run no longer in MongoDB keeps NULL counts: unknown, read as
  not complete, and it cannot be restaged. If it is the newest run, the warehouse stays blocked until a newer
  complete run is staged.
- **Warehouse**: it reads complete full runs only and fails if staging holds partial data
  (`docs/warehouse/README.md`). On a small machine, the automatic `warehouse_load` fails; trigger it by hand
  with `include_sample` to build `warehouse_test.duckdb`.
- **Limit**: complete means that everything **in MongoDB** was copied. A run only partly loaded into MongoDB is
  not detected, except by the 90 % check (open question 2 below).

### Test status (2026-11-30)

Tested without Airflow, in disposable PostgreSQL 18 and MongoDB 8 containers, on **synthetic** runs (2,000
establishments, 600 schools, one postcode): a 5 % run (94 and 20 rows), then the same runs restaged at 100 %
with the percentage set back to 5 after the copy (2,000 and 600 rows); reruns; refused partial copies; two runs
of the same day; a partial run newer than a complete one; rows added between two steps; the 90 % check; and
runs logged by the previous version of the loader.

Also tested the same way on a reduced copy of **real** data: the whole Ofsted release, saved postcodes.io
answers, and four authorities of a landed full FSA run. At 5 % (502 of 10,297 establishments, 1,094 of 21,926
schools), both runs are logged as partial and the real warehouse is blocked. Restaged at 100 %, both are
complete and `dbt build` passes; reruns leave the establishments unchanged, and partial copies are refused.

**Not tested**: a full FSA run (memory, time), running the DAGs in Airflow (they only import without error),
the project's existing databases and warehouse file.

## Rules every step follows

- **Two transactions per run**, split at the `-- @@ load` line of the step's SQL file:
  1. *checks*: every check is written to `staging.stg_dq_result` and committed, failed or not;
  2. *load*: runs only if no run-level check failed. Rows with a row-level problem go to
     `staging.stg_quarantine` (with the source record and the reasons) in the same transaction as the load.
- **Check severities** (`stg_dq_result.severity`): `run` fails the step and nothing is loaded (exit 1); `row`
  counts the rows quarantined for one reason; `info` is a number kept for the report.
- **Run-level failures**: empty source; fewer rows than 90 % of the previous complete run that passed
  (complete full runs only); more than 5 % of the rows quarantined; a step that needs an earlier step of the same run that did
  not pass; for step 4, a school district missing from `district_la_map.csv` or more than 5 % of schools
  without `la_code`; for step 6, rows added to `raw.*` since the steps ran (FSA and Ofsted), or a source record that is neither loaded, quarantined, superseded by a newer
  run nor excluded on purpose.
- **Idempotent**: staging the same run twice gives the same result. A run staged again after a newer one
  never overwrites the newer values.
- **Landing stays as received**: postcodes are normalised only to build postcodes.io requests; the stored
  responses are untouched.

## Open questions for landing

1. **Asset outlets.** Done (2026-11-30, ADR 0006): `fsa_landing` (new task `fsa_landed`) and
   `ofsted_landing` (`load_into_mongo`) now update Assets that schedule `staging_load`. Tell the landing
   owners their DAGs were changed.
2. **Partly loaded runs.** If `mongo_loader` fails half-way, MongoDB holds part of a run and staging cannot
   tell it from a complete one (it lists runs from MongoDB). Asset scheduling avoids it in Airflow; a
   completion marker written by the loader (for example a `landing_runs` collection) would make it explicit.
3. **Duplicate keys inside one run.** The unique index `(run_id, source_key)` makes `mongo_loader` count a
   second record with the same key in the same file as "already loaded" and drop it. Staging cannot see such
   duplicates (its duplicate checks are always 0). No duplicates exist today; counting them separately in
   the loader log would make it visible.
4. **`postcode_scraper` reads MongoDB.** It is the first landing script whose input comes from MongoDB (the
   landed postcodes) rather than an external source. It writes a normal run folder and manifest
   (`source: "postcodes"`, collections `raw_postcodes`, `raw_terminated_postcodes`, `raw_reverse_postcodes`)
   loaded by the unchanged `mongo_loader`; with everything cached it writes a manifest with `datasets: []`.
