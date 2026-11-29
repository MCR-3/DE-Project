# Memory problem: staging runs on 5% of the data

Status: **open**, root cause not measured yet (2026-11-30).

## What happens

Running the whole pipeline on a team member's machine went above **7 GB of memory** and containers were
killed. As a workaround, `docker_scripts/staging_loader/main.py` was given `STAGING_SAMPLE_PERCENT`
(default **5**, commit `2556f8f`): `copy-raw` keeps only that share of `raw_fsa_establishments` and
`raw_ofsted_schools`, picked deterministically by `crc32(source_key)`.

## Why the workaround is a problem

1. **The DAGs run on 5%.** `staging_load` does not set `STAGING_SAMPLE_PERCENT`, so every scheduled run
   stages 5% of the establishments and schools, and `warehouse_load` then builds the warehouse from that.
   The README already says production needs `STAGING_SAMPLE_PERCENT=100`.
2. **A 5% run counts as finished.** `finalize_*` writes the run to `staging.stg_load_log` as a full run
   (`sample: false`) and deletes its `raw.*` rows. `pending_runs()` skips every run found in
   `stg_load_log`, so setting the percent to 100 later does **not** stage that run again; its log rows
   (and the partial staging rows) would have to be removed by hand.
3. **Nothing records the percent.** Neither `stg_load_log` nor the warehouse shows that a run was cut, so
   the reports cannot tell a 5% run from a complete one.

## Where the memory probably goes (not measured)

The staging code itself is unlikely to need 7 GB:

- Python streams MongoDB in batches of 1,000 (`BATCH_SIZE`) and never holds a whole run.
- The SQL steps use `CREATE TEMP TABLE`; Postgres spills temp tables, sorts and hashes to disk past
  `temp_buffers` / `work_mem` (defaults 8 MB / 4 MB) instead of growing in RAM.

What runs at the same time is a better suspect:

| Suspect | Why |
| --- | --- |
| Airflow stack | about 3 GB on its own (apiserver, scheduler, dag-processor, triggerer, worker, Postgres, Redis) |
| MongoDB (`project-mongo`) | WiredTiger cache defaults to 50% of (RAM - 1 GB), about 3.5 GB on an 8 GB VM, and keeps it once filled by a 500 MB FSA run |
| Celery worker | `worker_concurrency` defaults to 16 processes; each waiting DockerOperator task keeps one |
| WSL2 | the Linux page cache counts as used memory in `vmmem` until it is reclaimed |

Together these reach about 7 GB without the staging container doing anything unusual.

## Next steps

1. **Measure.** On a machine that can run the full stack, run a full FSA run through `staging_load` and
   record `docker stats --no-stream` every minute (and `free -h`), to see which container grows.
2. **If it is MongoDB / Airflow:** cap them in `docker-compose.yaml` (team-wide change, agree first):
   - `project-mongo`: `command: ["--wiredTigerCacheSizeGB", "1"]`
   - Airflow: `AIRFLOW__CELERY__WORKER_CONCURRENCY: 4`
   - optionally `mem_limit` per service, so one container is killed instead of the whole machine.
   These change memory only, not results; then `STAGING_SAMPLE_PERCENT` can go back to 100.
3. **If it is staging (Postgres or `staging_loader`):** find the step from the task logs and tune that
   SQL step (for example `ANALYZE` the temp tables, or process FSA by authority).
4. **Either way, make the percent explicit:**
   - `staging_load` passes `STAGING_SAMPLE_PERCENT` from `.env`, so each machine sets its own value and
     the production machine uses 100;
   - a run staged below 100% is not written to `stg_load_log` as a full run (or the percent is recorded
     there), so it can be staged again at 100% and the warehouse can tell.
