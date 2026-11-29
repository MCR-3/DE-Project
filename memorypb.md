# Memory problem: staging runs on 5% of the data

Status: **mitigation applied, to be confirmed** (2026-11-30): MongoDB's cache is capped at 1 GB (see
"Decision"); `STAGING_SAMPLE_PERCENT` is still 5 until a full run is confirmed to fit.

## What happens

Running the whole pipeline on a team member's machine went above **7 GB of memory** and containers were
killed. As a workaround, `docker_scripts/staging_loader/main.py` was given `STAGING_SAMPLE_PERCENT`
(default **5**, commit `2556f8f`): `copy-raw` keeps only that share of `raw_fsa_establishments` and
`raw_ofsted_schools`, picked deterministically by `crc32(source_key)`.

## Why the workaround is a problem

1. **The DAGs run on 5% by default.** `staging_load` passes `STAGING_SAMPLE_PERCENT` from `.env`, 5 when
   it is not set, so unless a machine sets 100 every run stages 5% of the establishments and schools, and `warehouse_load` then builds the warehouse from that.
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
   - done (2026-11-30): `staging_load` passes `STAGING_SAMPLE_PERCENT` from `.env` (default 5), so each
     machine sets its own value and the production machine uses 100;
   - a run staged below 100% is not written to `stg_load_log` as a full run (or the percent is recorded
     there), so it can be staged again at 100% and the warehouse can tell.

## Measurement (2026-11-30)

`docker stats` on a team member's machine (Docker Desktop, 7.62 GiB for Docker), right after
`docker compose up -d`, **idle** (no task container running, so not the moment it ran out of memory):

| Group | Containers | Memory |
| --- | --- | --- |
| Airflow | worker 767 MiB, dag-processor 342 MiB, triggerer 334 MiB, apiserver 322 MiB, scheduler 296 MiB | about 2.0 GB |
| Airflow metadata DB / broker | postgres 76 MiB, redis 4 MiB | about 0.08 GB |
| Project databases | **project-mongo 1.09 GiB**, project-db 338 MiB, project-redis 4 MiB | about 1.4 GB |
| **Total** | | **about 3.5 GB (46%)** |

Reading: MongoDB already holds 1.09 GiB while idle, and its default cache limit on that machine is about
3.3 GB, so reading a full FSA run (`copy_raw_fsa`, about 500 MB / 500,000 documents) can add some 2 GB more,
which with Airflow and the staging containers reaches the 7 GB seen. Not confirmed by a measurement at the
peak.

## Decision (2026-11-30)

`docker-compose.yaml`, service `project-mongo`: `command: ["--wiredTigerCacheSizeGB", "1"]`. Checked: Mongo
starts healthy, `db.serverStatus().wiredTiger.cache["maximum bytes configured"]` is 1.00 GB, the data is
unchanged. It changes memory only, not results.

To confirm, on the machine with more memory:

1. Put `STAGING_SAMPLE_PERCENT=100` in `.env` (the `staging_load` DAG passes it to `staging_loader` since
   2026-11-30), run `docker compose up -d` (recreates `project-mongo` with the cap and the Airflow containers
   with the new value) and run a full FSA run through `staging_load`.
2. During the run, record memory every 30 s (PowerShell):
   `while ($true) { Get-Date -Format "HH:mm:ss" >> stats.txt; docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" >> stats.txt; Start-Sleep 30 }`
3. Afterwards, the Mongo cache in use:
   `docker compose exec project-mongo mongosh -u project -p devpassword --authenticationDatabase admin --quiet --eval 'const c = db.serverStatus().wiredTiger.cache; print((c["bytes currently in the cache"]/2**30).toFixed(2), "of", (c["maximum bytes configured"]/2**30).toFixed(2), "GB")'`

If the run fits, set `STAGING_SAMPLE_PERCENT` back to 100 (and fix point 2 of "Why the workaround is a
problem" for the runs already staged at 5%). If not, `stats.txt` shows which container grows next.
