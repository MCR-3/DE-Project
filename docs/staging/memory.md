# Staging memory limit: `STAGING_SAMPLE_PERCENT`

**Status (2026-11-30): the memory limit is not resolved.** By default, staging copies only 5% of the FSA
establishments and Ofsted schools. MongoDB's cache is now capped, but a full FSA run at 100% has not been
confirmed to fit yet. Partial runs are now tracked, so they can no longer pass for complete ones: see
["Complete and partial runs"](README.md#complete-and-partial-runs).
**Results built at less than 100% are not final results.**

## Why

Running the whole pipeline on a team member's machine (7.62 GiB for Docker) used more than 7 GB of memory and
containers were killed. As a workaround, `copy-raw` keeps only `STAGING_SAMPLE_PERCENT` % of
`raw_fsa_establishments` and `raw_ofsted_schools`, picked deterministically by `crc32(source_key)`. The
`staging_load` DAG reads the value from `.env` (5 when it is not set).

## What to know before using the results

1. **A partial run is logged as not complete.** `staging.stg_load_log` has `landed_rows`, `copied_rows` and
   `complete`, counted from the data and not taken from the percent.
2. **The real warehouse needs complete runs.** On partial data, `warehouse_load` fails instead of building
   `warehouse.duckdb`. To test with partial data, run it by hand with `include_sample` (it writes
   `warehouse_test.duckdb`).
3. **A partial run cannot follow a complete one.** Below 100%, `copy-raw` fails once its source has a complete
   run, because the partial run would take over some of its rows.
4. **Incomplete runs can be staged again.** At 100%, `copy-raw` takes every incomplete full run still in
   MongoDB, without manual database edits.
5. **Runs logged before this tracking existed**: `init` fills in their counts if MongoDB still has them.
   Otherwise they stay "unknown" (not complete) and cannot be staged again. If one is newer than the latest
   complete run, the warehouse stays blocked until a newer complete run is staged.

## Where the memory goes

Measured with `docker stats`, the stack **idle** (no task container running): about 3.5 GB in total.

| Group | Memory |
| --- | --- |
| Airflow (worker 767 MiB, dag-processor, triggerer, apiserver, scheduler) | about 2.0 GB |
| Airflow metadata DB and Celery broker | about 0.08 GB |
| `project-mongo` 1.09 GiB, `project-db` 338 MiB, `project-redis` 4 MiB | about 1.4 GB |

The likely cause, **not confirmed by a measurement at the peak**, is MongoDB: its WiredTiger cache defaults to
50% of (RAM - 1 GB), about 3.3 GB on that machine, and reading a full FSA run (about 500 MB) can fill it.
Staging itself is unlikely to be the cause: Python streams batches of 1,000 documents, and Postgres spills
large sorts and temporary tables to disk.

## Mitigation applied

`docker-compose.yaml` caps the cache of `project-mongo` at 1 GB (`--wiredTigerCacheSizeGB 1`). It changes
memory use only, not results.

## To confirm it

1. Set `STAGING_SAMPLE_PERCENT=100` in `.env`, run `docker compose up -d` (it recreates the containers with
   the new value) and stage a full FSA run with `staging_load`. This also restages every incomplete run
   still in MongoDB, all copied to `raw.*` first. To measure one run only, give its id in `fsa_run` (and one
   in `ofsted_run`, or the incomplete Ofsted runs are restaged too). If older FSA runs stay incomplete,
   choose the newest one: otherwise the warehouse stays blocked.
2. During the run, record the memory every 30 s (PowerShell):

   ```powershell
   while ($true) { Get-Date -Format "HH:mm:ss" >> stats.txt; docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" >> stats.txt; Start-Sleep 30 }
   ```

3. Afterwards, look at the MongoDB cache in use:

   ```bash
   docker compose exec project-mongo mongosh -u project -p devpassword --authenticationDatabase admin --quiet --eval 'const c = db.serverStatus().wiredTiger.cache; print((c["bytes currently in the cache"]/2**30).toFixed(2), "of", (c["maximum bytes configured"]/2**30).toFixed(2), "GB")'
   ```

If the run fits, the team can agree to change the default back to 100. The next `staging_load` with empty
params then restages the runs staged at 5%, if MongoDB still has them.
If not, `stats.txt` shows which container grows:

- **Airflow**: lower `AIRFLOW__CELERY__WORKER_CONCURRENCY` (16 by default), for example to 4.
- **Postgres or `staging_loader`**: find the step in the task logs and tune its SQL, for example with
  `ANALYZE` on the temporary tables or by processing the FSA data one authority at a time.
- Optionally, set a `mem_limit` per service, so that one container is killed instead of the whole machine.
