# Staging memory limit: `STAGING_SAMPLE_PERCENT`

**Status (2026-11-30): not resolved.** By default, staging copies only 5% of the FSA establishments and Ofsted
schools. MongoDB's cache is now capped, but a full FSA run at 100% has not been confirmed to fit yet.
**Results built at less than 100% are not final results.**

## Why

Running the whole pipeline on a team member's machine (7.62 GiB for Docker) used more than 7 GB of memory and
containers were killed. As a workaround, `copy-raw` keeps only `STAGING_SAMPLE_PERCENT` % of
`raw_fsa_establishments` and `raw_ofsted_schools`, picked deterministically by `crc32(source_key)`. The
`staging_load` DAG reads the value from `.env` (5 when it is not set).

## What to know before using the results

1. **A 5% run counts as finished.** `finalize_*` writes it to `staging.stg_load_log` as a full run
   (`sample: false`) and deletes its `raw.*` rows. Setting the percent to 100 later does **not** stage that
   run again: its `stg_load_log` rows and the partial staging rows would have to be removed by hand first.
2. **Nothing records the percent.** Neither `stg_load_log` nor the warehouse shows that a run was cut, so a
   5% run cannot be told from a complete one.

Still to do: do not log a run staged below 100% as a full run (or record the percent with it), so that it can
be staged again at 100% and the warehouse can tell the difference.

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
   the new value) and stage a full FSA run **that is not in `stg_load_log` yet** with `staging_load`.
2. During the run, record the memory every 30 s (PowerShell):

   ```powershell
   while ($true) { Get-Date -Format "HH:mm:ss" >> stats.txt; docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" >> stats.txt; Start-Sleep 30 }
   ```

3. Afterwards, look at the MongoDB cache in use:

   ```bash
   docker compose exec project-mongo mongosh -u project -p devpassword --authenticationDatabase admin --quiet --eval 'const c = db.serverStatus().wiredTiger.cache; print((c["bytes currently in the cache"]/2**30).toFixed(2), "of", (c["maximum bytes configured"]/2**30).toFixed(2), "GB")'
   ```

If the run fits, change the default back to 100 and deal with the runs already staged at 5% (point 1 above).
If not, `stats.txt` shows which container grows:

- **Airflow**: lower `AIRFLOW__CELERY__WORKER_CONCURRENCY` (16 by default), for example to 4.
- **Postgres or `staging_loader`**: find the step in the task logs and tune its SQL, for example with
  `ANALYZE` on the temporary tables or by processing the FSA data one authority at a time.
- Optionally, set a `mem_limit` per service, so that one container is killed instead of the whole machine.
