# Staging and memory: `STAGING_SAMPLE_PERCENT`

Staging a full FSA run needs memory. `STAGING_SAMPLE_PERCENT` (in `.env`) is the share of the FSA establishments
and Ofsted schools that `copy-raw` copies, picked deterministically by `crc32(source_key)`. **Results built at
less than 100% are not final results.**

## How the share is chosen

`staging_loader` reads the **total** memory of Docker (`MemTotal` in `/proc/meminfo`; on Docker Desktop, the
memory of its virtual machine) and compares it with **3.5 GiB**:

| `STAGING_SAMPLE_PERCENT` | At least 3.5 GiB | Less than 3.5 GiB |
| --- | --- | --- |
| empty (default) | 100 | 5 |
| `100` | 100 | **error**: `init` and `copy-raw` exit 2, so `staging_load` stops at its first task |
| another value, e.g. `5` | that value | that value |

Any value outside 0-100 (0 excluded) is refused. `.env` is never changed. After editing it, run
`docker compose up -d` so that the Airflow containers read the new value.

- **Total memory, not free memory**: free memory changes from one task to the next, and the running stack uses
  most of it. On the machine of the test below, only 1.9 GiB of 3.83 GiB was free with no DAG running, so a
  limit on free memory would have refused a run that works.
- **What it does not check**: it checks that Docker has enough memory to start with, not that a run will
  succeed. It ignores swap, what other containers use, and any limit set on one container.
- On Windows with WSL 2, the memory of Docker is set by `memory=` in `%UserProfile%\.wslconfig` (then run
  `wsl --shutdown`). `memory=4GB` gives 3.83 GiB, enough for the check.

## What has been measured (2026-11-30)

A full FSA run (505,774 establishments) and a full Ofsted run were staged at 100% in Airflow, then
`warehouse_load` built the warehouse, on Docker with **3.83 GiB of memory and 4 GiB of swap**:

- No container was killed (`oom_kill` was 0 in the virtual machine).
- **The swap was used**: about 2 GiB with no DAG running. The same run **without swap has not been tested**.
- The highest total seen in `docker stats` was about 2.5 GiB (`project-db` about 1.2 GiB). It was sampled only
  from just before the restart of `fsa_measures` to the end of `warehouse_load`, and `docker stats` does not
  count swap. The earlier steps, including `copy-raw`, were not measured.
- `fsa_measures` took 63 s, after a fix: its index could not be used in its own transaction, and it would have
  taken an estimated 19 hours (see the comment in `51_fsa_measures.sql`).

Before this, running the whole pipeline on a team member's machine (7.62 GiB for Docker) used more than 7 GB of
memory and containers were killed. The likely cause, **not confirmed by a measurement at the peak**, is
MongoDB: its WiredTiger cache defaults to 50% of (RAM - 1 GB), about 3.3 GB on that machine, and reading a full
FSA run (about 500 MB) can fill it. `docker-compose.yaml` now caps it at 1 GB (`--wiredTigerCacheSizeGB 1`),
which changes memory use only, not results. The full run has not been tried again on that machine.

## What to know before using the results

1. **A partial run is logged as not complete.** `staging.stg_load_log` has `landed_rows`, `copied_rows` and
   `complete`, counted from the data and not taken from the percent. See
   ["Complete and partial runs"](README.md#complete-and-partial-runs).
2. **The real warehouse needs complete runs.** On partial data, `warehouse_load` fails instead of building
   `warehouse.duckdb`. To test with partial data, run it by hand with `include_sample` (it writes
   `warehouse_test.duckdb`).
3. **A partial run cannot follow a complete one.** Below 100%, `copy-raw` fails once its source has a complete
   run, because the partial run would take over some of its rows. This includes the automatic 5%, if Docker is
   given less memory after a complete run.
4. **Incomplete runs can be staged again.** At 100%, `copy-raw` takes every incomplete full run loaded in
   MongoDB, all copied to `raw.*` first, without manual database edits. To stage one run only, give its id in
   `fsa_run` (and one in `ofsted_run`). If older FSA runs stay incomplete, choose the newest one: otherwise the
   warehouse stays blocked.
5. **Runs logged before this tracking existed**: `init` fills in their counts if MongoDB still has them.
   Otherwise they stay "unknown" (not complete) and cannot be staged again. If one is newer than the latest
   complete run, the warehouse stays blocked until a newer complete run is staged.

## If a run uses too much memory

Record the memory every 30 s during the run (PowerShell; swap is not included):

```powershell
while ($true) { Get-Date -Format "HH:mm:ss" >> stats.txt; docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" >> stats.txt; Start-Sleep 30 }
```

Check the swap and the processes killed for lack of memory (since Docker started):

```bash
docker run --rm python:3.12-slim grep -hE "^(MemTotal|MemAvailable|SwapTotal|SwapFree|oom_kill)" /proc/meminfo /proc/vmstat
```

`stats.txt` shows which container grows:

- **MongoDB**: check the cache in use (it is capped at 1 GB):

  ```bash
  docker compose exec project-mongo mongosh -u project -p devpassword --authenticationDatabase admin --quiet --eval 'const c = db.serverStatus().wiredTiger.cache; print((c["bytes currently in the cache"]/2**30).toFixed(2), "of", (c["maximum bytes configured"]/2**30).toFixed(2), "GB")'
  ```

- **Airflow**: lower `AIRFLOW__CELERY__WORKER_CONCURRENCY` (16 by default), for example to 4.
- **Postgres or `staging_loader`**: find the step in the task logs and tune its SQL. Never `UPDATE` a temporary
  table before creating an index on it in the same transaction.
- Give Docker more memory, or set `STAGING_SAMPLE_PERCENT=5` for a test.
