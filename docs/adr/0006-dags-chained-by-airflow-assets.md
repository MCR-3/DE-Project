# The DAGs are chained by Airflow Assets, not by clock times

The pipeline is four DAGs: `fsa_landing` (weekly) and `ofsted_landing` (monthly) land the sources, `staging_load` stages them, `warehouse_load` builds the DuckDB warehouse with dbt. They stay four DAGs and are chained by Airflow 3 Assets (names in `dags/dag_names.py`): a landing DAG updates its Asset only once its run is loaded into MongoDB (`project_landing_fsa` from the `fsa_landed` task, skipped for a sample run; `project_landing_ofsted` from `load_into_mongo`); `staging_load` is scheduled on either of them and updates `project_staging` (task `staging_done`) only when every `finalize_*` step succeeded; `warehouse_load` is scheduled on `project_staging`. Only the landing DAGs keep a clock. Before this, `staging_load` ran at fixed times (Mondays 08:00, the 14th 09:00 UTC) chosen to fall after the landing DAGs, and staged whatever MongoDB held then, even a run still loading.

## Considered Options

- **Keep clock times for every DAG**: simple, but a late or failed landing run is staged anyway (or missed until the next week), and the warehouse is built from a staging run that may have failed. Rejected.
- **One DAG with every task**: FSA is weekly and Ofsted monthly, so most runs would need branches to skip a source, one failure blocks the other source, and the four parts can no longer be rerun or tested on their own. Rejected.
- **A master DAG calling the others with `TriggerDagRunOperator`**: keeps the DAGs but adds a fifth one and couples them by DAG id; Assets give the same order and show the lineage in the UI. Rejected.

## Consequences

- The two landing DAGs still do not wait for each other (ADR 0001): either Asset starts `staging_load`, whose steps for the other source find nothing pending and return at once.
- Sample landing runs no longer start anything; staging and the warehouse are run by hand for them (`fsa_run` / `ofsted_run`, `include_sample`).
- All four DAGs must be un-paused for the chain to run on its own. An Asset event does not start a paused DAG, not even once it is un-paused: trigger it by hand.
- An Asset is only updated by a successful load, but `staging_load` takes every pending run, whichever source started it. Runs that are not loaded in full are left out by their missing marker (ADR 0007).
