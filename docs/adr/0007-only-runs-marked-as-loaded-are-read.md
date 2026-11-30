# Only runs marked as loaded are read from MongoDB

`mongo_loader` inserts a run in batches, so MongoDB can hold part of one, while it is loading or after a failure. Staging used to list its runs from the documents themselves: it could stage such a part, log it as complete (everything **in MongoDB** had been copied) and never look at the rest. `mongo_loader` now writes one marker per run in the collection `loaded_runs` once every dataset is in, and removes it when it starts loading that run again. `staging_loader` and `postcode_scraper` only read runs that have a marker, even when a run is named explicitly.

## Considered Options

- **Rely on the Airflow Assets**: they are only updated by a successful load, but a run started by the other source (or by hand) still finds the unfinished one. Rejected.
- **Compare the documents with a count from the manifest**: the sources can repeat a key inside a run (the FSA pages do) and the loader keeps only one, so the expected number is not known in advance. Rejected.
- **Trust the runs already in MongoDB and only require a marker for new ones**: no reload needed, but an old unfinished run would still pass for a complete one. Rejected.

## Consequences

- Runs loaded before the marker existed are ignored until `mongo_loader` is run again on their folder. It skips the documents that are already there and writes the marker. A run whose folder has no `manifest.json` cannot be loaded again.
- Deleting a marker makes staging ignore a run without deleting its documents, for example an Ofsted release without a date (`docs/staging/README.md`).
- Nothing else may write to `loaded_runs`.
