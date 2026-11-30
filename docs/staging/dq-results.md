# Data-quality results

Where the numbers come from: `staging.v_dq_report` (per run and step), `staging.stg_load_log.row_counts`
(reconciliation), `staging.stg_dq_result` (every check), `staging.stg_quarantine` (rows left out, with the
source record).

```sql
SELECT source, stage, checks, run_checks_failed, failed_checks, rows_quarantined, quarantine_reasons, finalized
FROM staging.v_dq_report WHERE run_id = '<run>' ORDER BY source, checked_at;
```

The figures below come from **full runs copied at 100 %**, staged in Airflow on 2026-11-30: FSA
`20261130T084127` (298 English authorities), Ofsted `20261130T085135` (release as at 31 October 2026), and the
postcode runs `20261128T085957` (47,448 postcodes) and `20261130T090358` (202). A third postcode run,
`20261130T093406`, found everything in the cache. The check `published_date_missing` was added to `schools`
after these runs.

## Steps

| Source | Step | Checks | Run-level failures | Quarantined |
| --- | --- | --- | --- | --- |
| FSA | reference | 11 | 0 | 0 |
| FSA | establishments | 24 | 0 | 16 (invalid coordinates) |
| FSA | fsa_measures | 10 | 0 | 0 |
| FSA | finalize_fsa | 15 | 0 | 0 |
| Ofsted | schools | 16 | 0 | 0 |
| Ofsted | ofsted_inspections | 20 | 0 | 0 |
| Ofsted | finalize_ofsted | 6 | 0 | 0 |
| postcodes | geo (first run) | 13 | 0 | 252 (postcode not found anywhere) |
| postcodes | geo (second and third runs) | 13 each | 0 | 0 |

## Reconciliation (source rows = loaded + quarantined + newer + excluded)

| Table | Source | Loaded | Quarantined | Excluded |
| --- | --- | --- | --- | --- |
| stg_local_authority | 363 | 363 | 0 | 0 |
| stg_business_type | 15 | 14 | 0 | 1 (`-1 "All"`, an API filter value) |
| stg_fsa_rating / stg_fsa_score_descriptor | 11 / 17 | 11 / 17 | 0 | 0 |
| stg_food_establishment, stg_fsa_inspection | 505,774 | 505,758 | 16 | 0 |
| stg_inspection_measure (FSA overall) | 505,774 | 505,758 | 16 | 0 |
| stg_school | 21,926 | 21,926 | 0 | 0 |
| stg_ofsted_inspection (by inspection number) | 24,354 | 24,354 | 0 | 0 |
| stg_postcode (the two runs) | 47,650 | 47,398 | 252 | 0 |

Unexplained rows: 0 for every run, so all were logged in `stg_load_log` and their `raw.*` rows deleted.
`stg_postcode` also holds the quarantined postcodes, with the status `not_found`: 47,650 rows.

## Coverage figures

- FSA paging: 505,823 records were received for 505,774 distinct establishments. The number of records
  matches the API's total for each authority, so about 49 establishments are missing (see "Limit" in
  [README.md](README.md#complete-and-partial-runs)).
- Schools with `la_code`: 21,923 / 21,926 (by postcode 21,885, by reverse geocoding 38, not found 3). Reverse
  geocoding distances: median 48 m, max 276 m. 37 schools are located in a district other than their Ofsted
  authority (boundary schools).
- Ofsted events: renewed framework 3,637, EIF 2019 13,042, ungraded 7,675 (39 numbers that are both an EIF
  and an ungraded inspection are counted once, as EIF). Implied grades (`OFSTED_UNGRADED_EST`) with a value:
  5,258 / 7,675.
- Measure rows without a score (`raw_score` NULL): 10,000 Ofsted (Not applicable 4,299, Not judged 3,284,
  unclear ungraded outcome 2,417); OEIF placeholders 0 / 9 dropped: 29.
- Food businesses: coordinates from the FSA 376,161, from postcodes.io 41,942, none 87,655. Partial postcode
  83,958, no postcode 6,933 (source records, before quarantine). Without sub-scores 67,275: 62,042 without a 0-5 rating
  (AwaitingInspection 40,210, Exempt 21,771, AwaitingPublication 61) and 5,233 rated.
- Placeholder `rating_date` 1900-01-01: 62 (61 AwaitingPublication, one business rated 4).

## Failure handling (tested)

Each of these left the run unloaded, unlogged and its raw rows in place, with the failed check recorded:
fewer than 90 % of the previous complete run's rows, more than 5 % of rows quarantined (a date format change),
an earlier step not run, a district missing from the seed, an Ofsted release without a date, and a source
record not explained at reconciliation.
