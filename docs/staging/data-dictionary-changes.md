# Corrections to the data dictionary (Deliverable 1, section 6)

Section 6 of the report was written before staging existed and said it would change. This is what the
implementation does instead. The reference is `docker_scripts/staging_loader/sql/01_tables.sql`. The last two
sections list the same kind of corrections for section 5 (Data Model) and section 7 (Demo Queries), checked
against the dbt warehouse (`docker_scripts/warehouse_dbt`, see `docs/warehouse/README.md`) on 2026-11-30.

## General

- PostgreSQL 18 (not 15+), two schemas: `raw` (a temporary JSONB copy of the MongoDB documents) and `staging`
  (the `stg_*` tables).
- Ofsted dates are **`dd/mm/yyyy`** (e.g. `09/03/2023`), not `9/3/23`. The file has **76** columns, not about
  80, and the 2019-framework columns are named `OEIF`.
- Placeholders: grade `0` is more common than `9` (OEIF early years / sixth form); both are treated as missing.
  The Ofsted category of concern uses `NULL` for "no such inspection" and `''` for "inspected, no concern".
- FSA sub-scores: Hygiene 0-25, Structural 0-25, Confidence in management 0-30, in steps of 5 (not "0-30" for
  all), checked against the FSA score descriptors.
- postcodes.io is used for the **schools and for food businesses that have a full postcode but no
  coordinates**, not for the schools only.
- Schools are matched to local authorities **by postcode -> ONS district code -> FSA authority**, not by the
  Ofsted local authority name (about 42 % of schools did not match by name: Ofsted uses counties, the FSA
  districts). Terminated postcodes use the district of the nearest live postcode within 2 km, accepted only if
  it belongs to the school's Ofsted authority. See ADR 0003.
- FSA English authorities include two port health authorities (Hull and Goole Port, River Tees) with no
  district and no school.

## Tables

- `stg_local_authority`: `la_code` INTEGER -> **VARCHAR(10)**; `ofsted_la_name` **removed** (replaced by the
  district matching); `fsa_authority_id` added; `website` is the FSA `Url`; `region` uses Ofsted names.
- `stg_school`: `la_code` VARCHAR; `source_file` -> `published_date` (the release's "as at" date) + `run_id`;
  added `admin_district_code/name`, `admin_county_code/name`, `match_method`, `reverse_distance_m`,
  `last_seen_run_id`, `last_seen_date`, `last_seen_published_date`.
- `stg_food_establishment`: `la_code` VARCHAR; `last_extract_date` -> `last_seen_date` + `last_seen_run_id` +
  `published_date`; added `postcode_is_partial`, `coord_source`.
- `stg_ofsted_inspection`: `source_file` -> `published_date` + `run_id`; added `laestab_at_inspection`,
  `school_name_at_inspection`, `school_type_at_inspection`; an inspection number that is both the OEIF graded
  and the ungraded inspection is one `EIF_2019` event.
- `stg_fsa_inspection`: `extract_date` -> `first_fetch_date` / `last_fetch_date` + `published_date` +
  `last_seen_run_id` (the current rating is the row seen last); unique `(fhrs_id, rating_date)` with NULLS NOT
  DISTINCT (one not-inspected row per business); `rating_value` also has `AwaitingPublication`.
- `stg_inspection_measure`: `level_text` VARCHAR(30) -> 60 (ungraded outcome sentences); measures listed in
  `stg_measure`, plus `OFSTED_UNGRADED_EST`; `Not applicable` / `Not judged` give a row with `raw_score` NULL;
  OEIF 0 / 9 give no row.
- New tables: `stg_fsa_rating`, `stg_fsa_score_descriptor`, `stg_ofsted_level`, `stg_measure`,
  `stg_region_map`, `stg_district_la_map`, `stg_postcode`, `stg_load_log`, `stg_dq_result`, `stg_quarantine`;
  view `v_dq_report`.

## DQ1 (data-quality task)

- Footnote: **quarantine is a PostgreSQL table, not a MongoDB collection** (`staging.stg_quarantine`: the
  source record, the reasons, the step and the time), so that it is written in the same transaction as the
  load.
- Checks are recorded in `staging.stg_dq_result` with a severity: `run` (fails the whole run: empty source,
  fewer than 90 % of the previous complete run's rows, more than 5 % quarantined), `row` (rows quarantined per
  reason), `info`. A run is only finalized when every source record is explained (loaded, quarantined,
  superseded by a newer run or excluded on purpose). See ADR 0004.
- The demo query `v_venue_latest` must pick the rating seen last (`last_seen_run_id`), not the latest date.

## Data model (section 5)

What the report says still holds unless listed here: the fact grain (one row per institution, inspection
and measure), `Raw_Score` / `Normalised_Score`, the five dimensions and their SCD types, the composite score
(average of the `In_Composite` measures) and the `OFSTED_UNGRADED`, `Not judged` and `Not applicable` levels.

- `Fact_Inspection_Measure.Inspection_ID`: `'FSA:'` + the staging inspection id (`stg_fsa_inspection`) for
  venues and `'OFSTED:'` + the inspection number for schools, instead of FHRSID + RatingDate / URN +
  inspection number. Same grain, different form.
- The fact table has two more columns, `Last_Seen_Run_ID` and `Last_Fetch_Date`, used to pick a venue's
  current rating (the rating seen last, see DQ1 above).
- The fact table is **rebuilt** from the accumulated staging tables at every warehouse run instead of being
  appended to. History is kept by staging (inspection events accumulate) and by the institution snapshot, so
  the result is the same.
- A business awaiting inspection gets `Date_ID` = its **first fetch date** (the date a run first received
  it), not the extract date: the API's extract date is not kept by landing (fetch date and published date
  replace it).
- `Dim_Institution` has two more columns, `Postcode_Sector` and `Local_Authority`. `Is_Current` is true for
  the current version **of an active institution only** (`Status = 'Active'`, i.e. seen in the latest full
  run): schools that closed and businesses that stopped trading have no current row, so they drop out of the
  "current state" views and queries.
- `Dim_Institution.Valid_From` / `Valid_To` are the dates of the warehouse snapshots that saw the change, not
  the date of the change at the source; history before the first snapshot cannot be rebuilt.
- `Dim_Measure.Source` is upper case, `'FSA'` / `'OFSTED'` (the report's queries use `'Ofsted'`), and the
  table has one more column, `Scale` (the `Dim_Level` scale its values use).
- `Dim_Level.Level_Text` is the value as published: `'1'` to `'4'` on the 2019 scale (the label, e.g.
  "Outstanding", is not in the table), and `'AwaitingInspection'` (no space) for FSA.
- `Dim_Date.Is_Holiday` is not populated (`NULL`).
- `Dim_Geography` covers English local authorities only, and only the postcode sectors where an institution
  exists.

## Demo queries (section 7)

- `v_school_inspection` has no `Geo_ID` column: `v_school_latest` takes the authority and region from the
  school's current institution row (`Local_Authority` + postcode sector) instead of from the inspection's
  `Geo_ID`. The authority code column is named `la_code` in both latest views.
- `v_venue_latest` takes each venue's rating **seen last** (`Last_Seen_Run_ID`), not its latest date (see
  DQ1 above).
- `v_school_last_inspection` is not a separate view: it is part of the Q4 query (`mart_q4`).
- The five queries are dbt models, `gold.mart_q1` to `gold.mart_q5`. Q1 keeps every authority with a `rank`
  column (the top 5 is `rank <= 5`) instead of `LIMIT 5`.
- Q4's reference date is the latest FSA fetch date in the warehouse, not the fixed date `2026-11-18`. Its food
  inspection age uses only the venues rated 0-5 with a real date: exempt venues have no inspection date, and
  the FSA writes `1900-01-01` for the ones awaiting publication (and for one rated venue).
- **Q2, Q3 and Q5 have data-gap conditions** that the report's definitions do not have, so that a lack of
  data is not read as a result:
  - Q2: only authorities with at least one FSA venue; otherwise an authority without FSA data has "zero
    venues rated 4 or 5" and is reported as a food desert.
  - Q3: only failing venues with a full postcode; a venue with no or a partial postcode can never match a
    school's postcode and would lower the percentage.
  - Q5: only schools with coordinates (a school without them can never have a venue within 1 mile), of an
    authority with FSA venues (no FSA data means 0 venues, not a low density), and with a region (a school
    without one cannot be placed in a region).
