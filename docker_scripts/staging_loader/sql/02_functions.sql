-- Shared cleaning rules. They return NULL instead of failing on a value they cannot read,
-- so the DQ checks can count "raw value present but parsed NULL" and quarantine those records.

-- '' / whitespace -> NULL (FSA empty strings)
CREATE OR REPLACE FUNCTION staging.blank_to_null(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT NULLIF(btrim(v), '')
$$;

-- Ofsted placeholders -> NULL: 'NULL', 'Not set', ''.
-- Not for the category of concern columns, where '' means "inspected, no concern" (handle them in place).
-- 'Not applicable', 'Does not apply', 'Not recorded', 'Not judged' are real values and are kept.
CREATE OR REPLACE FUNCTION staging.ofsted_null(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN btrim(v) IN ('', 'NULL', 'Not set') THEN NULL ELSE btrim(v) END
$$;

-- Integer from text; NULL if it is not a whole number
CREATE OR REPLACE FUNCTION staging.to_int(v TEXT) RETURNS INTEGER
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN v ~ '^\s*-?\d{1,9}\s*$' THEN btrim(v)::INTEGER END
$$;

-- Ofsted date dd/mm/yyyy -> DATE
CREATE OR REPLACE FUNCTION staging.parse_ofsted_date(v TEXT) RETURNS DATE
LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN btrim(v) ~ '^\d{1,2}/\d{1,2}/\d{4}$' THEN to_date(btrim(v), 'DD/MM/YYYY') END
$$;

-- FSA date YYYY-MM-DDTHH:MM:SS -> DATE; 1901 (not inspected yet) -> NULL
CREATE OR REPLACE FUNCTION staging.parse_fsa_date(v TEXT) RETURNS DATE
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN v ~ '^\d{4}-\d{2}-\d{2}' AND left(v, 4) <> '1901' THEN left(v, 10)::DATE END
$$;

-- Postcode: upper case, one space before the inward code (e.g. 'sp70pf' -> 'SP7 0PF').
-- A partial postcode (outward code only, e.g. 'BA1') or an unreadable value is returned upper case, unspaced.
CREATE OR REPLACE FUNCTION staging.normalise_postcode(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    WITH s AS (SELECT NULLIF(upper(regexp_replace(v, '\s', '', 'g')), '') AS p)
    SELECT CASE WHEN p ~ '^[A-Z]{1,2}[0-9][A-Z0-9]?[0-9][A-Z]{2}$'
                THEN left(p, length(p) - 3) || ' ' || right(p, 3)
                ELSE p END
    FROM s
$$;

-- TRUE if the value is a full postcode (outward + inward code)
CREATE OR REPLACE FUNCTION staging.is_full_postcode(v TEXT) RETURNS BOOLEAN
LANGUAGE sql IMMUTABLE AS $$
    SELECT coalesce(staging.normalise_postcode(v) ~ '^[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}$', FALSE)
$$;

-- Name key to compare local authority names written differently by Ofsted and postcodes.io:
-- 'Kingston upon Hull, City of' = 'Kingston upon Hull', 'County Durham' = 'Durham',
-- 'Bournemouth, Christchurch & Poole' = '... and Poole', 'St. Helens' = 'St Helens'
CREATE OR REPLACE FUNCTION staging.name_key(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT NULLIF(btrim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
               lower(v), '&', ' and ', 'g'),
               ',\s*(city|county) of\s*$|^county\s+', '', 'g'),
               '[.,''-]', ' ', 'g'),
               '\s+', ' ', 'g')), '')
$$;

-- Postcode sector: outward code + first digit of the inward code ('SP7 0PF' -> 'SP7 0'); NULL unless full
CREATE OR REPLACE FUNCTION staging.postcode_sector(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN staging.is_full_postcode(v)
                THEN left(staging.normalise_postcode(v), length(staging.normalise_postcode(v)) - 2) END
$$;

-- TRUE if the step ran for the run and none of its run-level checks failed (stg_dq_result)
CREATE OR REPLACE FUNCTION staging.stage_passed(p_run_id TEXT, p_stage TEXT) RETURNS BOOLEAN
LANGUAGE sql STABLE AS $$
    SELECT EXISTS (SELECT 1 FROM staging.stg_dq_result WHERE run_id = p_run_id AND stage = p_stage)
       AND NOT EXISTS (SELECT 1 FROM staging.stg_dq_result
                       WHERE run_id = p_run_id AND stage = p_stage AND severity = 'run' AND failed_count > 0)
$$;

-- Documents of the run being staged in MongoDB (main collection), set by main.py for every step
CREATE OR REPLACE FUNCTION staging.landed_rows() RETURNS BIGINT
LANGUAGE sql STABLE AS $$
    SELECT current_setting('staging.landed_rows')::BIGINT
$$;

-- Source rows of the latest earlier full run that passed the step and was copied in full: the baseline of
-- the 90 % check. The run need not be finalized (several runs can be staged in one pass); a run staged
-- before info_landed_rows existed counts if stg_load_log knows it is complete.
CREATE OR REPLACE FUNCTION staging.previous_complete_rows(p_source TEXT, p_stage TEXT, p_run_id TEXT) RETURNS BIGINT
LANGUAGE sql STABLE AS $$
    SELECT d.observed_value
    FROM staging.stg_dq_result d
    WHERE d.stage = p_stage AND d.check_name = 'source_rows' AND d.sample = FALSE AND d.run_id < p_run_id
      AND staging.stage_passed(d.run_id, p_stage)
      AND (EXISTS (SELECT 1 FROM staging.stg_dq_result i
                   WHERE i.run_id = d.run_id AND i.stage = p_stage AND i.check_name = 'info_landed_rows'
                     AND i.failed_count = d.observed_value)
           OR EXISTS (SELECT 1 FROM staging.stg_load_log l
                      WHERE l.source = p_source AND l.run_id = d.run_id AND l.complete
                        AND l.copied_rows = d.observed_value))
    ORDER BY d.run_id DESC LIMIT 1
$$;

-- TRUE if p_run_id is a finalized full run newer than the run being staged: its values are kept where the
-- dates cannot tell (two runs of the same day or release, reference tables).
CREATE OR REPLACE FUNCTION staging.is_newer_full_run(p_source TEXT, p_run_id TEXT) RETURNS BOOLEAN
LANGUAGE sql STABLE AS $$
    SELECT p_run_id > current_setting('staging.run_id')
       AND EXISTS (SELECT 1 FROM staging.stg_load_log WHERE source = p_source AND run_id = p_run_id AND NOT sample)
$$;
