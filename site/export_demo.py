"""Exports what the demo pages show from the warehouse to site/demo-data.js.

Reads data/warehouse/warehouse.duckdb (read-only) and, for the followed school, the landed Ofsted file.
Each question is replayed step by step. The export stops (exit 1) and writes nothing when:
  * a SQL excerpt shown on the page is no longer in the dbt model it is quoted from;
  * the rows of a step are not all explained (kept + left out = read);
  * the last step does not give the same result as the official mart (gold.mart_q1 .. mart_q5).

Usage: python export_demo.py [--root <repository root>]
"""
import argparse
import csv
import datetime
import json
import re
import sys
from pathlib import Path

import duckdb

SCHOOL = "144402"  # the school followed through the layers on the page
MODELS = "docker_scripts/warehouse_dbt/models/"
FULL_POSTCODE = "[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}"


class ExportError(Exception):
    pass


def check(condition, message):
    if not condition:
        raise ExportError(message)


def squash(text):
    return " ".join(text.split())


class Exporter:
    def __init__(self, root):
        self.root = root
        self.con = duckdb.connect(str(root / "data/warehouse/warehouse.duckdb"), read_only=True)
        self.models = {}

    # --- helpers -----------------------------------------------------------------------------------
    def rows(self, sql):
        return self.con.execute(sql).fetchall()

    def one(self, sql):
        return self.rows(sql)[0][0]

    def table(self, sql):
        cursor = self.con.execute(sql)
        cols = [d[0] for d in cursor.description]
        return {"cols": cols, "rows": [[clean(v) for v in row] for row in cursor.fetchall()]}

    def excerpt(self, model, sql):
        """Checks that `sql` (parts separated by a line `...`) is really in the dbt model."""
        if model not in self.models:
            text = (self.root / MODELS / model).read_text(encoding="utf-8")
            text = re.sub(r"\{\{\s*ref\('(\w+)'\)\s*\}\}", r"gold.\1", text)
            text = re.sub(r"--[^\n]*", "", text)
            self.models[model] = squash(text)
        sql = sql.strip("\n")
        for part in re.split(r"^\s*\.\.\.\s*$", sql, flags=re.M):
            check(squash(part) in self.models[model], f"{model} no longer contains:\n{part}")
        return sql

    def step(self, title, lane, text, model, sql, read, kept, unit, dropped=(), kept_unit=None,
             grouped=None, used=None, sample=None, tables=()):
        """`dropped` explains every row left out. A step that groups rows also gives `grouped` (a sentence) and
        `used`, the number of rows that went into the groups."""
        dropped = [{"why": why, "n": n} for why, n in dropped if n]
        used = kept if grouped is None else used
        left_out = sum(d["n"] for d in dropped)
        check(read == used + left_out, f"{title}: {read} read, {used} used, {left_out} left out")
        return {
            "title": title, "lane": lane, "text": text, "model": MODELS + model,
            "sql": self.excerpt(model, sql), "read": read, "used": used, "kept": kept, "unit": unit,
            "keptUnit": kept_unit or unit, "dropped": dropped, "grouped": grouped,
            "sample": self.table(sample) if sample else None, "tables": list(tables),
        }

    # --- shared working tables ---------------------------------------------------------------------
    def prepare(self):
        run = self.con.execute
        run("CREATE TEMP TABLE s AS SELECT * FROM gold.v_school_latest")
        run("CREATE TEMP TABLE v AS SELECT * FROM gold.v_venue_latest")
        run("CREATE TEMP TABLE si AS SELECT * FROM gold.v_school_inspection")
        run("""CREATE TEMP TABLE school_name AS SELECT source_id AS urn, name FROM gold.dim_institution
               WHERE type = 'School' AND is_current""")
        run("""CREATE TEMP TABLE la AS SELECT DISTINCT local_authority_code AS code,
               local_authority_name AS name FROM gold.dim_geography""")
        self.schools = self.one("SELECT COUNT(*) FROM s")
        self.venues = self.one("SELECT COUNT(*) FROM v")

    def school_steps(self):
        """fact table -> latest graded inspection of each school (v_school_inspection, v_school_latest)."""
        total, not_composite, no_grade, graded = self.rows("""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE NOT m.in_composite),
                   COUNT(*) FILTER (WHERE m.in_composite AND f.normalised_score IS NULL),
                   COUNT(*) FILTER (WHERE m.in_composite AND f.normalised_score IS NOT NULL)
            FROM gold.fact_inspection_measure f
            JOIN gold.dim_institution i USING (institution_id)
            JOIN gold.dim_measure m USING (measure_id) WHERE i.type = 'School'""")[0]
        inspections = self.one("SELECT COUNT(*) FROM si")
        current = self.one("SELECT COUNT(*) FROM si JOIN school_name USING (urn)")
        return [
            self.step(
                "Score each school inspection", "school",
                "Every grade is stored on one 0-100 scale. The core judgements of an inspection are averaged "
                "into one score; its worst grade sets the band.",
                "marts/v_school_inspection.sql",
                "AVG(f.normalised_score) AS score,\n...\nWHERE i.type = 'School'\n"
                "    AND m.in_composite = TRUE\n    AND f.normalised_score IS NOT NULL",
                total, inspections, "grades", kept_unit="graded inspections",
                dropped=[("not a core judgement (overall, optional or implied grade)", not_composite),
                         ("core judgement without a grade", no_grade)],
                used=graded, grouped=f"{graded:,} core grades averaged into {inspections:,} inspections",
                tables=["fact_inspection_measure", "dim_institution", "dim_measure", "dim_date"],
                sample="""SELECT n.name AS school, si.inspection_date, ROUND(si.score, 1) AS score, si.band
                          FROM si JOIN school_name n USING (urn)
                          WHERE n.urn IN ('144402', '117193', '117098', '137922') ORDER BY 1, 2"""),
            self.step(
                "Keep each school's latest inspection", "school",
                "One row per school that is still open: its most recent graded inspection.",
                "marts/v_school_latest.sql",
                "QUALIFY ROW_NUMBER() OVER (\n    PARTITION BY s.urn\n"
                "    ORDER BY s.inspection_date DESC, s.inspection_id DESC\n) = 1",
                inspections, self.schools, "graded inspections", kept_unit="schools",
                dropped=[("older inspection of the same school", current - self.schools),
                         ("school no longer active", inspections - current)],
                tables=["v_school_inspection", "dim_institution", "dim_geography"],
                sample="""SELECT n.name AS school, s.local_authority_name AS local_authority, s.inspection_date,
                                 ROUND(s.score, 1) AS score, s.band
                          FROM s JOIN school_name n USING (urn)
                          WHERE n.urn IN ('144402', '117193', '117098', '137922') ORDER BY 1"""),
        ]

    def venue_step(self):
        """fact table -> current rating of each food venue (v_venue_latest)."""
        total, other, overall, active = self.rows("""
            SELECT COUNT(*), COUNT(*) FILTER (WHERE m.measure_code <> 'FHRS_OVERALL'),
                   COUNT(*) FILTER (WHERE m.measure_code = 'FHRS_OVERALL'),
                   COUNT(*) FILTER (WHERE m.measure_code = 'FHRS_OVERALL' AND c.source_id IS NOT NULL)
            FROM gold.fact_inspection_measure f
            JOIN gold.dim_institution h USING (institution_id)
            JOIN gold.dim_measure m USING (measure_id)
            LEFT JOIN (SELECT DISTINCT source_id FROM gold.dim_institution
                       WHERE type = 'Food venue' AND is_current) c ON c.source_id = h.source_id
            WHERE h.type = 'Food venue'""")[0]
        return self.step(
            "Take each food venue's current rating", "venue",
            "The overall hygiene rating seen by the most recent run, for venues still on the register.",
            "marts/v_venue_latest.sql",
            "WHERE i.type = 'Food venue'\n    AND m.measure_code = 'FHRS_OVERALL'\n\n"
            "QUALIFY ROW_NUMBER() OVER (\n    PARTITION BY i.source_id\n    ORDER BY\n"
            "        f.last_seen_run_id DESC NULLS LAST,\n        f.last_fetch_date DESC NULLS LAST,",
            total, self.venues, "measures", kept_unit="venues",
            dropped=[("hygiene, structure or management sub-score", other),
                     ("venue no longer on the register", overall - active),
                     ("earlier rating of the same venue", active - self.venues)],
            tables=["fact_inspection_measure", "dim_institution", "dim_measure", "dim_level", "dim_date"],
            sample="""SELECT fhrs_id AS fsa_id, local_authority_name AS local_authority, status AS rating
                      FROM v WHERE la_code = '162' ORDER BY hash(fhrs_id) LIMIT 5""")

    # --- the five questions ------------------------------------------------------------------------
    def q1(self):
        run = self.con.execute
        run("CREATE TEMP TABLE q1s AS SELECT la_code, AVG(score) AS school, COUNT(*) AS n FROM s GROUP BY 1")
        run("""CREATE TEMP TABLE q1v AS SELECT la_code, AVG(rating * 20.0) AS hygiene, COUNT(*) AS n
               FROM v WHERE rating IS NOT NULL GROUP BY 1""")
        rated = self.one("SELECT COUNT(*) FROM v WHERE rating IS NOT NULL")
        waiting = dict(self.rows("SELECT status, COUNT(*) FROM v WHERE rating IS NULL GROUP BY 1"))
        las = self.one("SELECT COUNT(*) FROM q1s WHERE la_code IS NOT NULL")
        no_la = self.one("SELECT COUNT(*) FROM s WHERE la_code IS NULL")
        lav = self.one("SELECT COUNT(*) FROM q1v")
        both = self.one("SELECT COUNT(*) FROM q1s JOIN q1v USING (la_code)")
        off = self.one("""SELECT COUNT(*) FROM gold.mart_q1 m
            FULL JOIN (SELECT la_code, (school + hygiene) / 2 AS c FROM q1s JOIN q1v USING (la_code)) x
              ON x.la_code = m.local_authority_code
            WHERE m.combined_score IS NULL OR x.c IS NULL OR ABS(m.combined_score - x.c) > 0.0501""")
        check(off == 0, f"Q1: {off} authorities differ from gold.mart_q1")
        top = self.one("SELECT COUNT(*) FROM gold.mart_q1 WHERE rank <= 5")
        steps = self.school_steps() + [
            self.step(
                "Average the schools of each authority", "school",
                "Schools are grouped by the local authority they stand in.",
                "marts/mart_q1.sql",
                "SELECT\n    la_code,\n    AVG(score) AS school_score\nFROM gold.v_school_latest\nGROUP BY la_code",
                self.schools, las, "schools", kept_unit="authorities",
                dropped=[("no local authority found (never joins below)", no_la)],
                used=self.schools - no_la, grouped=f"{self.schools - no_la:,} schools averaged into {las} authorities",
                tables=["v_school_latest"],
                sample="""SELECT la.name AS local_authority, n AS scored_schools, ROUND(school, 1) AS school_score
                          FROM q1s JOIN la ON la.code = la_code
                          WHERE la_code IN ('508', '162', '520', '524', '527') ORDER BY 1"""),
            self.venue_step(),
            self.step(
                "Average the ratings of each authority", "venue",
                "A rating of 5 becomes 100. Venues without a 0-5 rating cannot be averaged.",
                "marts/mart_q1.sql",
                "AVG(rating * 20.0) AS hygiene_score,\n...\nFROM gold.v_venue_latest\n"
                "WHERE rating IS NOT NULL\nGROUP BY la_code",
                self.venues, lav, "venues", kept_unit="authorities",
                dropped=[("awaiting inspection", waiting.get("AwaitingInspection", 0)),
                         ("exempt from rating", waiting.get("Exempt", 0)),
                         ("awaiting publication", waiting.get("AwaitingPublication", 0))],
                used=rated, grouped=f"{rated:,} rated venues averaged into {lav} authorities",
                tables=["v_venue_latest"],
                sample="""SELECT la.name AS local_authority, n AS rated_venues, ROUND(hygiene, 1) AS hygiene_score
                          FROM q1v JOIN la ON la.code = la_code
                          WHERE la_code IN ('508', '162', '520', '524', '527') ORDER BY 1"""),
            self.step(
                "Join the two scores", "both",
                "The combined score is the plain average of both. An authority needs both scores.",
                "marts/mart_q1.sql",
                "ROUND((s.school_score + v.hygiene_score) / 2, 1) AS combined_score,\n...\n"
                "FROM schools s\nJOIN venues v\n    ON s.la_code = v.la_code",
                lav, both, "authorities", dropped=[("no school in this authority (port health)", lav - both)],
                tables=["schools", "venues", "dim_geography"],
                sample="""SELECT local_authority_name AS local_authority, school_score, hygiene_score, combined_score
                          FROM gold.mart_q1 WHERE rank <= 5 ORDER BY local_authority_name"""),
            self.step(
                "Rank, then read the top five", "both",
                "Every authority keeps its rank in the mart. The question only needs the first five.",
                "marts/mart_q1.sql", "CAST(RANK() OVER (ORDER BY combined_score DESC) AS INTEGER) AS rank,",
                both, top, "authorities", dropped=[("ranked sixth or lower", both - top)], tables=["scores"]),
        ]
        return steps, {"rows": self.table("""
            SELECT m.rank, m.local_authority_name AS name, m.school_score, m.hygiene_score, m.combined_score,
                   q1s.n AS scored_schools
            FROM gold.mart_q1 m JOIN q1s ON q1s.la_code = m.local_authority_code
            WHERE m.rank <= 5 ORDER BY m.rank, 2""")}

    def q2(self):
        high = self.one("SELECT COUNT(*) FROM s WHERE score >= 75")
        with_venues = self.one("""SELECT COUNT(*) FROM s WHERE score >= 75
                                  AND la_code IN (SELECT la_code FROM v)""")
        good, good_las = self.rows("SELECT COUNT(*), COUNT(DISTINCT la_code) FROM v WHERE rating >= 4")[0]
        final = self.one("""SELECT COUNT(*) FROM s WHERE score >= 75 AND la_code IN (SELECT la_code FROM v)
                            AND la_code NOT IN (SELECT la_code FROM v WHERE rating >= 4 AND la_code IS NOT NULL)""")
        mart = self.one("SELECT COUNT(*) FROM gold.mart_q2")
        check((final == 0) == (mart == 0), f"Q2: {final} schools left, {mart} rows in gold.mart_q2")
        lowest = """SELECT la.name AS local_authority, COUNT(*) FILTER (WHERE v.rating >= 4) AS venues_rated_4_or_5
                    FROM v JOIN la ON la.code = v.la_code
                    WHERE v.la_code IN (SELECT la_code FROM s WHERE score >= 75)
                    GROUP BY 1 ORDER BY 2, 1 LIMIT 5"""
        steps = self.school_steps() + [
            self.step(
                "Keep the highly rated schools", "school",
                "Highly rated means a score of at least 75 out of 100, a working threshold chosen by the project.",
                "marts/mart_q2.sql", "WHERE s.score >= 75", self.schools, high, "schools",
                dropped=[("score below 75", self.schools - high)], tables=["v_school_latest"],
                sample="""SELECT n.name AS school, s.local_authority_name AS local_authority, ROUND(s.score, 1) AS score
                          FROM s JOIN school_name n USING (urn) WHERE s.score >= 75 AND s.la_code = '162'
                          ORDER BY 1 LIMIT 5"""),
            self.venue_step(),
            self.step(
                "Rule out missing data", "both",
                "An authority with no food data would look like a food desert. It must have at least one venue.",
                "marts/mart_q2.sql",
                "AND EXISTS (\n    SELECT 1\n    FROM gold.v_venue_latest v\n    WHERE v.la_code = s.la_code\n)",
                high, with_venues, "schools", dropped=[("authority without food data", high - with_venues)],
                tables=["v_school_latest", "v_venue_latest"]),
            self.step(
                "Look for authorities with no venue rated 4 or 5", "both",
                f"{good:,} venues are rated 4 or 5, spread over {good_las} authorities. No school is left.",
                "marts/mart_q2.sql",
                "AND NOT EXISTS (\n    SELECT 1\n    FROM gold.v_venue_latest v\n    WHERE v.la_code = s.la_code\n"
                "        AND v.rating >= 4\n)",
                with_venues, final, "schools",
                dropped=[("authority has a venue rated 4 or 5", with_venues - final)],
                tables=["v_school_latest", "v_venue_latest"], sample=lowest),
        ]
        return steps, {"deserts": mart, "rows": self.table(lowest)}

    def q3(self):
        failing = self.one("SELECT COUNT(*) FROM v WHERE rating <= 2")
        missing = self.one("SELECT COUNT(*) FROM v WHERE rating <= 2 AND postcode IS NULL")
        full = self.one(f"SELECT COUNT(*) FROM v WHERE rating <= 2 AND regexp_full_match(postcode, '{FULL_POSTCODE}')")
        unrated = self.one("SELECT COUNT(*) FROM v WHERE rating IS NULL")
        inadequate = self.one("SELECT COUNT(*) FROM s WHERE band = 'Inadequate'")
        same = self.one(f"""SELECT COUNT(*) FROM v WHERE rating <= 2 AND regexp_full_match(postcode, '{FULL_POSTCODE}')
                            AND postcode IN (SELECT postcode FROM s WHERE band = 'Inadequate' AND postcode IS NOT NULL)""")
        mart = self.rows("SELECT * FROM gold.mart_q3")[0]
        check((full, same) == mart[:2], f"Q3: {full}, {same} against {mart} in gold.mart_q3")
        steps = self.school_steps() + [
            self.step(
                "Keep the Inadequate schools", "school",
                "Inadequate means that at least one core judgement has the worst possible grade.",
                "marts/mart_q3.sql",
                "FROM gold.v_school_latest s\n    WHERE s.postcode = v.postcode\n        AND s.band = 'Inadequate'",
                self.schools, inadequate, "schools",
                dropped=[("not Inadequate", self.schools - inadequate)], tables=["v_school_latest"]),
            self.venue_step(),
            self.step(
                "Keep the failing venues", "venue", "Failing means a rating of 0, 1 or 2.",
                "marts/mart_q3.sql", "WHERE v.rating <= 2", self.venues, failing, "venues",
                dropped=[("rated 3, 4 or 5", self.venues - failing - unrated), ("no 0-5 rating", unrated)],
                tables=["v_venue_latest"],
                sample="""SELECT status AS rating, COUNT(*) AS venues FROM v WHERE rating <= 2
                          GROUP BY 1 ORDER BY 1"""),
            self.step(
                "Keep the full postcodes", "venue",
                "A venue without a complete postcode can never match a school. Counting it would lower the "
                "percentage for lack of data.",
                "marts/mart_q3.sql",
                "AND regexp_full_match(v.postcode, '[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}')",
                failing, full, "venues",
                dropped=[("partial postcode", failing - full - missing), ("no postcode", missing)],
                tables=["v_venue_latest"]),
            self.step(
                "Match on the exact postcode", "both",
                "A venue counts when an Inadequate school has the very same postcode.",
                "marts/mart_q3.sql", "COUNT(*) FILTER (WHERE near_inadequate_school) "
                "AS failing_venues_with_inadequate_school,",
                full, same, "venues", dropped=[("no Inadequate school at this postcode", full - same)],
                tables=["failing", "v_school_latest"],
                sample="""SELECT n.name AS inadequate_school, s.postcode, v.fhrs_id AS venue_fsa_id, v.status AS venue_rating
                          FROM v JOIN s ON s.postcode = v.postcode JOIN school_name n USING (urn)
                          WHERE v.rating <= 2 AND s.band = 'Inadequate' ORDER BY 1"""),
        ]
        return steps, {"failing": mart[0], "same": mart[1], "pct": mart[2], "inadequate": inadequate}

    def q4(self):
        run = self.con.execute
        ref = self.one("SELECT MAX(last_fetch_date) FROM gold.fact_inspection_measure")
        run(f"""CREATE TEMP TABLE q4s AS SELECT i.source_id AS urn, MAX(d.date) AS last_date
                FROM gold.fact_inspection_measure f JOIN gold.dim_institution i USING (institution_id)
                JOIN gold.dim_date d USING (date_id) WHERE i.type = 'School' GROUP BY 1""")
        run(f"""CREATE TEMP TABLE q4a AS SELECT c.local_authority AS la_code,
                AVG(date_diff('day', q.last_date, DATE '{ref}')) AS school_age, COUNT(*) AS n
                FROM q4s q JOIN gold.dim_institution c ON c.source_id = q.urn AND c.type = 'School' AND c.is_current
                GROUP BY 1""")
        run(f"""CREATE TEMP TABLE q4b AS SELECT la_code, AVG(date_diff('day', rating_date, DATE '{ref}')) AS food_age
                FROM v WHERE rating IS NOT NULL AND rating_date > DATE '1900-01-01' GROUP BY 1""")
        facts = self.one("""SELECT COUNT(*) FROM gold.fact_inspection_measure f
                            JOIN gold.dim_institution i USING (institution_id) WHERE i.type = 'School'""")
        inspected = self.one("SELECT COUNT(*) FROM q4s")
        placed, no_la = self.rows("SELECT SUM(n) FILTER (WHERE la_code IS NOT NULL), "
                                  "COALESCE(SUM(n) FILTER (WHERE la_code IS NULL), 0) FROM q4a")[0]
        las = self.one("SELECT COUNT(*) FROM q4a WHERE la_code IS NOT NULL")
        lav = self.one("SELECT COUNT(*) FROM q4b")
        unrated = self.one("SELECT COUNT(*) FROM v WHERE rating IS NULL")
        dated = self.one("SELECT COUNT(*) FROM v WHERE rating IS NOT NULL AND rating_date > DATE '1900-01-01'")
        off = self.one("""SELECT COUNT(*) FROM gold.mart_q4 m
            FULL JOIN (SELECT la_code, school_age, food_age FROM q4a JOIN q4b USING (la_code)) x
              ON x.la_code = m.local_authority_code
            WHERE m.local_authority_code IS NULL OR x.la_code IS NULL
              OR ABS(m.avg_school_inspection_age_days - x.school_age) > 0.501
              OR ABS(m.avg_food_inspection_age_days - x.food_age) > 0.501""")
        check(off == 0, f"Q4: {off} authorities differ from gold.mart_q4")
        both = self.one("SELECT COUNT(*) FROM gold.mart_q4")
        gaps = dict(self.rows("SELECT inspection_gap, COUNT(*) FROM gold.mart_q4 GROUP BY 1"))
        medians = self.rows("SELECT MEDIAN(school_age), MEDIAN(food_age) FROM q4a JOIN q4b USING (la_code)")[0]
        steps = [
            self.step(
                "Find each school's last inspection", "school",
                "Any type of inspection counts here, graded or not.",
                "marts/mart_q4.sql",
                "MAX(d.date) AS last_inspection_date\n...\nWHERE i.type = 'School'\nGROUP BY i.source_id",
                facts, inspected, "grades", kept_unit="schools",
                used=facts, grouped=f"{facts:,} grades reduced to the last date of {inspected:,} schools",
                tables=["fact_inspection_measure", "dim_institution", "dim_date"],
                sample="""SELECT n.name AS school, last_date AS last_inspection FROM q4s JOIN school_name n USING (urn)
                          WHERE urn IN ('144402', '117193', '117098', '137922') ORDER BY 1"""),
            self.step(
                "Average the age by authority", "school",
                f"Age is counted in days up to {ref:%d %B %Y}, the last day the food data was fetched.",
                "marts/mart_q4.sql",
                "AVG(date_diff('day', s.last_inspection_date, r.ref_date)) AS school_age\n...\n"
                "GROUP BY c.local_authority",
                inspected, las, "schools", kept_unit="authorities",
                dropped=[("no local authority found", int(no_la)),
                         ("school no longer active", int(inspected - placed - no_la))],
                used=int(placed), grouped=f"{int(placed):,} schools averaged into {las} authorities",
                tables=["school_last_inspection", "dim_institution", "reference_date"]),
            self.venue_step(),
            self.step(
                "Average the age of the ratings", "venue",
                "Venues still waiting have no inspection to date, and 1900-01-01 is how the FSA writes "
                "an unknown date.",
                "marts/mart_q4.sql",
                "AVG(date_diff('day', v.rating_date, r.ref_date)) AS food_age\n...\nWHERE v.rating IS NOT NULL\n"
                "    AND v.rating_date > DATE '1900-01-01'\nGROUP BY v.la_code",
                self.venues, lav, "venues", kept_unit="authorities",
                dropped=[("no 0-5 rating", unrated), ("placeholder date", self.venues - unrated - dated)],
                used=dated, grouped=f"{dated:,} rated venues averaged into {lav} authorities",
                tables=["v_venue_latest", "reference_date"]),
            self.step(
                "Join the two ages", "both", "Only authorities with both schools and rated venues can be compared.",
                "marts/mart_q4.sql", "FROM schools s\nJOIN venues v\n    ON s.la_code = v.la_code",
                lav, both, "authorities", dropped=[("no school in this authority (port health)", lav - both)],
                tables=["schools", "venues", "dim_geography"]),
            self.step(
                "Compare with the medians", "both",
                f"Half of the authorities are above {medians[0]:,.0f} days for schools, half above "
                f"{medians[1]:,.0f} days for food. The question asks for those above both.",
                "marts/mart_q4.sql",
                "WHEN school_age > med_school AND food_age > med_food THEN 'Both above median'",
                both, gaps["Both above median"], "authorities",
                dropped=[("only schools above the median", gaps["Schools only"]),
                         ("only food above the median", gaps["Food only"]),
                         ("neither above the median", gaps["Both at or below median"])], tables=["la"]),
        ]
        return steps, {
            "medians": [round(m) for m in medians], "both": gaps["Both above median"],
            "points": self.table("""SELECT local_authority_name AS name, avg_school_inspection_age_days AS school,
                avg_food_inspection_age_days AS food, inspection_gap = 'Both above median' AS both
                FROM gold.mart_q4"""),
            # same order as the mart
            "rows": self.table("""SELECT m.local_authority_name AS name, m.avg_school_inspection_age_days AS school,
                m.avg_food_inspection_age_days AS food FROM gold.mart_q4 m
                JOIN q4a ON q4a.la_code = m.local_authority_code JOIN q4b ON q4b.la_code = m.local_authority_code
                ORDER BY LEAST(q4a.school_age / (SELECT MEDIAN(school_age) FROM q4a JOIN q4b USING (la_code)),
                               q4b.food_age / (SELECT MEDIAN(food_age) FROM q4a JOIN q4b USING (la_code))) DESC, 1
                LIMIT 5"""),
        }

    def q5(self):
        run = self.con.execute
        ri = self.one("SELECT COUNT(*) FROM s WHERE band = 'Requires improvement'")
        run("""CREATE TEMP TABLE q5s AS SELECT * FROM s WHERE band = 'Requires improvement'
               AND latitude IS NOT NULL AND longitude IS NOT NULL AND region IS NOT NULL
               AND la_code IN (SELECT la_code FROM v)""")
        located = self.one("SELECT COUNT(*) FROM q5s")
        waiting = self.one("SELECT COUNT(*) FROM v WHERE status = 'AwaitingInspection'")
        run("""CREATE TEMP TABLE q5v AS SELECT fhrs_id, latitude, longitude FROM v
               WHERE status = 'AwaitingInspection' AND latitude IS NOT NULL AND longitude IS NOT NULL""")
        mapped = self.one("SELECT COUNT(*) FROM q5v")
        run("""CREATE TEMP TABLE q5p AS SELECT s.region, s.urn, v.fhrs_id FROM q5s s JOIN q5v v
               ON v.latitude BETWEEN s.latitude - 0.0146 AND s.latitude + 0.0146
               AND 2 * 3958.8 * ASIN(SQRT(POWER(SIN(RADIANS(v.latitude - s.latitude) / 2), 2)
                 + COS(RADIANS(s.latitude)) * COS(RADIANS(v.latitude))
                 * POWER(SIN(RADIANS(v.longitude - s.longitude) / 2), 2))) <= 1""")
        near = self.one("SELECT COUNT(DISTINCT fhrs_id) FROM q5p")
        off = self.one("""SELECT COUNT(*) FROM gold.mart_q5 m LEFT JOIN (
              SELECT region, COUNT(DISTINCT fhrs_id) AS n FROM q5p GROUP BY 1) x USING (region)
            LEFT JOIN (SELECT region, COUNT(*) AS n FROM q5s GROUP BY 1) y USING (region)
            WHERE m.awaiting_venues_nearby <> COALESCE(x.n, 0) OR m.schools <> y.n""")
        check(off == 0, f"Q5: {off} regions differ from gold.mart_q5")
        regions = self.one("SELECT COUNT(*) FROM gold.mart_q5")
        steps = self.school_steps() + [
            self.step(
                "Keep the Requires improvement schools", "school",
                "Their worst core judgement is one level above Inadequate.",
                "marts/mart_q5.sql", "WHERE s.band = 'Requires improvement'", self.schools, ri, "schools",
                dropped=[("another band", self.schools - ri)], tables=["v_school_latest"],
                sample="SELECT region, COUNT(*) AS schools FROM q5s GROUP BY 1 ORDER BY 2 DESC LIMIT 5"),
            self.step(
                "Check that each school can be placed", "school",
                "A school needs coordinates, a region and food data around it. postcodes.io supplied the "
                "coordinates, and every school passes.",
                "marts/mart_q5.sql",
                "AND s.latitude IS NOT NULL\nAND s.longitude IS NOT NULL\n...\nAND s.region IS NOT NULL",
                ri, located, "schools", dropped=[("cannot be placed", ri - located)], tables=["v_school_latest"]),
            self.venue_step(),
            self.step(
                "Keep the venues awaiting inspection", "venue", "Registered businesses that have no rating yet.",
                "marts/mart_q5.sql", "ON v.status = 'AwaitingInspection'", self.venues, waiting, "venues",
                dropped=[("already rated, exempt or awaiting publication", self.venues - waiting)],
                tables=["v_venue_latest"]),
            self.step(
                "Measure one mile around each school", "both",
                "The haversine formula gives the distance between two points on the globe. A venue near "
                "several schools is counted once per region.",
                "marts/mart_q5.sql",
                "AND 2 * 3958.8 * ASIN(SQRT(\n    POWER(SIN(RADIANS(v.latitude - s.latitude) / 2), 2)\n"
                "    + COS(RADIANS(s.latitude))\n    * COS(RADIANS(v.latitude))\n"
                "    * POWER(SIN(RADIANS(v.longitude - s.longitude) / 2), 2)\n)) <= 1",
                waiting, near, "venues",
                dropped=[("no coordinates", waiting - mapped),
                         ("more than a mile from these schools", mapped - near)],
                tables=["v_school_latest", "v_venue_latest"]),
            self.step(
                "Divide by the number of schools", "both",
                "The density is the number of waiting venues per school, region by region.",
                "marts/mart_q5.sql",
                "ROUND(COUNT(DISTINCT v.fhrs_id) / COUNT(DISTINCT s.urn), 2) AS awaiting_per_school",
                near, regions, "venues", kept_unit="regions",
                used=near, grouped=f"{near:,} venues and {located:,} schools summed up in {regions} regions",
                tables=["v_school_latest", "v_venue_latest"]),
        ]
        return steps, {"rows": self.table("""SELECT region AS name, schools, awaiting_venues_nearby AS venues,
            awaiting_per_school AS density FROM gold.mart_q5 ORDER BY density DESC""")}

    # --- the followed school -----------------------------------------------------------------------
    def followed_school(self):
        run_dir = max(p for p in (self.root / "data/landing/ofsted").iterdir() if (p / "manifest.json").is_file())
        manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        file = manifest["datasets"][0]["files"][0]
        with open(run_dir / file["path"], encoding=manifest["datasets"][0]["encoding"], newline="") as f:
            row = next(r for r in csv.DictReader(f) if r["URN"] == SCHOOL)
        with open(self.root / "docker_scripts/staging_loader/seeds/district_la_map.csv", encoding="utf-8") as f:
            seed = list(csv.DictReader(f))
        gold = self.table(f"""SELECT source_id, name, type, postcode, postcode_sector, local_authority,
            ROUND(latitude, 4) AS latitude, ROUND(longitude, 4) AS longitude, status, is_current
            FROM gold.dim_institution WHERE source_id = '{SCHOOL}' AND type = 'School' AND is_current""")
        gold = dict(zip(gold["cols"], gold["rows"][0]))
        district = [d for d in seed if d["la_code"] == gold["local_authority"]]
        check(len(district) == 1, "the followed school's authority must match exactly one district")
        grades = self.table(f"""SELECT m.measure_name AS measure, l.level_text AS level, f.raw_score AS raw,
            ROUND(f.normalised_score, 1) AS score, m.in_composite AS core
            FROM gold.fact_inspection_measure f JOIN gold.dim_institution i USING (institution_id)
            JOIN gold.dim_measure m USING (measure_id) JOIN gold.dim_level l USING (level_id)
            WHERE i.source_id = '{SCHOOL}' AND i.type = 'School'
              AND f.inspection_id = 'OFSTED:{row["Inspection number of latest full inspection"]}'
            ORDER BY m.in_composite DESC, m.measure_name""")
        score, band = self.rows(f"SELECT ROUND(score, 1), band FROM s WHERE urn = '{SCHOOL}'")[0]
        fields = ["URN", "School name", "Local authority", "Postcode",
                  "Inspection number of latest full inspection", "Inspection start date", "Inclusion", "Achievement"]
        return {
            "landed": {k: row[k] for k in fields}, "run": manifest["run_id"], "published": file["published_date"],
            "fetched": file["fetch_date"], "columns": len(row), "gold": gold, "grades": grades,
            "score": score, "band": band, "la": self.one(
                f"SELECT name FROM la WHERE code = '{gold['local_authority']}'"),
            "district": {"code": district[0]["gss_code"], "name": district[0]["district_name"]},
        }

    def export(self):
        self.prepare()
        school = self.followed_school()
        questions = {}
        for name in ("q1", "q2", "q3", "q4", "q5"):
            steps, result = getattr(self, name)()
            questions[name] = {"steps": steps, "result": result}
            print(f"{name}: {len(steps)} steps, same result as gold.mart_{name}")
        return {
            "meta": {
                "fsaRun": self.one("SELECT MAX(last_seen_run_id) FROM gold.fact_inspection_measure"),
                "fsaDate": clean(self.one("SELECT MAX(last_fetch_date) FROM gold.fact_inspection_measure")),
                "ofstedRun": school["run"], "ofstedDate": school["published"],
                "facts": self.one("SELECT COUNT(*) FROM gold.fact_inspection_measure"),
                "activeSchools": self.one("SELECT COUNT(*) FROM school_name"),
                "scoredSchools": self.schools, "venues": self.venues,
                "authorities": self.one("SELECT COUNT(DISTINCT la_code) FROM v"),
            },
            "school": school, "questions": questions, "map": self.map_cells(),
        }

    def map_cells(self):
        """Number of venues and schools per cell of 0.08 degrees of latitude by 0.13 of longitude."""
        cells = self.rows("""SELECT CAST(FLOOR(longitude / 0.13) AS INTEGER) AS x, CAST(FLOOR(latitude / 0.08) AS INTEGER) AS y,
                   COUNT(*) FILTER (WHERE type = 'Food venue') AS venues, COUNT(*) FILTER (WHERE type = 'School') AS schools
            FROM gold.dim_institution
            WHERE is_current AND latitude BETWEEN 49.8 AND 55.9 AND longitude BETWEEN -6.5 AND 1.9
            GROUP BY 1, 2 ORDER BY 1, 2""")
        return [n for cell in cells for n in cell]


def clean(value):
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    root = parser.parse_args().root
    try:
        data = Exporter(root).export()
    except (ExportError, duckdb.Error, OSError) as error:
        print(f"Export stopped, nothing written: {error}", file=sys.stderr)
        return 1
    out = root / "site/demo-data.js"
    out.write_text("// Generated by export_demo.py. Do not edit.\nwindow.DEMO = "
                   + json.dumps(data, ensure_ascii=False, separators=(",", ":")) + ";\n", encoding="utf-8", newline="\n")
    print(f"{out} written ({out.stat().st_size / 1000:.0f} kB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
