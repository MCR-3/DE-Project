"""Staging: turn the landed MongoDB documents into typed PostgreSQL tables (project-db).

Meant to run in its own container, launched by the staging DAG. Python only moves data; all the
cleaning, the data-quality checks and the unpivoting are SQL (the files of sql/, run in order).

Sub-commands:
    init        Create the `raw` and `staging` schemas, their tables and the cleaning functions
                (sql/0*.sql, all idempotent) and reload the seeds (seeds/*.csv). Safe to run again.
    copy-raw    Copy the documents of the runs to stage from MongoDB to raw.* (JSONB), streamed in
                batches. Only runs that mongo_loader marked as loaded (`loaded_runs` collection) are
                read. Without --run-id: every full run (`sample: false`; for postcodes, sample runs too,
                their answers are as good) of the source that is not in staging.stg_load_log yet, or
                whose restage is in progress, oldest first; at 100 % also every run logged as
                incomplete (copied only in part). With --run-id: that run only, sample or not (for
                tests); with --with-pending too: that run and every pending one (postcode runs, whose
                answers the scraper's cache would otherwise never give staging again). Copying only adds missing rows
                (primary key (run_id, source_key)): a lower percentage never removes any. Fails if a
                full run would stay partial while its source already has a complete one.
    stage       Run one staging step (an SQL file of sql/) on the runs to stage: the given run, or the
                full runs not logged yet or being restaged (never chosen from the percentage; the run
                must be copied first). --run-id with --with-pending: that run and every run in raw.*. A finalized FSA / Ofsted run without raw rows is skipped.
                Each SQL file has two parts, split at the `-- @@ load` line, run as two transactions: the checks, written to
                staging.stg_dq_result and committed even when they fail; then, only if no run-level
                check failed, the load (row-level problems go to staging.stg_quarantine in the same
                transaction). A failed run-level check exits 1 with nothing loaded.
                Steps: reference (step 1, FSA), schools (step 2, Ofsted), establishments (step 3, FSA), geo (step 4, postcode run), ofsted_inspections and fsa_measures (step 5),
                finalize_fsa / finalize_ofsted / finalize_postcodes (step 6).

  * Configuration from the environment: DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD (Airflow
    connection `project-db`), MONGO_HOST, MONGO_PORT, MONGO_DB, MONGO_USER, MONGO_PASSWORD (connection
    `project-mongo`), optional MONGO_AUTH_SOURCE (default `admin`), optional STAGING_SAMPLE_PERCENT.
    Empty: 100 if Docker has at least 3.5 GiB of memory in total, else 5. 100 with less memory than
    that is refused (exit 2) by `init` and `copy-raw`; a lower value is used as it is.
  * Exit code: 0 ok, 1 failure, 2 bad config (non-zero makes the Airflow task fail).
"""

import argparse
import logging
import os
import re
import sys
import zlib
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values
from pymongo import MongoClient
from pymongo.errors import PyMongoError

log = logging.getLogger("staging_loader")

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_BAD_CONFIG = 2

BATCH_SIZE = 1000
MEMINFO = Path("/proc/meminfo")  # in a container: the memory of the Docker host (or VM)
MIN_MEMORY_KIB = int(
    3.5 * 1024 * 1024
)  # total memory Docker needs to stage 100 % (docs/staging/memory.md)
LOW_MEMORY_PERCENT = 5.0  # CHANGE FOR DATA PERCENTAGE AMOUNT
LOADED_RUNS = "loaded_runs"  # written by mongo_loader once a run is loaded in full
SAMPLE_COLLECTIONS = {"raw_fsa_establishments", "raw_ofsted_schools"}

HERE = Path(__file__).resolve().parent
SQL_DIR = HERE / "sql"
SEED_DIR = HERE / "seeds"

LOAD_MARKER = re.compile(
    r"^-- @@ load.*$", re.MULTILINE
)  # splits a step's SQL into checks / load

# seeds/<file> -> staging table (reloaded in full by `init`)
SEEDS = {
    "region_map.csv": "staging.stg_region_map",
    "district_la_map.csv": "staging.stg_district_la_map",
    "ofsted_level.csv": "staging.stg_ofsted_level",
    "measure.csv": "staging.stg_measure",
}

# source -> the stg_* table with one row per document of its main collection (in stg_load_log.row_counts)
MAIN_TARGETS = {
    "fsa": "stg_food_establishment",
    "ofsted": "stg_school",
    "postcodes": "stg_postcode",
}

# staging step -> (source, SQL file, tables whose row counts are logged after the step)
STEPS = {
    "reference": (
        "fsa",
        "10_reference.sql",
        [
            "staging.stg_local_authority",
            "staging.stg_business_type",
            "staging.stg_fsa_rating",
            "staging.stg_fsa_score_descriptor",
        ],
    ),
    "schools": ("ofsted", "20_schools.sql", ["staging.stg_school"]),
    "establishments": (
        "fsa",
        "30_establishments.sql",
        ["staging.stg_food_establishment", "staging.stg_fsa_inspection"],
    ),
    # run = a postcode run (pass it with --run-id: a run whose lookups were all cached has no document
    # and is never listed as pending); the step re-matches every school and business
    "ofsted_inspections": (
        "ofsted",
        "50_ofsted_inspections.sql",
        ["staging.stg_ofsted_inspection", "staging.stg_inspection_measure"],
    ),
    "fsa_measures": ("fsa", "51_fsa_measures.sql", ["staging.stg_inspection_measure"]),
    # step 6: reconcile the run, then write stg_load_log and delete the run's raw.* rows
    "finalize_fsa": ("fsa", "60_finalize_fsa.sql", ["staging.stg_load_log"]),
    "finalize_ofsted": ("ofsted", "61_finalize_ofsted.sql", ["staging.stg_load_log"]),
    "finalize_postcodes": (
        "postcodes",
        "62_finalize_postcodes.sql",
        ["staging.stg_load_log"],
    ),
    "geo": (
        "postcodes",
        "40_geo.sql",
        [
            "staging.stg_postcode",
            "staging.stg_school",
            "staging.stg_food_establishment",
        ],
    ),
}


# what to do about a run-level check whose name does not say it
CHECK_HINTS = {
    "published_date_missing": "the Ofsted release has no date (none was found in the CSV file name), so it cannot be "
    "compared with the other releases. The run stays pending and blocks the next ones: to "
    "ignore it, delete its marker from loaded_runs (see docs/staging/README.md)",
}


class DQFailed(Exception):
    """A run-level DQ check failed: the step was not loaded for this run."""


# source -> MongoDB collections of one of its runs; the first one decides which runs exist
SOURCES = {
    "fsa": [
        "raw_fsa_establishments",
        "raw_fsa_authorities",
        "raw_fsa_business_types",
        "raw_fsa_ratings",
        "raw_fsa_score_descriptors",
    ],
    "ofsted": ["raw_ofsted_schools"],
    "postcodes": ["raw_postcodes", "raw_terminated_postcodes", "raw_reverse_postcodes"],
}

ENVELOPE = [
    "run_id",
    "source_key",
    "source",
    "dataset",
    "sample",
    "ingested_at",
    "fetch_date",
    "published_date",
    "payload",
]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Stage the landed MongoDB data into PostgreSQL."
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser(
        "init", help="create schemas, tables, functions, seeds and the quarantine index"
    )
    copy = sub.add_parser(
        "copy-raw", help="copy the runs to stage from MongoDB to raw.*"
    )
    copy.add_argument(
        "--sample-percent",
        type=float,
        default=None,
        help="percentage (0 < p <= 100) of sample collections to copy (overrides STAGING_SAMPLE_PERCENT)",
    )
    copy.add_argument("--source", required=True, choices=sorted(SOURCES))
    copy.add_argument(
        "--run-id",
        help="copy this run only, sample or not (default: every pending full run)",
    )
    copy.add_argument(
        "--with-pending",
        action="store_true",
        help="with --run-id: copy every pending run too",
    )
    stage = sub.add_parser(
        "stage", help="run one staging step (SQL) on the runs to stage"
    )
    stage.add_argument("--step", required=True, choices=list(STEPS))
    stage.add_argument(
        "--run-id",
        help="stage this run only, sample or not (default: every pending full run)",
    )
    stage.add_argument(
        "--with-pending",
        action="store_true",
        help="with --run-id: stage every copied run too",
    )
    return parser.parse_args(argv)


def pg_connect():
    """psycopg2 connection from DB_* environment variables (raises KeyError if unset)."""
    return psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        connect_timeout=10,
    )


def mongo_db():
    """The project MongoDB database from MONGO_* environment variables (raises KeyError if unset)."""
    client = MongoClient(
        host=os.environ["MONGO_HOST"],
        port=int(os.environ["MONGO_PORT"]),
        username=os.environ["MONGO_USER"],
        password=os.environ["MONGO_PASSWORD"],
        authSource=os.environ.get("MONGO_AUTH_SOURCE", "admin"),
        serverSelectionTimeoutMS=10_000,
    )
    return client, client[os.environ["MONGO_DB"]]


def raw_table(collection):
    """raw_fsa_establishments -> raw.fsa_establishments"""
    return "raw." + collection.removeprefix("raw_")


def sample_percent(override=None):
    """Share (in %) of the large collections to copy. Raises ValueError if it is invalid, or 100 without
    enough memory. Total memory, not free memory: it does not change from one task to the next.
    """
    value = str(override) if override is not None else os.environ.get("STAGING_SAMPLE_PERCENT", "").strip()
    total = re.search(r"^MemTotal:\s+(\d+) kB", MEMINFO.read_text(), re.MULTILINE)
    if not total:
        raise ValueError(f"no MemTotal in {MEMINFO}")
    total_kib = int(total.group(1))
    enough = total_kib >= MIN_MEMORY_KIB
    memory = f"Docker has {total_kib / 1024**2:.2f} GiB of memory in total, 100% needs {MIN_MEMORY_KIB / 1024**2:.1f} GiB"
    if not value:
        percent = 100.0 if enough else LOW_MEMORY_PERCENT
        log.info("STAGING_SAMPLE_PERCENT is empty: using %g%% (%s)", percent, memory)
        return percent
    try:
        percent = float(value)
    except ValueError:
        percent = 0.0
    if not 0 < percent <= 100:
        raise ValueError(
            f"sample percent must be empty or a number above 0 and up to 100, got {value!r}"
        )
    if percent == 100 and not enough:
        raise ValueError(
            f"100% requested but there is not enough memory: {memory}. Give Docker more "
            f"memory, or leave STAGING_SAMPLE_PERCENT empty in .env to copy {LOW_MEMORY_PERCENT:g}%"
        )
    return percent


def keep_document(collection, source_key, percent):
    """Deterministically keep percent% of large fact collections by source_key."""
    if collection not in SAMPLE_COLLECTIONS or percent >= 100:
        return True
    bucket = zlib.crc32(str(source_key).encode("utf-8")) % 10_000
    return bucket < int(percent * 100)


# --------------------------------------------------------------------------------------------- init


def run_init(pg, db):
    with pg, pg.cursor() as cur:  # one transaction: all or nothing
        for path in sorted(SQL_DIR.glob("0*.sql")):
            log.info("applying %s", path.name)
            cur.execute(path.read_text(encoding="utf-8"))
        for file_name, table in SEEDS.items():
            cur.execute(f"TRUNCATE {table}")
            with (SEED_DIR / file_name).open(encoding="utf-8") as f:
                cur.copy_expert(
                    f"COPY {table} FROM STDIN WITH (FORMAT csv, HEADER true)", f
                )
            cur.execute(f"SELECT count(*) FROM {table}")
            log.info("seed %s: %d rows in %s", file_name, cur.fetchone()[0], table)
        fill_row_totals(cur, db)
        fill_release_dates(cur, db)


def landed_rows(db, source, run_id):
    """Documents of the run in the source's main collection (the one copy-raw may cut)."""
    return db[SOURCES[source][0]].count_documents({"run_id": run_id})


def fill_row_totals(cur, db):
    """Fill landed_rows / copied_rows of the runs logged before these columns existed.

    The outcomes in row_counts add up to the rows copied when the run was last finalized; MongoDB still
    has the landed ones. A run no longer in MongoDB keeps NULLs: unknown, so not complete.
    """
    cur.execute(
        "SELECT source, run_id, row_counts FROM staging.stg_load_log "
        "WHERE landed_rows IS NULL OR copied_rows IS NULL"
    )
    for source, run_id, row_counts in cur.fetchall():
        copied = sum((row_counts or {}).get(MAIN_TARGETS[source], {}).values())
        landed = landed_rows(db, source, run_id)
        # a postcode run found entirely in the cache really has no document
        if landed == 0 and (copied > 0 or source != "postcodes"):
            log.warning(
                "%s run %s: not in MongoDB any more, completeness unknown (read as incomplete)",
                source,
                run_id,
            )
            continue
        cur.execute(
            "UPDATE staging.stg_load_log SET landed_rows = %s, copied_rows = %s "
            "WHERE source = %s AND run_id = %s",
            (landed, copied, source, run_id),
        )
        log.info(
            "%s run %s: logged before the row totals, %d of %d landed rows had been copied",
            source,
            run_id,
            copied,
            landed,
        )


def fill_release_dates(cur, db):
    """Fill published_date of the Ofsted runs logged before this column existed, from MongoDB."""
    cur.execute(
        "SELECT run_id FROM staging.stg_load_log WHERE source = 'ofsted' AND published_date IS NULL"
    )
    for (run_id,) in cur.fetchall():
        doc = db["raw_ofsted_schools"].find_one(
            {"run_id": run_id}, {"published_date": 1}
        )
        if not doc or not doc.get("published_date"):
            log.warning(
                "ofsted run %s: release date unknown, read as older than any dated release",
                run_id,
            )
            continue
        cur.execute(
            "UPDATE staging.stg_load_log SET published_date = %s WHERE source = 'ofsted' AND run_id = %s",
            (doc["published_date"][:10], run_id),
        )
        log.info("ofsted run %s: release of %s", run_id, doc["published_date"][:10])


# ----------------------------------------------------------------------------------------- copy-raw


def pending_runs(pg, db, source, restage=False):
    """Full runs of the source loaded in MongoDB that staging has not finished yet, oldest first (for
    postcodes, sample runs too).

    A run logged as incomplete is pending while it has raw rows (its restage is in progress), or always
    with `restage`. Only copy-raw uses `restage`: the other steps follow what was copied, so changing the
    percentage between two steps never drops a run.
    """
    query = (
        {"source": source}
        if source == "postcodes"
        else {"source": source, "sample": False}
    )
    loaded = [marker["run_id"] for marker in db[LOADED_RUNS].find(query)]
    with pg.cursor() as cur:
        cur.execute(
            "SELECT l.run_id FROM staging.stg_load_log l WHERE l.source = %s AND (l.complete OR NOT "
            f"(%s OR EXISTS (SELECT 1 FROM {raw_table(SOURCES[source][0])} r WHERE r.run_id = l.run_id)))",
            (source, restage),
        )
        staged = {row[0] for row in cur.fetchall()}
    return sorted(r for r in loaded if r not in staged)


def copy_collection(pg, db, source, collection, run_id, percent):
    """Copy one run of one collection; returns (landed, selected, rows in raw after the copy)."""
    table = raw_table(collection)
    sql = f"INSERT INTO {table} ({', '.join(ENVELOPE)}) VALUES %s ON CONFLICT (run_id, source_key) DO NOTHING"
    cursor = db[collection].find({"run_id": run_id}, {"_id": 0}, batch_size=BATCH_SIZE)
    landed, total, batch, full_run = 0, 0, [], False
    with pg, pg.cursor() as cur:  # one transaction per collection and run
        for doc in cursor:
            missing = [f for f in ENVELOPE if f not in doc]
            if missing:
                raise ValueError(
                    f"{collection} run {run_id}: a document has no {missing} "
                    f"(landed before the sample / fetch_date fields?)"
                )
            landed += 1
            full_run = full_run or not doc["sample"]
            if not keep_document(collection, doc["source_key"], percent):
                continue
            batch.append(
                tuple(Json(doc[f]) if f == "payload" else doc[f] for f in ENVELOPE)
            )
            if len(batch) >= BATCH_SIZE:
                execute_values(cur, sql, batch, page_size=BATCH_SIZE)
                total, batch = total + len(batch), []
        if batch:
            execute_values(cur, sql, batch, page_size=BATCH_SIZE)
            total += len(batch)
        cur.execute(f"SELECT count(*) FROM {table} WHERE run_id = %s", (run_id,))
        copied = cur.fetchone()[0]
        # A partial run would take over some rows of the complete one (one row per school / business),
        # which the warehouse could then no longer read. Raising rolls this copy back.
        if full_run and copied < landed:
            cur.execute(
                "SELECT max(run_id) FROM staging.stg_load_log "
                "WHERE source = %s AND NOT sample AND complete",
                (source,),
            )
            complete_run = cur.fetchone()[0]
            if complete_run:
                raise ValueError(
                    f"{collection} run {run_id}: only {copied} of {landed} rows would be copied, but "
                    f"{source} already has a complete run ({complete_run}): set "
                    f"STAGING_SAMPLE_PERCENT=100 (or test a partial run in another database)"
                )
    return landed, total, copied


def run_copy_raw(pg, db, source, percent, run_id=None, with_pending=False):
    restage = percent >= 100 and SOURCES[source][0] in SAMPLE_COLLECTIONS
    if run_id and not db[LOADED_RUNS].find_one({"_id": f"{source}:{run_id}"}):
        raise ValueError(
            f"{source} run {run_id} is not loaded in full in MongoDB (no marker in {LOADED_RUNS}): "
            f"run mongo_loader on its folder"
        )
    runs = [run_id] if run_id else []
    if with_pending or not run_id:
        runs = sorted({*runs, *pending_runs(pg, db, source, restage)})
    if not runs:
        log.info("%s: no pending full run to copy", source)
        return
    log.info(
        "%s: %d run(s) to copy (sample=%.2f%%): %s",
        source,
        len(runs),
        percent,
        ", ".join(runs),
    )
    for run in runs:
        for collection in SOURCES[source]:
            landed, documents, copied = copy_collection(
                pg, db, source, collection, run, percent
            )
            # more rows than selected: copied before with a higher percentage, and kept
            if not documents <= copied <= landed:
                raise ValueError(
                    f"{collection} run {run}: {documents} of {landed} documents selected from "
                    f"MongoDB but {copied} rows in {raw_table(collection)}"
                )
            if landed == 0:
                log.warning("%s run %s: no document", collection, run)
            log.info(
                "%s run %s: %d of %d documents in %s%s",
                collection,
                run,
                copied,
                landed,
                raw_table(collection),
                "" if copied == landed else " (PARTIAL run)",
            )


# -------------------------------------------------------------------------------------------- stage


def already_finalized(pg, source, run_id):
    """True for a logged FSA / Ofsted run whose raw rows are gone: running a step again would only
    replace its check results with an 'empty source' failure. (A postcode run can have no document.)
    """
    if source == "postcodes":
        return False
    with pg.cursor() as cur:
        cur.execute(
            "SELECT EXISTS (SELECT 1 FROM staging.stg_load_log WHERE source = %s AND run_id = %s) "
            f"AND NOT EXISTS (SELECT 1 FROM {raw_table(SOURCES[source][0])} WHERE run_id = %s)",
            (source, run_id, run_id),
        )
        return cur.fetchone()[0]


def copied_runs(pg, source):
    """Runs with rows in raw.* (a finalized run has none)."""
    with pg.cursor() as cur:
        cur.execute(f"SELECT DISTINCT run_id FROM {raw_table(SOURCES[source][0])}")
        return {row[0] for row in cur.fetchall()}


def run_stage(pg, db, step, run_id=None, with_pending=False):
    source, file_name, tables = STEPS[step]
    parts = LOAD_MARKER.split((SQL_DIR / file_name).read_text(encoding="utf-8"))
    if len(parts) != 2:
        raise ValueError(f"{file_name} must have exactly one '-- @@ load' line")
    checks_sql, load_sql = parts
    runs = [run_id] if run_id else pending_runs(pg, db, source)
    if run_id and with_pending:
        runs = sorted({run_id, *copied_runs(pg, source)})
    if not runs:
        log.info("%s: no pending full run to stage", step)
        return
    for run in runs:
        if already_finalized(pg, source, run):
            log.info(
                "%s run %s: already finalized, nothing to do (run copy-raw first to stage it again)",
                step,
                run,
            )
            continue
        with pg.cursor() as cur:  # session settings: seen by both transactions
            # landed_rows: what raw.* is compared with to know if the run was copied in full
            cur.execute(
                "SELECT set_config('staging.run_id', %s, false), set_config('staging.landed_rows', %s, false)",
                (run, str(landed_rows(db, source, run))),
            )
        with (
            pg
        ), pg.cursor() as cur:  # transaction 1: checks, committed even if they fail
            cur.execute(checks_sql)
            cur.execute(
                "SELECT check_name, severity, failed_count, observed_value FROM staging.stg_dq_result "
                "WHERE run_id = %s AND stage = %s ORDER BY severity, check_name",
                (run, step),
            )
            checks = cur.fetchall()
        for name, severity, failed, observed in checks:
            if failed or observed is not None:
                log.info(
                    "%s run %s: DQ %-5s %-28s failed=%d%s",
                    step,
                    run,
                    severity,
                    name,
                    failed,
                    "" if observed is None else f" observed={observed}",
                )
        failures = [
            name
            for name, severity, failed, _ in checks
            if severity == "run" and failed > 0
        ]
        if failures:
            hints = "".join(
                f". {name}: {CHECK_HINTS[name]}"
                for name in failures
                if name in CHECK_HINTS
            )
            raise DQFailed(
                f"{step} run {run}: run-level DQ failed ({', '.join(failures)}), nothing loaded; "
                f"see staging.stg_dq_result{hints}"
            )
        with pg, pg.cursor() as cur:  # transaction 2: quarantine + load
            cur.execute(load_sql)
            cur.execute(
                "SELECT count(*) FROM staging.stg_quarantine WHERE run_id = %s AND stage = %s",
                (run, step),
            )
            quarantined = cur.fetchone()[0]
            for table in tables:
                cur.execute(
                    f"SELECT count(*), count(*) FILTER (WHERE run_id = %s) FROM {table}",
                    (run,),
                )
                total, from_run = cur.fetchone()
                log.info(
                    "%s run %s: %s has %d rows (%d written by this run)",
                    step,
                    run,
                    table,
                    total,
                    from_run,
                )
        log.info(
            "%s run %s: loaded, %d DQ checks recorded, %d rows quarantined",
            step,
            run,
            len(checks),
            quarantined,
        )


# --------------------------------------------------------------------------------------------- main


def main(argv=None):
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    if args.command in (
        "init",
        "copy-raw",
    ):  # `init` too, so the DAG stops at its first task
        try:
            percent = sample_percent(getattr(args, "sample_percent", None))
        except (ValueError, OSError) as e:
            log.error("%s", e)
            return EXIT_BAD_CONFIG
    try:
        pg = pg_connect()
        client, db = mongo_db()
    except (KeyError, ValueError) as missing:
        log.error("missing or invalid environment variable %s", missing)
        return EXIT_BAD_CONFIG
    except psycopg2.OperationalError as e:
        log.error("cannot connect to PostgreSQL: %s", e)
        return EXIT_FAILURE

    try:
        if args.command == "init":
            run_init(pg, db)
        elif args.command == "copy-raw":
            run_copy_raw(pg, db, args.source, percent, args.run_id, args.with_pending)
        elif args.command == "stage":
            run_stage(pg, db, args.step, args.run_id, args.with_pending)
    except DQFailed as e:
        log.error("%s", e)
        return EXIT_FAILURE
    except (psycopg2.Error, PyMongoError, OSError, ValueError):
        log.exception("script failed")
        return EXIT_FAILURE
    finally:
        pg.close()
        client.close()
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
