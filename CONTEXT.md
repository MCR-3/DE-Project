# DE-Project

Collects UK food hygiene ratings (FSA) and school inspection results (Ofsted) so that the hygiene of food premises can be related to schools. The sources' data is stored as received (landing), then typed, checked and matched (staging), then modelled to answer the project's analytical questions (warehouse).

## Language

### Runs

**Run**:
One execution of a landing DAG, identified by its run id (the logical date, `YYYYMMDDTHHMMSS`), whose data lands in its own folder and is tagged with that id in MongoDB.
_Avoid_: Job, batch, load

**Full run**:
A run that covers the whole of the source's scope (for FSA, every English local authority).
_Avoid_: Complete extract, all

**Sample run**:
A run limited to a small, chosen subset of the source (for FSA, a few local authorities), made for testing and never to be read as the state of the whole source.
_Avoid_: Extract, test extract, subset

**Loaded run**:
A run whose landed records are all in MongoDB, as marked at the very end of its load; a run still being loaded, or whose load failed, is not one, and nothing reads it.
_Avoid_: Landed run (its files may not be in MongoDB yet), complete run (that is about staging)

**Complete run**:
A full run whose loaded records have all been copied into staging; only complete runs describe the state of a source. It does not prove that the source returned everything.
_Avoid_: Full run (that is about what was landed), loaded run (that is about MongoDB), finished run

**Latest run**:
The complete run that gives the current state of a source: for Ofsted, the one with the latest published date, then the most recent run; for the FSA, the most recent run.
_Avoid_: Last run, newest load

**Partial run**:
A full run of which staging has copied only a share of the landed records; never to be read as the state of the source.
_Avoid_: Sample run (that is about what was landed), incomplete landing

**Fetch date**:
The moment a run received a piece of data from the source.
_Avoid_: Extract date, scrape date, ingestion date

**Published date**:
The date the source gives to the version of the data a run received: for FSA, the last time the establishment's local authority published its data; for Ofsted, the "as at" date of the release. Empty when the source gives none.
_Avoid_: Extract date, release date, update date

**Authority queue**:
The local authorities a FSA run still has to fetch, largest first (by number of establishments), shared by the run's Fetchers.
_Avoid_: Job queue, task list

**Fetcher**:
One of the parallel units of a FSA run that takes one authority at a time from the Authority queue and saves all of its pages, resuming from the last saved page if the authority was interrupted.
_Avoid_: Worker (reserved for Airflow's Celery workers), consumer, scraper

### Demo

**Demo export**:
A dated copy of the figures the demo pages show, taken from the warehouse and refused if it does not match the five official results.
_Avoid_: Live data, extract, dump

**Query trace**:
The recorded steps of one of the five questions, from the warehouse tables to the answer, each with the rows read, kept and left out and the reason; replayed by the demo, never computed live.
_Avoid_: Query plan (that is DuckDB's), live query, simulation

### FSA food hygiene

**Rating**:
The overall food hygiene result of an establishment: 0 to 5 under the FHRS scheme (England, Wales, Northern Ireland), or Pass / Improvement Required under the FHIS scheme (Scotland), plus statuses such as Awaiting Inspection or Exempt.
_Avoid_: Overall score, grade, note globale

**Score**:
One of the three penalty points an inspection gives an establishment (Hygiene, Structural, Confidence in management), where 0 is best; the parts behind a Rating.
_Avoid_: Rating, sub-rating

**Score descriptor**:
The FSA's fixed wording for one Score value in one category (for example Hygiene 15 = "Improvement necessary").
_Avoid_: Score label, score description
