# Open Food Facts Data Platform

An end-to-end batch data pipeline with a locally-hosted LLM enrichment layer, plus an optional streaming extension — built to demonstrate real data engineering practice: idempotent ingestion, warehouse modelling with dbt, data quality testing, orchestration, CI, and a restricted BI serving layer.

Built by Bharath Shankar as a portfolio project for junior data engineer / analytics engineer roles.

## Overview

This project pulls English-language "Breakfasts" category products from the [Open Food Facts](https://world.openfoodfacts.org/) API, lands them raw in Postgres, models them through a dbt staging → marts pipeline, enriches an inconsistent free-text category field using a locally-hosted LLM (Ollama, not the paid Claude/Anthropic API — see "How I Used AI Tools" below), tests data quality at multiple layers, orchestrates the whole thing as one command, runs that on every push through CI, and serves the final marts layer to Power BI through a schema-restricted role. An optional Stage 8 extension adds a real streaming path (Redpanda/Kafka) alongside the batch pipeline to demonstrate the pattern and its trade-offs.

## Architecture

```
Open Food Facts API (Search API v2)
        |
        v
  ingest.py  ---------------------------> raw.products, raw.ingestion_runs
        |                                  (Postgres, idempotent upsert
        |                                   on `code`, retry + backoff)
        v
      dbt run
        |
        v
  staging models (stg_products, stg_category_enrichment)
        |
        v
  marts.products  <---  enrich.py (Ollama local LLM enrichment,
        |                cached by input hash, validated + fallback)
        v
  dbt test  (generic + custom singular tests, freshness, severity policy)
        |
        v
  Power BI  (bi_reader role, marts schema only — enforced by GRANT, not convention)

  ---- optional streaming extension (Stage 8) ----

  Open Food Facts API (polled by last_modified_t)
        |
        v
  producer.py  --produces-->  Redpanda topic `products-stream` (3 partitions)
                                        |
                                        v
                              consumer.py  -->  raw.streamed_products (Postgres)
```

Everything upstream of `dbt test` runs on every scheduled invocation of `run_pipeline.py`. The streaming extension runs independently, on its own producer/consumer processes, and writes to a separate table rather than the batch pipeline's `raw.products`.

## How to Run

**Prerequisites:** Docker Desktop, Python 3.11+, [Ollama](https://ollama.com) installed locally with the `llama3.2` model pulled (`ollama pull llama3.2`).

1. Clone the repo and create a virtual environment:
```
   python -m venv venv
   venv\Scripts\pip.exe install -r requirements.txt
```
2. Copy `.env.example` to `.env` and fill in your own values for `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `POSTGRES_HOST`, `POSTGRES_PORT`. Never commit `.env`.
3. Start Postgres (and Redpanda, if you want the streaming extension too):
```
   docker compose up -d
```
4. Create the raw schema and tables (see `sql/001_raw_schema.sql` and the `raw.producer_state` / `raw.streamed_products` DDL in this README's Stage 8 section) via psql:
```
   docker exec -it off_postgres psql -U <your_user> -d <your_db>
```
5. Set up your dbt profile in `~/.dbt/profiles.yml` (not committed — outside the repo) pointing at the same Postgres instance.
6. Run the full batch pipeline end to end:
```
   venv\Scripts\python.exe run_pipeline.py
```
   This chains ingestion → enrichment → `dbt run` → `dbt test`, stopping or continuing based on failure type (see "Failure Handling" below).
7. (Optional) Run the streaming extension in two separate terminals, after creating the `products-stream` topic (`docker exec -it redpanda rpk topic create products-stream --partitions 3`):
```
   venv\Scripts\python.exe consumer.py   # terminal 1, long-running
   venv\Scripts\python.exe producer.py   # terminal 2, one-shot poll
```
8. Connect Power BI (or any BI tool) to `localhost:5433`, database auth, using the restricted `bi_reader` role — it can only see the `marts` schema.

## Design Decisions

**Locally-hosted LLM instead of the Claude/Anthropic API.** This project was built without spending any money on API calls. Every enrichment call in `enrich.py` and `triage.py` goes to a local Ollama instance running `llama3.2`, not a paid API. This is stated plainly here because it matters: claiming "Claude API integration" when the actual mechanism is a local open-weight model would be a misleading claim on a CV or in an interview. Claude itself was used throughout this build as a mentor and code reviewer — see "How I Used AI Tools" below — but it is not part of the running pipeline.

**`categories_tags` chosen as the enrichment target, not `allergens`.** Open Food Facts' `categories_tags` field is free-text-adjacent and inconsistently populated by contributors (57+ distinct raw tag variants observed for breakfast products alone), giving the LLM enrichment layer a genuine classification job to do, rather than a decorative one. `allergens` was considered but is comparatively cleaner and less ambiguous.

**LEFT JOIN, not INNER JOIN, in the final marts model.** `marts.products` joins `stg_products` to `stg_category_enrichment` with a LEFT JOIN so that newly-ingested products still appear in the marts layer (with a null `category`) even before the enrichment layer has caught up to them, rather than silently disappearing from reports until enrichment runs.

**Failure-type-aware orchestration, not stop-on-any-failure.** `run_pipeline.py` stops immediately if ingestion fails completely, but continues past an enrichment failure (the enrichment layer's own deterministic fallback already handles that gracefully), and stops before running tests if `dbt run` itself fails. Not every failure deserves the same response.

**No Airflow/Dagster.** This is a single pipeline run by a single person. Real orchestrators solve problems this project doesn't have: dependency management across many pipelines, shared team visibility, and complex retry/backfill logic. Introducing one here would add operational overhead (a scheduler, a webserver, a metadata database to run and maintain) with no corresponding benefit at this scale.

**Redpanda over Kafka for the streaming extension.** Redpanda is Kafka-API-compatible (same client libraries, same core concepts) but runs as a single Docker container with no separate Zookeeper/KRaft coordination service, which meaningfully reduced local setup friction for a project already juggling Docker, dbt, and Ollama.

**A separate `raw.streamed_products` table, not reusing `raw.products`.** The streamed event payload intentionally carries a smaller subset of fields than the full batch-ingested JSON. Writing it into `raw.products` via the existing upsert would have silently overwritten complete batch records with incomplete streamed ones. Keeping the tables separate makes the provenance of every row unambiguous.

**Manual Kafka offset commits, not auto-commit.** The consumer disables `enable.auto.commit` and only commits an offset after the corresponding Postgres write succeeds. This gives at-least-once delivery (a crash could cause a message to be reprocessed) rather than at-most-once (a crash could silently lose a message forever). This is safe specifically because the Postgres write is an idempotent upsert — reprocessing the same event twice produces the same end state.

## Data Quality Approach

Test severity approach follows a simple rule: structural integrity checks (`not_null` and `unique` on `code`, the products-to-enrichment relationship, valid category values, and the `sugars_100g` physical range check) fail the build, since failure here means genuinely corrupted or broken data. The category null-rate check (fails if over 20% of products lack a classification) is set to warn rather than error. A temporarily elevated null rate is expected behavior when enrichment lags behind fresh ingestion, not necessarily a bug worth blocking the pipeline over.

Source freshness is checked against `raw.products.fetched_at`, warning after 24 hours stale and erroring after 168 hours (one week).

**Known limitation:** there is currently no drift monitoring comparing enrichment category distribution run-over-run — only a static null-rate threshold. A production version of this would track category proportions over time and alert on sudden shifts, not just missing values.

## LLM Layer (Locally-Hosted, Not the Paid API)

**Model:** `llama3.2`, served locally via Ollama (`http://localhost:11434`). No data leaves the local machine, and there is no per-call monetary cost.

**Caching:** every enrichment result is cached by a SHA-256 hash of the sorted, comma-joined `categories_tags` list for that product. Re-running the pipeline against unchanged products costs zero additional LLM calls. The cache explicitly excludes fallback rows (`model_name != 'fallback'`), so a product that failed classification once is retried on the next run rather than being permanently stuck at the fallback category.

**Batching:** products are classified in batches (tuned to batch size 3 after testing — batch size 5 produced a ~21% fallback rate due to the model losing track of larger batches; batch size 3 produced 0% fallbacks in testing), not one API call per row.

**Validation and fallback:** every model response must parse as a JSON array and every returned category must be one of the six allowed values (`cereal`, `spread`, `beverage`, `dairy`, `snack`, `other`) before it is written to the database. Any response that fails to parse, or fails validation, or any product missing from the response, is assigned the deterministic fallback category `other` with `model_name = 'fallback'`, so unvalidated model output never lands in a table, and every run degrades gracefully rather than crashing.

**Auditability:** every enriched row stores the model name, prompt version, and timestamp it was generated, so results are reproducible and traceable to the exact model/prompt combination that produced them.

**Cost control:** since this runs on a local model, there is no per-token API cost. The real cost is local compute time, which was reasoned about during batch-size tuning above.

**Quality triage (Stage 3.3):** when a dbt test fails, `triage.py` feeds the failure details to the local model to produce a plain-English summary of what likely broke, written to `triage_report.md`. This assists a human doing triage; it does not replace the tests themselves, and is not treated as a source of truth about data quality. Update v2 the prompt now includes the failiing values from the dbt audit table and that the output was checked against an induced failure.

**AI-drafted documentation (Stage 3.4):** initial dbt model and column descriptions in `_staging.yml` and `_marts.yml` were first-drafted by the local model, then manually reviewed and corrected before being committed. They are AI-drafted and human-reviewed, not AI-authored and unreviewed.

**Evaluation (Stage 3.6):** a random sample of enriched products was manually reviewed against their raw `categories_tags`. Of 18 rows checked, 17 were correctly classified (~94%). One inconsistency was identified: two products with near-identical tags related to instant cocoa/chocolate drink powders (`instant-beverages`, `instant-chocolate-powders`) were classified differently — one as `beverage`, one as `other` — indicating the model's classification is not perfectly stable across near-duplicate inputs. This is reported honestly rather than omitted, because an LLM feature with no evaluation, or an evaluation that only reports the favorable result, is not engineering.

## Failure Handling

- If ingestion fails completely (zero rows landed), the pipeline stops before enrichment or dbt runs.
- If enrichment fails or the Ollama service is unreachable, the pipeline continues — every enrichment failure already degrades to the deterministic `other`/`fallback` category rather than crashing, so downstream dbt tests (not a crashed pipeline) are the correct place to surface a systemic enrichment problem.
- If `dbt run` fails, the pipeline stops before running tests — there's no point testing models that didn't build.
- If `dbt test` fails, the pipeline reports failure and (optionally) runs `triage.py` for a plain-English summary of what broke.
- Scheduling was designed for cron or a scheduled GitHub Actions workflow, run daily; this project documents that design rather than running an always-on production schedule, since a portfolio project doesn't need one running continuously.

## CI

`.github/workflows/ci.yml` runs on every push and pull request:
- **Lint:** `ruff check .` across the Python codebase.
- **dbt parse:** a syntax-only check of every dbt model and config, using a dummy `profiles.yml` created inside the CI runner. This deliberately does not connect to a live database or make any real API/LLM calls, so every commit is checked for free, with no risk of accidental cost or flakiness from external services.

## Serving Layer

Power BI connects to Postgres using a dedicated `bi_reader` role, created with:
```sql
CREATE ROLE bi_reader WITH LOGIN PASSWORD '<password>';
GRANT USAGE ON SCHEMA marts TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA marts TO bi_reader;
```
This role has no access to `raw` or staging tables — confirmed by Power BI's own navigator showing only `marts.products` as available. "BI reads marts only" is enforced architecturally by database permissions, not just by convention or documentation.

### Findings

1. **Category distribution is heavily skewed toward cereal and spread.** These two categories dominate the "Breakfasts" category on Open Food Facts by a wide margin over beverage, dairy, and snack.
2. **Sugar content is bimodal, not simply "spreads are sweeter than cereals."** Spreads cluster heavily above 50g of sugar per 100g, while cereals cluster in the 0-10g range — two distinct populations, not a single sliding scale.
3. **Allergen data is reasonably, but not fully, complete.** Roughly 79% of products (about 15 of 19 sampled) have allergen information listed by contributors; the remainder have none, which is itself worth flagging to anyone using this data for dietary decisions.

## Stage 8: Streaming Extension (Optional)

This project implements both batch and streaming on the same source data, to demonstrate the trade-offs directly rather than just describe them.

**Batch (`ingest.py` → dbt):** runs on a schedule, pulls a full page range each time, processes everything in one transaction per page. Simple to reason about and sufficient when near-real-time freshness doesn't matter. Cost: data is only as fresh as the last scheduled run.

**Streaming (`producer.py` → Redpanda → `consumer.py`):** polls the same API's `last_modified_t` field to detect new or recently-edited products, publishes each as an individual event, and a separate long-running consumer processes them as they arrive. Lower latency between a real-world change and it landing in Postgres, at the cost of more moving parts — a broker, two extra scripts, and delivery/consistency semantics batch jobs don't have to reason about.

**Partitions:** `products-stream` was created with 3 partitions, letting multiple consumers in the same group split the work in parallel. Kafka guarantees ordering only within a partition, not across the whole topic — acceptable here since each product's events are independent.

**Consumer groups:** even with a single consumer process, Kafka requires a `group.id` to track offsets per logical reader. This is what would allow scaling to multiple consumer instances later, with Kafka automatically dividing partitions between them.

**Offsets and delivery guarantees:** the consumer disables auto-commit and manually commits each offset only after the Postgres write succeeds. This gives **at-least-once** delivery — a crash between the DB write and the offset commit could cause reprocessing, but never silent loss. This is safe here because the Postgres write is an idempotent upsert (`ON CONFLICT DO UPDATE`); reprocessing the same event twice produces the same end state, not corrupted duplicates. The alternative, auto-commit (**at-most-once**), risks silent data loss if a crash happens between reading a message and finishing its processing — an unacceptable trade for a data pipeline.

**Why not stream everything?** The batch pipeline remains the primary path; streaming was added to prove the pattern, not to replace it. Open Food Facts has no native push/webhook event source — this project's "stream" is a poll-based simulation of one (sorting by `last_modified_t` and detecting deltas since the last poll), which is stated plainly here rather than implying a genuine push-based event source was found. The producer and consumer were both proven, mid-build, against real Open Food Facts `503` outages: the retry-with-backoff logic recovered automatically, and when retries were exhausted, the pipeline failed gracefully (a clean logged message and proper resource cleanup) instead of crashing with an unhandled traceback.

**New infrastructure for this stage:**
```sql
CREATE TABLE raw.producer_state (
    id SERIAL PRIMARY KEY,
    last_polled_at TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01'
);
INSERT INTO raw.producer_state (last_polled_at) VALUES ('1970-01-01');

CREATE TABLE raw.streamed_products (
    code TEXT PRIMARY KEY,
    raw_json JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

## How I Used AI Tools

This project used two genuinely different kinds of AI assistance, and this section separates them deliberately.

**Ollama (local LLM), as pipeline infrastructure.** `llama3.2`, running locally, is a real, running part of this pipeline — it classifies product categories in `enrich.py` and drafts plain-English test-failure summaries in `triage.py`. It is not the paid Claude/Anthropic API. Every design decision around it (caching, batching, validation, fallback, cost reasoning, evaluation) is documented above and was made deliberately, not defaulted to.

**Claude, as mentor and code reviewer, not as a code generator.** Claude was used throughout this build to explain new concepts before use (Docker, dbt, the Anthropic/Ollama APIs, GitHub Actions, Kafka), review code and explain what was wrong and why, ask questions that forced reasoning through design trade-offs (LEFT vs INNER JOIN, auto-commit vs manual commit, Airflow vs a plain script, Kafka vs Redpanda), and give small hints or exact syntax for genuinely new APIs. Claude did not write the core logic of `ingest.py`, `enrich.py`, `producer.py`, `consumer.py`, or the dbt models — every line of that logic was written, debugged, and can be defended by Bharath. Infrastructure configuration (SQL DDL, dbt YAML test configs, `docker-compose.yml`, the CI workflow file) and prose drafts (this README, the design doc) were provided directly by Claude and then adapted, since these are not "pipeline logic" in the same sense and reviewing/adapting them is a normal, honest part of how this project was actually built.

## Status Log

*(Written at the end of each stage — three lines: what I built, what broke, what I learned.)*

### Stage 0

**What I built:** A GitHub repo with a Python/data-project `.gitignore`, a containerised local Postgres database running via Docker Compose, secrets handled through a gitignored `.env` with a committed `.env.example` template, and a design doc scoping the source, schema grain, refresh cadence, and where the LLM layer will and won't be used.

**What broke:** Docker Desktop initially failed because WSL2 wasn't installed; my first `.env` file silently saved empty because I didn't hit save in Notepad, which caused Postgres to start with blank credentials; and git refused to commit until I set my identity with `git config --global user.email/user.name`.

**What I learned:** Docker containers only expose ports to localhost by default, so local dev databases aren't internet-exposed; `.gitignore` has to be verified with `git status`, not just trusted to exist; and picking a data grain (one row per product vs. per product-per-country) needs to be driven by the actual question I want to answer, not decided arbitrarily first.

### Stage 1

**What I built:** An ingestion script that pulls English-language breakfast products from the Open Food Facts API, lands them raw into Postgres, automatically retries on failure with backoff, commits progress page-by-page, and is safe to re-run without crashing or duplicating data.

**What broke:** My first version re-inserted every product on every run instead of updating existing ones, so re-running the script duplicated data instead of being safe to repeat. I also originally had the script exit with failure on *any* error, even if some pages had already landed successfully — which would have stopped the whole downstream pipeline over a partial hiccup.

**What I learned:** Idempotency isn't automatic — it has to be designed in deliberately, in this case via `ON CONFLICT (code) DO UPDATE` so re-running the script updates existing rows instead of duplicating them. I also learned to distinguish total failure from partial failure: the exit condition became "fail only if zero rows were upserted AND the run errored," so a late-page failure after several successful pages doesn't block everything downstream from at least working with what did land.

### Stage 2

**What I built:** A dbt project connected to my local Postgres, with a staging model that types and cleans the raw JSON into proper columns, a marts model built on top for querying, an incremental materialisation on the staging layer, and auto-generated documentation with a lineage graph.

**What broke / what I learned:** dbt distinguishes between `source()` and `ref()` for the tables dbt itself builds — that distinction is what lets it construct the dependency graph automatically. Also, my incremental model has a real limitation: since my ingestion script updates `fetched_at` on every upsert even when content hasn't changed, my incremental filter would still reprocess every row rather than only genuinely new ones.

### Stage 3

**What I built:** A local-LLM enrichment layer classifying inconsistent `categories_tags` into clean categories, with caching, batching, and validation/fallback (see LLM Layer section above for the full detail). A quality-triage script: when a dbt test fails, the failure details (test name, error message, count of rows failing) are automatically fed to the locally-hosted LLM via Ollama, which generates a plain-English summary of what likely broke and why, written to `triage_report.md`. This is an assistive tool that helps a human quickly understand a failure without reading raw JSON — it does not replace the dbt tests themselves, and no automated action is taken based on its output. Model and column descriptions in the dbt project were first drafted using the locally-hosted LLM, then manually reviewed and corrected for accuracy before being added to the schema files.

**What broke:** My caching logic had a real bug, not just a typo: `get_cached_category` treated a fallback row (`model_name = 'fallback'`) as a valid cache hit. That meant if the model ever failed to classify a product once, that product was stuck at the fallback category `other` forever — every future run would see the cached fallback and skip retrying it. I also found that batching 5 products per LLM call produced a ~21% fallback rate, because the model lost track of items in larger batches. The first triage prompt included only the test name and a row count, so the report restated what an accepted-values test and its count. Tested on a deliberately induced failure, it named the right value and count, but misstated the direction of the failure

**What I learned:** A cache needs to distinguish between "this succeeded and shouldn't be recomputed" and "this failed and should be retried" — I fixed it by adding `AND model_name != 'fallback'` to the cache lookup, so failed items always get another chance on the next run instead of being silently and permanently wrong. Dropping the batch size from 5 to 3 took the fallback rate to 0% in testing — a concrete reminder that LLM reliability is sensitive to how much you ask it to do in one call, and that's worth tuning and measuring, not guessing at. The triage was tested on an induced accepted_values failure, and that the second report named the correct value and count but gave a partly wrong cause.

### Stage 4

**What I built:** A dbt test suite covering generic tests (`not_null`, `unique`, `relationships`, `accepted_values`), two custom singular tests (a physical range check on `sugars_100g`, and a category null-rate check), source freshness checks on `raw.products`, and a documented severity policy distinguishing what should fail the build from what should only warn.

**What broke:** My first instinct was to make every test a hard failure, including the category null-rate check — which would have broken the build every time enrichment simply hadn't caught up yet with freshly-ingested products, even though that's expected and temporary, not a real data problem.

**What I learned:** Not every test failure should have the same consequence. I set the null-rate check to `severity: warn` instead of a hard error, because a temporarily elevated null rate from enrichment lagging behind ingestion is expected behavior, not corruption — reserving hard failures for genuine structural problems like broken keys or impossible values.

### Stage 5

**What I built:** A `run_pipeline.py` orchestrator chaining ingestion → enrichment → `dbt run` → `dbt test` into one command, with failure-type-aware behavior (stop on total ingestion failure, continue past enrichment failure, stop before tests if `dbt run` fails), plus documentation of the failure-handling policy and a deliberate decision not to adopt Airflow/Dagster.

**What broke:** While testing this, Open Food Facts genuinely returned live `503` errors mid-run — not a simulated failure, a real outage. That accidentally proved both code paths for real: the pipeline correctly stopped on a total ingestion failure in one run, and correctly continued past a partial failure in another.

**What I learned:** Failure handling is only real once it's been tested against an actual failure, not just reasoned about. I also reasoned through why I didn't want Airflow here: it solves problems (cross-pipeline dependency management, team-shared visibility, complex backfills) that a single-person, single-pipeline project doesn't have — adding it would mean running and maintaining a scheduler and metadata database for no real benefit at this scale.

### Stage 6

**What I built:** A GitHub Actions CI workflow (`.github/workflows/ci.yml`) that lints with `ruff` and runs `dbt parse` on every push, without connecting to a live database or making any real API/LLM calls.

**What broke:** My first attempt at the workflow file lived inside `openfoodfacts_dbt/.github/`, which GitHub Actions silently ignores — it only recognizes workflows at the repository root. Ruff also caught real issues once I ran it: unsorted imports, a duplicate `import json`, `subprocess.run()` calls missing an explicit `check=` argument, and a broad `except Exception` in `ingest.py` that needed a justification comment rather than just silencing the linter.

**What I learned:** CI tooling has real placement conventions that aren't obvious until you hit them — GitHub only looks in one specific location. I also learned that a broad exception handler isn't automatically wrong; `ingest.py`'s outermost `except Exception` is intentional, since it's the last line of defense ensuring every run gets logged and rolled back cleanly regardless of failure type — the fix there was documenting *why*, via `# noqa: BLE001` with a comment, not just removing it to satisfy the linter.

### Stage 7

**What I built:** A restricted `bi_reader` Postgres role scoped only to the `marts` schema, connected to Power BI, with four real charts (category counts, average sugar by category, a sugar-value histogram, and allergen-presence via a DAX calculated column) and three findings written up from the actual data.

**What broke:** My first `CREATE ROLE` attempt silently lost the password during a terminal paste, so Power BI's first connection attempt failed authentication. I also briefly reached for the SQL Server connector in Power BI before realizing Postgres needed its own dedicated connector.

**What I learned:** "BI reads marts only" is stronger as an architectural guarantee than a written rule — confirming it meant actually connecting with the restricted role and seeing the navigator show only `marts.products`, nothing from `raw` or staging, not just trusting the `GRANT` statements were correct.

### Stage 8

**What I built:** A Redpanda broker running alongside Postgres in Docker, a producer that polls Open Food Facts by `last_modified_t` to detect genuinely new or edited products and publishes them as events to a `products-stream` topic (3 partitions), and a consumer that reads those events and writes them to a dedicated `raw.streamed_products` table — with retry-with-backoff on the producer, manual Kafka offset commits only after a successful Postgres write, and graceful `try/except/finally` failure handling on both sides.

**What broke:** Open Food Facts returned real `503` outages three separate times while I was building and testing this stage. Early on, before I added retry logic to the producer, one of those outages crashed the script with a raw traceback and left the database connection open. I also had a genuine design bug, not just a typo: my `.env` file had drifted out of sync with the actual Postgres role baked into the Docker volume (`off_user` vs. what `.env` said), which took real debugging to track down via `docker exec ... env` rather than guessing.

**What I learned:** The choice between Kafka's auto-commit and manual-commit offset strategies is a real trade-off, not a default to accept blindly — auto-commit risks silently losing a message forever if a crash happens between reading it and finishing the write, while manual commit (after the write succeeds) can cause a duplicate reprocess, which is harmless here specifically because my Postgres write is an idempotent upsert. I chose manual commit deliberately once I reasoned through which failure mode was actually worse for a data pipeline. I also learned that Docker volumes persist credentials from whenever they were first initialized — editing `.env` afterward doesn't retroactively change a role that already exists inside the database.

## Dashboard

![Power BI dashboard](docs/dashboard/dashboard.png)
