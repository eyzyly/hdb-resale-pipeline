# HDB Resale Flat Prices: ingestion specification

Daily, unattended ingestion of HDB resale transactions from data.gov.sg into month-partitioned
parquet, ready for idempotent loading into Snowflake.
This implementation can only extract data from Jan-2017 onwards.

## 1. Scope and source

| | |
|---|---|
| Dataset | "Resale flat prices based on registration date from Jan-2017 onwards" (`d_8b84c4ee58e3cfc0ece0d773c8ca6abc`) |
| Endpoint | `GET https://data.gov.sg/api/action/datastore_search` with `resource_id`, `filters={"month":"YYYY-MM"}`, `limit`, `offset` |
| Auth | None required. Optional `x-api-key` header (documented by data.gov.sg; secret `sources.hdb_resale.api_key`) for higher rate limits |
| Grain | One row per transaction; `_id` (int) is the stable row id and is the primary key |
| Volume | ~2-3k rows per month; page size 5000, so **one request per month** |
| Unit of work | **One month.** A run is `python hdb_resale_pipeline.py --month YYYY-MM` |

Response envelope: `{"success": true, "result": {"records": [...], "total": N, "_links": {...}}}`.
All business fields are strings in the API (including prices and dates).

## 2. Architecture

```
 GitHub Actions cron (01:00 UTC)
        |
        v
 hdb_resale_pipeline.py  (dlt: extract -> normalize -> load)
   1. extract   rest_api source, offset paginator, month filter, retry/backoff
   2. normalize unwrap result.records, apply column types, no child tables
   3. load      filesystem destination -> parquet at a deterministic path
        |
        v
 {bucket}/hdb_resale/resale_flat_prices/month=YYYY-MM/resale_flat_prices.parquet
        |   (production only, section 7)
        v
 Snowflake: external stage -> COPY INTO staging -> MERGE on _id
```

Why dlt: pagination, retries, typing, schema tracking and parquet writing are solved
primitives, so the repo contains only the API-specific configuration. The pipeline is one
declarative `RESTAPIConfig`.

### Flattening
The payload is already flat per record, so flattening means (a) unwrapping the envelope with
`data_selector: result.records`, dropping `success`, `_links`, `fields`, and (b)
`max_table_nesting=0`, which guarantees nested values could never fan out into child tables.
Numeric strings are cast with explicit column hints: `resale_price`, `floor_area_sqm` ->
double; `lease_commence_date`, `_id` -> bigint. `remaining_lease` stays text ("53 years 06
months").

### Pagination
Explicit offset paginator (`limit=5000`, `offset`, `total_path=result.total`). It stops when
`offset >= total` or on an empty page. 5000 rows/page was verified to be accepted by the API
(the docs state no maximum), and the paginator still follows `total` if a month ever outgrows
one page. It is explicit on purpose: auto-detected paginators
can loop forever in unattended runs.

### Rate limiting and retries
data.gov.sg limits the datastore search API per 10-second fixed window, by key tier
(per the official API Rate Limits page):

| Tier | Datastore Search |
|---|---|
| No API key | 4 requests / 10s |
| Developer key | 8 requests / 10s |
| Production key | 20 requests / 10s |

Exceeding it returns HTTP 429. Observed against the live API (no key): 4 requests succeed,
the next ones return 429 **with no `Retry-After` header**, so the client cannot be told how
long to wait and must back off by itself.

Request budget: one month = 1 request. The default run is 1 request; on days 1-3 (two
months) it is 2, spaced 11s apart by the workflow. A 10-month backfill is 10 requests over
~2 minutes. All of it fits the **no-key** tier, so the API key is optional: it only adds
headroom. Code is identical for every tier; the key is picked up from config and sent as
`x-api-key`. (Not tested live: I had no key, and the server silently ignores an invalid one.)

Three layers:
1. **Pacing.** One request per month and an 11s gap between months keep the run under the
   4 / 10s window instead of relying on errors.
2. **Per request (dlt HTTP client).** Retries HTTP 429, 5xx, timeouts and connection errors
   up to `request_max_attempts=8`, waiting `request_backoff_factor * 2^(attempt-1)` seconds
   (2, 4, 8, 16, ... capped), and honours `Retry-After` if a server ever sends one. Since
   the 10s window is fixed, a throttled call succeeds by the 3rd-4th retry (cumulative
   2+4+8 = 14s). Configured in `.dlt/config.toml`; a test proves the waits double against a
   fake server that 429s without `Retry-After`.
3. **Per run (scheduler).** The workflow re-runs a failed month up to 3 times with a
   60s/120s outer backoff, for outages longer than the per-request budget.

HTTP 200 with `"success": false` is treated as a failure (it would otherwise look like an
empty result).

## 3. Scheduling and operations

- **Schedule:** `.github/workflows/daily-hdb-resale.yml`, cron `0 1 * * *` (09:00 SGT). Any
  scheduler would do (Airflow, cron, dltHub jobs); the contract is just "run the CLI daily".
- **Valid months:** `YYYY-MM`, from 2017-01 (where the dataset starts) up to the current
  Singapore month. Enforced by `validate_month()` in the script and by the workflow's
  up-front check.
- **Which months:** current Singapore month; on days 1-3 also the previous month, because
  corrections and late registrations land around month boundaries. Re-loading is free
  because the load is idempotent.
- **No overlap:** `concurrency` group serialises runs; `timeout-minutes: 30`.
- **Backfill / replay:** `workflow_dispatch` with `months="2017-01 2017-02 ..."`, or locally
  `--month`. Safe to repeat.
- **Failure alerting:** a failed scheduled run notifies the repo owner (GitHub default);
  a final `if: failure()` step is the hook for Slack/PagerDuty.
- **Secrets:** none required. `DATA_GOV_SG_API_KEY` (optional) is a repository secret mapped
  to dlt's env-var config. Production S3 access uses OIDC to an IAM role, no static keys.
- **Observability:** logs (rows loaded, load package id), the parquet artifact (14 days),
  dlt's `_dlt_loads` metadata table per load, and the schema-drift warning step.
- **Suggested monitors** (not implemented): freshness (newest `month` file older than 2
  days), row-count vs API `total` (already available in the run), month with 0 rows after
  the 5th.
- **Runbook:** (1) run failed -> read the Actions log; a 429 storm means rerun later or set
  the API key. (2) Type-change failure -> section 4. (3) Anything else -> rerun the month
  with `workflow_dispatch`; it is safe.

## 4. Schema drift

| Change in API | Behaviour | Why |
|---|---|---|
| New column | **Evolve**: loaded into parquet, flagged in the run as a `::warning::` by `scripts/check_schema_drift.py`, visible as a diff against the committed baseline | Don't drop new data; don't page anyone at 9am |
| Column missing | Loaded as null; flagged by the same warning | Parquet column simply absent, downstream sees null |
| Type change (e.g. price no longer numeric) | **Run fails** (`data_type: freeze`) | Silent coercion into `resale_price__v_text` variant columns is how warehouses rot |
| New nested structure | Cannot create tables (`max_table_nesting=0`); stays a JSON text column | Keeps the output single-table |
| Envelope change (`records` renamed) | Zero rows extracted: logged as a warning, exit 0, no file written (existing data is safe). **Not** a hard failure | Indistinguishable from "month not published yet"; caught by the freshness monitor (section 3), which is suggested but not implemented |

The baseline schema is committed at `.dlthub/schemas/hdb_resale.schema.yaml`. This matters
because CI runners are ephemeral and have no pipeline state to compare against. After a
reviewed change: copy the run's exported schema
(`.dlthub/schemas/export/hdb_resale.schema.yaml`) over the baseline and commit it.
In Snowflake the target gets `ALTER TABLE ... ADD COLUMN` for the new column (or
`ENABLE_SCHEMA_EVOLUTION`) before/with the next MERGE.

## 5. Idempotency

Idempotency is guaranteed at three levels, so re-running any month any number of times
yields the same end state:

1. **Extract:** a month is a pure function of the API. The server-side `month` filter
   makes the run stateless: no cursor or "last run" state to corrupt, so no state is
   needed on ephemeral runners.
2. **Landing file:** deterministic path `.../month=YYYY-MM/resale_flat_prices.parquet`.
   A re-run overwrites that one file; other months are untouched. Write disposition is
   `append` on this fixed path: `replace` would delete every month's file.
   Verified on the live API: running 2024-01 twice leaves one file with 2,621 rows and
   2,621 unique `_id`s; running 2024-02 does not touch 2024-01.
3. **Warehouse:** `MERGE ... ON _id` (or delete-month-then-insert in a transaction), so a
   retry or a repeated COPY never duplicates rows.

Caveats, stated honestly:
- Re-run files are **logically identical, not byte-identical**: dlt stamps `_dlt_load_id`
  and `_dlt_id` (lineage columns) per run. Downstream keys on `_id`, never `_dlt_id`.
- A month that returns 0 rows writes nothing, so an existing file is never replaced by an
  empty one. If HDB ever retracts an entire month, that needs a manual decision.
- dlt also writes one small metadata file per run into `_dlt_loads/` beside the data, so
  that folder grows by a file per run. The data files do not.
- Local overwrite is not atomic against concurrent readers. The workflow's `concurrency`
  group prevents concurrent writers; object stores (S3) overwrite objects atomically.

## 6. Failure modes

| Failure | Result |
|---|---|
| 429 / 5xx / timeout | Retried with exponential backoff, then outer re-run (up to 3x), then red run + alert |
| Partial pagination (crash mid-way) | Nothing is loaded: the load step only starts after a full extract; the file is not touched |
| API returns `success:false` | Run fails |
| Duplicate trigger (manual + cron) | Serialised by `concurrency`; second run overwrites the same file with the same data |
| Invalid month (not `YYYY-MM`, before 2017-01, or in the future) | Rejected before any API call: the workflow vets every requested month first (`--check`) and fails with an `::error::` annotation, so a bad backfill list loads nothing. Without this a pre-2017 month returned 0 rows and the run looked green |
| Month not published yet | Warning, exit 0, no file |
| Type drift | Run fails, baseline unchanged |

## 7. Production Snowflake loading strategy

Implemented as comments in `hdb_resale_pipeline.py` (`run()`), summarised here.

1. **Land** the parquet in S3 by setting `HDB_OUTPUT_URL=s3://bucket/hdb` (same layout).
2. **Stage:** external stage over the table prefix via a storage integration (IAM role).
3. **COPY** the month's prefix into a transient staging table (`MATCH_BY_COLUMN_NAME`,
   `FORCE=TRUE` because the file is overwritten in place and Snowflake's 64-day load
   metadata would otherwise skip it).
4. **MERGE** into the target on `_id` in one transaction (alternative: delete-month +
   insert, which also removes retracted rows).
5. Ops: small dedicated warehouse with `AUTO_SUSPEND=60`, least-privilege loader role,
   clustering on `month`. Shortcut: dlt's `snowflake` destination with
   `write_disposition="merge"`, `primary_key="_id"` does 2-4 itself.

## 8. Testing

`uv run pytest` runs offline against a local fake API: multi-page pagination, 429 backoff,
idempotent re-run with other months untouched, empty-month no-clobber, new-column evolution,
type-change failure, and input validation. Tests run in their own CI workflow (`.github/workflows/ci.yml`, on every push to `main`
and every pull request), fully decoupled from the daily ingest: a failing or flaky test can
never stop the load, and the daily job spends no time on tests. The 429 test runs without `Retry-After` (as the real API
behaves) and asserts the waits grow; the type-change test asserts the run fails and the
existing file is left byte-for-byte untouched.

## 9. Assumptions and trade-offs

- The API's `total` for a month is stable during a run. Pages are fetched sequentially; a
  row inserted mid-run could shift an offset page. Acceptable at this volume and corrected
  by the next day's re-run.
- Month granularity; no row-level incremental cursor, because months are small and the
  dataset has no reliable `updated_at`.
- This repo does not deploy anything. The Snowflake steps and S3 landing are documented
  and parameterised (`HDB_OUTPUT_URL`) but not executed.
- Output is written under `data/out/hdb_resale/`; dlt's own metadata folders
  (`_dlt_loads`, `_dlt_version`, `_dlt_pipeline_state`) live beside it.
