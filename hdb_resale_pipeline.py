"""Daily ingestion of HDB resale flat prices (data.gov.sg) into a local parquet file.

    uv run python hdb_resale_pipeline.py --month 2024-01     # one month
    uv run python hdb_resale_pipeline.py                     # current month (Asia/Singapore)

Design in one paragraph (details in SPEC.md): dlt's `rest_api` source pages through the
`datastore_search` endpoint with an explicit offset paginator, filtered server-side to one
month. dlt's HTTP client retries 429/5xx/timeouts with exponential backoff (settings in
.dlt/config.toml). Records are flat already, so "flattening" = unwrapping the JSON envelope
(`result.records`) and forbidding child tables. The destination is the dlt `filesystem`
destination with a deterministic layout, so each month always lands in the same file and a
re-run overwrites it: idempotent.
"""

import argparse
import json
import logging
import os
import re
import sys
from pathlib import Path
from typing import Any, Optional

import dlt
from dlt.common import pendulum
from dlt.sources.rest_api import RESTAPIConfig, rest_api_resources

logger = logging.getLogger("hdb_resale")

BASE_URL = "https://data.gov.sg/api/action/"
# Rate-limit budget: without an API key the datastore allows 4 requests / 10s (8 with a
# developer key, 20 with a production key). A month is ~2-3k rows, so 5000 rows/page means
# ONE request per month. 5000 was verified to be accepted; the docs state no maximum, so the
# paginator below still follows `total` in case a month ever exceeds one page.
PAGE_SIZE = 5000
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
# The dataset starts at 2017-01 ("Resale flat prices based on registration date from
# Jan-2017 onwards"). Earlier months exist in other datasets and would silently return 0 rows.
MIN_MONTH = "2017-01"


def validate_month(month: str) -> str:
    """Return `month` if it is a real, loadable month; raise ValueError otherwise.

    Valid = `YYYY-MM`, not before MIN_MONTH, not after the current month (Asia/Singapore).
    A bad month must fail loudly: an empty API result is otherwise indistinguishable from
    "not published yet" and a scheduled job would report success having loaded nothing.
    """
    if not isinstance(month, str) or not MONTH_RE.match(month):
        raise ValueError(f"month must be YYYY-MM (e.g. 2024-01), got {month!r}")
    current = pendulum.now("Asia/Singapore").format("YYYY-MM")
    if month < MIN_MONTH:  # zero-padded YYYY-MM compares correctly as a string
        raise ValueError(
            f"month {month} is before {MIN_MONTH}: this dataset only contains "
            f"transactions from {MIN_MONTH} onwards"
        )
    if month > current:
        raise ValueError(f"month {month} is in the future (current month is {current})")
    return month

# Schema-drift policy (SPEC.md "Schema drift"):
#  - new column  -> evolve: it is loaded and shows up as a diff against the committed schema
#  - new table   -> evolve (cannot happen with max_table_nesting=0, kept for completeness)
#  - type change -> freeze: the run FAILS loudly instead of silently creating variant columns
SCHEMA_CONTRACT = {"tables": "evolve", "columns": "evolve", "data_type": "freeze"}


@dlt.source(name="hdb_resale", max_table_nesting=0)
def hdb_resale_source(
    month: str = dlt.config.value,
    resource_id: str = dlt.config.value,
    api_key: Optional[str] = dlt.secrets.value,
) -> Any:
    """Resale flat transactions for one month.

    Args:
        month: Month to load, `YYYY-MM`.
        resource_id: data.gov.sg dataset id. Auto-loaded from config.toml.
        api_key: Optional data.gov.sg API key (higher rate limits). Auto-loaded from
            secrets.toml; the API works without it.
    """
    validate_month(month)

    client: dict[str, Any] = {"base_url": BASE_URL}
    if api_key:
        client["headers"] = {"x-api-key": api_key}

    config: RESTAPIConfig = {
        "client": client,
        "resources": [
            {
                "name": "resale_flat_prices",
                # `append` + a deterministic file path (see destination layout) is idempotent:
                # same month -> same file -> overwritten. NOT `replace`: on a filesystem
                # destination that deletes every file of the table, i.e. all other months.
                "write_disposition": "append",
                "primary_key": "_id",  # stable row id from data.gov.sg; used for MERGE downstream
                "endpoint": {
                    "path": "datastore_search",
                    "params": {
                        "resource_id": resource_id,
                        # server-side filter: the API only returns rows of this month
                        # (braces doubled: rest_api treats single {..} as a placeholder)
                        "filters": json.dumps({"month": month}).replace("{", "{{").replace("}", "}}"),
                        "limit": PAGE_SIZE,
                    },
                    # FLATTEN: unwrap {"success":..,"result":{"records":[...],"total":..}}
                    "data_selector": "result.records",
                    # Explicit paginator (never rely on auto-detection for unattended runs):
                    # stops when offset >= result.total, or on an empty page.
                    "paginator": {
                        "type": "offset",
                        "limit": PAGE_SIZE,
                        "offset_param": "offset",
                        "limit_param": "limit",
                        "total_path": "result.total",
                    },
                    # HTTP 429/5xx are retried with exponential backoff by dlt's client; an
                    # HTTP 200 with `success: false` would otherwise look like "no rows".
                    "response_actions": [
                        {"content": '"success":false', "action": "fail"},
                    ],
                },
                # The API sends numerics as strings ("288000", "44.00", "1978"); declare types
                # so parquet gets real numbers. `month` stays text (partition key + filter).
                "columns": {
                    "_id": {"data_type": "bigint", "nullable": False},
                    "resale_price": {"data_type": "double"},
                    "floor_area_sqm": {"data_type": "double"},
                    "lease_commence_date": {"data_type": "bigint"},
                },
            }
        ],
    }
    yield from rest_api_resources(config)


def run(month: str) -> int:
    """Load one month. Returns the number of rows extracted (0 = nothing published yet)."""
    pipeline = dlt.pipeline(
        pipeline_name="hdb_resale",
        dataset_name="hdb_resale",
        destination=dlt.destinations.filesystem(
            # Local default: ./data/out next to this file (a relative bucket_url would resolve
            # inside .dlt/data/<profile>/). Production points this at object storage, e.g.
            # HDB_OUTPUT_URL=s3://my-bucket/hdb  (credentials via dlt secrets / IAM role).
            bucket_url=os.environ.get("HDB_OUTPUT_URL") or (Path(__file__).parent / "data" / "out").as_uri(),
            # fills `{month}` in the layout from .dlt/config.toml
            extra_placeholders={"month": month},
        ),
        # Committed schema = baseline for drift detection. A fresh CI runner has no state,
        # so without this the "freeze" contract would have nothing to compare against.
        import_schema_path=".dlthub/schemas",
        export_schema_path=".dlthub/schemas/export",
    )
    load_info = pipeline.run(
        hdb_resale_source(month=month),
        loader_file_format="parquet",
        schema_contract=SCHEMA_CONTRACT,
    )
    load_info.raise_on_failed_jobs()

    rows = pipeline.last_trace.last_normalize_info.row_counts.get("resale_flat_prices", 0)
    if rows == 0:
        # Normal early in a month (HDB data lags). No file is written, so a previously
        # loaded file for this month is NOT clobbered with an empty one.
        logger.warning("No rows published for %s yet; nothing written.", month)
    else:
        logger.info("Loaded %d rows for %s: %s", rows, month, load_info)

    # ------------------------------------------------------------------------------------
    # PRODUCTION SNOWFLAKE LOADING STRATEGY (not executed here; see SPEC.md section 7)
    #
    # The parquet file above is the *landing* artifact. In production it is written to
    # object storage instead of ./data/out (just change `bucket_url` to s3://bucket/hdb/;
    # the layout stays the same), and Snowflake ingests it in three idempotent steps:
    #
    # 1. STAGE   External stage on s3://bucket/hdb/resale_flat_prices/ through a STORAGE
    #            INTEGRATION (IAM role, no keys in code). Parquet is self-describing, so
    #            no file format guesswork:
    #              CREATE STAGE hdb_stage URL='s3://bucket/hdb/resale_flat_prices/'
    #                STORAGE_INTEGRATION=s3_int FILE_FORMAT=(TYPE=PARQUET);
    #
    # 2. COPY    Load only this month's file into a TRANSIENT staging table. Scoping by
    #            path (month=YYYY-MM/) means a re-run re-copies the same file only:
    #              COPY INTO stg_resale_flat_prices
    #                FROM @hdb_stage/month=2024-01/
    #                MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE  -- tolerant of column order
    #                FORCE=TRUE;                            -- file was overwritten in place,
    #                                                       -- so bypass 64-day load metadata
    #
    # 3. MERGE   Upsert into the target on the natural key `_id` (one transaction), so a
    #            retry, a re-run, or a late correction by HDB never duplicates rows:
    #              MERGE INTO resale_flat_prices t USING stg_resale_flat_prices s
    #                ON t._id = s._id
    #                WHEN MATCHED THEN UPDATE SET ...
    #                WHEN NOT MATCHED THEN INSERT ...;
    #            (Alternative for month-sized batches: in one transaction
    #             DELETE FROM target WHERE month='2024-01'; INSERT ... SELECT FROM stg;
    #             this also removes rows HDB retracted, which MERGE alone would not.)
    #
    # Operations: dedicated small warehouse with AUTO_SUSPEND=60, a LOADER role with only
    # USAGE/INSERT/UPDATE on the target schema, cluster target by `month`, new columns
    # added via ALTER TABLE ... ADD COLUMN (or ENABLE_SCHEMA_EVOLUTION=TRUE with
    # MATCH_BY_COLUMN_NAME). Equivalent shortcut with dlt itself: destination="snowflake",
    # write_disposition="merge", primary_key="_id" does stage+COPY+MERGE for you.
    # ------------------------------------------------------------------------------------
    return rows


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Load HDB resale flat prices for one month.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="only validate --month (used by the workflow to vet every input first), then exit",
    )
    parser.add_argument(
        "--month",
        help="YYYY-MM to load (default: current month, Asia/Singapore)",
        default=pendulum.now("Asia/Singapore").format("YYYY-MM"),
    )
    args = parser.parse_args(argv)
    try:
        validate_month(args.month)
    except ValueError as e:
        parser.error(str(e))  # prints the reason and exits with status 2
    if args.check:
        return 0
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.month)
    return 0


if __name__ == "__main__":
    sys.exit(main())
