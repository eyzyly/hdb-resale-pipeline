# hdb-resale-pipeline

Daily ingestion of HDB resale flat prices (data.gov.sg) into month-partitioned parquet.
Architecture, scheduling, schema drift and idempotency: see [SPEC.md](SPEC.md).

```sh
uv sync
uv run python hdb_resale_pipeline.py --month 2024-01   # -> data/out/hdb_resale/resale_flat_prices/month=2024-01/
uv run python hdb_resale_pipeline.py                   # current month (Asia/Singapore)
uv run pytest                                          # offline tests
```

- Pipeline: `hdb_resale_pipeline.py` (dlt `rest_api` source, filesystem destination)
- Config: `.dlt/config.toml` (retry/backoff settings, file layout)
- Schedule: `.github/workflows/daily-hdb-resale.yml` (daily 01:00 UTC, manual backfill)
- CI: `.github/workflows/ci.yml` (offline tests on push to main and pull requests)
- Schema baseline: `.dlthub/schemas/hdb_resale.schema.yaml`
- `HDB_OUTPUT_URL=s3://bucket/path` redirects output to object storage (production)
