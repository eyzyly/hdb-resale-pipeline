"""Offline tests: a local fake data.gov.sg server, no network, no real sleeps for long."""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import pyarrow.parquet as pq
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

import hdb_resale_pipeline as mod

FIELDS = ["month", "town", "flat_type", "block", "street_name", "storey_range",
          "floor_area_sqm", "flat_model", "lease_commence_date", "remaining_lease", "resale_price"]


def make_rows(month: str, n: int, extra: dict | None = None, price_type=str):
    return [
        {"_id": i, "month": month, "town": "ANG MO KIO", "flat_type": "3 ROOM", "block": str(i),
         "street_name": "ANG MO KIO AVE 4", "storey_range": "01 TO 03", "floor_area_sqm": "67.00",
         "flat_model": "New Generation", "lease_commence_date": "1978",
         "remaining_lease": "53 years", "resale_price": price_type(300000 + i), **(extra or {})}
        for i in range(1, n + 1)
    ]


class FakeApi:
    """Serves datastore_search; `fail_first` 429s (Retry-After optional) before answering."""

    def __init__(self):
        self.rows: dict[str, list] = {}
        self.fail_first = 0
        self.retry_after: str | None = "0"  # None = omit the header, like data.gov.sg does
        self.requests: list[dict] = []
        self.times: list[float] = []
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
                outer.requests.append(q)
                outer.times.append(time.monotonic())
                if outer.fail_first > 0:
                    outer.fail_first -= 1
                    self.send_response(429)
                    if outer.retry_after is not None:
                        self.send_header("Retry-After", outer.retry_after)
                    self.end_headers()
                    return
                month = json.loads(q["filters"])["month"]
                rows = outer.rows.get(month, [])
                off, lim = int(q.get("offset", 0)), int(q["limit"])
                body = json.dumps({"success": True, "result": {
                    "records": rows[off:off + lim], "total": len(rows), "limit": lim}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

        self.server = HTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_port}/"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def api(monkeypatch, tmp_path):
    a = FakeApi()
    monkeypatch.setattr(mod, "BASE_URL", a.url)
    monkeypatch.setattr(mod, "PAGE_SIZE", 10)
    monkeypatch.setenv("HDB_OUTPUT_URL", (tmp_path / "out").as_uri())
    # isolated pipeline state + schema baseline per test
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RUNTIME__REQUEST_BACKOFF_FACTOR", "0.01")
    monkeypatch.setenv("SOURCES__HDB_RESALE__RESOURCE_ID", "d_test")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__LAYOUT",
                       "{table_name}/month={month}/{table_name}.{ext}")
    yield a
    a.server.shutdown()


def parquet(tmp_path, month):
    return tmp_path / "out" / "hdb_resale" / "resale_flat_prices" / f"month={month}" / "resale_flat_prices.parquet"


def test_paginates_and_flattens(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 25)
    assert mod.run("2024-01") == 25
    t = pq.read_table(parquet(tmp_path, "2024-01"))
    assert t.num_rows == 25
    assert [r["offset"] for r in api.requests if "offset" in r][:3] == ["0", "10", "20"]
    assert "records" not in t.column_names  # envelope unwrapped, no nested columns
    assert str(t.schema.field("resale_price").type) == "double"
    assert str(t.schema.field("lease_commence_date").type) == "int64"


def test_retries_429_with_backoff(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 5)
    api.fail_first = 3
    assert mod.run("2024-01") == 5
    assert len(api.requests) >= 4  # 3 throttled + at least one success


def test_exponential_backoff_without_retry_after(api, tmp_path, monkeypatch):
    """data.gov.sg sends NO Retry-After on 429, so the exponential wait is all we have."""
    monkeypatch.setenv("RUNTIME__REQUEST_BACKOFF_FACTOR", "0.1")  # waits ~0.1, 0.2, 0.4, 0.8s
    api.rows["2024-01"] = make_rows("2024-01", 5)
    api.retry_after = None
    api.fail_first = 4
    assert mod.run("2024-01") == 5
    gaps = [b - a for a, b in zip(api.times, api.times[1:])]
    assert len(gaps) >= 4
    # waits double each time (0.1 -> 0.2 -> 0.4 -> 0.8s), so they must be strictly increasing
    assert gaps[0] < gaps[1] < gaps[2] < gaps[3], gaps
    assert gaps[3] >= 0.6, gaps  # the last throttled retry waited ~0.8s, not ~0


def test_idempotent_rerun_and_other_months_untouched(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 15)
    api.rows["2024-02"] = make_rows("2024-02", 7)
    mod.run("2024-01")
    mod.run("2024-02")
    mod.run("2024-01")  # re-run
    t1 = pq.read_table(parquet(tmp_path, "2024-01"))
    assert t1.num_rows == 15
    assert len(set(t1.column("_id").to_pylist())) == 15  # no duplicates
    assert pq.read_table(parquet(tmp_path, "2024-02")).num_rows == 7
    assert len(list((tmp_path / "out").rglob("*.parquet"))) == 2


def test_empty_month_does_not_clobber(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 5)
    mod.run("2024-01")
    api.rows["2024-01"] = []
    assert mod.run("2024-01") == 0
    assert pq.read_table(parquet(tmp_path, "2024-01")).num_rows == 5


def test_new_column_evolves(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 5)
    mod.run("2024-01")
    api.rows["2024-01"] = make_rows("2024-01", 5, extra={"new_field": "x"})
    mod.run("2024-01")
    assert "new_field" in pq.read_table(parquet(tmp_path, "2024-01")).column_names


def test_type_change_fails_loudly(api, tmp_path):
    api.rows["2024-01"] = make_rows("2024-01", 5)
    mod.run("2024-01")
    api.rows["2024-01"] = make_rows("2024-01", 5)
    api.rows["2024-01"][0]["resale_price"] = "not-a-number"
    before = parquet(tmp_path, "2024-01").read_bytes()
    with pytest.raises(PipelineStepFailed):
        mod.run("2024-01")
    assert parquet(tmp_path, "2024-01").read_bytes() == before  # good file untouched


@pytest.mark.parametrize("bad", ["2010-01", "2016-12", "2024-13", "2024-1", "24-01", "", "2024-01-01", "abcd-ef"])
def test_rejects_invalid_months(bad):
    with pytest.raises(ValueError):
        mod.validate_month(bad)
    with pytest.raises(SystemExit) as exc:
        mod.main(["--month", bad, "--check"])
    assert exc.value.code == 2


def test_rejects_future_month():
    nxt = mod.pendulum.now("Asia/Singapore").add(months=1).format("YYYY-MM")
    with pytest.raises(ValueError, match="future"):
        mod.validate_month(nxt)


@pytest.mark.parametrize("ok", ["2017-01", "2024-01"])
def test_accepts_valid_months(ok):
    assert mod.validate_month(ok) == ok
    assert mod.main(["--month", ok, "--check"]) == 0
    assert mod.validate_month(mod.pendulum.now("Asia/Singapore").format("YYYY-MM"))


def test_run_never_calls_api_for_invalid_month(api):
    with pytest.raises(Exception):
        mod.run("2010-01")
    assert api.requests == []  # failed before any network request
