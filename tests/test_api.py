"""FastAPI endpoint tests using TestClient and SQLite index on sample dataset."""

from pathlib import Path
import pytest
from fastapi.testclient import TestClient

from backend.app import app
from backend.baseline_engine import run_baseline_benchmark, verify_parity
from backend.config import DEFAULT_LOOKUP_URLS, resolve_dataset_paths
from backend.spark_engine import build_rich_spark_analytics, run_spark_benchmark
from backend.storage import get_dataset_overview, save_analytics, save_benchmark


@pytest.fixture(scope="module", autouse=True)
def ensure_sample_indexed():
    if get_dataset_overview("sample") is None:
        paths = resolve_dataset_paths("sample")
        analytics = build_rich_spark_analytics(paths)
        save_analytics("sample", "Sample NASA Trace", analytics)
        sp = run_spark_benchmark(paths, list(DEFAULT_LOOKUP_URLS), top_k=10, repeat_lookup=1)
        py = run_baseline_benchmark(paths, list(DEFAULT_LOOKUP_URLS), top_k=10, repeat_lookup=1)
        save_benchmark("sample", 10, sp, py, verify_parity(sp, py))


def test_health_and_datasets():
    with TestClient(app) as client:
        res = client.get("/api/health")
        assert res.status_code == 200
        assert res.json()["status"] == "ok"

        ds = client.get("/api/datasets")
        assert ds.status_code == 200
        ids = [d["id"] for d in ds.json()["datasets"]]
        assert "sample" in ids


def test_lookup_indexed_and_absent_zero_hits():
    with TestClient(app) as client:
        res = client.post(
            "/api/lookup",
            json={
                "dataset_id": "sample",
                "urls": ["/ksc.html", "/images/this-page-does-not-exist.html"],
                "mode": "indexed",
            },
        )
        assert res.status_code == 200
        items = {row["url"]: row for row in res.json()["results"]}
        assert items["/ksc.html"]["hits"] > 0
        assert items["/ksc.html"]["present"] is True
        assert items["/images/this-page-does-not-exist.html"]["hits"] == 0
        assert items["/images/this-page-does-not-exist.html"]["present"] is False


def test_lookup_live_pyspark_endpoint():
    with TestClient(app) as client:
        res = client.post(
            "/api/lookup",
            json={
                "dataset_id": "sample",
                "urls": ["/ksc.html", "/definitely-missing-path.html"],
                "mode": "pyspark_live",
            },
        )
        assert res.status_code == 200
        body = res.json()
        assert body["mode"] == "pyspark_rdd_lookup"
        items = {row["url"]: row for row in body["results"]}
        assert items["/ksc.html"]["hits"] > 0
        assert items["/definitely-missing-path.html"]["hits"] == 0


def test_overview_topk_and_inspect_line():
    with TestClient(app) as client:
        ov = client.get("/api/overview?dataset=sample")
        assert ov.status_code == 200
        assert ov.json()["summary"]["valid_requests"] == 3000

        top_u = client.get("/api/top-urls?dataset=sample&limit=5")
        assert top_u.status_code == 200
        assert len(top_u.json()["items"]) == 5

        top_h = client.get("/api/top-hosts?dataset=sample&limit=5")
        assert top_h.status_code == 200
        assert len(top_h.json()["items"]) == 5

        err404 = client.get("/api/errors/404?dataset=sample&limit=10")
        assert err404.status_code == 200

        ins = client.post("/api/inspect-line", json={"line": "bad line"})
        assert ins.status_code == 200
        assert ins.json()["valid"] is False


def test_precomputed_seeding_into_fresh_db(tmp_path):
    from backend.storage import get_dataset_overview, init_db, lookup_urls_indexed

    fresh_db = tmp_path / "vercel_cold_start.db"
    init_db(fresh_db)
    ov = get_dataset_overview("full", db_path=fresh_db)
    assert ov is not None
    assert ov["summary"]["valid_requests"] == 3461540
    res = lookup_urls_indexed(
        "full",
        ["/images/NASA-logosmall.gif", "/images/this-page-does-not-exist.html"],
        db_path=fresh_db,
    )
    assert res[0]["hits"] == 208798
    assert res[1]["hits"] == 0
