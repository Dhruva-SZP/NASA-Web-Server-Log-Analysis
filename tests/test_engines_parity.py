"""Integration tests verifying PySpark MapReduce vs Python Counter/heapq parity."""

from backend.baseline_engine import run_baseline_benchmark, verify_parity
from backend.config import DEFAULT_LOOKUP_URLS, resolve_dataset_paths
from backend.spark_engine import run_spark_benchmark, spark_manager


def test_spark_and_baseline_parity_on_sample():
    paths = resolve_dataset_paths("sample")
    urls = list(DEFAULT_LOOKUP_URLS)

    spark_res = run_spark_benchmark(paths, urls, top_k=5, repeat_lookup=1, include_raw_check=True)
    baseline_res = run_baseline_benchmark(paths, urls, top_k=5, repeat_lookup=1)
    parity = verify_parity(spark_res, baseline_res)

    assert all(p["passed"] for p in parity), f"Parity mismatch: {parity}"
    assert spark_res["url_lookup"]["/images/this-page-does-not-exist.html"] == 0
    assert spark_res["malformed_lines"] == 3
    assert spark_res["valid_requests"] == 3000

    # Raw-text independent verification should agree with Spark lookup
    for u in urls:
        assert spark_res["url_lookup"][u] == spark_res["raw_check"][u]


def test_live_pyspark_lookup_single_and_batch():
    paths = resolve_dataset_paths("sample")
    single = spark_manager.live_url_lookup("sample", paths, ["/ksc.html"])
    assert len(single["results"]) == 1
    assert single["results"][0]["hits"] > 0

    absent = spark_manager.live_url_lookup("sample", paths, ["/nonexistent-url-42.html"])
    assert absent["results"][0]["hits"] == 0
    assert absent["results"][0]["present"] is False
