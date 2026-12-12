"""Single-machine Python baseline using collections.Counter and heapq."""

from __future__ import annotations

import gzip
import heapq
import time
from collections import Counter
from pathlib import Path
from typing import Any

from backend.parser import parse_line_basic


def _open_log(path: Path):
    """Open plain text or gzipped log file for streaming line iteration."""
    if path.suffix.lower() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return open(path, "r", encoding="utf-8", errors="replace")


def run_baseline_benchmark(
    log_paths: list[Path],
    lookup_urls: list[str],
    top_k: int = 10,
    repeat_lookup: int = 3,
) -> dict[str, Any]:
    """Run single-machine Counter + heapq counting, Top-K ranking, and URL lookup."""
    t0 = time.perf_counter()
    url_counts: Counter[str] = Counter()
    host_counts: Counter[str] = Counter()
    count_404 = 0
    valid_requests = 0
    total_lines = 0

    for path in log_paths:
        with _open_log(path) as handle:
            for line in handle:
                total_lines += 1
                rec = parse_line_basic(line.rstrip("\r\n"))
                if rec is None:
                    continue
                host, url, status = rec
                valid_requests += 1
                url_counts[url] += 1
                host_counts[host] += 1
                if status == 404:
                    count_404 += 1

    count_time = time.perf_counter() - t0

    # Top-K using heapq.nsmallest with (-count, key) tie-breaker matching Spark takeOrdered
    t1 = time.perf_counter()
    for _ in range(repeat_lookup):
        top_urls = heapq.nsmallest(top_k, url_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        top_hosts = heapq.nsmallest(top_k, host_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    topk_time = (time.perf_counter() - t1) / repeat_lookup

    # URL lookup using dict/Counter.get(u, 0)
    t2 = time.perf_counter()
    lookup_result: dict[str, int] = {}
    for _ in range(repeat_lookup):
        lookup_result = {u: int(url_counts.get(u, 0)) for u in lookup_urls}
    lookup_time = (time.perf_counter() - t2) / repeat_lookup

    return {
        "engine": "python_counter_heapq",
        "total_lines": total_lines,
        "valid_requests": valid_requests,
        "malformed_lines": total_lines - valid_requests,
        "distinct_urls": len(url_counts),
        "distinct_hosts": len(host_counts),
        "count_404": count_404,
        "error_rate_404": (100.0 * count_404 / valid_requests) if valid_requests else 0.0,
        "top_urls": [{"url": u, "hits": h} for u, h in top_urls],
        "top_hosts": [{"host": host, "hits": h} for host, h in top_hosts],
        "url_lookup": lookup_result,
        "timings": {
            "count_sec": round(count_time, 6),
            "topk_sec": round(topk_time, 6),
            "lookup_sec": round(lookup_time, 8),
        },
    }


def verify_parity(spark_res: dict[str, Any], baseline_res: dict[str, Any]) -> list[dict[str, Any]]:
    """Verify mathematical equivalence between PySpark MapReduce and Python Counter/heapq."""
    checks = [
        ("Valid request count", spark_res["valid_requests"] == baseline_res["valid_requests"]),
        ("Distinct URLs", spark_res["distinct_urls"] == baseline_res["distinct_urls"]),
        ("Distinct hosts", spark_res["distinct_hosts"] == baseline_res["distinct_hosts"]),
        ("HTTP 404 count", spark_res["count_404"] == baseline_res["count_404"]),
        ("Top-K URLs", spark_res["top_urls"] == baseline_res["top_urls"]),
        ("Top-K hosts", spark_res["top_hosts"] == baseline_res["top_hosts"]),
        ("URL lookup counts", spark_res["url_lookup"] == baseline_res["url_lookup"]),
    ]
    return [{"check": name, "passed": bool(passed)} for name, passed in checks]
