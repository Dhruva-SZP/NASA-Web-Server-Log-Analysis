"""Single-machine Python baseline using collections.Counter and heapq."""

from __future__ import annotations

import gzip
import heapq
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from backend.parser import (
    classify_url_category,
    inspect_line,
    parse_line_basic,
    parse_line_rich,
)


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

    t1 = time.perf_counter()
    top_urls: list[tuple[str, int]] = []
    top_hosts: list[tuple[str, int]] = []
    for _ in range(repeat_lookup):
        top_urls = heapq.nsmallest(top_k, url_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        top_hosts = heapq.nsmallest(top_k, host_counts.items(), key=lambda kv: (-kv[1], kv[0]))
    topk_time = (time.perf_counter() - t1) / repeat_lookup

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


def build_rich_python_analytics(
    log_paths: list[Path],
    sample_malformed_limit: int = 80,
) -> dict[str, Any]:
    """Compute rich log analytics purely in Python (used for serverless custom uploads)."""
    t0 = time.perf_counter()
    url_agg: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0, 0])
    host_agg: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
    status_counts: Counter[int] = Counter()
    method_counts: Counter[str] = Counter()
    daily_agg: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
    hourly_agg: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
    malformed_samples: list[dict[str, Any]] = []

    total_lines = 0
    valid_requests = 0
    total_bytes = 0

    for path in log_paths:
        with _open_log(path) as handle:
            for line in handle:
                total_lines += 1
                clean = line.rstrip("\r\n")
                rec = parse_line_rich(clean)
                if rec is None:
                    if len(malformed_samples) < sample_malformed_limit:
                        malformed_samples.append(inspect_line(clean))
                    continue

                host, method, url, status, b_sent, day_str, hour_str = rec
                valid_requests += 1
                total_bytes += b_sent

                u = url_agg[url]
                u[0] += 1
                if 200 <= status < 300:
                    u[1] += 1
                elif 300 <= status < 400:
                    u[2] += 1
                elif status == 404:
                    u[3] += 1
                elif status >= 400:
                    u[4] += 1
                u[5] += b_sent

                h = host_agg[host]
                h[0] += 1
                if status == 404:
                    h[1] += 1
                h[2] += b_sent

                status_counts[status] += 1
                method_counts[method] += 1

                if day_str != "unknown":
                    d = daily_agg[day_str]
                    d[0] += 1
                    if status == 404:
                        d[1] += 1
                    d[2] += b_sent

                hr = hourly_agg[hour_str]
                hr[0] += 1
                if status == 404:
                    hr[1] += 1
                hr[2] += b_sent

    count_404 = int(status_counts.get(404, 0))
    elapsed_sec = time.perf_counter() - t0

    return {
        "spark_version": "Python Fallback",
        "cores": 1,
        "elapsed_sec": round(elapsed_sec, 4),
        "summary": {
            "total_lines": total_lines,
            "valid_requests": valid_requests,
            "malformed_lines": total_lines - valid_requests,
            "distinct_urls": len(url_agg),
            "distinct_hosts": len(host_agg),
            "count_404": count_404,
            "error_rate_404": round((100.0 * count_404 / valid_requests) if valid_requests else 0.0, 4),
            "total_bytes": total_bytes,
        },
        "url_rows": [
            (url, v[0], v[1], v[2], v[3], v[4], v[5], classify_url_category(url))
            for url, v in url_agg.items()
        ],
        "host_rows": [(host, v[0], v[1], v[2]) for host, v in host_agg.items()],
        "status_rows": sorted([(int(k), int(v)) for k, v in status_counts.items()], key=lambda x: x[0]),
        "method_rows": sorted([(str(k), int(v)) for k, v in method_counts.items()], key=lambda x: -x[1]),
        "daily_rows": sorted([(k, v[0], v[1], v[2]) for k, v in daily_agg.items()], key=lambda x: x[0]),
        "hourly_rows": sorted([(k, v[0], v[1], v[2]) for k, v in hourly_agg.items()], key=lambda x: x[0]),
        "malformed_samples": malformed_samples,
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
