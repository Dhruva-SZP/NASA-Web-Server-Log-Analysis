"""PySpark MapReduce log analytics engine (map, reduceByKey, lookup, takeOrdered, filter)."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

from backend.config import PYSPARK_AVAILABLE, configure_spark_env
from backend.parser import (
    build_raw_check_pattern,
    classify_url_category,
    inspect_line,
    parse_line_basic,
    parse_line_rich,
)


def _require_pyspark() -> None:
    if not PYSPARK_AVAILABLE:
        raise RuntimeError(
            "Apache Spark (PySpark) is not installed in this serverless environment. "
            "Use Indexed Spark mode or run locally / via Docker for live Spark JVM jobs."
        )


def _add_agg6(
    a: tuple[int, int, int, int, int, int],
    b: tuple[int, int, int, int, int, int],
) -> tuple[int, int, int, int, int, int]:
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3], a[4] + b[4], a[5] + b[5])


def _emit_rich_records(record: tuple[str, str, str, int, int, str, str]):
    host, method, url, status, bytes_sent, date_str, hour_str = record
    c2 = 1 if 200 <= status < 300 else 0
    c3 = 1 if 300 <= status < 400 else 0
    c404 = 1 if status == 404 else 0
    coth = 1 if (status >= 400 and status != 404) else 0
    val = (1, c2, c3, c404, coth, bytes_sent)
    yield (("url", url), val)
    yield (("host", host), val)
    yield (("status", str(status)), val)
    yield (("method", method), val)
    yield (("daily", date_str), val)
    yield (("hourly", hour_str), val)


class SparkManager:
    """Thread-safe singleton managing SparkSession and cached pair-RDDs for live URL lookups."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._spark = None
        self._cached_url_rdds: dict[str, Any] = {}

    def get_spark(self):
        _require_pyspark()
        with self._lock:
            if self._spark is not None:
                return self._spark
            configure_spark_env()
            from pyspark.sql import SparkSession

            spark = (
                SparkSession.builder.master("local[*]")
                .appName("NASAWebLogAnalysis")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.driver.memory", "4g")
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.ui.showConsoleProgress", "false")
                .getOrCreate()
            )
            spark.sparkContext.setLogLevel("ERROR")
            self._spark = spark
            return self._spark

    def get_spark_info(self) -> dict[str, Any]:
        spark = self.get_spark()
        sc = spark.sparkContext
        return {
            "spark_version": spark.version,
            "master": sc.master,
            "default_parallelism": sc.defaultParallelism,
            "app_name": sc.appName,
        }

    def get_or_build_url_rdd(self, dataset_id: str, log_paths: list[Path]):
        """Return cached (url, hits) pair RDD built with map() and reduceByKey()."""
        with self._lock:
            if dataset_id in self._cached_url_rdds:
                return self._cached_url_rdds[dataset_id], False
            spark = self.get_spark()
            sc = spark.sparkContext
            total_mb = sum(p.stat().st_size for p in log_paths if p.exists()) / 1e6
            n_parts = 2 if total_mb < 10 else 4
            path_arg = ",".join(p.as_posix() for p in log_paths)
            raw = sc.textFile(path_arg, minPartitions=n_parts)
            parsed = raw.map(parse_line_basic).filter(lambda r: r is not None)
            url_counts = (
                parsed.map(lambda r: (r[1], 1))
                .reduceByKey(lambda a, b: a + b, numPartitions=n_parts)
                .cache()
            )
            # Clear partitioner so lookup() works reliably even when driver PYTHONHASHSEED differs
            url_counts.partitioner = None
            url_counts.count()
            self._cached_url_rdds[dataset_id] = url_counts
            return url_counts, True

    def invalidate_cache(self, dataset_id: str | None = None) -> None:
        with self._lock:
            if dataset_id is None:
                for rdd in self._cached_url_rdds.values():
                    try:
                        rdd.unpersist(blocking=False)
                    except Exception:
                        pass
                self._cached_url_rdds.clear()
            elif dataset_id in self._cached_url_rdds:
                try:
                    self._cached_url_rdds[dataset_id].unpersist(blocking=False)
                except Exception:
                    pass
                self._cached_url_rdds.pop(dataset_id, None)

    def live_url_lookup(
        self,
        dataset_id: str,
        log_paths: list[Path],
        urls: list[str],
    ) -> dict[str, Any]:
        """Execute real PySpark RDD lookup on the cached (url, hits) pair RDD."""
        spark = self.get_spark()
        sc = spark.sparkContext

        t_start = time.perf_counter()
        url_counts, cold_build = self.get_or_build_url_rdd(dataset_id, log_paths)
        t_ready = time.perf_counter()

        hit_map: dict[str, int] = {}
        if len(urls) == 1:
            target = urls[0]
            hits_list = url_counts.lookup(target)
            hit_map[target] = int(hits_list[0]) if hits_list else 0
        else:
            bc = sc.broadcast(set(urls))
            try:
                matches = url_counts.filter(lambda kv: kv[0] in bc.value).collect()
                hit_map = {k: int(v) for k, v in matches}
            finally:
                bc.unpersist(blocking=False)

        t_done = time.perf_counter()
        lookup_ms = (t_done - t_ready) * 1000.0
        results = [
            {
                "url": u,
                "hits": hit_map.get(u, 0),
                "present": hit_map.get(u, 0) > 0,
                "status_label": "Present" if hit_map.get(u, 0) > 0 else "Absent (0 hits)",
                "spark_lookup_ms": round(lookup_ms, 2),
            }
            for u in urls
        ]

        return {
            "dataset_id": dataset_id,
            "mode": "pyspark_rdd_lookup",
            "cold_rdd_build": cold_build,
            "rdd_build_ms": round((t_ready - t_start) * 1000.0, 2),
            "lookup_only_ms": round(lookup_ms, 2),
            "total_ms": round((t_done - t_start) * 1000.0, 2),
            "results": results,
        }


spark_manager = SparkManager()


def run_spark_benchmark(
    log_paths: list[Path],
    lookup_urls: list[str],
    top_k: int = 10,
    repeat_lookup: int = 1,
    include_raw_check: bool = True,
) -> dict[str, Any]:
    """Run pure PySpark MapReduce benchmark matching coursework operations."""
    spark = spark_manager.get_spark()
    sc = spark.sparkContext
    total_mb = sum(p.stat().st_size for p in log_paths if p.exists()) / 1e6
    n_parts = 2 if total_mb < 10 else 4
    path_arg = ",".join(p.as_posix() for p in log_paths)

    t0 = time.perf_counter()
    raw = sc.textFile(path_arg, minPartitions=n_parts)
    parsed = raw.map(parse_line_basic).filter(lambda r: r is not None).cache()
    url_counts = parsed.map(lambda r: (r[1], 1)).reduceByKey(lambda a, b: a + b, numPartitions=n_parts).cache()
    host_counts = parsed.map(lambda r: (r[0], 1)).reduceByKey(lambda a, b: a + b, numPartitions=n_parts).cache()
    url_counts.partitioner = None
    host_counts.partitioner = None
    n_urls = url_counts.count()
    n_hosts = host_counts.count()
    count_time = time.perf_counter() - t0

    total_requests = parsed.count()
    total_lines = raw.count()

    t1 = time.perf_counter()
    top_urls: list[tuple[str, int]] = []
    top_hosts: list[tuple[str, int]] = []
    for _ in range(repeat_lookup):
        top_urls = url_counts.takeOrdered(top_k, key=lambda kv: (-kv[1], kv[0]))
        top_hosts = host_counts.takeOrdered(top_k, key=lambda kv: (-kv[1], kv[0]))
    topk_time = (time.perf_counter() - t1) / repeat_lookup

    t2 = time.perf_counter()
    lookup_result: dict[str, int] = {}
    for _ in range(repeat_lookup):
        lookup_result = {
            u: (int(hits[0]) if (hits := url_counts.lookup(u)) else 0)
            for u in lookup_urls
        }
    lookup_time = (time.perf_counter() - t2) / repeat_lookup

    t3 = time.perf_counter()
    count_404 = parsed.filter(lambda r: r[2] == 404).count()
    filter_404_time = time.perf_counter() - t3

    raw_check: dict[str, int] = {}
    if include_raw_check and lookup_urls:
        patterns = [(u, build_raw_check_pattern(u)) for u in lookup_urls]
        raw_check = dict(
            raw.flatMap(lambda line: [u for u, pat in patterns if pat.search(line)]).countByValue()
        )

    parsed.unpersist(blocking=False)
    url_counts.unpersist(blocking=False)
    host_counts.unpersist(blocking=False)

    return {
        "engine": "pyspark_rdd",
        "spark_version": spark.version,
        "cores": sc.defaultParallelism,
        "total_lines": int(total_lines),
        "valid_requests": int(total_requests),
        "malformed_lines": int(total_lines - total_requests),
        "distinct_urls": int(n_urls),
        "distinct_hosts": int(n_hosts),
        "count_404": int(count_404),
        "error_rate_404": (100.0 * count_404 / total_requests) if total_requests else 0.0,
        "top_urls": [{"url": u, "hits": int(h)} for u, h in top_urls],
        "top_hosts": [{"host": host, "hits": int(h)} for host, h in top_hosts],
        "url_lookup": lookup_result,
        "raw_check": {u: int(raw_check.get(u, 0)) for u in lookup_urls},
        "timings": {
            "count_sec": round(count_time, 6),
            "topk_sec": round(topk_time, 6),
            "lookup_sec": round(lookup_time, 6),
            "filter_404_sec": round(filter_404_time, 6),
        },
    }


def build_rich_spark_analytics(log_paths: list[Path], sample_malformed_limit: int = 80) -> dict[str, Any]:
    """Execute single-shuffle PySpark MapReduce pipeline for URL, host, status, and timeline stats."""
    spark = spark_manager.get_spark()
    sc = spark.sparkContext
    total_mb = sum(p.stat().st_size for p in log_paths if p.exists()) / 1e6
    n_parts = 2 if total_mb < 10 else 4
    path_arg = ",".join(p.as_posix() for p in log_paths)

    t0 = time.perf_counter()
    raw = sc.textFile(path_arg, minPartitions=n_parts).cache()
    total_lines = int(raw.count())

    aggregated = (
        raw.map(parse_line_rich)
        .filter(lambda r: r is not None)
        .flatMap(_emit_rich_records)
        .reduceByKey(_add_agg6, numPartitions=n_parts)
        .collect()
    )

    url_rows = []
    host_rows = []
    status_rows = []
    method_rows = []
    daily_rows = []
    hourly_rows = []

    for (kind, key), vals in aggregated:
        hits, c2, c3, c404, coth, total_b = vals
        if kind == "url":
            url_rows.append((key, hits, c2, c3, c404, coth, total_b, classify_url_category(key)))
        elif kind == "host":
            host_rows.append((key, hits, c404, total_b))
        elif kind == "status":
            status_rows.append((int(key), hits))
        elif kind == "method":
            method_rows.append((key, hits))
        elif kind == "daily" and key != "unknown":
            daily_rows.append((key, hits, c404, total_b))
        elif kind == "hourly":
            hourly_rows.append((key, hits, c404, total_b))

    valid_requests = sum(hits for _code, hits in status_rows)
    malformed_count = total_lines - valid_requests

    malformed_samples = []
    if malformed_count > 0:
        malformed_raw = raw.filter(lambda line: parse_line_basic(line) is None).take(sample_malformed_limit)
        malformed_samples = [inspect_line(line) for line in malformed_raw]

    total_bytes = sum(r[6] for r in url_rows)
    count_404 = sum(hits for code, hits in status_rows if code == 404)
    elapsed_sec = time.perf_counter() - t0

    raw.unpersist(blocking=False)

    return {
        "spark_version": spark.version,
        "cores": sc.defaultParallelism,
        "elapsed_sec": round(elapsed_sec, 4),
        "summary": {
            "total_lines": total_lines,
            "valid_requests": int(valid_requests),
            "malformed_lines": int(malformed_count),
            "distinct_urls": len(url_rows),
            "distinct_hosts": len(host_rows),
            "count_404": int(count_404),
            "error_rate_404": round((100.0 * count_404 / valid_requests) if valid_requests else 0.0, 4),
            "total_bytes": int(total_bytes),
        },
        "url_rows": url_rows,
        "host_rows": host_rows,
        "status_rows": sorted(status_rows, key=lambda x: x[0]),
        "method_rows": sorted(method_rows, key=lambda x: -x[1]),
        "daily_rows": sorted(daily_rows, key=lambda x: x[0]),
        "hourly_rows": sorted(hourly_rows, key=lambda x: x[0]),
        "malformed_samples": malformed_samples,
    }
