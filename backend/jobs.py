"""Background task manager for live PySpark jobs and Spark-vs-Python benchmarks."""

from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from backend.baseline_engine import run_baseline_benchmark, verify_parity
from backend.config import DEFAULT_LOOKUP_URLS, resolve_dataset_paths
from backend.spark_engine import build_rich_spark_analytics, run_spark_benchmark, spark_manager
from backend.storage import save_analytics, save_benchmark


class JobManager:
    """In-memory job tracker for asynchronous Spark index builds and benchmarks."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._jobs: dict[str, dict[str, Any]] = {}

    def _update(self, job_id: str, **fields: Any) -> None:
        with self._lock:
            if job_id in self._jobs:
                self._jobs[job_id].update(fields)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return dict(job) if job else None

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                [dict(j) for j in self._jobs.values()],
                key=lambda x: x["created_at"],
                reverse=True,
            )[:20]

    def submit_benchmark_job(
        self,
        dataset_id: str,
        lookup_urls: list[str] | None = None,
        top_k: int = 10,
        rebuild_index: bool = False,
        label: str | None = None,
    ) -> dict[str, Any]:
        urls = lookup_urls if lookup_urls else list(DEFAULT_LOOKUP_URLS)
        job_id = str(uuid.uuid4())[:8]
        job = {
            "job_id": job_id,
            "kind": "benchmark",
            "dataset_id": dataset_id,
            "status": "queued",
            "stage": "Queued",
            "progress_pct": 5,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": None,
            "error": None,
            "result": None,
        }
        with self._lock:
            self._jobs[job_id] = job

        def _worker() -> None:
            try:
                paths = resolve_dataset_paths(dataset_id)
                if rebuild_index:
                    self._update(
                        job_id,
                        status="running",
                        stage="Building PySpark RDD MapReduce index (URL, Host, Status, Timeline)",
                        progress_pct=20,
                    )
                    analytics = build_rich_spark_analytics(paths)
                    save_analytics(dataset_id, label or dataset_id, analytics)
                    spark_manager.invalidate_cache(dataset_id)

                self._update(
                    job_id,
                    status="running",
                    stage="Running PySpark RDD map() + reduceByKey() + takeOrdered() + lookup()",
                    progress_pct=45,
                )
                spark_res = run_spark_benchmark(paths, urls, top_k=top_k, repeat_lookup=1)

                self._update(
                    job_id,
                    stage="Running single-machine Python collections.Counter + heapq baseline",
                    progress_pct=75,
                )
                baseline_res = run_baseline_benchmark(paths, urls, top_k=top_k, repeat_lookup=1)

                self._update(
                    job_id,
                    stage="Verifying mathematical parity across counts, Top-K, 404, and URL lookups",
                    progress_pct=92,
                )
                parity = verify_parity(spark_res, baseline_res)
                saved = save_benchmark(dataset_id, top_k, spark_res, baseline_res, parity)

                self._update(
                    job_id,
                    status="completed",
                    stage="Completed",
                    progress_pct=100,
                    finished_at=datetime.now(timezone.utc).isoformat(),
                    result=saved,
                )
            except Exception as exc:
                self._update(
                    job_id,
                    status="failed",
                    stage="Failed",
                    progress_pct=100,
                    finished_at=datetime.now(timezone.utc).isoformat(),
                    error=str(exc),
                )

        threading.Thread(target=_worker, daemon=True).start()
        return dict(job)

    def submit_index_job(self, dataset_id: str, label: str, log_paths: list[Path]) -> dict[str, Any]:
        job_id = str(uuid.uuid4())[:8]
        job = {
            "job_id": job_id,
            "kind": "index",
            "dataset_id": dataset_id,
            "status": "running",
            "stage": "Parsing and indexing logs via PySpark RDD MapReduce",
            "progress_pct": 25,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": None,
            "error": None,
            "result": None,
        }
        with self._lock:
            self._jobs[job_id] = job

        def _worker() -> None:
            try:
                analytics = build_rich_spark_analytics(log_paths)
                save_analytics(dataset_id, label, analytics)
                spark_manager.invalidate_cache(dataset_id)

                self._update(job_id, stage="Running Spark vs Python parity benchmark", progress_pct=75)
                spark_res = run_spark_benchmark(log_paths, list(DEFAULT_LOOKUP_URLS), top_k=10, repeat_lookup=1)
                baseline_res = run_baseline_benchmark(log_paths, list(DEFAULT_LOOKUP_URLS), top_k=10, repeat_lookup=1)
                parity = verify_parity(spark_res, baseline_res)
                save_benchmark(dataset_id, 10, spark_res, baseline_res, parity)

                self._update(
                    job_id,
                    status="completed",
                    stage="Completed",
                    progress_pct=100,
                    finished_at=datetime.now(timezone.utc).isoformat(),
                    result={"dataset_id": dataset_id, "summary": analytics["summary"]},
                )
            except Exception as exc:
                self._update(
                    job_id,
                    status="failed",
                    stage="Failed",
                    progress_pct=100,
                    finished_at=datetime.now(timezone.utc).isoformat(),
                    error=str(exc),
                )

        threading.Thread(target=_worker, daemon=True).start()
        return dict(job)


job_manager = JobManager()
