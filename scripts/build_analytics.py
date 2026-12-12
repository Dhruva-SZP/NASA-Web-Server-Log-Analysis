"""Build Spark-computed analytics index and benchmark artifacts in SQLite."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.baseline_engine import run_baseline_benchmark, verify_parity
from backend.config import DEFAULT_LOOKUP_URLS, get_available_datasets, resolve_dataset_paths
from backend.spark_engine import build_rich_spark_analytics, run_spark_benchmark
from backend.storage import save_analytics, save_benchmark


def main() -> None:
    parser = argparse.ArgumentParser(description="Build PySpark web log analytics index.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        help="Dataset IDs to build (e.g. sample jul95 aug95 full). Defaults to all available.",
    )
    parser.add_argument("--top-k", type=int, default=10, help="Top-K items for benchmark.")
    parser.add_argument("--repeat", type=int, default=1, help="Repeats for Top-K and URL lookup timing.")
    args = parser.parse_args()

    available = {d["id"]: d for d in get_available_datasets()}
    targets = args.datasets if args.datasets else list(available.keys())

    for ds_id in targets:
        if ds_id not in available:
            print(f"[SKIP] Dataset '{ds_id}' not found on disk.")
            continue
        label = available[ds_id]["label"]
        paths = resolve_dataset_paths(ds_id)
        print(f"\n=== Processing '{ds_id}' ({label}) ===")
        analytics = build_rich_spark_analytics(paths)
        save_analytics(ds_id, label, analytics)
        print(
            f"  Indexed {analytics['summary']['valid_requests']:,} valid requests "
            f"({analytics['summary']['distinct_urls']:,} URLs, "
            f"{analytics['summary']['distinct_hosts']:,} hosts) in {analytics['elapsed_sec']} s"
        )

        print("  Running PySpark vs Python Counter/heapq parity benchmark...")
        spark_res = run_spark_benchmark(paths, list(DEFAULT_LOOKUP_URLS), top_k=args.top_k, repeat_lookup=args.repeat)
        baseline_res = run_baseline_benchmark(paths, list(DEFAULT_LOOKUP_URLS), top_k=args.top_k, repeat_lookup=args.repeat)
        parity = verify_parity(spark_res, baseline_res)
        save_benchmark(ds_id, args.top_k, spark_res, baseline_res, parity)

        all_ok = all(p["passed"] for p in parity)
        print(
            f"  PySpark count: {spark_res['timings']['count_sec']:.2f}s | "
            f"Python count: {baseline_res['timings']['count_sec']:.2f}s | "
            f"Parity: {'100% PASS' if all_ok else 'MISMATCH'}"
        )


if __name__ == "__main__":
    main()
